"""Self-check for the pipe-anchorages temp-dataset overlay (run inside the image by build.sh).

Usage: verify_overlay.py --patch <patch file name> [--package-dir DIR] [--static-only]

Static check (needs neither pipe-anchorages nor Beam, so DIT's tests run it too):

* every BigQuery read in the ``pipe_anchorages`` package is a call to gfw-common's
  ``ReadFromBigQuery.from_query``, and the patched ones pass ``**temp_dataset_kwargs()``
  inside their ``read_from_bigquery_kwargs`` dict;
* the modules that read BigQuery, and how many reads each has, are exactly those the patch
  covers (``EXPECTED_READS_BY_PATCH``) plus the reads it leaves alone on purpose
  (``UNPATCHED_READS``: pipelines DIT does not run). A read added upstream, in a patched
  module or in a new one, fails the build instead of the Dataflow job;
* no module calls Beam's ``ReadFromBigQuery`` or ``ReadAllFromBigQuery`` directly, which the
  patch does not cover. (A reference to the class, as a default argument, is not a call.)

Runtime check (inside the image): with the variable unset the helper adds nothing; set, it
returns a ``DatasetReference``; Beam's ``ReadFromBigQuery`` forwards it to the export
source, whose ``_setup_temporary_dataset`` then returns without creating anything; and
every patched module imports the helper.

History. The first version of the patch (``21aed7a5``) covered ``ReadMessages`` but not
``ReadNamedAnchorages``, and the first v5 staging smoke failed on
``bigquery.datasets.create`` (2026-10-22); since then the reads are counted. Until
2026-12-02 only the two pipelines DIT runs were counted; now the whole package is, with a
second patch generation for pipe-anchorages PR #184 (``pipelines/port_visits/dag.py``,
which reads the port state transitions and the state of the day before).
"""

from __future__ import annotations

import argparse
import ast
import importlib
import importlib.util
import os
from pathlib import Path

#: BigQuery reads per module (path relative to the ``pipe_anchorages`` package) that each
#: patch covers.
_READS_V5 = {
    "pipelines/port_state_transitions/main.py": 2,  # ReadMessages, ReadNamedAnchorages
    "pipelines/port_visits/main.py": 1,             # ReadPortStateTransitions
}
EXPECTED_READS_BY_PATCH = {
    # pipe-anchorages v5.0.1 (767770f) to v5.1.1 (a9a9d4c).
    "temp_dataset.patch": _READS_V5,
    # pipe-anchorages PR #184 (incremental port visits), heads 2bc6bde and cd3f9b0:
    # port-visits gains dag.py, whose one read call site serves ReadPortStateTransitions
    # and ReadState.
    # main.py keeps one read, in the DAG that runs without a state table.
    "temp_dataset_incremental.patch": {
        **_READS_V5,
        "pipelines/port_visits/dag.py": 1,
    },
}

#: Reads no patch covers, on purpose: pipelines DIT does not run. Counted all the same, so
#: that a change to them shows.
UNPATCHED_READS = {
    "pipelines/anchorage_locations/main.py": 1,
    "pipelines/named_anchorages/main.py": 1,
}

HELPER = "temp_dataset_kwargs"
KWARGS = "read_from_bigquery_kwargs"
#: Direct calls to Beam's own readers; the patch covers none of them.
UNCOVERED_READS = ("ReadFromBigQuery", "ReadAllFromBigQuery")


def _callee(node: ast.expr) -> str | None:
    """The last name of a call target: ``beam.io.ReadFromBigQuery`` -> ``ReadFromBigQuery``."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _calls(tree: ast.AST) -> list[ast.Call]:
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call)]


def _is_from_query(call: ast.Call) -> bool:
    """``ReadFromBigQuery.from_query(...)`` (gfw-common's reader), however it is reached."""
    func = call.func
    return (
        isinstance(func, ast.Attribute)
        and func.attr == "from_query"
        and _callee(func.value) == "ReadFromBigQuery"
    )


def _passes_helper(call: ast.Call) -> bool:
    """Whether the call's ``read_from_bigquery_kwargs`` is a dict literal that unpacks
    ``temp_dataset_kwargs()``."""
    return any(
        keyword.arg == KWARGS
        and isinstance(keyword.value, ast.Dict)
        and any(
            key is None and isinstance(value, ast.Call) and _callee(value.func) == HELPER
            for key, value in zip(keyword.value.keys, keyword.value.values, strict=True)
        )
        for keyword in call.keywords
    )


def bigquery_reads(source: str) -> tuple[int, int]:
    """``(reads, patched reads)`` in one module's source. Pure."""
    reads = [call for call in _calls(ast.parse(source)) if _is_from_query(call)]
    return len(reads), sum(map(_passes_helper, reads))


def uncovered_reads(source: str) -> list[str]:
    """The names in ``UNCOVERED_READS`` that ``source`` calls directly. Pure."""
    called = {_callee(call.func) for call in _calls(ast.parse(source))}
    return [name for name in UNCOVERED_READS if name in called]


def reads_by_module(package_dir: Path) -> dict[str, tuple[int, int]]:
    """``{module path: (reads, patched reads)}`` for every module of the package that
    reads BigQuery."""
    counts = {
        path.relative_to(package_dir).as_posix(): bigquery_reads(path.read_text())
        for path in sorted(package_dir.rglob("*.py"))
    }
    return {rel: count for rel, count in counts.items() if count[0]}


def check_static(package_dir: Path, patch: str) -> None:
    """Assert the package's BigQuery reads are exactly the patched ones plus the ones left
    alone on purpose."""
    patched = EXPECTED_READS_BY_PATCH[patch]
    expected = {**UNPATCHED_READS, **patched}
    found = reads_by_module(package_dir)
    assert {rel: reads for rel, (reads, _) in found.items()} == expected, (
        f"BigQuery reads per module differ from what {patch} covers.\n"
        f"  found:    { {rel: reads for rel, (reads, _) in found.items()} }\n"
        f"  expected: {expected}\n"
        "A read was added, moved or removed upstream: update the patch and "
        "EXPECTED_READS_BY_PATCH together."
    )
    unpatched = {
        rel: count for rel, count in found.items() if rel in patched and count[0] != count[1]
    }
    assert not unpatched, f"reads without **{HELPER}(): {unpatched} (reads, patched)"
    stray = {rel: count for rel, count in found.items() if rel not in patched and count[1]}
    assert not stray, f"reads patched outside {patch}'s modules: {stray}"
    for path in sorted(package_dir.rglob("*.py")):
        names = uncovered_reads(path.read_text())
        rel = path.relative_to(package_dir)
        assert not names, f"{rel} calls {names}, which the patch does not cover"


def _module_name(rel: str) -> str:
    return "pipe_anchorages." + rel.removesuffix(".py").replace("/", ".")


def check_runtime(patch: str) -> None:
    """Assert the helper and Beam behave as the overlay needs. Imports pipe-anchorages and
    Beam."""
    from apache_beam.io.gcp import bigquery as beam_bq
    from apache_beam.io.gcp.internal.clients.bigquery import DatasetReference
    from pipe_anchorages import _dit_overlay

    os.environ.pop(_dit_overlay.ENV, None)
    assert _dit_overlay.temp_dataset_kwargs() == {}, "unset env must add nothing"

    os.environ[_dit_overlay.ENV] = "world-fishing-827.tech_great_expectations"
    kwargs = _dit_overlay.temp_dataset_kwargs()
    ref = kwargs["temp_dataset"]
    assert isinstance(ref, DatasetReference)
    assert (ref.projectId, ref.datasetId) == ("world-fishing-827", "tech_great_expectations")

    read = beam_bq.ReadFromBigQuery(query="SELECT 1", use_standard_sql=True, **kwargs)
    assert read._kwargs["temp_dataset"] is ref, "ReadFromBigQuery must forward temp_dataset"

    source = beam_bq._CustomBigQuerySource(
        query="SELECT 1", use_standard_sql=True, temp_dataset=ref,
        method=beam_bq.ReadFromBigQuery.Method.EXPORT,
        job_name="j", step_name="s", unique_id="u",
    )

    class _NoCreate:
        def get_query_location(self, *a, **k):
            raise AssertionError("must not look up a location to create a dataset")

        def create_temporary_dataset(self, *a, **k):
            raise AssertionError("must not create a temporary dataset")

    source._setup_temporary_dataset(_NoCreate())

    for rel in EXPECTED_READS_BY_PATCH[patch]:
        module = importlib.import_module(_module_name(rel))
        assert getattr(module, HELPER) is _dit_overlay.temp_dataset_kwargs, module.__name__


def _installed_package_dir() -> Path:
    spec = importlib.util.find_spec("pipe_anchorages")
    if spec is None or not spec.submodule_search_locations:
        raise SystemExit("pipe_anchorages is not installed; pass --package-dir")
    return Path(next(iter(spec.submodule_search_locations)))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--patch", required=True, choices=sorted(EXPECTED_READS_BY_PATCH),
                        help="The patch the tree was built with.")
    parser.add_argument("--package-dir", type=Path, default=None,
                        help="The pipe_anchorages package directory. Default: the installed "
                             "one.")
    parser.add_argument("--static-only", action="store_true",
                        help="Count the reads only; import neither pipe-anchorages nor Beam.")
    args = parser.parse_args(argv)

    package_dir = args.package_dir or _installed_package_dir()
    check_static(package_dir, args.patch)
    if not args.static_only:
        check_runtime(args.patch)
    reads = sum(EXPECTED_READS_BY_PATCH[args.patch].values())
    print(f"overlay self-check OK ({args.patch}: {reads} BigQuery reads, all patched; "
          f"{sum(UNPATCHED_READS.values())} in pipelines DIT does not run, left alone)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
