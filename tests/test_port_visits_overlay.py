"""Tests for the pipe-anchorages temp-dataset overlay
(``docker/overlays/pipe-anchorages-temp-dataset``).

No image is built here. What is checked:

* the read counter of ``verify_overlay.py`` (pure; it runs inside the image at build
  time, where it fails the build when upstream adds a BigQuery read anywhere in the
  package);
* each patch against the read counts ``verify_overlay.py`` expects for it: the patch adds
  ``**temp_dataset_kwargs()`` once per expected read, in the expected modules and in no
  other;
* that ``build.sh`` knows every patch, newest first, and that the workflow's default image
  tag names the patch that builds it;
* opt-in, when a pipe-anchorages checkout holding v5.0.1, v5.1.1 (a9a9d4c, the base of PR
  #184) and the PR head 2bc6bde is found: each patch applies to its own commits and not to
  the others, and the patched tree passes the static check. Skipped otherwise, as in CI.
  The PR head is in a checkout only after
  ``git fetch origin pull/184/head:refs/remotes/origin/pr-184``.
"""

from __future__ import annotations

import hashlib
import importlib.util
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from workflows.port_visits import ais, cross_version_ais

OVERLAY = Path(__file__).resolve().parents[1] / ais.OVERLAY_DIR
PATCH_V5 = "temp_dataset.patch"
PATCH_INCREMENTAL = "temp_dataset_incremental.patch"
#: The commits each patch is checked against (opt-in), with the label build.sh is given.
PATCH_COMMITS = {
    PATCH_V5: {"v5.0.1": "767770f", "v5.1.1": "a9a9d4c"},
    PATCH_INCREMENTAL: {"pr184": "2bc6bde"},
}
HELPER_FILE = "src/pipe_anchorages/_dit_overlay.py"


def _load_verify():
    spec = importlib.util.spec_from_file_location(
        "anchorages_verify_overlay", OVERLAY / "verify_overlay.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


verify = _load_verify()


def _added_lines_by_file(patch: str) -> dict[str, list[str]]:
    """The lines each file gains in a patch, by path."""
    added: dict[str, list[str]] = {}
    current = None
    for line in (OVERLAY / patch).read_text().splitlines():
        if line.startswith("+++ b/"):
            current = line.removeprefix("+++ b/")
            added[current] = []
        elif line.startswith("+") and not line.startswith("+++") and current:
            added[current].append(line[1:])
    return added


def _patch8(patch: str) -> str:
    return hashlib.sha256((OVERLAY / patch).read_bytes()).hexdigest()[:8]


# --------------------------------------------------------------------------
# the read counter
# --------------------------------------------------------------------------

_KW = '{"bigquery_job_labels": labels}'
_KW_PATCHED = '{"bigquery_job_labels": labels, **temp_dataset_kwargs()}'


@pytest.mark.parametrize(("source", "expected"), [
    ("x = 1", (0, 0)),
    (f"ReadFromBigQuery.from_query(q, label='R', read_from_bigquery_kwargs={_KW})", (1, 0)),
    (f"ReadFromBigQuery.from_query(q, read_from_bigquery_kwargs={_KW_PATCHED})", (1, 1)),
    # Reached through a module attribute.
    (f"transforms.ReadFromBigQuery.from_query(q, read_from_bigquery_kwargs={_KW_PATCHED})",
     (1, 1)),
    # The helper outside the kwargs dict does not count.
    ("ReadFromBigQuery.from_query(q, **temp_dataset_kwargs())", (1, 0)),
    # Another unpacked dict is not the helper.
    ("ReadFromBigQuery.from_query(q, read_from_bigquery_kwargs={'a': 1, **other()})", (1, 0)),
    # The factory lookup is not a read; nor is a reference to Beam's class.
    ("f = ReadFromBigQuery.get_client_factory(mocked=False)", (0, 0)),
    ("def f(factory=beam.io.ReadFromBigQuery):\n    pass", (0, 0)),
    # A mention in a docstring is not a read.
    ('"""ReadFromBigQuery.from_query(q)"""', (0, 0)),
    (f"a = ReadFromBigQuery.from_query(1, read_from_bigquery_kwargs={_KW_PATCHED})\n"
     f"b = ReadFromBigQuery.from_query(2, read_from_bigquery_kwargs={_KW})", (2, 1)),
])
def test_bigquery_reads_counts_calls_and_patched_calls(source, expected) -> None:
    assert verify.bigquery_reads(source) == expected


def test_uncovered_reads_are_direct_calls_to_beams_readers() -> None:
    assert verify.uncovered_reads("beam.io.ReadFromBigQuery(query=q)") == ["ReadFromBigQuery"]
    assert verify.uncovered_reads("beam.io.ReadAllFromBigQuery()") == ["ReadAllFromBigQuery"]
    # The default argument of ResumablePortVisitsDag at PR #184: a reference, not a call.
    assert verify.uncovered_reads("def f(r=beam.io.ReadFromBigQuery):\n    pass") == []
    assert verify.uncovered_reads(f"ReadFromBigQuery.from_query(q, x={_KW})") == []


def _package(tmp_path: Path, files: dict[str, str]) -> Path:
    for rel, source in files.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source)
    return tmp_path


_PATCHED = f"ReadFromBigQuery.from_query(q, read_from_bigquery_kwargs={_KW_PATCHED})\n"
_UNPATCHED = f"ReadFromBigQuery.from_query(q, read_from_bigquery_kwargs={_KW})\n"


def _expected_package(patch: str) -> dict[str, str]:
    return {
        **{rel: _UNPATCHED * reads for rel, reads in verify.UNPATCHED_READS.items()},
        **{rel: _PATCHED * reads for rel, reads in verify.EXPECTED_READS_BY_PATCH[patch].items()},
    }


@pytest.mark.parametrize("patch", sorted(PATCH_COMMITS))
def test_check_static_passes_on_exactly_the_expected_reads(patch, tmp_path) -> None:
    verify.check_static(
        _package(tmp_path, {**_expected_package(patch), "pipelines/x.py": "x = 1\n"}), patch)


@pytest.mark.parametrize(("change", "message"), [
    # A read added upstream in a module no patch touches.
    ({"pipelines/voyages/main.py": _UNPATCHED}, "reads per module differ"),
    # A second read added to a patched module.
    ({"pipelines/port_visits/dag.py": _PATCHED + _UNPATCHED}, "reads per module differ"),
    # A read the patch should cover but does not.
    ({"pipelines/port_visits/dag.py": _UNPATCHED}, "reads without"),
    # A patched module's read removed upstream: the patch is stale.
    ({"pipelines/port_visits/main.py": "x = 1\n"}, "reads per module differ"),
    # A pipeline DIT does not run gains a read.
    ({"pipelines/named_anchorages/main.py": _UNPATCHED * 2}, "reads per module differ"),
    # A read patched where no patch should touch.
    ({"pipelines/anchorage_locations/main.py": _PATCHED}, "patched outside"),
    ({"pipelines/port_visits/hooks.py": "beam.io.ReadFromBigQuery(query=q)\n"},
     "does not cover"),
])
def test_check_static_fails_when_the_reads_change(change, message, tmp_path) -> None:
    with pytest.raises(AssertionError, match=message):
        verify.check_static(
            _package(tmp_path, {**_expected_package(PATCH_INCREMENTAL), **change}),
            PATCH_INCREMENTAL)


def test_the_newer_generation_has_the_reads_of_dag_py() -> None:
    """PR #184 adds pipelines/port_visits/dag.py, whose one read call site serves the port
    state transitions and the state of the day before."""
    old, new = (verify.EXPECTED_READS_BY_PATCH[p] for p in (PATCH_V5, PATCH_INCREMENTAL))

    assert set(new) - set(old) == {"pipelines/port_visits/dag.py"}
    assert sum(old.values()) == 3 and sum(new.values()) == 4
    assert verify.UNPATCHED_READS == {
        "pipelines/anchorage_locations/main.py": 1, "pipelines/named_anchorages/main.py": 1}


# --------------------------------------------------------------------------
# the patches against the counts
# --------------------------------------------------------------------------

def test_every_patch_in_the_directory_is_known_everywhere() -> None:
    patches = sorted(p.name for p in OVERLAY.glob("*.patch"))

    assert patches == sorted(PATCH_COMMITS) == sorted(verify.EXPECTED_READS_BY_PATCH)
    build = (OVERLAY / "build.sh").read_text()
    # build.sh tries the newest generation first.
    assert f"PATCHES=({PATCH_INCREMENTAL} {PATCH_V5})" in build
    assert '--patch "$patch"' in build
    assert "gcr.io/world-fishing-827/dit/pipe-anchorages:" in build


@pytest.mark.parametrize("patch", sorted(PATCH_COMMITS))
def test_each_patch_patches_exactly_the_reads_the_self_check_expects(patch) -> None:
    added = _added_lines_by_file(patch)
    expected = verify.EXPECTED_READS_BY_PATCH[patch]

    assert set(added) == {HELPER_FILE, *(f"src/pipe_anchorages/{rel}" for rel in expected)}
    for rel, reads in expected.items():
        lines = added[f"src/pipe_anchorages/{rel}"]
        assert sum("**temp_dataset_kwargs()" in line for line in lines) == reads, rel
        assert lines.count("from pipe_anchorages._dit_overlay import temp_dataset_kwargs") == 1
    helper = "\n".join(added[HELPER_FILE])
    assert f'ENV = "{ais.TEMP_DATASET_ENV}"' in helper
    assert "def temp_dataset_kwargs() -> dict:" in helper


def test_both_patches_add_the_same_helper() -> None:
    assert _added_lines_by_file(PATCH_INCREMENTAL)[HELPER_FILE] == _added_lines_by_file(
        PATCH_V5)[HELPER_FILE]


def test_the_default_image_tag_names_the_first_generation_patch() -> None:
    """The default image (v5.0.1, production's version) was built with temp_dataset.patch.
    Editing that file changes the tag, so it is frozen: a new read site gets a new patch."""
    tag = ais.DEFAULT_OVERLAY_IMAGE.rsplit(":", 1)[1]

    assert _patch8(PATCH_V5) == "905dc761"
    assert re.fullmatch(rf"{re.escape(ais.DEFAULT_PIPELINE_VERSION)}-767770f"
                        rf"-temp-dataset-{_patch8(PATCH_V5)}", tag)
    assert cross_version_ais.PRODUCTION_TARGETS  # the wrapper still imports


def _image_of(label: str, commit7: str, patch: str) -> str:
    return f"dit/pipe-anchorages:{label}-{commit7}-temp-dataset-{_patch8(patch)}"


def test_the_readme_names_the_images_of_the_pr_184_test() -> None:
    readme = (OVERLAY / "README.md").read_text()

    for patch, commits in PATCH_COMMITS.items():
        assert patch in readme
        for label, commit7 in commits.items():
            if label == "v5.0.1":
                continue  # built 2026-11-19, listed with its digest
            assert _image_of(label, commit7, patch) in readme, (label, patch)


def test_the_pr_184_head_image_is_one_the_workflow_takes_for_incremental() -> None:
    """The tag build.sh gives the head names its commit, which is how ais.py knows the
    image holds --incremental."""
    head = "gcr.io/world-fishing-827/" + _image_of("pr184", "2bc6bde", PATCH_INCREMENTAL)
    base = "gcr.io/world-fishing-827/" + _image_of("v5.1.1", "a9a9d4c", PATCH_V5)

    assert ais.image_knows_incremental(head)
    assert not ais.image_knows_incremental(base)
    assert not ais.image_knows_incremental(ais.DEFAULT_OVERLAY_IMAGE)


# --------------------------------------------------------------------------
# opt-in: the patches against a real pipe-anchorages checkout
# --------------------------------------------------------------------------

def _checkout_with_commits() -> Path | None:
    repo = Path(cross_version_ais.DEFAULT_PIPELINE_DIR)
    if shutil.which("git") is None or not (repo / ".git").exists():
        return None
    for commits in PATCH_COMMITS.values():
        for commit in commits.values():
            found = subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet",
                 f"{commit}^{{commit}}"],
                capture_output=True,
            )
            if found.returncode != 0:
                return None
    return repo


needs_checkout = pytest.mark.skipif(
    _checkout_with_commits() is None,
    reason="no pipe-anchorages checkout with v5.0.1, a9a9d4c and PR #184's head 2bc6bde",
)


def _export(repo: Path, commit: str, dest: Path) -> Path:
    dest.mkdir()
    archive = subprocess.run(
        ["git", "-C", str(repo), "archive", commit, "src/pipe_anchorages"],
        check=True, capture_output=True,
    ).stdout
    subprocess.run(["tar", "-x", "-C", str(dest)], input=archive, check=True)
    return dest


def _applies(tree: Path, patch: str) -> bool:
    return subprocess.run(
        ["git", "apply", "--check", str(OVERLAY / patch)], cwd=tree, capture_output=True,
    ).returncode == 0


_ALL_COMMITS = [(patch, label, commit)
                for patch, commits in PATCH_COMMITS.items()
                for label, commit in commits.items()]


@needs_checkout
@pytest.mark.parametrize(("patch", "label", "commit"), _ALL_COMMITS)
def test_each_patch_applies_to_its_commits_only_and_covers_every_read(
    patch, label, commit, tmp_path,
) -> None:
    repo = _checkout_with_commits()
    other = next(p for p in PATCH_COMMITS if p != patch)
    tree = _export(repo, commit, tmp_path / "tree")

    assert _applies(tree, patch)
    assert not _applies(tree, other)
    # Unpatched, the self-check fails; patched, it passes.
    with pytest.raises(AssertionError, match="reads without"):
        verify.check_static(tree / "src/pipe_anchorages", patch)
    subprocess.run(["git", "apply", str(OVERLAY / patch)], cwd=tree, check=True)
    verify.check_static(tree / "src/pipe_anchorages", patch)
