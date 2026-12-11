"""Thin subprocess wrapper around the ``table-check`` CLI.

This module is deliberately a shim. New comparison features (tolerances,
output formats, dimensional breakdowns, ignore-columns) belong upstream in
``table_identical_checks``; do not grow them here.

Each comparison is also written to the run log (``dit.runlog.record_comparison``:
table-check's own JSON summary, which this module reads anyway, with its row
counts and verdict). That is logging, not a comparison feature; it is best
effort and a no-op outside ``dit run``.
"""

from __future__ import annotations

import json
import logging
import subprocess
import tempfile
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path

from dit import runlog

logger = logging.getLogger(__name__)


def compare_tables(
    table_a: str,
    table_b: str,
    *,
    keys: Sequence[str],
    view_suffix: str = "",
    ignore_columns: Sequence[str] = (),
    tolerance: dict[str, float] | None = None,
    exact: bool = False,
) -> int:
    """Run ``table-check summary`` between two tables; return identity verdict.

    Returns ``0`` if the tables are identical (post-tolerance) and ``1`` if
    any row differs. The exact differing-row count
    (``rows_only_in_a + rows_only_in_b + rows_in_both_with_differences``) is
    logged at INFO; the full per-column delta lives in the JSON file
    ``table-check`` writes via ``--output-json``.

    The 0/1 clamp is deliberate: callers commonly propagate this return value
    into ``sys.exit(main())`` (e.g. ``workflows/port_visits/ais.py``), and
    POSIX exit codes are truncated to 0-255. Returning the raw differing-row
    count would silently exit with status 0 whenever the count is a multiple
    of 256, falsely signalling success on a substantial real diff. Existing
    ``rc == 0`` / ``rc != 0`` callers (cross-version verdict, mode-equivalence
    compare_all) keep working with correct semantics.

    Counts come from ``table-check``'s ``--output-json`` summary, not the
    subprocess exit code. Before v0.3.0, ``table-check summary`` exited 0
    whatever it found; since v0.3.0 it exits 0 on PASS, 1 on FAIL and 2 on
    error, but its PASS/FAIL verdict also honours ``--expect-diff`` and
    schema drift, so the row counts stay the source of truth here. The
    earlier shim returned the exit code and so reported "IDENTICAL" for
    every successful comparison; this implementation reads the real count
    from the JSON output then clamps as described above.

    Falls back to the subprocess exit code only when the JSON output is
    missing or unparseable -- which signals a real subprocess failure
    (auth, malformed query, etc.; exit 2 since v0.3.0). In that path the
    return value is the non-zero subprocess rc, preserving the "non-zero
    means something went wrong" contract.

    ``view_suffix`` is appended to both fully-qualified table names before
    the call. Every current consumer passes ``""``: pipe-gaps (v0.17.1)
    compares its latest-state view by name (pipe-gaps v0.10.0, until
    2026-11-27, passed ``"_last_versions"``), and truncate-shape consumers
    (port visits, pipe-events) compare their tables or views directly.
    pipe-events is keyed by ``event_id`` with table-level (date-suffixed)
    versioning and no SCD-2 columns, so it compares the latest-version VIEW
    directly with ``view_suffix=""``.

    ``tolerance`` maps column name to absolute tolerance, forwarded as
    ``--tolerance=<col>:<value>`` to ``table-check`` (which natively
    supports per-column overrides via that syntax).

    ``exact=True`` switches off table-check's default float tolerances
    (1e-15 absolute, 1e-12 relative, v0.3.1) by passing ``--tolerance=0
    --rel-tolerance=0``, table-check's own way to disable them, so any
    difference in a float counts. For outputs whose floats are computed the
    same way on both sides (pipe-segment's segment-vessel-daily: one division
    of two integers per value). It cannot be combined with ``tolerance``.

    ``ignore_columns`` is part of the contract but ``table-check summary``
    does not yet support it. Passing a non-empty value raises
    :class:`NotImplementedError`; the feature should be added upstream in
    ``table_identical_checks`` rather than reimplemented here.
    """
    if ignore_columns:
        raise NotImplementedError(
            "ignore_columns is not yet supported by `table-check summary`; "
            "add it upstream in table_identical_checks rather than in dit.compare"
        )
    if exact and tolerance:
        raise ValueError("exact=True switches tolerances off; it cannot take a tolerance too")

    target_a = f"{table_a}{view_suffix}"
    target_b = f"{table_b}{view_suffix}"
    started_at = datetime.now(timezone.utc)
    options = {"keys": list(keys), "exact": exact, "tolerance": dict(tolerance or {})}

    def log(rc: int, summary: dict | None, exit_code: int) -> int:
        # The run log's comparison row, from the summary table-check already
        # wrote (best effort; a no-op outside `dit run`).
        runlog.record_comparison(target_a, target_b, rc=rc, summary=summary,
                                 started_at=started_at,
                                 details={**options, "table_check_exit_code": exit_code})
        return rc

    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as f:
        json_path = Path(f.name)

    try:
        cmd: list[str] = [
            "table-check",
            "summary",
            f"--table-a={target_a}",
            f"--table-b={target_b}",
            f"--keys={','.join(keys)}",
            "--format=table",
            f"--output-json={json_path}",
        ]
        if tolerance:
            for column, value in tolerance.items():
                cmd.append(f"--tolerance={column}:{value}")
        if exact:
            cmd += ["--tolerance=0", "--rel-tolerance=0"]

        logger.info("running: %s", " ".join(cmd))
        try:
            result = subprocess.run(cmd, check=False)
        except Exception as exc:
            # table-check could not even start (not installed, ...): log a
            # comparison row with the error, then raise as before.
            runlog.record_comparison(
                target_a, target_b, rc=1, summary=None, started_at=started_at,
                details={**options, "error_class": type(exc).__name__,
                         "error_message": str(exc)[:2000]},
            )
            raise

        if not json_path.exists() or json_path.stat().st_size == 0:
            # Subprocess didn't produce a summary -- treat as failure.
            logger.warning("table-check produced no JSON output; falling back to exit code rc=%d",
                           result.returncode)
            return log(result.returncode or 1, None, result.returncode)

        try:
            data = json.loads(json_path.read_text())
        except json.JSONDecodeError as exc:
            logger.warning("table-check JSON unparseable (%s); falling back to exit code rc=%d",
                           exc, result.returncode)
            return log(result.returncode or 1, None, result.returncode)

        diff_rows = (
            int(data.get("rows_only_in_a", 0))
            + int(data.get("rows_only_in_b", 0))
            + int(data.get("rows_in_both_with_differences", 0))
        )
        logger.info("table-check verdict for %s vs %s: %d differing row(s)",
                    target_a, target_b, diff_rows)
        # Clamp to 0/1 so callers using this as a sys.exit() code don't hit
        # OS truncation (exit codes are mod-256); see the docstring for the
        # full reasoning.
        return log(1 if diff_rows > 0 else 0, data if isinstance(data, dict) else None,
                   result.returncode)
    finally:
        json_path.unlink(missing_ok=True)
