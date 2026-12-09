"""Tests for ``dit.compare.compare_tables``: the flags it hands ``table-check``.

``table-check`` is not run: ``subprocess.run`` is replaced by a fake that
records the command and writes the JSON summary ``table-check`` would write.
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from dit import compare


def _run(diff_rows: int = 0):
    """A fake ``subprocess.run`` writing a summary with ``diff_rows`` changed rows."""
    commands: list[list[str]] = []

    def fake(cmd, check=False):
        commands.append(cmd)
        (path,) = [arg.split("=", 1)[1] for arg in cmd if arg.startswith("--output-json=")]
        Path(path).write_text(json.dumps({
            "rows_only_in_a": 0, "rows_only_in_b": 0,
            "rows_in_both_with_differences": diff_rows,
        }))
        return type("Done", (), {"returncode": 0})()

    return fake, commands


def test_default_leaves_table_checks_tolerances_alone() -> None:
    fake, commands = _run()
    with patch.object(compare.subprocess, "run", side_effect=fake):
        assert compare.compare_tables("p.d.a", "p.d.b", keys=["k"]) == 0

    assert not [arg for arg in commands[0] if "tolerance" in arg]


def test_exact_switches_both_float_tolerances_off() -> None:
    fake, commands = _run(diff_rows=1)
    with patch.object(compare.subprocess, "run", side_effect=fake):
        assert compare.compare_tables("p.d.a", "p.d.b", keys=["k1", "k2"], exact=True) == 1

    (cmd,) = commands
    # table-check v0.3.1: "Pass '0' to disable", for each of the two.
    assert cmd[-2:] == ["--tolerance=0", "--rel-tolerance=0"]
    assert "--keys=k1,k2" in cmd


def test_exact_and_a_tolerance_cannot_be_combined() -> None:
    with pytest.raises(ValueError, match="exact"):
        compare.compare_tables("p.d.a", "p.d.b", keys=["k"], exact=True, tolerance={"x": 0.1})
