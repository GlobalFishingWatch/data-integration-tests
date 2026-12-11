"""Every shipped workflow gets its parsed arguments into the run log.

``dit run`` keeps the namespace a workflow's module-level ``parse_args``
returns (``dit.runlog.capture_parse_args``). A workflow whose ``main`` builds
its namespace another way would log ``config = NULL`` silently, so this test
checks, for every workflow file with a ``main``, that ``main`` calls the
module's own ``parse_args`` by name, and that the module names its pipeline.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_FILES = sorted(
    p for p in (REPO_ROOT / "workflows").rglob("*.py")
    if p.name != "__init__.py" and "def main(" in p.read_text()
)
#: Workflows without a module-level PIPELINE_NAME, and why their pipeline is
#: still known (or not needed): the drift checks run no pipeline; vms.py runs
#: encounters/ais.py's ``run``, whose run context names the pipeline; the
#: cross-version wrappers run their bindings, whose run contexts name it.
NO_PIPELINE = {"composer_drift", "vms", "cross_version_ais", "cross_version_fishing"}


def _module(path: Path):
    name = ".".join(path.relative_to(REPO_ROOT).with_suffix("").parts)
    return importlib.import_module(name)


def test_there_are_workflows_to_check():
    names = {p.stem for p in WORKFLOW_FILES}
    assert {"mode_equivalence", "ais", "fishing", "segment_vessel_daily"} <= names


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=lambda p: str(p.relative_to(REPO_ROOT)))
def test_main_calls_the_modules_parse_args(path):
    module = _module(path)
    assert callable(getattr(module, "parse_args", None)), f"{path.name} has no parse_args"
    assert "parse_args" in module.main.__code__.co_names, (
        f"{path.name}: main does not call the module's parse_args by name, so `dit run` "
        "would not capture its parsed arguments for the run log"
    )


@pytest.mark.parametrize("path", [p for p in WORKFLOW_FILES if p.stem not in NO_PIPELINE],
                         ids=lambda p: str(p.relative_to(REPO_ROOT)))
def test_the_module_names_its_pipeline(path):
    assert isinstance(getattr(_module(path), "PIPELINE_NAME", None), str), path.name
