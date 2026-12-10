"""Tests for the encounters temp-dataset overlay
(``docker/overlays/encounters-temp-dataset``).

No image is built or pulled here. What is checked:

* the patch touches exactly the five files the ``Dockerfile`` copies and ``build.sh``
  extracts, and adds what the run needs (``--temp_dataset`` on both steps, passed to
  both ``ReadSources`` calls);
* ``build.sh`` and the ``Dockerfile`` build on the published release the workflow names;
* opt-in, when an ``encounters_pipeline`` checkout whose tag v4.4.0 is the workflow's
  commit is found (``$PROJECTS`` or next to this repository): the patch applies to
  v4.4.0, and afterwards every ``ReadSources`` call of the package passes
  ``temp_dataset`` and the one ``ReadFromBigQuery`` forwards it. Skipped otherwise.

That the patched files equal the files of the image in use, byte for byte, was checked
on 2026-12-10 with docker (``docker/overlays/encounters-temp-dataset/README.md``).
"""

from __future__ import annotations

import ast
import hashlib
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from workflows.encounters import ais

REPO = Path(__file__).resolve().parents[1]
OVERLAY = REPO / ais.OVERLAY_DIR
PATCH = OVERLAY / "temp_dataset.patch"
FILES = (
    "transforms/readers.py",
    "options/create_options.py",
    "options/merge_options.py",
    "create_raw_pipeline.py",
    "merge_pipeline.py",
)


def _added_lines_by_file() -> dict[str, list[str]]:
    added: dict[str, list[str]] = {}
    current = None
    for line in PATCH.read_text().splitlines():
        if line.startswith("+++ b/"):
            current = line.removeprefix("+++ b/")
            added[current] = []
        elif line.startswith("+") and not line.startswith("+++") and current:
            added[current].append(line[1:])
    return added


def test_patch_dockerfile_and_build_script_name_the_same_five_files() -> None:
    assert tuple(_added_lines_by_file()) == FILES
    copies = re.findall(r"^COPY src/(\S+) \$\{PKG\}/(\S+)$",
                        (OVERLAY / "Dockerfile").read_text(), flags=re.M)
    assert tuple(src for src, _ in copies) == FILES
    assert all(src == dest for src, dest in copies)
    block = re.search(r"^files=\(\n(.*?)\n\)", (OVERLAY / "build.sh").read_text(),
                      flags=re.M | re.S).group(1)
    assert tuple(line.strip() for line in block.splitlines()) == FILES


def test_patch_adds_the_option_and_passes_it_to_both_reads() -> None:
    added = _added_lines_by_file()
    for options in ("options/create_options.py", "options/merge_options.py"):
        assert any('"--temp_dataset"' in line for line in added[options])
    assert any("temp_dataset=create_options.temp_dataset" in line
               for line in added["create_raw_pipeline.py"])
    assert any("temp_dataset=merge_options.temp_dataset" in line
               for line in added["merge_pipeline.py"])
    readers = "\n".join(added["transforms/readers.py"])
    assert "def parse_temp_dataset(" in readers
    assert "**kwargs" in readers


def test_build_script_builds_on_the_published_release() -> None:
    script = (OVERLAY / "build.sh").read_text()
    base = re.search(r'^base="([^"]+)"$', script, flags=re.M).group(1)
    assert base.startswith(ais.PUBLISHED_IMAGE + "@sha256:")
    assert "gcr.io/world-fishing-827/dit/encounters:v4.4.0-temp-dataset-" in script
    assert "gfw-int-infrastructure" not in script.split('base="', 1)[1].split("\n", 1)[1]
    dockerfile = (OVERLAY / "Dockerfile").read_text()
    assert "ARG BASE\nFROM ${BASE}" in dockerfile
    assert "print('overlay OK')" in dockerfile


def test_readme_names_the_patch_hash() -> None:
    patch8 = hashlib.sha256(PATCH.read_bytes()).hexdigest()[:8]
    readme = (OVERLAY / "README.md").read_text()
    assert f"`{patch8}`" in readme
    assert ais.DEFAULT_OVERLAY_IMAGE in readme
    assert ais.DEFAULT_OVERLAY_DIGEST in readme


# --------------------------------------------------------------------------
# opt-in: the patch against a real encounters_pipeline checkout
# --------------------------------------------------------------------------

def _checkout() -> Path | None:
    projects = os.environ.get("PROJECTS") or str(REPO.parent)
    repo = Path(projects) / "encounters_pipeline"
    if shutil.which("git") is None or not (repo / ".git").exists():
        return None
    found = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet",
         f"{ais.DEFAULT_PIPELINE_VERSION}^{{commit}}"],
        capture_output=True, text=True,
    )
    if found.returncode != 0 or found.stdout.strip() != ais.DEFAULT_PIPELINE_COMMIT:
        return None
    return repo


needs_checkout = pytest.mark.skipif(
    _checkout() is None,
    reason=f"no encounters_pipeline checkout whose {ais.DEFAULT_PIPELINE_VERSION} is "
           f"{ais.DEFAULT_PIPELINE_COMMIT[:7]}",
)


def _reads(package: Path) -> tuple[list[ast.Call], list[ast.Call]]:
    """Every ``ReadSources(...)`` call and every ``*.ReadFromBigQuery(...)`` call."""
    sources, bigquery = [], []
    for path in package.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            if isinstance(node.func, ast.Name) and node.func.id == "ReadSources":
                sources.append(node)
            if isinstance(node.func, ast.Attribute) and node.func.attr == "ReadFromBigQuery":
                bigquery.append(node)
    return sources, bigquery


@needs_checkout
def test_patch_applies_to_v4_4_0_and_covers_every_read(tmp_path) -> None:
    archive = subprocess.run(
        ["git", "-C", str(_checkout()), "archive", ais.DEFAULT_PIPELINE_VERSION,
         "src/pipe_encounters"],
        check=True, capture_output=True,
    ).stdout
    subprocess.run(["tar", "-x", "-C", str(tmp_path)], input=archive, check=True)
    package = tmp_path / "src/pipe_encounters"

    sources, bigquery = _reads(package)
    assert len(sources) == 2 and len(bigquery) == 1
    assert not any(k.arg == "temp_dataset" for call in sources for k in call.keywords)

    subprocess.run(["git", "apply", str(PATCH)], cwd=package, check=True)
    sources, bigquery = _reads(package)
    assert len(sources) == 2
    assert all(any(k.arg == "temp_dataset" for k in call.keywords) for call in sources)
    # The one Beam read forwards the dataset through **kwargs.
    assert len(bigquery) == 1
    assert any(k.arg is None for k in bigquery[0].keywords)
