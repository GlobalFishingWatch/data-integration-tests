"""Shared git-tree introspection for dit workflows.

Hosts the canonical ``git_info`` helper used by the workflows and by
:mod:`dit.snapshot`.
"""

from __future__ import annotations

import logging
import os
import subprocess
from collections.abc import Mapping, Sequence

logger = logging.getLogger(__name__)

#: ``dit.snapshot.ENV_PIPELINE_COMMIT``, repeated here because ``dit.snapshot``
#: imports this module (a test keeps the two equal).
PIPELINE_COMMIT_ENV = "DIT_PIPELINE_COMMIT"


def git_info(repo_dir: str) -> tuple[str, bool]:
    """Return ``(short_sha, dirty)`` for the git checkout at ``repo_dir``.

    ``dirty`` reflects tracked-file modifications + deletions only
    (``git status --porcelain --untracked-files=no``); untracked files do
    not count as dirty, matching the snapshot capture boundary in
    ``scripts/snapshot.sh`` (``git add -u``). Centralised here so the
    workflows and :func:`dit.snapshot.resolve_pipeline_commit` agree on what
    "dirty" means.
    """
    short = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        cwd=repo_dir, check=True, capture_output=True, text=True,
    ).stdout.strip()
    porcelain = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        cwd=repo_dir, check=True, capture_output=True, text=True,
    ).stdout.strip()
    return short, bool(porcelain)


def show_file(repo_dir: str, ref: str, path: str) -> str | None:
    """The content of ``path`` at ``ref`` in the checkout at ``repo_dir``, or
    ``None`` when git cannot give it: no such path at that ref, no such ref,
    or no repository there.

    Read with ``git show <ref>:<path>``: no worktree is created and the
    checkout's working tree is not touched. For reading one file of a
    binding's ref before anything is run for it.
    """
    result = subprocess.run(
        ["git", "-C", repo_dir, "show", f"{ref}:{path}"],
        capture_output=True, text=True, check=False,
    )
    return result.stdout if result.returncode == 0 else None


def warn_if_image_misses_dirty_tree(
    repo_dir: str,
    *,
    commit: str,
    build_from_source: bool,
    environ: Mapping[str, str] = os.environ,
) -> bool:
    """For the docker runner: warn loudly when the checkout has uncommitted
    changes to tracked files that the run's image will not hold. Returns
    whether it warned.

    With the docker runner a dirty tree is recorded as ``HEAD``, marked
    unreviewed, and no snapshot is made (``dit.snapshot.resolve_pipeline_commit``).
    The image is then built from ``commit`` by ``git archive``, or an existing
    ``dit-<commit>`` tag is reused (``dit.worker_image``), or it is an image
    given by flag: in each case without the uncommitted changes. Only
    ``--build-from-source`` runs them.

    No warning with ``build_from_source``, nor when ``DIT_PIPELINE_COMMIT`` is
    set: then the laptop resolved the commit (``make dit-cloud`` snapshots a
    dirty tree, so the commit holds the changes). Nor when git cannot tell.
    """
    if build_from_source or environ.get(PIPELINE_COMMIT_ENV):
        return False
    try:
        _, dirty = git_info(repo_dir)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False
    if not dirty:
        return False
    logger.warning(
        "\n%s\nThe pipeline checkout %s has uncommitted changes to tracked files, and this "
        "run executes an image of commit %s: the changes are NOT in it (the image is built "
        "from the commit with git archive, an existing image of that commit is reused, or "
        "it is an image given by flag). The run is labelled unreviewed all the same. Commit "
        "the changes, or pass --build-from-source to run the working tree.\n%s",
        "!" * 78, repo_dir, commit, "!" * 78,
    )
    return True


def first_file(repo_dir: str, ref: str, paths: Sequence[str]) -> tuple[str, str] | None:
    """``(path, content)`` of the first of ``paths`` that exists at ``ref``,
    or ``None``. For a file whose place moved between a repository's versions."""
    found = ((path, show_file(repo_dir, ref, path)) for path in paths)
    return next(((path, content) for path, content in found if content is not None), None)
