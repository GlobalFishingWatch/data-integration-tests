"""Tests for ``dit.git_info.warn_if_image_misses_dirty_tree``.

With the docker runner a dirty pipeline checkout is recorded as ``HEAD`` and
no snapshot is made, so an image of that commit lacks the uncommitted changes.
The helper warns then. ``git_info`` is patched: no git call.
"""

from __future__ import annotations

import logging
import subprocess
from unittest.mock import patch

import pytest

from dit import git_info, snapshot


def _warn(*, dirty, build_from_source=False, environ=None):
    with patch.object(git_info, "git_info", return_value=("abc1234", dirty)):
        return git_info.warn_if_image_misses_dirty_tree(
            "/repo", commit="abc1234", build_from_source=build_from_source,
            environ=environ or {},
        )


def test_a_dirty_tree_on_an_image_is_warned_about_loudly(caplog) -> None:
    caplog.set_level(logging.WARNING)

    assert _warn(dirty=True) is True
    assert "uncommitted changes" in caplog.text
    assert "image of commit abc1234: the changes are NOT in it" in caplog.text
    assert "--build-from-source" in caplog.text


@pytest.mark.parametrize("kwargs", [
    {"dirty": False},                                          # nothing uncommitted
    {"dirty": True, "build_from_source": True},                # the working tree runs
    {"dirty": True, "environ": {"DIT_PIPELINE_COMMIT": "s1"}},  # resolved on the laptop
])
def test_no_warning_when_the_image_holds_what_runs(kwargs, caplog) -> None:
    caplog.set_level(logging.WARNING)

    assert _warn(**kwargs) is False
    assert caplog.text == ""


def test_no_warning_when_git_cannot_tell() -> None:
    failing = subprocess.CalledProcessError(128, ["git"])
    with patch.object(git_info, "git_info", side_effect=failing):
        assert git_info.warn_if_image_misses_dirty_tree(
            "/repo", commit="abc1234", build_from_source=False, environ={},
        ) is False


def test_the_environment_variable_is_dit_snapshots() -> None:
    assert git_info.PIPELINE_COMMIT_ENV == snapshot.ENV_PIPELINE_COMMIT
