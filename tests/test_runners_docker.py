"""Tests for ``dit.runners.docker.run`` volume + service extensions (Commit A).

The subprocess + network-teardown collaborators are monkeypatched so no real
docker calls happen; assertions are on the constructed command vector.
"""

from __future__ import annotations

import io
from unittest.mock import MagicMock, patch

import pytest

from dit.runners import docker as dit_docker


def _captured_cmd(mock_run: MagicMock) -> list[str]:
    """Return the command vector from the FIRST positional arg of the docker
    invocation (skip any ``docker compose ... build`` call captured first)."""
    for call in mock_run.call_args_list:
        cmd = call.args[0]
        # The teardown call is `docker network rm ...`; the build call is
        # `docker compose ... build <svc>`. The run is `docker run ...` or
        # `docker compose ... run ...`.
        if "run" in cmd and "build" not in cmd:
            return cmd
    raise AssertionError(f"no run command captured in {mock_run.call_args_list}")


# --------------------------------------------------------------------------
# docker run (published image) path
# --------------------------------------------------------------------------

def test_run_published_no_volumes_emits_no_v_flag():
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        rc = dit_docker.run("gfw/pipe-events", ["incremental_events", "-start", "2012-01-01"])
    assert rc == 0
    cmd = _captured_cmd(mock_run)
    assert "-v" not in cmd
    assert cmd[:3] == ["docker", "run", "--rm"]
    assert "gfw/pipe-events" in cmd


def test_run_published_threads_volumes():
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "gfw/pipe-events",
            ["incremental_events"],
            entrypoint="pipe",
            volumes=["gcp:/root/.config"],
        )
    cmd = _captured_cmd(mock_run)
    assert "-v" in cmd
    assert "gcp:/root/.config" in cmd
    # the -v immediately precedes its spec
    assert cmd[cmd.index("-v") + 1] == "gcp:/root/.config"
    # entrypoint threaded through
    assert "--entrypoint" in cmd
    assert cmd[cmd.index("--entrypoint") + 1] == "pipe"


def test_run_published_multiple_volumes():
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "img",
            ["op"],
            volumes=["gcp:/root/.config", "data:/opt/data"],
        )
    cmd = _captured_cmd(mock_run)
    assert cmd.count("-v") == 2
    assert "gcp:/root/.config" in cmd
    assert "data:/opt/data" in cmd


def test_run_published_volume_precedes_image():
    # The -v flags must come BEFORE the image name (docker run flags precede
    # the image positional, everything after is the container's argv).
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run("gfw/pipe-events", ["op"], volumes=["gcp:/root/.config"])
    cmd = _captured_cmd(mock_run)
    assert cmd.index("gcp:/root/.config") < cmd.index("gfw/pipe-events")


# --------------------------------------------------------------------------
# docker compose run (build_from_source) path
# --------------------------------------------------------------------------

def test_build_from_source_default_service_is_dev():
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run("img", ["op"], build_from_source=True)
    cmd = _captured_cmd(mock_run)
    assert cmd[:5] == ["docker", "compose", "-p", cmd[3], "run"]
    assert "dev" in cmd


def test_build_from_source_threads_volumes_and_service():
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run(
            "gfw/pipe-events",
            ["incremental_events"],
            entrypoint="pipe",
            volumes=["gcp:/root/.config"],
            service="pipeline",
            build_from_source=True,
        )
    cmd = _captured_cmd(mock_run)
    assert "-v" in cmd
    assert "gcp:/root/.config" in cmd
    assert "pipeline" in cmd
    assert "dev" not in cmd
    # the compose service positional follows the flags + comes before args
    assert cmd.index("pipeline") < cmd.index("incremental_events")


def test_build_from_source_builds_named_service():
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run("img", ["op"], service="pipeline", build_from_source=True)
    # the build call (first) must target the named service
    build_calls = [c.args[0] for c in mock_run.call_args_list if "build" in c.args[0]]
    assert build_calls, "expected a `docker compose ... build` call"
    assert "pipeline" in build_calls[0]


# --------------------------------------------------------------------------
# Cloud mode (DIT_CLOUD_MODE env-triggered) — --network=cloudbuild for the
# fake-metadata-server ADC path
# --------------------------------------------------------------------------


def _captured_v_specs(cmd: list[str]) -> list[str]:
    """Return the value of every ``-v <spec>`` pair in ``cmd``."""
    return [cmd[i + 1] for i, tok in enumerate(cmd) if tok == "-v"]


# ----- helper (pure function) ---------------------------------------------

def test_apply_cloud_mode_unset_passes_volumes_through(monkeypatch):
    monkeypatch.delenv("DIT_CLOUD_MODE", raising=False)
    assert dit_docker._apply_cloud_mode(["gcp:/root/.config"]) == [
        "-v", "gcp:/root/.config",
    ]


def test_apply_cloud_mode_unset_empty_volumes(monkeypatch):
    monkeypatch.delenv("DIT_CLOUD_MODE", raising=False)
    assert dit_docker._apply_cloud_mode(()) == []


def test_apply_cloud_mode_set_adds_cloudbuild_network(monkeypatch):
    """Cloud mode on + no volumes: --network=cloudbuild added (the docker
    network where Cloud Build's fake metadata server lives, returning tokens
    for the build SA `automated-testing@`)."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    flags = dit_docker._apply_cloud_mode(())
    assert flags == ["--network=cloudbuild"]


def test_apply_cloud_mode_set_drops_laptop_mount(monkeypatch):
    """Cloud mode on + laptop mount: laptop mount dropped;
    --network=cloudbuild is added."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    flags = dit_docker._apply_cloud_mode(["gcp:/root/.config"])
    assert flags == ["--network=cloudbuild"]


def test_apply_cloud_mode_drops_laptop_subdir_mount(monkeypatch):
    """A mount targeting /root/.config/gcloud (or below) is laptop-auth too."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    flags = dit_docker._apply_cloud_mode(["gcp:/root/.config/gcloud"])
    assert flags == ["--network=cloudbuild"]


def test_apply_cloud_mode_keeps_unrelated_volumes(monkeypatch):
    """Cloud mode preserves unrelated volumes; only laptop-mode auth mounts drop."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    flags = dit_docker._apply_cloud_mode([
        "gcp:/root/.config",
        "data:/opt/data",
        "/host/path:/container/path",
    ])
    assert flags == [
        "--network=cloudbuild",
        "-v", "data:/opt/data",
        "-v", "/host/path:/container/path",
    ]


def test_apply_cloud_mode_network_precedes_volumes(monkeypatch):
    """--network=cloudbuild comes first so it lands before the image
    positional and is unambiguously a docker flag, not a -v target."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    flags = dit_docker._apply_cloud_mode(["data:/opt/data"])
    assert flags[0] == "--network=cloudbuild"


def test_apply_cloud_mode_no_quota_project_env(monkeypatch):
    """Cloud mode no longer injects GOOGLE_CLOUD_QUOTA_PROJECT. The previous
    --network=host design needed it because the host-network metadata server
    returns the Google-managed `cloudbuild-untrusted@` identity whose default
    quota project isn't world-fishing-827. With --network=cloudbuild the
    inner container hits the build's fake metadata server which already
    returns world-fishing-827 tokens, so no quota override is needed."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    flags = dit_docker._apply_cloud_mode(())
    assert "GOOGLE_CLOUD_QUOTA_PROJECT" not in " ".join(flags)
    assert "-e" not in flags


def test_apply_cloud_mode_drop_is_logged(monkeypatch, caplog):
    """When cloud mode drops a laptop mount, the dropped spec is logged."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    with caplog.at_level("INFO", logger="dit.runners.docker"):
        dit_docker._apply_cloud_mode(["gcp:/root/.config"])
    msgs = " | ".join(r.message for r in caplog.records)
    assert "dropping laptop-mode mount" in msgs
    assert "gcp:/root/.config" in msgs


def test_apply_cloud_mode_logs_network_activation(monkeypatch, caplog):
    """Cloud mode activation is logged so the override is visible."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    with caplog.at_level("INFO", logger="dit.runners.docker"):
        dit_docker._apply_cloud_mode(())
    msgs = " | ".join(r.message for r in caplog.records)
    assert "--network=cloudbuild" in msgs


# ----- end-to-end through run() — docker run path -------------------------

def test_run_published_cloud_mode_adds_cloudbuild_network(monkeypatch):
    """Cloud mode on + docker run path: cmd contains --network=cloudbuild."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run("gfw/pipe-events", ["incremental_events"])
    cmd = _captured_cmd(mock_run)
    assert "--network=cloudbuild" in cmd
    assert "--network=host" not in cmd


def test_run_published_cloud_mode_drops_laptop_keeps_cloudbuild_network(monkeypatch):
    """When the workflow passes the laptop named-volume AND cloud mode is on,
    the laptop mount is dropped and --network=cloudbuild is added."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "gfw/pipe-events",
            ["incremental_events"],
            entrypoint="pipe",
            volumes=["gcp:/root/.config"],
        )
    cmd = _captured_cmd(mock_run)
    specs = _captured_v_specs(cmd)
    assert "gcp:/root/.config" not in specs
    assert "--network=cloudbuild" in cmd


def test_run_published_cloud_mode_unset_byte_identical(monkeypatch):
    """With DIT_CLOUD_MODE unset, behaviour is unchanged from today."""
    monkeypatch.delenv("DIT_CLOUD_MODE", raising=False)
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "gfw/pipe-events",
            ["incremental_events"],
            entrypoint="pipe",
            volumes=["gcp:/root/.config"],
        )
    cmd = _captured_cmd(mock_run)
    specs = _captured_v_specs(cmd)
    assert specs == ["gcp:/root/.config"]
    assert "--network=cloudbuild" not in cmd


def test_run_published_cloud_mode_drop_logged(monkeypatch, caplog):
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)),
        caplog.at_level("INFO", logger="dit.runners.docker"),
    ):
        dit_docker.run("gfw/pipe-events", ["op"], volumes=["gcp:/root/.config"])
    msgs = " | ".join(r.message for r in caplog.records)
    assert "dropping laptop-mode mount" in msgs


# ----- end-to-end through run() — docker compose run path -----------------

def test_build_from_source_cloud_mode_adds_cloudbuild_network(monkeypatch):
    """Cloud mode on + build_from_source path: cmd contains
    --network=cloudbuild."""
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run("img", ["op"], build_from_source=True)
    cmd = _captured_cmd(mock_run)
    assert "--network=cloudbuild" in cmd


def test_build_from_source_cloud_mode_drops_laptop_keeps_cloudbuild_network(monkeypatch):
    monkeypatch.setenv("DIT_CLOUD_MODE", "1")
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run(
            "img",
            ["op"],
            entrypoint="pipe",
            volumes=["gcp:/root/.config"],
            service="pipeline",
            build_from_source=True,
        )
    cmd = _captured_cmd(mock_run)
    specs = _captured_v_specs(cmd)
    assert "gcp:/root/.config" not in specs
    assert "--network=cloudbuild" in cmd
    # service positional still threaded correctly
    assert "pipeline" in cmd
    assert cmd.index("pipeline") < cmd.index("op")


def test_build_from_source_cloud_mode_unset_byte_identical(monkeypatch):
    monkeypatch.delenv("DIT_CLOUD_MODE", raising=False)
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run(
            "img",
            ["op"],
            volumes=["gcp:/root/.config"],
            service="pipeline",
            build_from_source=True,
        )
    cmd = _captured_cmd(mock_run)
    specs = _captured_v_specs(cmd)
    assert specs == ["gcp:/root/.config"]
    assert "--network=cloudbuild" not in cmd


# --------------------------------------------------------------------------
# container_env: -e KEY=VAL flags into the inner container
# --------------------------------------------------------------------------

def _captured_e_pairs(cmd: list[str]) -> list[str]:
    """Return the ``-e`` spec list in order (each entry is ``KEY=VALUE``)."""
    return [cmd[i + 1] for i, t in enumerate(cmd) if t == "-e"]


def test_container_env_default_no_e_flags():
    """No container_env -> no ``-e`` flags emitted. Byte-identical to pre-feature."""
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run("gfw/pipe-segment", ["segment"])
    cmd = _captured_cmd(mock_run)
    assert "-e" not in cmd


def test_container_env_published_emits_e_flags():
    """container_env=dict -> ``-e KEY=VAL`` per entry on the docker run path."""
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "gfw/pipe-segment",
            ["segment"],
            container_env={"GOOGLE_CLOUD_PROJECT": "world-fishing-827"},
        )
    cmd = _captured_cmd(mock_run)
    assert _captured_e_pairs(cmd) == ["GOOGLE_CLOUD_PROJECT=world-fishing-827"]


def test_container_env_build_from_source_emits_e_flags():
    """Same on the build_from_source / docker compose path."""
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run(
            "img",
            ["segment"],
            container_env={"GOOGLE_CLOUD_PROJECT": "world-fishing-827"},
            build_from_source=True,
        )
    cmd = _captured_cmd(mock_run)
    assert _captured_e_pairs(cmd) == ["GOOGLE_CLOUD_PROJECT=world-fishing-827"]


def test_container_env_precedes_image_positional():
    """``-e`` flags MUST come before the image name (docker rejects them after)."""
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "gfw/pipe-segment",
            ["op"],
            container_env={"FOO": "bar"},
        )
    cmd = _captured_cmd(mock_run)
    assert cmd.index("-e") < cmd.index("gfw/pipe-segment")


def test_container_env_precedes_service_positional_build_from_source():
    """Same ordering rule on the docker compose path."""
    dit_docker._BUILT_PROJECTS.clear()
    with (
        patch.object(dit_docker.subprocess, "run",
                     return_value=MagicMock(returncode=0)) as mock_run,
        patch.object(dit_docker, "_teardown_compose_network"),
    ):
        dit_docker.run(
            "img",
            ["op"],
            container_env={"FOO": "bar"},
            service="pipeline",
            build_from_source=True,
        )
    cmd = _captured_cmd(mock_run)
    assert cmd.index("-e") < cmd.index("pipeline")


def test_container_env_multiple_keys_sorted():
    """Multiple keys are emitted in sorted order (deterministic logs + tests)."""
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "img",
            ["op"],
            container_env={"ZED": "z", "ALPHA": "a", "MIDDLE": "m"},
        )
    cmd = _captured_cmd(mock_run)
    assert _captured_e_pairs(cmd) == ["ALPHA=a", "MIDDLE=m", "ZED=z"]


def test_container_env_does_not_set_host_env():
    """container_env != env. host subprocess env is the ``env`` param's domain."""
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "img",
            ["op"],
            env={"HOST_VAR": "1"},
            container_env={"CONTAINER_VAR": "2"},
        )
    # host env: passed to subprocess.run as the env= kwarg
    call = mock_run.call_args_list[0]
    proc_env = call.kwargs.get("env") or {}
    assert proc_env.get("HOST_VAR") == "1"
    assert proc_env.get("CONTAINER_VAR") is None
    # container env: -e flag in the command vector
    cmd = call.args[0]
    assert "-e" in cmd
    assert "CONTAINER_VAR=2" in cmd
    assert "HOST_VAR=1" not in cmd  # NOT in -e flags


def test_container_env_value_redacted_in_log(caplog):
    """``-e KEY=VALUE`` values must NOT appear in INFO logs (sensitivity hygiene).

    container_env values can in principle hold credentials. The runner stays
    safe by default: structural redaction at log time replaces every ``-e``
    value with ``<redacted>``, while subprocess.run still receives the real
    cmd. (Copilot PR #48 comment.)
    """
    caplog.set_level("INFO", logger="dit.runners.docker")
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run:
        dit_docker.run(
            "img",
            ["op"],
            container_env={"SECRET_TOKEN": "hunter2", "GOOGLE_CLOUD_PROJECT": "world-fishing-827"},
        )
    log_text = " ".join(rec.getMessage() for rec in caplog.records if rec.name == "dit.runners.docker")
    # values not leaked
    assert "hunter2" not in log_text
    assert "world-fishing-827" not in log_text
    # keys + redaction marker still present (useful for debugging)
    assert "SECRET_TOKEN=<redacted>" in log_text
    assert "GOOGLE_CLOUD_PROJECT=<redacted>" in log_text
    # real subprocess call still got the real values (NOT redacted)
    real_cmd = mock_run.call_args_list[0].args[0]
    assert "SECRET_TOKEN=hunter2" in real_cmd
    assert "GOOGLE_CLOUD_PROJECT=world-fishing-827" in real_cmd


# --------------------------------------------------------------------------
# output_prefix: each line of the container's output labelled
# --------------------------------------------------------------------------

class _FakePopen:
    """Stands in for ``subprocess.Popen``: its merged output is ``lines``."""

    instances: list[_FakePopen] = []

    def __init__(self, cmd, **kwargs):
        self.cmd, self.kwargs = cmd, kwargs
        self.stdout = io.StringIO(self.output)
        self.killed = False
        _FakePopen.instances.append(self)

    output = "starting\nwrote 3 rows\nno newline at the end"
    returncode = 7

    def wait(self):
        return self.returncode

    def kill(self):
        self.killed = True


def test_output_prefix_default_runs_as_before():
    """Without a prefix the container's output is inherited: subprocess.run,
    no Popen, the same call as ever."""
    with patch.object(dit_docker.subprocess, "run",
                      return_value=MagicMock(returncode=0)) as mock_run, \
            patch.object(dit_docker.subprocess, "Popen") as popen:
        assert dit_docker.run("img", ["op"]) == 0
    popen.assert_not_called()
    assert mock_run.call_args_list[0].kwargs == {"check": False, "env": None}


def test_output_prefix_labels_every_line_and_returns_the_exit_code(capsys):
    _FakePopen.instances = []
    with patch.object(dit_docker.subprocess, "Popen", _FakePopen), \
            patch.object(dit_docker.subprocess, "run") as mock_run:
        rc = dit_docker.run("img", ["op"], output_prefix="[2_bfd:incremental] ")
    assert rc == 7
    mock_run.assert_not_called()  # published path: no build, no teardown
    (proc,) = _FakePopen.instances
    assert proc.cmd[:3] == ["docker", "run", "--rm"]
    assert proc.kwargs["stdout"] is dit_docker.subprocess.PIPE
    assert proc.kwargs["stderr"] is dit_docker.subprocess.STDOUT
    assert proc.kwargs["text"] is True
    assert capsys.readouterr().err == (
        "[2_bfd:incremental] starting\n"
        "[2_bfd:incremental] wrote 3 rows\n"
        "[2_bfd:incremental] no newline at the end\n"
    )


def test_output_prefix_kills_the_child_on_an_interrupt(capsys):
    class _Interrupted(_FakePopen):
        def __init__(self, cmd, **kwargs):
            super().__init__(cmd, **kwargs)
            self.stdout = MagicMock()
            self.stdout.__iter__.side_effect = KeyboardInterrupt

    _FakePopen.instances = []
    with patch.object(dit_docker.subprocess, "Popen", _Interrupted), \
            pytest.raises(KeyboardInterrupt):
        dit_docker.run("img", ["op"], output_prefix="[x] ")
    assert _FakePopen.instances[0].killed is True


def test_output_prefix_on_the_build_from_source_path_still_tears_down():
    _FakePopen.instances = []
    with patch.object(dit_docker.subprocess, "Popen", _FakePopen), \
            patch.object(dit_docker.subprocess, "run",
                         return_value=MagicMock(returncode=0, stderr="")) as mock_run, \
            patch.object(dit_docker, "_BUILT_PROJECTS", set()):
        dit_docker.run("img", ["op"], build_from_source=True, project_name="p",
                       output_prefix="[x] ")
    (proc,) = _FakePopen.instances
    assert proc.cmd[:3] == ["docker", "compose", "-p"]
    # The build and the network teardown still go through subprocess.run.
    calls = [c.args[0] for c in mock_run.call_args_list]
    assert any("build" in cmd for cmd in calls)
    assert any(cmd[:3] == ["docker", "network", "rm"] for cmd in calls)

