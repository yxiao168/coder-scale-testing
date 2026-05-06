from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, Template, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest import runner


def _config(tmp_path, enabled=("s2_ssh",)):
    return Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin-tk-secret"),
        run=RunCfg(log_file=str(tmp_path / "run.log"),
                   results_dir=str(tmp_path / "results")),
        users=UsersCfg(count=2),
        workspaces=WorkspacesCfg(
            template_name="t", per_user=2, build_concurrency=2,
            ready_timeout_seconds=2,
            in_flight_file=str(tmp_path / "in-flight.jsonl"),
        ),
        stages=StagesCfg(enabled=list(enabled)),
        stage_ssh=StageEchoCfg(concurrency=2, timeout_seconds=2),
        stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(concurrency=1),
    )


def _make_mock_client(*, list_users_return, find_template_return,
                      create_side_effect, get_workspace_side_effect,
                      delete_side_effect=None, mint_side_effect=None):
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    client.aclose = AsyncMock()
    client.list_users = AsyncMock(return_value=list_users_return)
    client.find_template_by_name = AsyncMock(return_value=find_template_return)
    client.create_workspace = AsyncMock(side_effect=create_side_effect)
    client.get_workspace = AsyncMock(side_effect=get_workspace_side_effect)
    client.delete_workspace = AsyncMock(
        side_effect=delete_side_effect if delete_side_effect is not None else AsyncMock(return_value=None)
    )
    client.cancel_build = AsyncMock()
    client.mint_user_key = AsyncMock(side_effect=mint_side_effect or ["k0", "k1"])
    client.revoke_user_key = AsyncMock(return_value=None)
    return client


def _ws(i, status="running"):
    return Workspace(id=f"w{i}", name=f"x{i}", owner=f"u{i % 2}",
                     build_status=status,
                     agents=[Agent(id=f"a{i}", status="connected")])


async def test_cleanup_runs_when_stage_2_raises(tmp_path, monkeypatch):
    """Even if a stage explodes, cleanup deletes every workspace provisioned,
    and summary is written."""
    cfg = _config(tmp_path, enabled=("s2_ssh",))
    workspaces = [_ws(0), _ws(1), _ws(2), _ws(3)]
    delete_call_count = 0

    def get_ws_side_effect(wid):
        nonlocal delete_call_count
        if delete_call_count > 0:
            return Workspace(id=wid, name="x", owner="u",
                             build_status="deleted", agents=[])
        return next(w for w in workspaces if w.id == wid)

    async def delete_ws(wid):
        nonlocal delete_call_count
        delete_call_count += 1

    client = _make_mock_client(
        list_users_return=[User("u0", "u0", False), User("u1", "u1", False)],
        find_template_return=Template("tid", "t"),
        create_side_effect=workspaces,
        get_workspace_side_effect=get_ws_side_effect,
        delete_side_effect=delete_ws,
        mint_side_effect=["k0-tok", "k1-tok"],
    )
    monkeypatch.setattr("coder_scaletest.runner.CoderClient",
                        MagicMock(return_value=client))

    with patch("coder_scaletest.stages.s2_ssh.run",
               new=AsyncMock(side_effect=RuntimeError("simulated stage crash"))):
        exit_code = await runner.run(cfg)

    assert client.delete_workspace.await_count == 4
    assert client.revoke_user_key.await_count == 2
    assert (Path(cfg.run.results_dir) / "summary.json").exists()
    assert exit_code != 0


async def test_cleanup_handles_partial_provision(tmp_path, monkeypatch):
    """If s1_provision creates 2 then crashes on the 3rd, cleanup must still
    delete the 2 that were created."""
    cfg = _config(tmp_path, enabled=())
    succeeded = [_ws(0), _ws(1)]
    deleted = []

    def get_ws_side_effect(wid):
        if wid in deleted:
            return Workspace(id=wid, name="x", owner="u",
                             build_status="deleted", agents=[])
        return next(w for w in succeeded if w.id == wid)

    async def delete_ws(wid):
        deleted.append(wid)

    client = _make_mock_client(
        list_users_return=[User("u0", "u0", False), User("u1", "u1", False)],
        find_template_return=Template("tid", "t"),
        create_side_effect=[succeeded[0], succeeded[1],
                            Exception("quota"), Exception("quota")],
        get_workspace_side_effect=get_ws_side_effect,
        delete_side_effect=delete_ws,
    )
    monkeypatch.setattr("coder_scaletest.runner.CoderClient",
                        MagicMock(return_value=client))

    await runner.run(cfg)

    assert sorted(deleted) == ["w0", "w1"]


async def test_summary_written_with_redacted_token(tmp_path, monkeypatch):
    cfg = _config(tmp_path, enabled=())
    client = _make_mock_client(
        list_users_return=[User("u0", "u0", False), User("u1", "u1", False)],
        find_template_return=Template("tid", "t"),
        create_side_effect=Exception("nope"),
        get_workspace_side_effect=lambda wid: Workspace(
            id=wid, name="x", owner="u", build_status="deleted", agents=[],
        ),
    )
    monkeypatch.setattr("coder_scaletest.runner.CoderClient",
                        MagicMock(return_value=client))

    await runner.run(cfg)

    summary = (Path(cfg.run.results_dir) / "summary.json").read_text()
    assert "***REDACTED***" in summary
    assert "admin-tk-secret" not in summary


async def test_cleanup_orphans_from_in_flight_file(tmp_path):
    """Operator runs --cleanup-orphans <file> after a hard crash; verify
    every workspace ID in the file is deleted and the file is truncated."""
    from coder_scaletest.stages import s6_cleanup

    in_flight = tmp_path / "orphans.jsonl"
    in_flight.write_text(
        '{"workspace_id":"orphan-1","user":"a","name":"x"}\n'
        '{"workspace_id":"orphan-2","user":"b","name":"y"}\n'
        '{"workspace_id":"orphan-3","user":"c","name":"z"}\n'
    )
    deleted = []

    client = MagicMock()

    async def delete_ws(wid):
        deleted.append(wid)

    client.delete_workspace = AsyncMock(side_effect=delete_ws)
    client.get_workspace = AsyncMock(return_value=Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    ))

    failures = await s6_cleanup.run_orphans(
        client, in_flight, build_concurrency=2, ready_timeout_seconds=2,
    )
    assert failures == 0
    assert sorted(deleted) == ["orphan-1", "orphan-2", "orphan-3"]
    assert in_flight.read_text() == ""
