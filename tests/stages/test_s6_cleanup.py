import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from coder_scaletest.coder.models import Agent, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s6_cleanup


def _ctx(tmp_path):
    in_flight = tmp_path / "in-flight.jsonl"
    cfg = Config(
        coder=CoderCfg(url="https://x", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(
            template_name="t", build_concurrency=2, ready_timeout_seconds=2,
            in_flight_file=str(in_flight),
        ),
        stages=StagesCfg(), stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(), stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    client = MagicMock()
    client.delete_workspace = AsyncMock()
    client.get_workspace = AsyncMock()
    ctx = RunContext(config=cfg, client=client, output_dir=tmp_path)
    return ctx


def _ws(i, status="stopped"):
    return Workspace(id=f"w{i}", name=f"x{i}", owner="a",
                     build_status=status, agents=[Agent(id=f"a{i}", status="disconnected")])


async def test_deletes_all_workspaces_in_ctx(tmp_path):
    ctx = _ctx(tmp_path)
    ctx.workspaces = [_ws(0), _ws(1), _ws(2)]
    ctx.client.get_workspace.return_value = Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    )
    Path(ctx.config.workspaces.in_flight_file).write_text(
        '{"workspace_id":"w0"}\n{"workspace_id":"w1"}\n{"workspace_id":"w2"}\n'
    )

    await s6_cleanup.run(ctx)

    assert ctx.client.delete_workspace.await_count == 3
    assert Path(ctx.config.workspaces.in_flight_file).read_text() == ""


async def test_keeps_in_flight_file_when_a_delete_fails(tmp_path):
    ctx = _ctx(tmp_path)
    ctx.workspaces = [_ws(0), _ws(1)]
    ctx.client.delete_workspace.side_effect = [None, Exception("nope")]
    ctx.client.get_workspace.return_value = Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    )
    Path(ctx.config.workspaces.in_flight_file).write_text(
        '{"workspace_id":"w0"}\n{"workspace_id":"w1"}\n'
    )

    await s6_cleanup.run(ctx)

    assert Path(ctx.config.workspaces.in_flight_file).read_text() != ""


async def test_run_orphans_deletes_from_file(tmp_path):
    in_flight = tmp_path / "orphans.jsonl"
    in_flight.write_text(
        '{"workspace_id":"orphan-1","user":"a","name":"x"}\n'
        '{"workspace_id":"orphan-2","user":"b","name":"y"}\n'
    )
    client = MagicMock()
    client.delete_workspace = AsyncMock()
    client.get_workspace = AsyncMock(return_value=Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    ))

    await s6_cleanup.run_orphans(client, in_flight, build_concurrency=2,
                                 ready_timeout_seconds=2)

    assert client.delete_workspace.await_count == 2
    assert in_flight.read_text() == ""
