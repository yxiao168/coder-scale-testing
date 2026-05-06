import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from coder_scaletest.coder.models import Agent, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s1_provision


def _ws(idx, status="running"):
    return Workspace(
        id=f"w{idx}", name=f"ws-{idx}", owner="alice", build_status=status,
        agents=[Agent(id=f"a{idx}", status="connected")],
    )


def _ctx(tmp_path, per_user=2, build_concurrency=2):
    cfg = Config(
        coder=CoderCfg(url="https://x", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=2),
        workspaces=WorkspacesCfg(
            template_name="t", per_user=per_user,
            build_concurrency=build_concurrency, ready_timeout_seconds=10,
            in_flight_file=str(tmp_path / "in-flight.jsonl"),
        ),
        stages=StagesCfg(), stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(), stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    client = MagicMock()
    client.create_workspace = AsyncMock()
    client.get_workspace = AsyncMock()
    ctx = RunContext(config=cfg, client=client, output_dir=tmp_path)
    ctx.template_id = "tid-1"
    ctx.users = [User("u1", "alice", False), User("u2", "bob", False)]
    return ctx


async def test_creates_workspaces_and_appends_to_ctx(tmp_path):
    ctx = _ctx(tmp_path)
    ws_responses = [_ws(i) for i in range(4)]
    ctx.client.create_workspace.side_effect = ws_responses
    ctx.client.get_workspace.side_effect = lambda wid: next(
        w for w in ws_responses if w.id == wid
    )

    result = await s1_provision.run(ctx)
    assert len(ctx.workspaces) == 4
    assert result.attempts == 4
    assert result.ok == 4
    assert result.extra["requested"] == 4
    assert result.extra["created"] == 4
    assert result.extra["ready"] == 4


async def test_writes_in_flight_file_before_polling(tmp_path):
    ctx = _ctx(tmp_path, per_user=1)
    created = [_ws(0), _ws(1)]
    ctx.client.create_workspace.side_effect = created
    ctx.client.get_workspace.side_effect = lambda wid: next(
        w for w in created if w.id == wid
    )

    await s1_provision.run(ctx)

    in_flight = (tmp_path / "in-flight.jsonl").read_text().splitlines()
    assert len(in_flight) == 2
    ids = {json.loads(line)["workspace_id"] for line in in_flight}
    assert ids == {"w0", "w1"}


async def test_partial_failure_leaves_created_in_ctx(tmp_path):
    ctx = _ctx(tmp_path, per_user=2, build_concurrency=1)
    success = [_ws(0), _ws(1)]
    ctx.client.create_workspace.side_effect = [
        success[0], success[1],
        Exception("quota exceeded"),
        Exception("quota exceeded"),
    ]
    ctx.client.get_workspace.side_effect = lambda wid: next(
        w for w in success if w.id == wid
    )

    result = await s1_provision.run(ctx)
    assert len(ctx.workspaces) == 2
    assert {w.id for w in ctx.workspaces} == {"w0", "w1"}
    assert result.extra["requested"] == 4
    assert result.extra["created"] == 2

    in_flight = (tmp_path / "in-flight.jsonl").read_text().splitlines()
    assert len(in_flight) == 2


async def test_workspace_name_contains_run_id(tmp_path):
    ctx = _ctx(tmp_path, per_user=1)
    ctx.run_id = "20260505T120000Z"
    ws = _ws(0)
    ctx.client.create_workspace.return_value = ws
    ctx.client.get_workspace.return_value = ws

    await s1_provision.run(ctx)

    call = ctx.client.create_workspace.call_args
    assert "20260505T120000Z" in call.kwargs["name"]
