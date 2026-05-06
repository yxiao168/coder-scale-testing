import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s3_web_terminal


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(concurrency=2, echo_payload_bytes=8,
                                         timeout_seconds=2),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False)]
    ctx.user_tokens = {"alice": "tk-alice"}
    ctx.workspaces = [
        Workspace(id="w1", name="x", owner="alice", build_status="running",
                  agents=[Agent(id="a1", status="connected")]),
    ]
    return ctx


async def test_pty_echo_success(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s3_web_terminal, "_pty_echo",
                      new=AsyncMock(side_effect=lambda **k: k["payload"])):
        result = await s3_web_terminal.run(ctx)
    assert result.attempts == 1
    assert result.ok == 1


async def test_pty_echo_timeout(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s3_web_terminal, "_pty_echo",
                      new=AsyncMock(side_effect=asyncio.TimeoutError())):
        result = await s3_web_terminal.run(ctx)
    assert result.timeouts == 1
