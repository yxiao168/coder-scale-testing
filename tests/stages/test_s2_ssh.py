from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s2_ssh


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(concurrency=2, echo_payload_bytes=8, timeout_seconds=2),
        stage_web_terminal=StageEchoCfg(), stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False), User("u2", "bob", False)]
    ctx.user_tokens = {"alice": "tk-alice", "bob": "tk-bob"}
    ctx.workspaces = [
        Workspace(id="w1", name="x", owner="alice", build_status="running",
                  agents=[Agent(id="a1", status="connected")]),
        Workspace(id="w2", name="y", owner="bob", build_status="running",
                  agents=[Agent(id="a2", status="connected")]),
    ]
    return ctx


async def test_ssh_echo_success(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(side_effect=lambda **k: k["payload"])):
        result = await s2_ssh.run(ctx)
    assert result.attempts == 2
    assert result.ok == 2
    assert result.errors == 0


async def test_ssh_echo_mismatch_recorded_as_error(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(return_value="WRONG")):
        result = await s2_ssh.run(ctx)
    assert result.errors == 2


async def test_ssh_echo_timeout_recorded(tmp_path):
    import asyncio
    ctx = _ctx(tmp_path)
    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(side_effect=asyncio.TimeoutError())):
        result = await s2_ssh.run(ctx)
    assert result.timeouts == 2


async def test_payload_is_alphanumeric_only(tmp_path):
    ctx = _ctx(tmp_path)
    captured = []

    async def capture(**kwargs):
        captured.append(kwargs["payload"])
        return kwargs["payload"]

    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(side_effect=capture)):
        await s2_ssh.run(ctx)

    for p in captured:
        assert p.isalnum(), f"payload {p!r} contains non-alnum chars"
        assert len(p) == ctx.config.stage_ssh.echo_payload_bytes
