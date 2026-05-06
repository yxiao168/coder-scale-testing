from unittest.mock import AsyncMock, MagicMock

import pytest

from coder_scaletest.coder.models import User
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s0_select_users


def _ctx(tmp_path, count=2, filter_regex=None, exclude_admins=True, selection="first"):
    cfg = Config(
        coder=CoderCfg(url="https://x", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=count, filter_regex=filter_regex,
                       exclude_admins=exclude_admins, selection=selection),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(), stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(), stage_dashboard=StageDashboardCfg(),
    )
    client = MagicMock()
    client.list_users = AsyncMock()
    return RunContext(config=cfg, client=client, output_dir=tmp_path)


async def test_picks_first_n_after_filter(tmp_path):
    ctx = _ctx(tmp_path, count=2, filter_regex="^load-")
    ctx.client.list_users.return_value = [
        User("1", "alice", False),
        User("2", "load-test-1", False),
        User("3", "load-test-2", False),
        User("4", "load-test-3", False),
    ]
    result = await s0_select_users.run(ctx)
    assert [u.username for u in ctx.users] == ["load-test-1", "load-test-2"]
    assert result.attempts == 2
    assert result.ok == 2


async def test_excludes_admins_when_set(tmp_path):
    ctx = _ctx(tmp_path, count=2, exclude_admins=True)
    ctx.client.list_users.return_value = [
        User("1", "root", True),
        User("2", "admin2", True),
        User("3", "alice", False),
        User("4", "bob", False),
    ]
    await s0_select_users.run(ctx)
    assert [u.username for u in ctx.users] == ["alice", "bob"]


async def test_fails_fast_when_too_few_users(tmp_path):
    ctx = _ctx(tmp_path, count=5)
    ctx.client.list_users.return_value = [User("1", "alice", False)]
    with pytest.raises(RuntimeError, match="not enough"):
        await s0_select_users.run(ctx)
