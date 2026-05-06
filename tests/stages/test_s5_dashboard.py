from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import User
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s5_dashboard


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(), stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(concurrency=2,
                                          page_load_timeout_seconds=2,
                                          ready_selector=".x"),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False), User("u2", "bob", False)]
    ctx.user_tokens = {"alice": "tk-alice", "bob": "tk-bob"}
    return ctx


@pytest.fixture
def fake_playwright(monkeypatch):
    """Stub async_playwright + browser.launch so unit tests don't need Chromium installed."""
    fake_browser = MagicMock()
    fake_browser.close = AsyncMock()

    fake_pw = MagicMock()
    fake_pw.chromium.launch = AsyncMock(return_value=fake_browser)

    fake_ctx_mgr = MagicMock()
    fake_ctx_mgr.__aenter__ = AsyncMock(return_value=fake_pw)
    fake_ctx_mgr.__aexit__ = AsyncMock(return_value=None)

    monkeypatch.setattr("coder_scaletest.stages.s5_dashboard.async_playwright",
                        lambda: fake_ctx_mgr)
    return fake_browser


async def test_dashboard_loads_per_user(tmp_path, fake_playwright):
    ctx = _ctx(tmp_path)
    with patch.object(s5_dashboard, "_load_dashboard_for_user",
                      new=AsyncMock(return_value=42.0)):
        result = await s5_dashboard.run(ctx)
    assert result.attempts == 2
    assert result.ok == 2


async def test_dashboard_per_user_failure_isolated(tmp_path, fake_playwright):
    ctx = _ctx(tmp_path)
    calls = [0]

    async def half_fail(**kwargs):
        calls[0] += 1
        if calls[0] == 1:
            raise RuntimeError("playwright crashed")
        return 100.0

    with patch.object(s5_dashboard, "_load_dashboard_for_user",
                      new=AsyncMock(side_effect=half_fail)):
        result = await s5_dashboard.run(ctx)
    assert result.errors == 1
    assert result.ok == 1
