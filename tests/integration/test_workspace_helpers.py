import asyncio
from unittest.mock import AsyncMock

import pytest

from coder_scaletest.coder.models import Agent, Workspace
from coder_scaletest.coder.workspace import wait_for_ready, cancel_then_delete


def _ws(status, agent_status="connected"):
    return Workspace(
        id="w1", name="x", owner="alice", build_status=status,
        agents=[Agent(id="a1", status=agent_status)],
    )


async def test_wait_for_ready_returns_when_running_and_connected():
    client = AsyncMock()
    client.get_workspace.side_effect = [
        _ws("pending", "connecting"),
        _ws("running", "connecting"),
        _ws("running", "connected"),
    ]
    result = await wait_for_ready(client, "w1", timeout=2.0, poll_interval=0.01)
    assert result.build_status == "running"
    assert result.agents[0].status == "connected"


async def test_wait_for_ready_times_out():
    client = AsyncMock()
    client.get_workspace.return_value = _ws("pending", "connecting")
    with pytest.raises(asyncio.TimeoutError):
        await wait_for_ready(client, "w1", timeout=0.1, poll_interval=0.02)


async def test_wait_for_ready_failed_build_raises():
    client = AsyncMock()
    client.get_workspace.return_value = _ws("failed", "disconnected")
    with pytest.raises(RuntimeError, match="failed"):
        await wait_for_ready(client, "w1", timeout=1.0, poll_interval=0.01)


async def test_cancel_then_delete_cancels_in_flight_build():
    client = AsyncMock()
    client.get_workspace.return_value = Workspace(
        id="w1", name="x", owner="a", build_status="canceled", agents=[],
    )
    await cancel_then_delete(client, "w1", build_id_for_cancel="b1", timeout=1.0)
    client.cancel_build.assert_awaited_once_with("b1")
    client.delete_workspace.assert_awaited_once_with("w1")
