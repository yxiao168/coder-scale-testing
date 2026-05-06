import asyncio
import logging

from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import Workspace

log = logging.getLogger(__name__)

TERMINAL_FAILED = {"failed", "canceled"}
IN_FLIGHT = {"pending", "starting", "stopping", "deleting"}


async def wait_for_ready(
    client: CoderClient, workspace_id: str, *, timeout: float, poll_interval: float = 1.0,
) -> Workspace:
    """Poll until build_status == 'running' and every agent is 'connected'.

    Raises asyncio.TimeoutError on timeout. Raises RuntimeError if build enters
    a terminal failure state ('failed' or 'canceled').
    """
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        ws = await client.get_workspace(workspace_id)
        if ws.build_status in TERMINAL_FAILED:
            raise RuntimeError(
                f"workspace {workspace_id} build {ws.build_status}"
            )
        if ws.build_status == "running" and ws.agents and all(
            a.status == "connected" for a in ws.agents
        ):
            return ws
        if asyncio.get_event_loop().time() >= deadline:
            raise asyncio.TimeoutError(
                f"workspace {workspace_id} not ready within {timeout}s "
                f"(last status: {ws.build_status})"
            )
        await asyncio.sleep(poll_interval)


async def cancel_then_delete(
    client: CoderClient, workspace_id: str, *, build_id_for_cancel: str | None = None,
    timeout: float = 60.0, poll_interval: float = 1.0,
) -> None:
    """Cancel any in-flight build, then issue delete. Used by s6_cleanup
    when a workspace is in a transitional state (Coder rejects deletes against
    in-flight builds)."""
    if build_id_for_cancel:
        try:
            await client.cancel_build(build_id_for_cancel)
        except Exception as e:
            log.warning("cancel_build %s failed: %s", build_id_for_cancel, e)
    await client.delete_workspace(workspace_id)
