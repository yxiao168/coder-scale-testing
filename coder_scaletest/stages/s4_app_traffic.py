import asyncio
import logging
import secrets
import string
import time
from urllib.parse import urlparse

import websockets

from coder_scaletest.concurrency import bounded_gather
from coder_scaletest.context import RunContext
from coder_scaletest.io.jsonl import JsonlWriter
from coder_scaletest.stages.base import AttemptRecord, aggregate

ID = "s4_app_traffic"
log = logging.getLogger(ID)

ALPHANUM = string.ascii_letters + string.digits


def _make_payload(n: int) -> str:
    return "".join(secrets.choice(ALPHANUM) for _ in range(n))


def _app_url(coder_url: str, agent_id: str, app_slug: str) -> str:
    """wss://<coder>/api/v2/workspaceagents/{agent_id}/applications/{slug}
    Verify exact path against live Coder."""
    p = urlparse(coder_url)
    scheme = "wss" if p.scheme == "https" else "ws"
    return f"{scheme}://{p.netloc}/api/v2/workspaceagents/{agent_id}/applications/{app_slug}"


async def _app_echo(*, coder_url: str, agent_id: str, app_slug: str, token: str,
                    payload: str, timeout: float) -> str:
    url = _app_url(coder_url, agent_id, app_slug)
    async with asyncio.timeout(timeout):
        async with websockets.connect(
            url, additional_headers={"Coder-Session-Token": token},
        ) as ws:
            await ws.send(payload.encode())
            buf = b""
            while len(buf) < len(payload):
                chunk = await ws.recv()
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                buf += chunk
            return buf[: len(payload)].decode()


async def run(ctx: RunContext):
    cfg = ctx.config.stage_app_traffic
    started = time.time()
    out_path = ctx.output_dir / f"{ID}.jsonl"
    records: list[AttemptRecord] = []
    records_lock = asyncio.Lock()

    async with JsonlWriter(out_path) as w:
        async def attempt(workspace):
            for _ in range(cfg.attempts_per_workspace):
                t0 = time.time()
                payload = _make_payload(cfg.echo_payload_bytes)
                token = ctx.user_tokens[workspace.owner]
                agent = workspace.agents[0] if workspace.agents else None
                if agent is None or not any(a.slug == cfg.app_slug for a in agent.apps):
                    rec = AttemptRecord(
                        stage=ID, user=workspace.owner, workspace=workspace.id,
                        started_at=t0,
                        duration_ms=(time.time() - t0) * 1000,
                        status="error",
                        error=f"app slug {cfg.app_slug!r} not present on agent",
                    )
                    async with records_lock:
                        records.append(rec)
                        await w.write(rec.to_dict())
                    continue
                try:
                    out = await _app_echo(
                        coder_url=ctx.config.coder.url, agent_id=agent.id,
                        app_slug=cfg.app_slug, token=token, payload=payload,
                        timeout=cfg.timeout_seconds,
                    )
                    status = "ok" if out == payload else "error"
                    err = None if status == "ok" else f"echo mismatch: got {out!r}"
                except asyncio.TimeoutError as e:
                    status, err = "timeout", str(e) or "timeout"
                except Exception as e:
                    status, err = "error", f"{type(e).__name__}: {e}"
                rec = AttemptRecord(
                    stage=ID, user=workspace.owner, workspace=workspace.id,
                    started_at=t0, duration_ms=(time.time() - t0) * 1000,
                    status=status, error=err,
                )
                async with records_lock:
                    records.append(rec)
                    await w.write(rec.to_dict())

        await bounded_gather(
            [attempt(ws) for ws in ctx.workspaces],
            limit=cfg.concurrency,
        )

    result = aggregate(ID, records, started_at=started, ended_at=time.time())
    ctx.stage_results[ID] = result
    return result
