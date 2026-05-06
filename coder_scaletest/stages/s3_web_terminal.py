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

ID = "s3_web_terminal"
log = logging.getLogger(ID)

ALPHANUM = string.ascii_letters + string.digits


def _make_payload(n: int) -> str:
    return "".join(secrets.choice(ALPHANUM) for _ in range(n))


def _ws_url(coder_url: str, agent_id: str) -> str:
    """Translate https://coder.example.com -> wss://.../api/v2/workspaceagents/{id}/pty
    Verify path against the live Coder version (Task 1 spike output)."""
    p = urlparse(coder_url)
    scheme = "wss" if p.scheme == "https" else "ws"
    return f"{scheme}://{p.netloc}/api/v2/workspaceagents/{agent_id}/pty"


async def _pty_echo(*, coder_url: str, agent_id: str, token: str, payload: str,
                    timeout: float) -> str:
    """Open the agent's PTY WebSocket, send `echo <payload>\\n`, accumulate frames
    until the payload appears in the output."""
    url = _ws_url(coder_url, agent_id)
    async with asyncio.timeout(timeout):
        async with websockets.connect(
            url, additional_headers={"Coder-Session-Token": token},
        ) as ws:
            await ws.send(f"echo {payload}\n")
            buf = ""
            while payload not in buf:
                chunk = await ws.recv()
                if isinstance(chunk, bytes):
                    chunk = chunk.decode("utf-8", errors="replace")
                buf += chunk
            return payload


async def run(ctx: RunContext):
    cfg = ctx.config.stage_web_terminal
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
                agent_id = workspace.agents[0].id if workspace.agents else ""
                try:
                    out = await _pty_echo(
                        coder_url=ctx.config.coder.url, agent_id=agent_id,
                        token=token, payload=payload, timeout=cfg.timeout_seconds,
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
