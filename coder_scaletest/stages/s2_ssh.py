import asyncio
import logging
import secrets
import string
import time

import asyncssh

from coder_scaletest.concurrency import bounded_gather
from coder_scaletest.context import RunContext
from coder_scaletest.io.jsonl import JsonlWriter
from coder_scaletest.stages.base import AttemptRecord, aggregate

ID = "s2_ssh"
log = logging.getLogger(ID)

ALPHANUM = string.ascii_letters + string.digits


def _make_payload(n: int) -> str:
    return "".join(secrets.choice(ALPHANUM) for _ in range(n))


async def _ssh_echo(*, coder_url: str, agent_id: str, token: str, payload: str,
                    timeout: float) -> str:
    """Connect to the Coder SSH proxy, run `echo <payload>`, return stdout.

    Verify the URL pattern and connection mechanics against the live cluster
    (the spec's Task 1 spike output) before running smoke tests. The structure
    below is a starting point — `asyncssh.connect` arguments must be filled in
    based on the verified cluster URL.
    """
    async with asyncio.timeout(timeout):
        async with asyncssh.connect(
            host=coder_url.removeprefix("https://").removeprefix("http://"),
            username="coder",
            password=token,
            known_hosts=None,
            client_keys=None,
        ) as conn:
            result = await conn.run(f"echo {payload}", check=False)
            return (result.stdout or "").strip()


async def run(ctx: RunContext):
    cfg = ctx.config.stage_ssh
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
                    out = await _ssh_echo(
                        coder_url=ctx.config.coder.url, agent_id=agent_id,
                        token=token, payload=payload, timeout=cfg.timeout_seconds,
                    )
                    if out == payload:
                        rec = AttemptRecord(
                            stage=ID, user=workspace.owner, workspace=workspace.id,
                            started_at=t0, duration_ms=(time.time() - t0) * 1000,
                            status="ok", error=None,
                            extra={"bytes_sent": len(payload), "bytes_received": len(out)},
                        )
                    else:
                        rec = AttemptRecord(
                            stage=ID, user=workspace.owner, workspace=workspace.id,
                            started_at=t0, duration_ms=(time.time() - t0) * 1000,
                            status="error",
                            error=f"echo mismatch: sent={payload!r} got={out!r}",
                        )
                except asyncio.TimeoutError as e:
                    rec = AttemptRecord(
                        stage=ID, user=workspace.owner, workspace=workspace.id,
                        started_at=t0, duration_ms=(time.time() - t0) * 1000,
                        status="timeout", error=str(e) or "timeout",
                    )
                except Exception as e:
                    rec = AttemptRecord(
                        stage=ID, user=workspace.owner, workspace=workspace.id,
                        started_at=t0, duration_ms=(time.time() - t0) * 1000,
                        status="error", error=f"{type(e).__name__}: {e}",
                    )
                async with records_lock:
                    records.append(rec)
                    await w.write(rec.to_dict())

        await bounded_gather(
            [attempt(ws) for ws in ctx.workspaces],
            limit=cfg.concurrency,
        )

    log.info("ssh stage: %d attempts, %d ok",
             len(records), sum(1 for r in records if r.status == "ok"))
    result = aggregate(ID, records, started_at=started, ended_at=time.time())
    ctx.stage_results[ID] = result
    return result
