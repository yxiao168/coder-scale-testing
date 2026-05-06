import asyncio
import logging
import time
from pathlib import Path

from coder_scaletest.coder.workspace import wait_for_ready
from coder_scaletest.concurrency import bounded_gather
from coder_scaletest.context import RunContext
from coder_scaletest.io.jsonl import JsonlWriter
from coder_scaletest.stages.base import AttemptRecord, aggregate

ID = "s1_provision"
log = logging.getLogger(ID)


async def run(ctx):
    cfg = ctx.config.workspaces
    started = time.time()
    out_path = ctx.output_dir / f"{ID}.jsonl"
    in_flight_path = Path(cfg.in_flight_file)
    in_flight_path.parent.mkdir(parents=True, exist_ok=True)

    requested = len(ctx.users) * cfg.per_user
    records: list[AttemptRecord] = []
    records_lock = asyncio.Lock()
    created_count = 0
    ready_count = 0

    async with JsonlWriter(out_path) as w, JsonlWriter(in_flight_path) as in_flight:
        async def attempt(user, index):
            nonlocal created_count, ready_count
            attempt_started = time.time()
            ws_name = f"{cfg.name_prefix}-{user.username}-{index}-{ctx.run_id}"
            try:
                ws = await ctx.client.create_workspace(
                    username=user.username, template_id=ctx.template_id,
                    name=ws_name, parameters=cfg.parameters,
                )
            except Exception as e:
                rec = AttemptRecord(
                    stage=ID, user=user.username, workspace=None,
                    started_at=attempt_started,
                    duration_ms=(time.time() - attempt_started) * 1000,
                    status="error", error=f"{type(e).__name__}: {e}",
                )
                async with records_lock:
                    records.append(rec)
                    await w.write(rec.to_dict())
                return

            create_done = time.time()
            created_count += 1
            ctx.workspaces.append(ws)
            await in_flight.write({
                "workspace_id": ws.id, "user": user.username,
                "name": ws.name, "created_at": create_done,
            })

            try:
                ready_ws = await wait_for_ready(
                    ctx.client, ws.id, timeout=cfg.ready_timeout_seconds,
                )
                ready_count += 1
                rec = AttemptRecord(
                    stage=ID, user=user.username, workspace=ws.id,
                    started_at=attempt_started,
                    duration_ms=(time.time() - attempt_started) * 1000,
                    status="ok", error=None,
                    extra={
                        "build_time_ms": (create_done - attempt_started) * 1000,
                        "agent_connect_time_ms": (time.time() - create_done) * 1000,
                        "workspace_id": ws.id,
                    },
                )
            except asyncio.TimeoutError as e:
                rec = AttemptRecord(
                    stage=ID, user=user.username, workspace=ws.id,
                    started_at=attempt_started,
                    duration_ms=(time.time() - attempt_started) * 1000,
                    status="timeout", error=str(e),
                    extra={"workspace_id": ws.id},
                )
            except Exception as e:
                rec = AttemptRecord(
                    stage=ID, user=user.username, workspace=ws.id,
                    started_at=attempt_started,
                    duration_ms=(time.time() - attempt_started) * 1000,
                    status="error", error=f"{type(e).__name__}: {e}",
                    extra={"workspace_id": ws.id},
                )
            async with records_lock:
                records.append(rec)
                await w.write(rec.to_dict())

        coros = [
            attempt(user, i)
            for user in ctx.users
            for i in range(cfg.per_user)
        ]
        await bounded_gather(coros, limit=cfg.build_concurrency)

    log.info("provisioning: requested=%d created=%d ready=%d",
             requested, created_count, ready_count)
    result = aggregate(
        ID, records, started_at=started, ended_at=time.time(),
        extra={"requested": requested, "created": created_count, "ready": ready_count},
    )
    ctx.stage_results[ID] = result
    return result
