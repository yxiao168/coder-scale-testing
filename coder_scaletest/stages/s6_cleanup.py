import asyncio
import json
import logging
import time
from pathlib import Path

from coder_scaletest.coder.client import CoderClient
from coder_scaletest.concurrency import bounded_gather
from coder_scaletest.context import RunContext
from coder_scaletest.io.jsonl import JsonlWriter
from coder_scaletest.stages.base import AttemptRecord, aggregate

ID = "s6_cleanup"
log = logging.getLogger(ID)

DELETED_STATES = {"deleted", "deleting"}


async def _delete_one(
    client: CoderClient, workspace_id: str, *,
    timeout: float, poll_interval: float = 1.0,
) -> tuple[bool, str | None]:
    """Issue delete and poll until deleted or timeout. Returns (ok, error_string)."""
    try:
        await client.delete_workspace(workspace_id)
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"

    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        try:
            ws = await client.get_workspace(workspace_id)
        except Exception:
            return True, None
        if ws.build_status in DELETED_STATES:
            return True, None
        if asyncio.get_event_loop().time() >= deadline:
            return False, f"delete poll timeout (last status: {ws.build_status})"
        await asyncio.sleep(poll_interval)


async def run(ctx: RunContext):
    cfg = ctx.config.workspaces
    started = time.time()
    out_path = ctx.output_dir / f"{ID}.jsonl"
    records: list[AttemptRecord] = []
    records_lock = asyncio.Lock()
    all_ok = True

    async with JsonlWriter(out_path) as w:
        async def attempt(workspace):
            nonlocal all_ok
            t0 = time.time()
            ok, err = await _delete_one(
                ctx.client, workspace.id,
                timeout=cfg.ready_timeout_seconds,
            )
            if not ok:
                all_ok = False
            rec = AttemptRecord(
                stage=ID, user=workspace.owner, workspace=workspace.id,
                started_at=t0, duration_ms=(time.time() - t0) * 1000,
                status="ok" if ok else "error", error=err,
            )
            async with records_lock:
                records.append(rec)
                await w.write(rec.to_dict())

        await bounded_gather(
            [attempt(ws) for ws in ctx.workspaces],
            limit=cfg.build_concurrency,
        )

    if all_ok and ctx.workspaces:
        Path(cfg.in_flight_file).write_text("")
        log.info("cleanup complete; truncated %s", cfg.in_flight_file)
    elif not all_ok:
        log.warning(
            "cleanup had failures; left %s intact for --cleanup-orphans",
            cfg.in_flight_file,
        )

    result = aggregate(ID, records, started_at=started, ended_at=time.time())
    ctx.stage_results[ID] = result
    return result


async def run_orphans(
    client: CoderClient, in_flight_file: Path, *,
    build_concurrency: int, ready_timeout_seconds: int,
) -> int:
    """Recovery entry point. Reads JSONL, deletes each, truncates on success.
    Returns number of failed deletes."""
    in_flight_file = Path(in_flight_file)
    if not in_flight_file.exists():
        log.warning("orphan file %s does not exist; nothing to do", in_flight_file)
        return 0

    workspace_ids = []
    for line in in_flight_file.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        workspace_ids.append(json.loads(line)["workspace_id"])

    log.info("orphan recovery: %d workspaces to delete", len(workspace_ids))

    failures = 0

    async def attempt(wid):
        nonlocal failures
        ok, err = await _delete_one(client, wid, timeout=ready_timeout_seconds)
        if not ok:
            failures += 1
            log.error("orphan delete failed for %s: %s", wid, err)
        else:
            log.info("orphan delete ok: %s", wid)

    await bounded_gather([attempt(w) for w in workspace_ids], limit=build_concurrency)

    if failures == 0:
        in_flight_file.write_text("")
        log.info("all orphans cleaned; truncated %s", in_flight_file)
    return failures
