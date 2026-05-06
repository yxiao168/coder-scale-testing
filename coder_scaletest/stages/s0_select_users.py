import logging
import random
import re
import time

from coder_scaletest.context import RunContext
from coder_scaletest.io.jsonl import JsonlWriter
from coder_scaletest.stages.base import AttemptRecord, StageResult, aggregate

ID = "s0_select_users"
log = logging.getLogger(ID)


async def run(ctx: RunContext) -> StageResult:
    cfg = ctx.config.users
    started = time.time()
    users = await ctx.client.list_users()

    if cfg.exclude_admins:
        users = [u for u in users if not u.is_admin]
    if cfg.filter_regex:
        rx = re.compile(cfg.filter_regex)
        users = [u for u in users if rx.search(u.username)]

    if len(users) < cfg.count:
        raise RuntimeError(
            f"not enough users matched: need {cfg.count}, found {len(users)} "
            f"(filter={cfg.filter_regex!r}, exclude_admins={cfg.exclude_admins})"
        )

    if cfg.selection == "random":
        users = random.sample(users, cfg.count)
    else:
        users = users[: cfg.count]

    ctx.users.extend(users)

    records: list[AttemptRecord] = []
    out_path = ctx.output_dir / f"{ID}.jsonl"
    async with JsonlWriter(out_path) as w:
        for u in users:
            rec = AttemptRecord(
                stage=ID, user=u.username, workspace=None,
                started_at=started, duration_ms=0.0, status="ok", error=None,
                extra={"id": u.id, "is_admin": u.is_admin},
            )
            records.append(rec)
            await w.write(rec.to_dict())

    log.info("selected %d users", len(users))
    result = aggregate(ID, records, started_at=started, ended_at=time.time())
    ctx.stage_results[ID] = result
    return result
