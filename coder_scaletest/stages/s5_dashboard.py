import asyncio
import logging
import time
from urllib.parse import urlparse

from playwright.async_api import async_playwright

from coder_scaletest.concurrency import bounded_gather
from coder_scaletest.context import RunContext
from coder_scaletest.io.jsonl import JsonlWriter
from coder_scaletest.stages.base import AttemptRecord, aggregate

ID = "s5_dashboard"
log = logging.getLogger(ID)


async def _load_dashboard_for_user(*, browser, coder_url: str, token: str,
                                    ready_selector: str, timeout_ms: int) -> float:
    """Open a fresh context with the per-user cookie, navigate, wait for selector,
    return time-to-ready in ms. Always closes the context."""
    p = urlparse(coder_url)
    cookie = {
        "name": "coder_session_token",
        "value": token,
        "domain": p.hostname,
        "path": "/",
    }
    ctx = await browser.new_context()
    try:
        await ctx.add_cookies([cookie])
        page = await ctx.new_page()
        t0 = time.time()
        await page.goto(coder_url, wait_until="domcontentloaded", timeout=timeout_ms)
        await page.wait_for_selector(ready_selector, timeout=timeout_ms)
        return (time.time() - t0) * 1000
    finally:
        await ctx.close()


async def run(ctx: RunContext):
    cfg = ctx.config.stage_dashboard
    started = time.time()
    out_path = ctx.output_dir / f"{ID}.jsonl"
    records: list[AttemptRecord] = []
    records_lock = asyncio.Lock()
    timeout_ms = cfg.page_load_timeout_seconds * 1000

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=cfg.headless)
        try:
            async def attempt(user):
                t0 = time.time()
                token = ctx.user_tokens.get(user.username)
                if not token:
                    rec = AttemptRecord(
                        stage=ID, user=user.username, workspace=None,
                        started_at=t0, duration_ms=0.0, status="error",
                        error="no per-user token minted",
                    )
                else:
                    try:
                        ttr = await _load_dashboard_for_user(
                            browser=browser, coder_url=ctx.config.coder.url,
                            token=token, ready_selector=cfg.ready_selector,
                            timeout_ms=timeout_ms,
                        )
                        rec = AttemptRecord(
                            stage=ID, user=user.username, workspace=None,
                            started_at=t0, duration_ms=(time.time() - t0) * 1000,
                            status="ok", error=None,
                            extra={"time_to_ready_ms": ttr},
                        )
                    except Exception as e:
                        rec = AttemptRecord(
                            stage=ID, user=user.username, workspace=None,
                            started_at=t0, duration_ms=(time.time() - t0) * 1000,
                            status="error", error=f"{type(e).__name__}: {e}",
                        )
                async with records_lock:
                    records.append(rec)

            async with JsonlWriter(out_path) as w:
                async def attempt_and_write(user):
                    await attempt(user)
                    async with records_lock:
                        await w.write(records[-1].to_dict())

                await bounded_gather(
                    [attempt_and_write(u) for u in ctx.users],
                    limit=cfg.concurrency,
                )
        finally:
            await browser.close()

    result = aggregate(ID, records, started_at=started, ended_at=time.time())
    ctx.stage_results[ID] = result
    return result
