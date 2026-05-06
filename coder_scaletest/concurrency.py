import asyncio
from collections.abc import Iterable
from typing import Any, Coroutine


async def bounded_gather(coros: Iterable[Coroutine[Any, Any, Any]], limit: int) -> list:
    """Run coroutines with a concurrency cap. One failure does not cancel peers."""
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}")
    sem = asyncio.Semaphore(limit)

    async def _wrap(c):
        async with sem:
            return await c

    return await asyncio.gather(*(_wrap(c) for c in coros), return_exceptions=True)
