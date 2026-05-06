import asyncio
import time

import pytest

from coder_scaletest.concurrency import bounded_gather


async def _slow(value, delay=0.05):
    await asyncio.sleep(delay)
    return value


async def test_runs_all_to_completion():
    results = await bounded_gather([_slow(i) for i in range(5)], limit=2)
    assert sorted(results) == [0, 1, 2, 3, 4]


async def test_respects_limit():
    in_flight = 0
    peak = 0

    async def task():
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.05)
        in_flight -= 1

    await bounded_gather([task() for _ in range(10)], limit=3)
    assert peak <= 3


async def test_returns_exceptions_does_not_cancel_peers():
    async def boom():
        raise RuntimeError("kaboom")

    results = await bounded_gather([_slow("ok"), boom(), _slow("ok2")], limit=2)
    assert results[0] == "ok"
    assert isinstance(results[1], RuntimeError)
    assert results[2] == "ok2"
