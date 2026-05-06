import json
from pathlib import Path

import aiofiles


class JsonlWriter:
    """Append-mode JSONL writer that flushes after every line.

    Crash-safety contract: after `await w.write(record)` returns, the line is on disk.
    Use as `async with JsonlWriter(path) as w:` or call open()/close() explicitly.
    """

    def __init__(self, path: Path | str):
        self._path = Path(path)
        self._fh = None

    async def open(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = await aiofiles.open(self._path, mode="a")

    async def close(self) -> None:
        if self._fh is not None:
            await self._fh.close()
            self._fh = None

    async def write(self, record: dict) -> None:
        if self._fh is None:
            raise RuntimeError("JsonlWriter not opened")
        await self._fh.write(json.dumps(record, default=str) + "\n")
        await self._fh.flush()

    async def __aenter__(self):
        await self.open()
        return self

    async def __aexit__(self, *exc):
        await self.close()
