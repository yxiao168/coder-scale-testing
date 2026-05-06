import json

import pytest

from coder_scaletest.io.jsonl import JsonlWriter


async def test_writes_lines_as_json(tmp_path):
    path = tmp_path / "stage.jsonl"
    async with JsonlWriter(path) as w:
        await w.write({"a": 1})
        await w.write({"b": "two"})

    lines = path.read_text().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == {"a": 1}
    assert json.loads(lines[1]) == {"b": "two"}


async def test_appends_to_existing_file(tmp_path):
    path = tmp_path / "stage.jsonl"
    path.write_text('{"prior": true}\n')

    async with JsonlWriter(path) as w:
        await w.write({"new": 1})

    lines = path.read_text().splitlines()
    assert json.loads(lines[0]) == {"prior": True}
    assert json.loads(lines[1]) == {"new": 1}


async def test_flushes_after_each_write(tmp_path):
    """Mid-write crash safety: every write must be on disk before the next."""
    path = tmp_path / "stage.jsonl"
    w = JsonlWriter(path)
    await w.open()
    try:
        await w.write({"first": 1})
        on_disk = path.read_text()
        assert "first" in on_disk
    finally:
        await w.close()
