# Coder Scale Testing Tool — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Python asyncio tool that runs short-burst load tests against a Coder cluster on Kubernetes via the REST API, with six serial stages (select users → provision workspaces → SSH echo → web terminal echo → workspace-app TCP echo → headless-Chromium dashboard load → cleanup).

**Architecture:** Single-process asyncio program. One `httpx.AsyncClient` shared across stages. Per-user session tokens minted from one admin token at runtime. Bounded semaphores per stage. JSONL per-stage results streamed to disk. Always-run cleanup in `finally` plus a `--cleanup-orphans` recovery mode for hard crashes.

**Tech Stack:** Python 3.11+, httpx (REST), asyncssh (SSH), websockets (PTY/app proxy), playwright (Chromium), aiofiles (async JSONL writer), tomllib (stdlib TOML), pytest + pytest-asyncio + respx (testing).

**Source spec:** `docs/superpowers/specs/2026-05-05-coder-scaletest-design.md`

---

## File Structure

```
coder_scaletest/
  __init__.py              # version string, package marker
  __main__.py              # entry: parses CLI, calls cli.main()
  cli.py                   # argparse, dispatches to runner.run() or cleanup.run_orphans()
  config.py                # @dataclass schema + load_config(path) + validate(config, client)
  context.py               # @dataclass RunContext
  runner.py                # async run(config) -> int; orchestrates stages with try/finally
  summary.py               # build summary.json from RunContext + StageResults
  concurrency.py           # bounded_gather(coros, limit)
  coder/
    __init__.py
    models.py              # @dataclass User, Template, Workspace, Agent, App
    client.py              # async CoderClient(httpx.AsyncClient) with typed methods
    auth.py                # mint_tokens(client, ctx) + revoke_tokens(client, ctx)
    workspace.py           # wait_for_ready(client, workspace, timeout) + cancel_then_delete(client, workspace)
  stages/
    __init__.py
    base.py                # AttemptRecord, StageResult, Stage protocol
    s0_select_users.py     # async run(ctx) -> StageResult
    s1_provision.py
    s2_ssh.py
    s3_web_terminal.py
    s4_app_traffic.py
    s5_dashboard.py
    s6_cleanup.py
  io/
    __init__.py
    log.py                 # setup_logging(log_file, level) + TokenRedactor filter
    jsonl.py               # async JsonlWriter with append-mode + per-write flush
tests/
  conftest.py
  unit/
    test_config.py
    test_concurrency.py
    test_jsonl.py
    test_log.py
    test_attempt_record.py
  integration/
    test_coder_client.py   # respx-mocked CoderClient
    test_auth.py
    test_workspace_helpers.py
    test_runner.py         # cleanup-on-exception, partial-state, token revoke, orphan resume
  stages/
    test_s0_select_users.py
    test_s1_provision.py
    test_s2_ssh.py
    test_s3_web_terminal.py
    test_s4_app_traffic.py
    test_s5_dashboard.py
    test_s6_cleanup.py
  smoke/
    README.md              # manual; not in CI
config.toml.example
pyproject.toml
.gitignore
README.md
```

**Module responsibilities (single-line):**
- `config.py` — own the TOML schema; never reach into other modules
- `coder/client.py` — own all HTTP calls to Coder; never log tokens
- `coder/auth.py` — own per-user-token lifecycle
- `coder/workspace.py` — own polling + cancel-then-delete logic shared by s1 and s6
- `runner.py` — own the try/finally lifecycle and exit-code computation
- `cli.py` — own argparse + dispatch; no business logic
- `stages/*` — each stage owns its own attempt loop; uses `concurrency.bounded_gather` and `io.jsonl.JsonlWriter`

---

## Task 0: Initialize repository

**Files:**
- Create: `.gitignore`

- [ ] **Step 1: Initialize git repo and add gitignore**

```bash
cd /media/yxiao/WS1/DevOps/Claude/coder-scale-testing
git init
```

Create `.gitignore`:

```
# Python
__pycache__/
*.py[cod]
*$py.class
*.egg-info/
.eggs/
build/
dist/
.pytest_cache/
.mypy_cache/
.ruff_cache/

# Virtualenv
.venv/
venv/

# Tool output
out/
*.log
*.jsonl

# Editors
.vscode/
.idea/
*.swp
.DS_Store
```

- [ ] **Step 2: Initial commit**

```bash
git add .gitignore README.md docs/
git commit -m "chore: initialize repo with spec and plan"
```

---

## Task 1: Coder API verification spike (§14 prerequisite)

**Files:**
- Create: `scripts/verify_coder_api.py`

This is a one-shot manual spike, not part of the production code. Confirms the per-user-token strategy works against the target cluster before any other code is built. **If this spike fails, stop and revisit the spec.**

- [ ] **Step 1: Write the spike script**

Create `scripts/verify_coder_api.py`:

```python
"""One-shot spike to verify the per-user-token strategy works on the target Coder cluster.

Usage:
    python scripts/verify_coder_api.py <coder_url> <admin_token> <existing_username>

Exits 0 on success, 1 on failure. Prints what it tried and what came back.
"""
import sys
import json
import urllib.request
import urllib.error


def call(method: str, url: str, token: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Coder-Session-Token": token, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def main() -> int:
    if len(sys.argv) != 4:
        print(__doc__)
        return 1
    base, admin_token, username = sys.argv[1].rstrip("/"), sys.argv[2], sys.argv[3]

    print(f"[1/3] POST {base}/api/v2/users/{username}/keys")
    status, body = call("POST", f"{base}/api/v2/users/{username}/keys", admin_token, {})
    print(f"      → {status} {body}")
    if status != 201 or "key" not in body:
        print("FAIL: admin token cannot mint per-user keys. Per-user-token strategy is unworkable.")
        return 1
    minted = body["key"]
    key_id = minted.split("-")[0] if "-" in minted else None

    print(f"[2/3] GET  {base}/api/v2/users/me  (with minted token)")
    status, body = call("GET", f"{base}/api/v2/users/me", minted)
    print(f"      → {status} {body.get('username', body)}")
    if status != 200:
        print("FAIL: minted token does not authenticate per-user requests.")
        return 1
    if body.get("username") != username:
        print(f"FAIL: minted token authenticates as '{body.get('username')}', not '{username}'.")
        return 1

    if key_id:
        print(f"[3/3] DELETE {base}/api/v2/users/{username}/keys/{key_id}")
        status, body = call("DELETE", f"{base}/api/v2/users/{username}/keys/{key_id}", admin_token)
        print(f"      → {status} {body}")
        if status not in (200, 204):
            print("WARN: revocation returned non-2xx. Tokens may leak; admin can mass-cleanup later.")

    print("OK: per-user-token strategy verified end-to-end on this cluster.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 2: Run the spike against the target cluster**

```bash
python scripts/verify_coder_api.py https://YOUR-CODER-URL "$CODER_ADMIN_TOKEN" "some-existing-username"
```

Expected: `OK: per-user-token strategy verified end-to-end on this cluster.`

If the spike fails: STOP. The spec's per-user-token strategy doesn't work on this cluster. Revisit constraint C5 with the user before continuing.

- [ ] **Step 3: Commit the spike**

```bash
git add scripts/
git commit -m "chore: add per-user-token verification spike (spec §14)"
```

---

## Task 2: Project scaffolding (pyproject.toml + package skeleton)

**Files:**
- Create: `pyproject.toml`
- Create: `coder_scaletest/__init__.py`
- Create: `coder_scaletest/__main__.py`
- Create: `coder_scaletest/coder/__init__.py`
- Create: `coder_scaletest/stages/__init__.py`
- Create: `coder_scaletest/io/__init__.py`
- Create: `tests/__init__.py`
- Create: `tests/conftest.py`

- [ ] **Step 1: Write pyproject.toml**

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "coder-scaletest"
version = "0.1.0"
description = "Load testing tool for Coder clusters on Kubernetes via REST API"
requires-python = ">=3.11"
dependencies = [
    "httpx>=0.27",
    "asyncssh>=2.14",
    "websockets>=12",
    "playwright>=1.40",
    "aiofiles>=23",
]

[project.optional-dependencies]
dev = [
    "pytest>=8",
    "pytest-asyncio>=0.23",
    "respx>=0.21",
]

[project.scripts]
coder-scaletest = "coder_scaletest.cli:main"

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
```

- [ ] **Step 2: Create empty package files**

```bash
mkdir -p coder_scaletest/coder coder_scaletest/stages coder_scaletest/io
mkdir -p tests/unit tests/integration tests/stages tests/smoke
touch coder_scaletest/coder/__init__.py
touch coder_scaletest/stages/__init__.py
touch coder_scaletest/io/__init__.py
touch tests/__init__.py tests/unit/__init__.py tests/integration/__init__.py tests/stages/__init__.py
```

Create `coder_scaletest/__init__.py`:

```python
__version__ = "0.1.0"
```

Create `coder_scaletest/__main__.py`:

```python
from coder_scaletest.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
```

Create `tests/conftest.py`:

```python
import pytest


@pytest.fixture
def tmp_out_dir(tmp_path):
    """Per-test output directory; pytest cleans it up automatically."""
    out = tmp_path / "out"
    out.mkdir()
    return out
```

- [ ] **Step 3: Install in editable mode and verify import**

System python is 3.10 on this machine; bootstrap the venv with `python3.12` (also installed at `/usr/bin/python3.12`) so `requires-python = ">=3.11"` is satisfied.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -V                                  # should report Python 3.12.x
pip install -e ".[dev]"
python -c "import coder_scaletest; print(coder_scaletest.__version__)"
```

Expected: `0.1.0`

- [ ] **Step 4: Verify pytest discovers tests directory**

Run: `pytest --collect-only`
Expected: `0 tests collected` (no error; the directory exists but is empty)

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml coder_scaletest/ tests/
git commit -m "chore: scaffold package and test layout"
```

---

## Task 3: Concurrency helper (`bounded_gather`)

**Files:**
- Create: `coder_scaletest/concurrency.py`
- Test: `tests/unit/test_concurrency.py`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/test_concurrency.py`:

```python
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/unit/test_concurrency.py -v`
Expected: ImportError — `coder_scaletest.concurrency` does not exist

- [ ] **Step 3: Implement bounded_gather**

Create `coder_scaletest/concurrency.py`:

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_concurrency.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/concurrency.py tests/unit/test_concurrency.py
git commit -m "feat(concurrency): bounded_gather with return_exceptions"
```

---

## Task 4: Async JSONL writer

**Files:**
- Create: `coder_scaletest/io/jsonl.py`
- Test: `tests/unit/test_jsonl.py`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/test_jsonl.py`:

```python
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
        # Read from a separate file handle while writer is still open.
        # If flush works, we should see the line immediately.
        on_disk = path.read_text()
        assert "first" in on_disk
    finally:
        await w.close()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/unit/test_jsonl.py -v`
Expected: ImportError — `coder_scaletest.io.jsonl` does not exist

- [ ] **Step 3: Implement JsonlWriter**

Create `coder_scaletest/io/jsonl.py`:

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_jsonl.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/io/jsonl.py tests/unit/test_jsonl.py
git commit -m "feat(io): async JSONL writer with per-write flush"
```

---

## Task 5: Logging setup with token redaction

**Files:**
- Create: `coder_scaletest/io/log.py`
- Test: `tests/unit/test_log.py`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/test_log.py`:

```python
import logging

from coder_scaletest.io.log import TokenRedactor, setup_logging


def test_redactor_masks_session_tokens(caplog):
    redactor = TokenRedactor()
    record = logging.LogRecord(
        name="x", level=logging.INFO, pathname="", lineno=0,
        msg="auth: Coder-Session-Token: abcdef1234567890 done",
        args=(), exc_info=None,
    )
    assert redactor.filter(record) is True
    assert "abcdef1234567890" not in record.getMessage()
    assert "***REDACTED***" in record.getMessage()


def test_redactor_handles_authorization_header():
    redactor = TokenRedactor()
    record = logging.LogRecord(
        name="x", level=logging.INFO, pathname="", lineno=0,
        msg="Authorization: Bearer xxx_super_secret_token",
        args=(), exc_info=None,
    )
    redactor.filter(record)
    assert "xxx_super_secret_token" not in record.getMessage()


def test_setup_logging_writes_to_file(tmp_path):
    log_file = tmp_path / "run.log"
    setup_logging(log_file, "INFO")
    logging.getLogger("test").info("hello")
    # Force flush of all handlers
    for h in logging.getLogger().handlers:
        h.flush()
    assert "hello" in log_file.read_text()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/unit/test_log.py -v`
Expected: ImportError

- [ ] **Step 3: Implement logging setup**

Create `coder_scaletest/io/log.py`:

```python
import logging
import re
import sys
from pathlib import Path

_TOKEN_PATTERNS = [
    re.compile(r"(Coder-Session-Token\s*[:=]\s*)(\S+)", re.IGNORECASE),
    re.compile(r"(Authorization\s*[:=]\s*Bearer\s+)(\S+)", re.IGNORECASE),
    re.compile(r"(coder_session_token\s*[:=]\s*)(\S+)", re.IGNORECASE),
]


class TokenRedactor(logging.Filter):
    """Filter that masks Coder session tokens and Bearer tokens in log messages."""

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        for pattern in _TOKEN_PATTERNS:
            msg = pattern.sub(r"\1***REDACTED***", msg)
        record.msg = msg
        record.args = None
        return True


def setup_logging(log_file: Path | str, level: str = "INFO") -> None:
    """Configure root logger with stdout + file handlers; both have token redaction."""
    log_file = Path(log_file)
    log_file.parent.mkdir(parents=True, exist_ok=True)

    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    redactor = TokenRedactor()

    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()

    stdout = logging.StreamHandler(sys.stdout)
    stdout.setFormatter(fmt)
    stdout.addFilter(redactor)
    root.addHandler(stdout)

    fileh = logging.FileHandler(log_file, mode="a")
    fileh.setFormatter(fmt)
    fileh.addFilter(redactor)
    root.addHandler(fileh)

    # httpx is noisy at DEBUG and might log full URLs/headers. Keep it at INFO.
    logging.getLogger("httpx").setLevel(logging.INFO)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_log.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/io/log.py tests/unit/test_log.py
git commit -m "feat(io): logging setup with token redaction filter"
```

---

## Task 6: Config dataclasses + TOML loader

**Files:**
- Create: `coder_scaletest/config.py`
- Test: `tests/unit/test_config.py`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/test_config.py`:

```python
import pytest

from coder_scaletest.config import Config, load_config


def write(tmp_path, content):
    p = tmp_path / "config.toml"
    p.write_text(content)
    return p


def test_loads_full_config(tmp_path):
    cfg_path = write(tmp_path, """
[coder]
url = "https://coder.example.com"
admin_token = "tk-abc"
verify_tls = true

[run]
log_file = "./out/run.log"
results_dir = "./out/results"
log_level = "INFO"

[users]
count = 50
filter_regex = "^load-test-"
exclude_admins = true
selection = "first"

[workspaces]
template_name = "ubuntu-dev"
per_user = 2
name_prefix = "scaletest"
ready_timeout_seconds = 600
build_concurrency = 20
in_flight_file = "./out/workspaces-in-flight.jsonl"
parameters = { region = "us-west-1" }

[stages]
enabled = ["s2_ssh", "s5_dashboard"]

[stage.ssh]
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.web_terminal]
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.app_traffic]
app_slug = "tcp-echo"
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.dashboard]
concurrency = 10
page_load_timeout_seconds = 60
ready_selector = "[data-testid='workspaces-table']"
headless = true
""")
    cfg = load_config(cfg_path)
    assert isinstance(cfg, Config)
    assert cfg.coder.url == "https://coder.example.com"
    assert cfg.users.count == 50
    assert cfg.workspaces.parameters == {"region": "us-west-1"}
    assert cfg.stages.enabled == ["s2_ssh", "s5_dashboard"]
    assert cfg.stage_ssh.concurrency == 100
    assert cfg.stage_dashboard.headless is True


def test_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "missing.toml")


def test_unknown_top_level_section_raises(tmp_path):
    cfg_path = write(tmp_path, """
[coder]
url = "x"
admin_token = "y"

[bogus]
""")
    with pytest.raises(ValueError, match="unknown.*bogus"):
        load_config(cfg_path)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/unit/test_config.py -v`
Expected: ImportError

- [ ] **Step 3: Implement config**

Create `coder_scaletest/config.py`:

```python
import tomllib
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class CoderCfg:
    url: str
    admin_token: str
    verify_tls: bool = True


@dataclass
class RunCfg:
    log_file: str = "./out/run.log"
    results_dir: str = "./out/results"
    log_level: str = "INFO"


@dataclass
class UsersCfg:
    count: int
    filter_regex: str | None = None
    exclude_admins: bool = True
    selection: str = "first"  # "first" | "random"


@dataclass
class WorkspacesCfg:
    template_name: str
    per_user: int = 1
    name_prefix: str = "scaletest"
    ready_timeout_seconds: int = 600
    build_concurrency: int = 20
    in_flight_file: str = "./out/workspaces-in-flight.jsonl"
    parameters: dict = field(default_factory=dict)


@dataclass
class StagesCfg:
    enabled: list[str] = field(default_factory=list)


@dataclass
class StageEchoCfg:
    concurrency: int = 100
    attempts_per_workspace: int = 1
    echo_payload_bytes: int = 64
    timeout_seconds: int = 30


@dataclass
class StageAppCfg(StageEchoCfg):
    app_slug: str = "tcp-echo"


@dataclass
class StageDashboardCfg:
    concurrency: int = 10
    page_load_timeout_seconds: int = 60
    ready_selector: str = "[data-testid='workspaces-table']"
    headless: bool = True


@dataclass
class Config:
    coder: CoderCfg
    run: RunCfg
    users: UsersCfg
    workspaces: WorkspacesCfg
    stages: StagesCfg
    stage_ssh: StageEchoCfg
    stage_web_terminal: StageEchoCfg
    stage_app_traffic: StageAppCfg
    stage_dashboard: StageDashboardCfg


_KNOWN_TOP = {"coder", "run", "users", "workspaces", "stages", "stage"}


def load_config(path: Path | str) -> Config:
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(path)
    with open(path, "rb") as f:
        raw = tomllib.load(f)

    unknown = set(raw.keys()) - _KNOWN_TOP
    if unknown:
        raise ValueError(f"unknown top-level config section(s): {sorted(unknown)}")

    stage_section = raw.get("stage", {})
    return Config(
        coder=CoderCfg(**raw.get("coder", {})),
        run=RunCfg(**raw.get("run", {})),
        users=UsersCfg(**raw.get("users", {})),
        workspaces=WorkspacesCfg(**raw.get("workspaces", {})),
        stages=StagesCfg(**raw.get("stages", {})),
        stage_ssh=StageEchoCfg(**stage_section.get("ssh", {})),
        stage_web_terminal=StageEchoCfg(**stage_section.get("web_terminal", {})),
        stage_app_traffic=StageAppCfg(**stage_section.get("app_traffic", {})),
        stage_dashboard=StageDashboardCfg(**stage_section.get("dashboard", {})),
    )
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_config.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/config.py tests/unit/test_config.py
git commit -m "feat(config): TOML schema with dataclasses"
```

---

## Task 7: Config validation rules

**Files:**
- Modify: `coder_scaletest/config.py` (add `validate_config_local`)
- Modify: `tests/unit/test_config.py` (add validation tests)

- [ ] **Step 1: Write the failing tests**

Append to `tests/unit/test_config.py`:

```python
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg, validate_config_local,
)


def _ok_config():
    return Config(
        coder=CoderCfg(url="https://coder.example.com", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=10),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(enabled=["s2_ssh"]),
        stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )


def test_valid_config_passes():
    validate_config_local(_ok_config())  # no exception


def test_bad_url_rejected():
    cfg = _ok_config()
    cfg.coder.url = "not-a-url"
    with pytest.raises(ValueError, match="coder.url"):
        validate_config_local(cfg)


def test_user_count_must_be_positive():
    cfg = _ok_config()
    cfg.users.count = 0
    with pytest.raises(ValueError, match="users.count"):
        validate_config_local(cfg)


def test_per_user_must_be_positive():
    cfg = _ok_config()
    cfg.workspaces.per_user = 0
    with pytest.raises(ValueError, match="per_user"):
        validate_config_local(cfg)


def test_unknown_stage_in_enabled_rejected():
    cfg = _ok_config()
    cfg.stages.enabled = ["s2_ssh", "s99_bogus"]
    with pytest.raises(ValueError, match="s99_bogus"):
        validate_config_local(cfg)


def test_concurrency_must_be_positive():
    cfg = _ok_config()
    cfg.stage_ssh.concurrency = 0
    with pytest.raises(ValueError, match="stage_ssh.concurrency"):
        validate_config_local(cfg)


def test_selection_must_be_first_or_random():
    cfg = _ok_config()
    cfg.users.selection = "magic"
    with pytest.raises(ValueError, match="selection"):
        validate_config_local(cfg)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/unit/test_config.py -v`
Expected: 7 errors importing `validate_config_local`

- [ ] **Step 3: Implement validation**

Append to `coder_scaletest/config.py`:

```python
from urllib.parse import urlparse

KNOWN_STAGES = {"s2_ssh", "s3_web_terminal", "s4_app_traffic", "s5_dashboard"}


def validate_config_local(cfg: Config) -> None:
    """Validate everything that does not require an API call. Raises ValueError on failure."""
    parsed = urlparse(cfg.coder.url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"coder.url must be a valid http(s) URL, got {cfg.coder.url!r}")

    if not cfg.coder.admin_token:
        raise ValueError("coder.admin_token must be non-empty")

    if cfg.users.count < 1:
        raise ValueError(f"users.count must be >= 1, got {cfg.users.count}")
    if cfg.users.selection not in ("first", "random"):
        raise ValueError(
            f"users.selection must be 'first' or 'random', got {cfg.users.selection!r}"
        )

    if cfg.workspaces.per_user < 1:
        raise ValueError(f"workspaces.per_user must be >= 1, got {cfg.workspaces.per_user}")
    if cfg.workspaces.build_concurrency < 1:
        raise ValueError(
            f"workspaces.build_concurrency must be >= 1, got {cfg.workspaces.build_concurrency}"
        )
    if cfg.workspaces.ready_timeout_seconds < 1:
        raise ValueError("workspaces.ready_timeout_seconds must be >= 1")

    unknown = set(cfg.stages.enabled) - KNOWN_STAGES
    if unknown:
        raise ValueError(
            f"stages.enabled contains unknown stage id(s): {sorted(unknown)}; "
            f"known: {sorted(KNOWN_STAGES)}"
        )

    for name, stage_cfg in [
        ("stage_ssh", cfg.stage_ssh),
        ("stage_web_terminal", cfg.stage_web_terminal),
        ("stage_app_traffic", cfg.stage_app_traffic),
    ]:
        if stage_cfg.concurrency < 1:
            raise ValueError(f"{name}.concurrency must be >= 1, got {stage_cfg.concurrency}")
        if stage_cfg.attempts_per_workspace < 1:
            raise ValueError(f"{name}.attempts_per_workspace must be >= 1")
        if stage_cfg.echo_payload_bytes < 1:
            raise ValueError(f"{name}.echo_payload_bytes must be >= 1")
        if stage_cfg.timeout_seconds < 1:
            raise ValueError(f"{name}.timeout_seconds must be >= 1")

    if cfg.stage_dashboard.concurrency < 1:
        raise ValueError("stage_dashboard.concurrency must be >= 1")
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_config.py -v`
Expected: 10 passed (3 prior + 7 new)

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/config.py tests/unit/test_config.py
git commit -m "feat(config): local validation rules"
```

---

## Task 8: Coder API models

**Files:**
- Create: `coder_scaletest/coder/models.py`
- Test: `tests/unit/test_models.py`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/test_models.py`:

```python
from coder_scaletest.coder.models import App, Agent, Template, User, Workspace


def test_user_from_dict():
    u = User.from_api({
        "id": "u1", "username": "alice", "roles": [{"name": "member"}],
    })
    assert u.id == "u1"
    assert u.username == "alice"
    assert u.is_admin is False


def test_user_with_admin_role():
    u = User.from_api({
        "id": "u2", "username": "root",
        "roles": [{"name": "owner"}],
    })
    assert u.is_admin is True


def test_template_from_dict():
    t = Template.from_api({"id": "t1", "name": "ubuntu-dev"})
    assert t.id == "t1"
    assert t.name == "ubuntu-dev"


def test_workspace_from_dict_with_agents():
    ws = Workspace.from_api({
        "id": "w1", "name": "ws-1", "owner_name": "alice",
        "latest_build": {
            "status": "running",
            "resources": [
                {"agents": [
                    {"id": "a1", "status": "connected",
                     "apps": [{"id": "ap1", "slug": "tcp-echo"}]},
                ]},
            ],
        },
    })
    assert ws.id == "w1"
    assert ws.name == "ws-1"
    assert ws.owner == "alice"
    assert ws.build_status == "running"
    assert len(ws.agents) == 1
    assert ws.agents[0].id == "a1"
    assert ws.agents[0].status == "connected"
    assert ws.agents[0].apps[0].slug == "tcp-echo"


def test_workspace_handles_no_resources():
    ws = Workspace.from_api({
        "id": "w2", "name": "x", "owner_name": "bob",
        "latest_build": {"status": "pending"},
    })
    assert ws.build_status == "pending"
    assert ws.agents == []
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/unit/test_models.py -v`
Expected: ImportError

- [ ] **Step 3: Implement models**

Create `coder_scaletest/coder/models.py`:

```python
from dataclasses import dataclass, field


@dataclass
class App:
    id: str
    slug: str

    @classmethod
    def from_api(cls, d: dict) -> "App":
        return cls(id=d["id"], slug=d["slug"])


@dataclass
class Agent:
    id: str
    status: str
    apps: list[App] = field(default_factory=list)

    @classmethod
    def from_api(cls, d: dict) -> "Agent":
        return cls(
            id=d["id"],
            status=d.get("status", "unknown"),
            apps=[App.from_api(a) for a in d.get("apps", [])],
        )


@dataclass
class Template:
    id: str
    name: str

    @classmethod
    def from_api(cls, d: dict) -> "Template":
        return cls(id=d["id"], name=d["name"])


@dataclass
class User:
    id: str
    username: str
    is_admin: bool

    @classmethod
    def from_api(cls, d: dict) -> "User":
        roles = {r.get("name") for r in d.get("roles", [])}
        return cls(
            id=d["id"],
            username=d["username"],
            is_admin=bool(roles & {"owner", "admin", "user-admin"}),
        )


@dataclass
class Workspace:
    id: str
    name: str
    owner: str
    build_status: str
    agents: list[Agent] = field(default_factory=list)

    @classmethod
    def from_api(cls, d: dict) -> "Workspace":
        build = d.get("latest_build", {})
        agents: list[Agent] = []
        for resource in build.get("resources", []):
            for a in resource.get("agents", []):
                agents.append(Agent.from_api(a))
        return cls(
            id=d["id"],
            name=d["name"],
            owner=d.get("owner_name", ""),
            build_status=build.get("status", "unknown"),
            agents=agents,
        )
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_models.py -v`
Expected: 5 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/coder/models.py tests/unit/test_models.py
git commit -m "feat(coder): API model dataclasses"
```

---

## Task 9: CoderClient base + list_users (paginated)

**Files:**
- Create: `coder_scaletest/coder/client.py`
- Test: `tests/integration/test_coder_client.py`

The client uses `httpx.AsyncClient` with the admin token in the `Coder-Session-Token` header. Pagination is offset-based per Coder's standard API.

- [ ] **Step 1: Write the failing test**

Create `tests/integration/test_coder_client.py`:

```python
import httpx
import pytest
import respx

from coder_scaletest.coder.client import CoderClient


@pytest.fixture
def base_url():
    return "https://coder.test"


async def test_list_users_single_page(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/users").mock(
            return_value=httpx.Response(200, json={
                "users": [
                    {"id": "u1", "username": "alice", "roles": []},
                    {"id": "u2", "username": "bob", "roles": [{"name": "owner"}]},
                ],
                "count": 2,
            })
        )
        async with CoderClient(base_url, "admin-tk") as c:
            users = await c.list_users()
    assert len(users) == 2
    assert users[0].username == "alice"
    assert users[1].is_admin is True


async def test_list_users_paginates(base_url):
    """Coder's /users endpoint accepts limit and offset; we follow until empty page."""
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/users", params={"limit": "100", "offset": "0"}).mock(
            return_value=httpx.Response(200, json={
                "users": [{"id": f"u{i}", "username": f"user{i}", "roles": []} for i in range(100)],
                "count": 150,
            })
        )
        mock.get("/api/v2/users", params={"limit": "100", "offset": "100"}).mock(
            return_value=httpx.Response(200, json={
                "users": [{"id": f"u{i}", "username": f"user{i}", "roles": []}
                          for i in range(100, 150)],
                "count": 150,
            })
        )
        async with CoderClient(base_url, "admin-tk") as c:
            users = await c.list_users()
    assert len(users) == 150


async def test_sends_session_token_header(base_url):
    with respx.mock(base_url=base_url) as mock:
        route = mock.get("/api/v2/users").mock(
            return_value=httpx.Response(200, json={"users": [], "count": 0})
        )
        async with CoderClient(base_url, "secret-tk") as c:
            await c.list_users()
    assert route.calls[0].request.headers["coder-session-token"] == "secret-tk"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/integration/test_coder_client.py -v`
Expected: ImportError

- [ ] **Step 3: Implement CoderClient**

Create `coder_scaletest/coder/client.py`:

```python
import logging
from typing import Any

import httpx

from coder_scaletest.coder.models import Template, User, Workspace

log = logging.getLogger(__name__)

PAGE_SIZE = 100


class CoderClient:
    """Async REST client for the Coder API. Owns one httpx.AsyncClient."""

    def __init__(self, base_url: str, session_token: str, *, verify: bool = True,
                 max_connections: int = 100, timeout: float = 30.0):
        self._base = base_url.rstrip("/")
        self._token = session_token
        limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_connections,
        )
        self._client = httpx.AsyncClient(
            base_url=self._base,
            headers={"Coder-Session-Token": session_token},
            verify=verify,
            limits=limits,
            timeout=timeout,
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self._client.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _get(self, path: str, **kwargs) -> Any:
        resp = await self._client.get(path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    async def list_users(self) -> list[User]:
        offset = 0
        out: list[User] = []
        while True:
            data = await self._get(
                "/api/v2/users",
                params={"limit": PAGE_SIZE, "offset": offset},
            )
            users = data.get("users", [])
            if not users:
                break
            out.extend(User.from_api(u) for u in users)
            if len(users) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
        return out
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/integration/test_coder_client.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/coder/client.py tests/integration/test_coder_client.py
git commit -m "feat(coder): CoderClient with paginated list_users"
```

---

## Task 10: CoderClient.list_templates + find_template_by_name

**Files:**
- Modify: `coder_scaletest/coder/client.py`
- Modify: `tests/integration/test_coder_client.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/integration/test_coder_client.py`:

```python
async def test_list_templates_returns_all(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/templates").mock(
            return_value=httpx.Response(200, json=[
                {"id": "t1", "name": "ubuntu-dev"},
                {"id": "t2", "name": "windows-dev"},
            ])
        )
        async with CoderClient(base_url, "admin-tk") as c:
            templates = await c.list_templates()
    assert {t.name for t in templates} == {"ubuntu-dev", "windows-dev"}


async def test_find_template_by_name_returns_match(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/templates").mock(
            return_value=httpx.Response(200, json=[
                {"id": "t1", "name": "ubuntu-dev"},
                {"id": "t2", "name": "windows-dev"},
            ])
        )
        async with CoderClient(base_url, "admin-tk") as c:
            t = await c.find_template_by_name("windows-dev")
    assert t.id == "t2"


async def test_find_template_by_name_returns_none_when_missing(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/templates").mock(
            return_value=httpx.Response(200, json=[{"id": "t1", "name": "ubuntu-dev"}])
        )
        async with CoderClient(base_url, "admin-tk") as c:
            t = await c.find_template_by_name("nonexistent")
    assert t is None
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/integration/test_coder_client.py::test_list_templates_returns_all -v`
Expected: AttributeError on `list_templates`

- [ ] **Step 3: Implement**

Append to `coder_scaletest/coder/client.py`:

```python
    async def list_templates(self) -> list[Template]:
        data = await self._get("/api/v2/templates")
        return [Template.from_api(t) for t in data]

    async def find_template_by_name(self, name: str) -> Template | None:
        for t in await self.list_templates():
            if t.name == name:
                return t
        return None
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/integration/test_coder_client.py -v`
Expected: 6 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/coder/client.py tests/integration/test_coder_client.py
git commit -m "feat(coder): list_templates + find_template_by_name"
```

---

## Task 11: CoderClient workspace CRUD (create, get, delete, cancel build)

**Files:**
- Modify: `coder_scaletest/coder/client.py`
- Modify: `tests/integration/test_coder_client.py`

The exact endpoints in the Coder REST API as of writing:
- `POST /api/v2/users/{user}/workspaces` — create workspace
- `GET /api/v2/workspaces/{id}` — fetch workspace + latest build
- `DELETE /api/v2/workspaces/{id}` — initiate delete (returns build) — actual API is `POST /api/v2/workspaces/{id}/builds` with `transition: "delete"`
- `PATCH /api/v2/workspacebuilds/{id}/cancel` — cancel a build in flight

**Verify these against the live cluster during the Task 1 spike output. If any path differs, update the implementation here before moving on.**

- [ ] **Step 1: Write the failing tests**

Append to `tests/integration/test_coder_client.py`:

```python
async def test_create_workspace(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.post("/api/v2/users/alice/workspaces").mock(
            return_value=httpx.Response(201, json={
                "id": "w1", "name": "scaletest-alice-0", "owner_name": "alice",
                "latest_build": {"status": "pending"},
            })
        )
        async with CoderClient(base_url, "tk") as c:
            ws = await c.create_workspace(
                username="alice", template_id="t1",
                name="scaletest-alice-0", parameters={"region": "us-west-1"},
            )
    assert ws.id == "w1"
    assert ws.name == "scaletest-alice-0"


async def test_get_workspace(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/workspaces/w1").mock(
            return_value=httpx.Response(200, json={
                "id": "w1", "name": "x", "owner_name": "alice",
                "latest_build": {
                    "status": "running",
                    "resources": [{"agents": [{"id": "a1", "status": "connected"}]}],
                },
            })
        )
        async with CoderClient(base_url, "tk") as c:
            ws = await c.get_workspace("w1")
    assert ws.build_status == "running"
    assert ws.agents[0].id == "a1"


async def test_delete_workspace_initiates_delete_build(base_url):
    with respx.mock(base_url=base_url) as mock:
        route = mock.post("/api/v2/workspaces/w1/builds").mock(
            return_value=httpx.Response(201, json={"id": "b1", "status": "pending"})
        )
        async with CoderClient(base_url, "tk") as c:
            await c.delete_workspace("w1")
    body = route.calls[0].request.read()
    assert b'"transition":"delete"' in body or b'"transition": "delete"' in body


async def test_cancel_build(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.patch("/api/v2/workspacebuilds/b1/cancel").mock(
            return_value=httpx.Response(200, json={})
        )
        async with CoderClient(base_url, "tk") as c:
            await c.cancel_build("b1")
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/integration/test_coder_client.py -v`
Expected: 4 failures (AttributeError on missing methods)

- [ ] **Step 3: Implement**

Append to `coder_scaletest/coder/client.py`:

```python
    async def create_workspace(
        self,
        *,
        username: str,
        template_id: str,
        name: str,
        parameters: dict | None = None,
    ) -> Workspace:
        body = {
            "template_id": template_id,
            "name": name,
            "rich_parameter_values": [
                {"name": k, "value": str(v)} for k, v in (parameters or {}).items()
            ],
        }
        resp = await self._client.post(
            f"/api/v2/users/{username}/workspaces", json=body,
        )
        resp.raise_for_status()
        return Workspace.from_api(resp.json())

    async def get_workspace(self, workspace_id: str) -> Workspace:
        return Workspace.from_api(await self._get(f"/api/v2/workspaces/{workspace_id}"))

    async def delete_workspace(self, workspace_id: str) -> None:
        """Initiate a delete build. Caller is responsible for polling completion."""
        resp = await self._client.post(
            f"/api/v2/workspaces/{workspace_id}/builds",
            json={"transition": "delete"},
        )
        resp.raise_for_status()

    async def cancel_build(self, build_id: str) -> None:
        resp = await self._client.patch(f"/api/v2/workspacebuilds/{build_id}/cancel")
        resp.raise_for_status()
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/integration/test_coder_client.py -v`
Expected: 10 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/coder/client.py tests/integration/test_coder_client.py
git commit -m "feat(coder): workspace CRUD + cancel_build"
```

---

## Task 12: Auth manager — mint and revoke per-user tokens

**Files:**
- Create: `coder_scaletest/coder/auth.py`
- Modify: `coder_scaletest/coder/client.py` (add `mint_user_key`, `revoke_user_key`)
- Test: `tests/integration/test_auth.py`

- [ ] **Step 1: Add the low-level client methods first (with tests)**

Append to `tests/integration/test_coder_client.py`:

```python
async def test_mint_user_key(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.post("/api/v2/users/alice/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid-tokenvalue"})
        )
        async with CoderClient(base_url, "admin-tk") as c:
            key = await c.mint_user_key("alice")
    assert key == "kid-tokenvalue"


async def test_revoke_user_key(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.delete("/api/v2/users/alice/keys/kid").mock(
            return_value=httpx.Response(204)
        )
        async with CoderClient(base_url, "admin-tk") as c:
            await c.revoke_user_key("alice", "kid")
```

Append to `coder_scaletest/coder/client.py`:

```python
    async def mint_user_key(self, username: str) -> str:
        """Mint a session token for `username`. Returns the token string."""
        resp = await self._client.post(f"/api/v2/users/{username}/keys", json={})
        resp.raise_for_status()
        body = resp.json()
        return body["key"]

    async def revoke_user_key(self, username: str, key_id: str) -> None:
        resp = await self._client.delete(f"/api/v2/users/{username}/keys/{key_id}")
        if resp.status_code not in (200, 204, 404):
            resp.raise_for_status()
```

Run client tests: `pytest tests/integration/test_coder_client.py -v` → 12 passed.

- [ ] **Step 2: Write failing auth tests**

Create `tests/integration/test_auth.py`:

```python
import httpx
import pytest
import respx

from coder_scaletest.coder.auth import mint_tokens, revoke_tokens
from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import User


def _user(name): return User(id=name + "-id", username=name, is_admin=False)


async def test_mint_tokens_populates_dict():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        mock.post("/api/v2/users/alice/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid1-tok-alice"})
        )
        mock.post("/api/v2/users/bob/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid2-tok-bob"})
        )
        async with CoderClient(base, "admin") as client:
            tokens = {}
            await mint_tokens(client, [_user("alice"), _user("bob")], tokens)
    assert tokens == {"alice": "kid1-tok-alice", "bob": "kid2-tok-bob"}


async def test_mint_tokens_partial_failure_keeps_what_succeeded():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        mock.post("/api/v2/users/alice/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid-a"})
        )
        mock.post("/api/v2/users/bob/keys").mock(
            return_value=httpx.Response(403, json={"message": "forbidden"})
        )
        async with CoderClient(base, "admin") as client:
            tokens = {}
            with pytest.raises(httpx.HTTPStatusError):
                await mint_tokens(client, [_user("alice"), _user("bob")], tokens)
    assert tokens == {"alice": "kid-a"}


async def test_revoke_tokens_calls_delete_for_each():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        a = mock.delete("/api/v2/users/alice/keys/kid-a").mock(
            return_value=httpx.Response(204)
        )
        b = mock.delete("/api/v2/users/bob/keys/kid-b").mock(
            return_value=httpx.Response(204)
        )
        async with CoderClient(base, "admin") as client:
            await revoke_tokens(client, {"alice": "kid-a-tok", "bob": "kid-b-tok"})
    assert a.called and b.called


async def test_revoke_tolerates_revoke_failures():
    """One bad revoke must not prevent others from running."""
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        mock.delete("/api/v2/users/alice/keys/kid-a").mock(
            return_value=httpx.Response(500, json={"message": "boom"})
        )
        b = mock.delete("/api/v2/users/bob/keys/kid-b").mock(
            return_value=httpx.Response(204)
        )
        async with CoderClient(base, "admin") as client:
            await revoke_tokens(client, {"alice": "kid-a", "bob": "kid-b"})
    assert b.called  # bob still revoked despite alice failing
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `pytest tests/integration/test_auth.py -v`
Expected: ImportError

- [ ] **Step 4: Implement auth manager**

Create `coder_scaletest/coder/auth.py`:

```python
import logging

from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import User

log = logging.getLogger(__name__)


def _split_key(minted: str) -> tuple[str, str]:
    """Coder returns 'key' as 'kid-tok'; we need kid for revocation."""
    if "-" in minted:
        kid, _, _ = minted.partition("-")
        return kid, minted
    return minted, minted


async def mint_tokens(client: CoderClient, users: list[User], out: dict[str, str]) -> None:
    """Mint a per-user session token for each user, writing into `out` as we go.

    `out` is populated incrementally — a partial failure leaves successfully-minted
    tokens in place so they can be revoked in cleanup. The first failure raises.
    """
    for user in users:
        minted = await client.mint_user_key(user.username)
        out[user.username] = minted
        log.info("minted per-user token for %s", user.username)


async def revoke_tokens(client: CoderClient, tokens: dict[str, str]) -> None:
    """Best-effort revocation. Logs but never raises — cleanup must always finish."""
    for username, minted in tokens.items():
        kid, _ = _split_key(minted)
        try:
            await client.revoke_user_key(username, kid)
            log.info("revoked per-user token for %s", username)
        except Exception as e:
            log.warning("failed to revoke token for %s: %s", username, e)
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `pytest tests/integration/test_auth.py -v`
Expected: 4 passed

- [ ] **Step 6: Commit**

```bash
git add coder_scaletest/coder/auth.py coder_scaletest/coder/client.py tests/integration/
git commit -m "feat(coder): mint/revoke per-user tokens with partial-failure semantics"
```

---

## Task 13: Workspace lifecycle helpers (wait_for_ready, cancel_then_delete)

**Files:**
- Create: `coder_scaletest/coder/workspace.py`
- Test: `tests/integration/test_workspace_helpers.py`

- [ ] **Step 1: Write the failing tests**

Create `tests/integration/test_workspace_helpers.py`:

```python
import asyncio
from unittest.mock import AsyncMock

import pytest

from coder_scaletest.coder.models import Agent, Workspace
from coder_scaletest.coder.workspace import wait_for_ready, cancel_then_delete


def _ws(status, agent_status="connected"):
    return Workspace(
        id="w1", name="x", owner="alice", build_status=status,
        agents=[Agent(id="a1", status=agent_status)],
    )


async def test_wait_for_ready_returns_when_running_and_connected():
    client = AsyncMock()
    client.get_workspace.side_effect = [
        _ws("pending", "connecting"),
        _ws("running", "connecting"),
        _ws("running", "connected"),
    ]
    result = await wait_for_ready(client, "w1", timeout=2.0, poll_interval=0.01)
    assert result.build_status == "running"
    assert result.agents[0].status == "connected"


async def test_wait_for_ready_times_out():
    client = AsyncMock()
    client.get_workspace.return_value = _ws("pending", "connecting")
    with pytest.raises(asyncio.TimeoutError):
        await wait_for_ready(client, "w1", timeout=0.1, poll_interval=0.02)


async def test_wait_for_ready_failed_build_raises():
    client = AsyncMock()
    client.get_workspace.return_value = _ws("failed", "disconnected")
    with pytest.raises(RuntimeError, match="failed"):
        await wait_for_ready(client, "w1", timeout=1.0, poll_interval=0.01)


async def test_cancel_then_delete_cancels_in_flight_build():
    client = AsyncMock()
    client.get_workspace.side_effect = [
        Workspace(id="w1", name="x", owner="a", build_status="starting", agents=[]),
        # After cancel, build settles to "canceled"
        Workspace(id="w1", name="x", owner="a", build_status="canceled", agents=[]),
    ]
    # Wire latest_build.id for cancel - need richer mock
    client.get_workspace.side_effect = None
    client.get_workspace.return_value = Workspace(
        id="w1", name="x", owner="a", build_status="canceled", agents=[],
    )
    await cancel_then_delete(client, "w1", build_id_for_cancel="b1", timeout=1.0)
    client.cancel_build.assert_awaited_once_with("b1")
    client.delete_workspace.assert_awaited_once_with("w1")
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/integration/test_workspace_helpers.py -v`
Expected: ImportError

- [ ] **Step 3: Implement helpers**

Create `coder_scaletest/coder/workspace.py`:

```python
import asyncio
import logging

from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import Workspace

log = logging.getLogger(__name__)

TERMINAL_FAILED = {"failed", "canceled"}
IN_FLIGHT = {"pending", "starting", "stopping", "deleting"}


async def wait_for_ready(
    client: CoderClient, workspace_id: str, *, timeout: float, poll_interval: float = 1.0,
) -> Workspace:
    """Poll until build_status == 'running' and every agent is 'connected'.

    Raises asyncio.TimeoutError on timeout. Raises RuntimeError if build enters
    a terminal failure state ('failed' or 'canceled').
    """
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        ws = await client.get_workspace(workspace_id)
        if ws.build_status in TERMINAL_FAILED:
            raise RuntimeError(
                f"workspace {workspace_id} build {ws.build_status}"
            )
        if ws.build_status == "running" and ws.agents and all(
            a.status == "connected" for a in ws.agents
        ):
            return ws
        if asyncio.get_event_loop().time() >= deadline:
            raise asyncio.TimeoutError(
                f"workspace {workspace_id} not ready within {timeout}s "
                f"(last status: {ws.build_status})"
            )
        await asyncio.sleep(poll_interval)


async def cancel_then_delete(
    client: CoderClient, workspace_id: str, *, build_id_for_cancel: str | None = None,
    timeout: float = 60.0, poll_interval: float = 1.0,
) -> None:
    """Cancel any in-flight build, then issue delete. Used by s6_cleanup
    when a workspace is in a transitional state (Coder rejects deletes against
    in-flight builds)."""
    if build_id_for_cancel:
        try:
            await client.cancel_build(build_id_for_cancel)
        except Exception as e:
            log.warning("cancel_build %s failed: %s", build_id_for_cancel, e)
    await client.delete_workspace(workspace_id)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/integration/test_workspace_helpers.py -v`
Expected: 4 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/coder/workspace.py tests/integration/test_workspace_helpers.py
git commit -m "feat(coder): wait_for_ready and cancel_then_delete helpers"
```

---

## Task 14: Stage base types (AttemptRecord, StageResult, Stage protocol)

**Files:**
- Create: `coder_scaletest/stages/base.py`
- Test: `tests/unit/test_attempt_record.py`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/test_attempt_record.py`:

```python
import time

from coder_scaletest.stages.base import AttemptRecord, StageResult, aggregate


def test_attempt_record_to_dict():
    rec = AttemptRecord(
        stage="s2_ssh", user="alice", workspace="w1",
        started_at=1700000000.0, duration_ms=42.5, status="ok", error=None,
        extra={"connect_ms": 10},
    )
    d = rec.to_dict()
    assert d["stage"] == "s2_ssh"
    assert d["user"] == "alice"
    assert d["workspace"] == "w1"
    assert d["status"] == "ok"
    assert d["extra"]["connect_ms"] == 10


def test_aggregate_counts_status():
    records = [
        AttemptRecord(stage="x", user="a", workspace=None, started_at=0, duration_ms=1,
                      status="ok", error=None),
        AttemptRecord(stage="x", user="b", workspace=None, started_at=0, duration_ms=1,
                      status="ok", error=None),
        AttemptRecord(stage="x", user="c", workspace=None, started_at=0, duration_ms=1,
                      status="error", error="boom"),
        AttemptRecord(stage="x", user="d", workspace=None, started_at=0, duration_ms=1,
                      status="timeout", error="took too long"),
    ]
    res = aggregate("x", records, started_at=100.0, ended_at=110.0)
    assert isinstance(res, StageResult)
    assert res.attempts == 4
    assert res.ok == 2
    assert res.errors == 1
    assert res.timeouts == 1
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/unit/test_attempt_record.py -v`
Expected: ImportError

- [ ] **Step 3: Implement base**

Create `coder_scaletest/stages/base.py`:

```python
from dataclasses import dataclass, field, asdict
from typing import Protocol


@dataclass
class AttemptRecord:
    stage: str
    user: str
    workspace: str | None
    started_at: float
    duration_ms: float
    status: str  # "ok" | "error" | "timeout"
    error: str | None
    extra: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class StageResult:
    stage_id: str
    started_at: float
    ended_at: float
    attempts: int
    ok: int
    errors: int
    timeouts: int
    extra: dict = field(default_factory=dict)


def aggregate(stage_id: str, records: list[AttemptRecord], *,
              started_at: float, ended_at: float, extra: dict | None = None) -> StageResult:
    return StageResult(
        stage_id=stage_id,
        started_at=started_at,
        ended_at=ended_at,
        attempts=len(records),
        ok=sum(1 for r in records if r.status == "ok"),
        errors=sum(1 for r in records if r.status == "error"),
        timeouts=sum(1 for r in records if r.status == "timeout"),
        extra=extra or {},
    )


class Stage(Protocol):
    id: str

    async def run(self, ctx) -> StageResult: ...   # noqa: D
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_attempt_record.py -v`
Expected: 2 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/base.py tests/unit/test_attempt_record.py
git commit -m "feat(stages): base types for AttemptRecord, StageResult, Stage"
```

---

## Task 15: RunContext

**Files:**
- Create: `coder_scaletest/context.py`

No test for this — it's a pure data container. Used by every later task.

- [ ] **Step 1: Implement RunContext**

Create `coder_scaletest/context.py`:

```python
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import User, Workspace
from coder_scaletest.config import Config
from coder_scaletest.stages.base import StageResult


@dataclass
class RunContext:
    """All shared state for a single run. Stages mutate it incrementally."""
    config: Config
    client: CoderClient
    output_dir: Path
    run_id: str = field(
        default_factory=lambda: datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    template_id: str = ""               # populated after template lookup
    users: list[User] = field(default_factory=list)
    user_tokens: dict[str, str] = field(default_factory=dict)
    workspaces: list[Workspace] = field(default_factory=list)
    stage_results: dict[str, StageResult] = field(default_factory=dict)
    started_at: float = 0.0
```

- [ ] **Step 2: Verify import works**

```bash
python -c "from coder_scaletest.context import RunContext; print('ok')"
```

Expected: `ok`

- [ ] **Step 3: Commit**

```bash
git add coder_scaletest/context.py
git commit -m "feat(context): RunContext shared mutable state"
```

---

## Task 16: Stage 0 — select_users

**Files:**
- Create: `coder_scaletest/stages/s0_select_users.py`
- Test: `tests/stages/test_s0_select_users.py`

- [ ] **Step 1: Write the failing test**

Create `tests/stages/test_s0_select_users.py`:

```python
from unittest.mock import AsyncMock, MagicMock

import pytest

from coder_scaletest.coder.models import User
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s0_select_users


def _ctx(tmp_path, count=2, filter_regex=None, exclude_admins=True, selection="first"):
    cfg = Config(
        coder=CoderCfg(url="https://x", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=count, filter_regex=filter_regex,
                       exclude_admins=exclude_admins, selection=selection),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(), stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(), stage_dashboard=StageDashboardCfg(),
    )
    client = MagicMock()
    client.list_users = AsyncMock()
    return RunContext(config=cfg, client=client, output_dir=tmp_path)


async def test_picks_first_n_after_filter(tmp_path):
    ctx = _ctx(tmp_path, count=2, filter_regex="^load-")
    ctx.client.list_users.return_value = [
        User("1", "alice", False),
        User("2", "load-test-1", False),
        User("3", "load-test-2", False),
        User("4", "load-test-3", False),
    ]
    result = await s0_select_users.run(ctx)
    assert [u.username for u in ctx.users] == ["load-test-1", "load-test-2"]
    assert result.attempts == 2
    assert result.ok == 2


async def test_excludes_admins_when_set(tmp_path):
    ctx = _ctx(tmp_path, count=2, exclude_admins=True)
    ctx.client.list_users.return_value = [
        User("1", "root", True),
        User("2", "admin2", True),
        User("3", "alice", False),
        User("4", "bob", False),
    ]
    await s0_select_users.run(ctx)
    assert [u.username for u in ctx.users] == ["alice", "bob"]


async def test_fails_fast_when_too_few_users(tmp_path):
    ctx = _ctx(tmp_path, count=5)
    ctx.client.list_users.return_value = [User("1", "alice", False)]
    with pytest.raises(RuntimeError, match="not enough"):
        await s0_select_users.run(ctx)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s0_select_users.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 0**

Create `coder_scaletest/stages/s0_select_users.py`:

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/stages/test_s0_select_users.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s0_select_users.py tests/stages/test_s0_select_users.py
git commit -m "feat(stages): s0_select_users with filter, exclude-admins, fail-fast"
```

---

## Task 17: Stage 1 — provision workspaces (with in_flight_file + append-before-poll)

**Files:**
- Create: `coder_scaletest/stages/s1_provision.py`
- Test: `tests/stages/test_s1_provision.py`

- [ ] **Step 1: Write the failing test**

Create `tests/stages/test_s1_provision.py`:

```python
import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from coder_scaletest.coder.models import Agent, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s1_provision


def _ws(idx, status="running"):
    return Workspace(
        id=f"w{idx}", name=f"ws-{idx}", owner="alice", build_status=status,
        agents=[Agent(id=f"a{idx}", status="connected")],
    )


def _ctx(tmp_path, per_user=2, build_concurrency=2):
    cfg = Config(
        coder=CoderCfg(url="https://x", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=2),
        workspaces=WorkspacesCfg(
            template_name="t", per_user=per_user,
            build_concurrency=build_concurrency, ready_timeout_seconds=10,
            in_flight_file=str(tmp_path / "in-flight.jsonl"),
        ),
        stages=StagesCfg(), stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(), stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    client = MagicMock()
    client.create_workspace = AsyncMock()
    client.get_workspace = AsyncMock()
    ctx = RunContext(config=cfg, client=client, output_dir=tmp_path)
    ctx.template_id = "tid-1"
    ctx.users = [User("u1", "alice", False), User("u2", "bob", False)]
    return ctx


async def test_creates_workspaces_and_appends_to_ctx(tmp_path):
    ctx = _ctx(tmp_path)
    ws_responses = [_ws(i) for i in range(4)]
    ctx.client.create_workspace.side_effect = ws_responses
    ctx.client.get_workspace.side_effect = lambda wid: next(
        w for w in ws_responses if w.id == wid
    )

    result = await s1_provision.run(ctx)
    assert len(ctx.workspaces) == 4
    assert result.attempts == 4
    assert result.ok == 4
    assert result.extra["requested"] == 4
    assert result.extra["created"] == 4
    assert result.extra["ready"] == 4


async def test_writes_in_flight_file_before_polling(tmp_path):
    """The order matters: append to file before any polling can fail."""
    ctx = _ctx(tmp_path, per_user=1)
    created = [_ws(0), _ws(1)]
    ctx.client.create_workspace.side_effect = created
    ctx.client.get_workspace.side_effect = lambda wid: next(
        w for w in created if w.id == wid
    )

    await s1_provision.run(ctx)

    in_flight = (tmp_path / "in-flight.jsonl").read_text().splitlines()
    assert len(in_flight) == 2
    ids = {json.loads(line)["workspace_id"] for line in in_flight}
    assert ids == {"w0", "w1"}


async def test_partial_failure_leaves_created_in_ctx(tmp_path):
    """If create succeeds for w0/w1 but raises on w2, ctx.workspaces and
    in_flight_file must contain both w0 and w1."""
    ctx = _ctx(tmp_path, per_user=2, build_concurrency=1)
    success = [_ws(0), _ws(1)]
    ctx.client.create_workspace.side_effect = [
        success[0], success[1],
        Exception("quota exceeded"),
        Exception("quota exceeded"),
    ]
    ctx.client.get_workspace.side_effect = lambda wid: next(
        w for w in success if w.id == wid
    )

    result = await s1_provision.run(ctx)
    assert len(ctx.workspaces) == 2
    assert {w.id for w in ctx.workspaces} == {"w0", "w1"}
    assert result.extra["requested"] == 4
    assert result.extra["created"] == 2

    in_flight = (tmp_path / "in-flight.jsonl").read_text().splitlines()
    assert len(in_flight) == 2


async def test_workspace_name_contains_run_id(tmp_path):
    ctx = _ctx(tmp_path, per_user=1)
    ctx.run_id = "20260505T120000Z"
    ws = _ws(0)
    ctx.client.create_workspace.return_value = ws
    ctx.client.get_workspace.return_value = ws

    await s1_provision.run(ctx)

    call = ctx.client.create_workspace.call_args
    assert "20260505T120000Z" in call.kwargs["name"]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s1_provision.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 1**

Create `coder_scaletest/stages/s1_provision.py`:

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/stages/test_s1_provision.py -v`
Expected: 4 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s1_provision.py tests/stages/test_s1_provision.py
git commit -m "feat(stages): s1_provision with in_flight_file and partial-failure semantics"
```

---

## Task 18: Stage 6 — cleanup (and orphan-recovery helper)

**Files:**
- Create: `coder_scaletest/stages/s6_cleanup.py`
- Test: `tests/stages/test_s6_cleanup.py`

- [ ] **Step 1: Write the failing tests**

Create `tests/stages/test_s6_cleanup.py`:

```python
import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from coder_scaletest.coder.models import Agent, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s6_cleanup


def _ctx(tmp_path):
    in_flight = tmp_path / "in-flight.jsonl"
    cfg = Config(
        coder=CoderCfg(url="https://x", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(
            template_name="t", build_concurrency=2, ready_timeout_seconds=2,
            in_flight_file=str(in_flight),
        ),
        stages=StagesCfg(), stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(), stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    client = MagicMock()
    client.delete_workspace = AsyncMock()
    client.get_workspace = AsyncMock()
    ctx = RunContext(config=cfg, client=client, output_dir=tmp_path)
    return ctx


def _ws(i, status="stopped"):
    return Workspace(id=f"w{i}", name=f"x{i}", owner="a",
                     build_status=status, agents=[Agent(id=f"a{i}", status="disconnected")])


async def test_deletes_all_workspaces_in_ctx(tmp_path):
    ctx = _ctx(tmp_path)
    ctx.workspaces = [_ws(0), _ws(1), _ws(2)]
    # After delete request, get_workspace returns "deleted" status
    ctx.client.get_workspace.return_value = Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    )
    Path(ctx.config.workspaces.in_flight_file).write_text(
        '{"workspace_id":"w0"}\n{"workspace_id":"w1"}\n{"workspace_id":"w2"}\n'
    )

    await s6_cleanup.run(ctx)

    assert ctx.client.delete_workspace.await_count == 3
    # File truncated on success
    assert Path(ctx.config.workspaces.in_flight_file).read_text() == ""


async def test_keeps_in_flight_file_when_a_delete_fails(tmp_path):
    ctx = _ctx(tmp_path)
    ctx.workspaces = [_ws(0), _ws(1)]
    ctx.client.delete_workspace.side_effect = [None, Exception("nope")]
    ctx.client.get_workspace.return_value = Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    )
    Path(ctx.config.workspaces.in_flight_file).write_text(
        '{"workspace_id":"w0"}\n{"workspace_id":"w1"}\n'
    )

    await s6_cleanup.run(ctx)

    # File NOT truncated — operator can retry with --cleanup-orphans
    assert Path(ctx.config.workspaces.in_flight_file).read_text() != ""


async def test_run_orphans_deletes_from_file(tmp_path):
    """Recovery mode: read JSONL, delete each ID, truncate."""
    in_flight = tmp_path / "orphans.jsonl"
    in_flight.write_text(
        '{"workspace_id":"orphan-1","user":"a","name":"x"}\n'
        '{"workspace_id":"orphan-2","user":"b","name":"y"}\n'
    )
    client = MagicMock()
    client.delete_workspace = AsyncMock()
    client.get_workspace = AsyncMock(return_value=Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    ))

    await s6_cleanup.run_orphans(client, in_flight, build_concurrency=2,
                                 ready_timeout_seconds=2)

    assert client.delete_workspace.await_count == 2
    assert in_flight.read_text() == ""
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s6_cleanup.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 6**

Create `coder_scaletest/stages/s6_cleanup.py`:

```python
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
            # Workspace gone (404) is success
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/stages/test_s6_cleanup.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s6_cleanup.py tests/stages/test_s6_cleanup.py
git commit -m "feat(stages): s6_cleanup with file truncation and orphan recovery mode"
```

---

## Task 19: Stage 2 — SSH echo

**Files:**
- Create: `coder_scaletest/stages/s2_ssh.py`
- Test: `tests/stages/test_s2_ssh.py`

The exact SSH proxy URL pattern needs to be confirmed against the live Coder cluster (it's typically `wss://<coder>/api/v2/workspaceagents/<agent_id>/coordinate` or via a `coder ssh` tunnel). For TDD, the stage is structured around a small `_ssh_echo(host, port, token, agent_id, payload)` helper that the test mocks at the boundary. Plug the verified URL into that helper before running smoke tests.

- [ ] **Step 1: Write the failing test**

Create `tests/stages/test_s2_ssh.py`:

```python
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s2_ssh


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(concurrency=2, echo_payload_bytes=8, timeout_seconds=2),
        stage_web_terminal=StageEchoCfg(), stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False), User("u2", "bob", False)]
    ctx.user_tokens = {"alice": "tk-alice", "bob": "tk-bob"}
    ctx.workspaces = [
        Workspace(id="w1", name="x", owner="alice", build_status="running",
                  agents=[Agent(id="a1", status="connected")]),
        Workspace(id="w2", name="y", owner="bob", build_status="running",
                  agents=[Agent(id="a2", status="connected")]),
    ]
    return ctx


async def test_ssh_echo_success(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(side_effect=lambda **k: k["payload"])):
        result = await s2_ssh.run(ctx)
    assert result.attempts == 2
    assert result.ok == 2
    assert result.errors == 0


async def test_ssh_echo_mismatch_recorded_as_error(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(return_value="WRONG")):
        result = await s2_ssh.run(ctx)
    assert result.errors == 2


async def test_ssh_echo_timeout_recorded(tmp_path):
    import asyncio
    ctx = _ctx(tmp_path)
    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(side_effect=asyncio.TimeoutError())):
        result = await s2_ssh.run(ctx)
    assert result.timeouts == 2


async def test_payload_is_alphanumeric_only(tmp_path):
    """Spec: payload must be [A-Za-z0-9] to avoid breaking shell echo."""
    ctx = _ctx(tmp_path)
    captured = []

    async def capture(**kwargs):
        captured.append(kwargs["payload"])
        return kwargs["payload"]

    with patch.object(s2_ssh, "_ssh_echo", new=AsyncMock(side_effect=capture)):
        await s2_ssh.run(ctx)

    for p in captured:
        assert p.isalnum(), f"payload {p!r} contains non-alnum chars"
        assert len(p) == ctx.config.stage_ssh.echo_payload_bytes
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s2_ssh.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 2**

Create `coder_scaletest/stages/s2_ssh.py`:

```python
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

    The exact connection mechanics depend on the Coder version. As of writing,
    the standard approach is to use the workspace agent's coordination endpoint
    via asyncssh's SOCKS/tunnel support, with the per-user session token as
    the SSH password. Verify the URL pattern against the live cluster (Task 1
    spike) and adjust this function before running smoke tests.

    Below is the structural shape — the actual `asyncssh.connect` arguments must
    be filled in based on the verified cluster URL.
    """
    # NOTE for implementer: this is the integration point with the Coder SSH
    # proxy. Stub structure:
    async with asyncio.timeout(timeout):
        async with asyncssh.connect(
            host=coder_url.removeprefix("https://").removeprefix("http://"),
            username="coder",                           # Coder convention
            password=token,                             # per-user session token
            known_hosts=None,
            client_keys=None,
            # extra args for agent routing (e.g., proxy_command, options) go here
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
                            started_at=t0,
                            duration_ms=(time.time() - t0) * 1000,
                            status="ok", error=None,
                            extra={"bytes_sent": len(payload),
                                   "bytes_received": len(out)},
                        )
                    else:
                        rec = AttemptRecord(
                            stage=ID, user=workspace.owner, workspace=workspace.id,
                            started_at=t0,
                            duration_ms=(time.time() - t0) * 1000,
                            status="error",
                            error=f"echo mismatch: sent={payload!r} got={out!r}",
                        )
                except asyncio.TimeoutError as e:
                    rec = AttemptRecord(
                        stage=ID, user=workspace.owner, workspace=workspace.id,
                        started_at=t0,
                        duration_ms=(time.time() - t0) * 1000,
                        status="timeout", error=str(e) or "timeout",
                    )
                except Exception as e:
                    rec = AttemptRecord(
                        stage=ID, user=workspace.owner, workspace=workspace.id,
                        started_at=t0,
                        duration_ms=(time.time() - t0) * 1000,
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/stages/test_s2_ssh.py -v`
Expected: 4 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s2_ssh.py tests/stages/test_s2_ssh.py
git commit -m "feat(stages): s2_ssh echo round-trip with alphanumeric payload"
```

---

## Task 20: Stage 3 — web terminal (PTY WebSocket)

**Files:**
- Create: `coder_scaletest/stages/s3_web_terminal.py`
- Test: `tests/stages/test_s3_web_terminal.py`

Pattern mirrors stage 2 — small `_pty_echo` helper at the boundary, mocked in tests. The exact WebSocket URL (`/api/v2/workspaceagents/{id}/pty`) must be verified against the live Coder.

- [ ] **Step 1: Write the failing test**

Create `tests/stages/test_s3_web_terminal.py`:

```python
import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s3_web_terminal


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(concurrency=2, echo_payload_bytes=8,
                                         timeout_seconds=2),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False)]
    ctx.user_tokens = {"alice": "tk-alice"}
    ctx.workspaces = [
        Workspace(id="w1", name="x", owner="alice", build_status="running",
                  agents=[Agent(id="a1", status="connected")]),
    ]
    return ctx


async def test_pty_echo_success(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s3_web_terminal, "_pty_echo",
                      new=AsyncMock(side_effect=lambda **k: k["payload"])):
        result = await s3_web_terminal.run(ctx)
    assert result.attempts == 1
    assert result.ok == 1


async def test_pty_echo_timeout(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s3_web_terminal, "_pty_echo",
                      new=AsyncMock(side_effect=asyncio.TimeoutError())):
        result = await s3_web_terminal.run(ctx)
    assert result.timeouts == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s3_web_terminal.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 3**

Create `coder_scaletest/stages/s3_web_terminal.py`:

```python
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
    """Translate https://coder.example.com → wss://coder.example.com/api/v2/workspaceagents/{id}/pty
    Verify path against the live Coder version (see Task 1 spike output)."""
    p = urlparse(coder_url)
    scheme = "wss" if p.scheme == "https" else "ws"
    return f"{scheme}://{p.netloc}/api/v2/workspaceagents/{agent_id}/pty"


async def _pty_echo(*, coder_url: str, agent_id: str, token: str, payload: str,
                    timeout: float) -> str:
    """Open the agent's PTY WebSocket, send `echo <payload>\\n`, accumulate frames
    until the payload appears in the output, return the matched substring."""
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
                    started_at=t0,
                    duration_ms=(time.time() - t0) * 1000,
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/stages/test_s3_web_terminal.py -v`
Expected: 2 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s3_web_terminal.py tests/stages/test_s3_web_terminal.py
git commit -m "feat(stages): s3_web_terminal PTY WebSocket echo"
```

---

## Task 21: Stage 4 — workspace app traffic (TCP echo via app proxy)

**Files:**
- Create: `coder_scaletest/stages/s4_app_traffic.py`
- Test: `tests/stages/test_s4_app_traffic.py`

Same pattern. The app proxy WebSocket URL needs verification against the live Coder version.

- [ ] **Step 1: Write the failing test**

Create `tests/stages/test_s4_app_traffic.py`:

```python
import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, App, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s4_app_traffic


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(), stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(app_slug="tcp-echo", concurrency=2,
                                       echo_payload_bytes=8, timeout_seconds=2),
        stage_dashboard=StageDashboardCfg(),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False)]
    ctx.user_tokens = {"alice": "tk-alice"}
    ctx.workspaces = [
        Workspace(id="w1", name="x", owner="alice", build_status="running",
                  agents=[Agent(id="a1", status="connected",
                                apps=[App(id="ap1", slug="tcp-echo")])]),
    ]
    return ctx


async def test_app_round_trip_success(tmp_path):
    ctx = _ctx(tmp_path)
    with patch.object(s4_app_traffic, "_app_echo",
                      new=AsyncMock(side_effect=lambda **k: k["payload"])):
        result = await s4_app_traffic.run(ctx)
    assert result.ok == 1


async def test_missing_app_slug_recorded_as_error(tmp_path):
    ctx = _ctx(tmp_path)
    # Remove the app from the agent
    ctx.workspaces[0].agents[0].apps = []
    result = await s4_app_traffic.run(ctx)
    assert result.errors == 1
    assert result.ok == 0
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s4_app_traffic.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 4**

Create `coder_scaletest/stages/s4_app_traffic.py`:

```python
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

ID = "s4_app_traffic"
log = logging.getLogger(ID)

ALPHANUM = string.ascii_letters + string.digits


def _make_payload(n: int) -> str:
    return "".join(secrets.choice(ALPHANUM) for _ in range(n))


def _app_url(coder_url: str, agent_id: str, app_slug: str) -> str:
    """wss://<coder>/api/v2/workspaceagents/{agent_id}/applications/{slug}
    Verify exact path against the live Coder cluster."""
    p = urlparse(coder_url)
    scheme = "wss" if p.scheme == "https" else "ws"
    return f"{scheme}://{p.netloc}/api/v2/workspaceagents/{agent_id}/applications/{app_slug}"


async def _app_echo(*, coder_url: str, agent_id: str, app_slug: str, token: str,
                    payload: str, timeout: float) -> str:
    url = _app_url(coder_url, agent_id, app_slug)
    async with asyncio.timeout(timeout):
        async with websockets.connect(
            url, additional_headers={"Coder-Session-Token": token},
        ) as ws:
            await ws.send(payload.encode())
            buf = b""
            while len(buf) < len(payload):
                chunk = await ws.recv()
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                buf += chunk
            return buf[: len(payload)].decode()


async def run(ctx: RunContext):
    cfg = ctx.config.stage_app_traffic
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
                agent = workspace.agents[0] if workspace.agents else None
                if agent is None or not any(a.slug == cfg.app_slug for a in agent.apps):
                    rec = AttemptRecord(
                        stage=ID, user=workspace.owner, workspace=workspace.id,
                        started_at=t0,
                        duration_ms=(time.time() - t0) * 1000,
                        status="error",
                        error=f"app slug {cfg.app_slug!r} not present on agent",
                    )
                    async with records_lock:
                        records.append(rec)
                        await w.write(rec.to_dict())
                    continue
                try:
                    out = await _app_echo(
                        coder_url=ctx.config.coder.url, agent_id=agent.id,
                        app_slug=cfg.app_slug, token=token, payload=payload,
                        timeout=cfg.timeout_seconds,
                    )
                    status = "ok" if out == payload else "error"
                    err = None if status == "ok" else f"echo mismatch: got {out!r}"
                except asyncio.TimeoutError as e:
                    status, err = "timeout", str(e) or "timeout"
                except Exception as e:
                    status, err = "error", f"{type(e).__name__}: {e}"
                rec = AttemptRecord(
                    stage=ID, user=workspace.owner, workspace=workspace.id,
                    started_at=t0,
                    duration_ms=(time.time() - t0) * 1000,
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/stages/test_s4_app_traffic.py -v`
Expected: 2 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s4_app_traffic.py tests/stages/test_s4_app_traffic.py
git commit -m "feat(stages): s4_app_traffic TCP echo via app proxy"
```

---

## Task 22: Stage 5 — dashboard (Playwright load-only)

**Files:**
- Create: `coder_scaletest/stages/s5_dashboard.py`
- Test: `tests/stages/test_s5_dashboard.py`

- [ ] **Step 1: Write the failing test**

Create `tests/stages/test_s5_dashboard.py`:

```python
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import User
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg,
)
from coder_scaletest.context import RunContext
from coder_scaletest.stages import s5_dashboard


def _ctx(tmp_path):
    cfg = Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(),
        users=UsersCfg(count=1),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(),
        stage_ssh=StageEchoCfg(), stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(concurrency=2,
                                          page_load_timeout_seconds=2,
                                          ready_selector=".x"),
    )
    ctx = RunContext(config=cfg, client=MagicMock(), output_dir=tmp_path)
    ctx.users = [User("u1", "alice", False), User("u2", "bob", False)]
    ctx.user_tokens = {"alice": "tk-alice", "bob": "tk-bob"}
    return ctx


@pytest.fixture
def fake_playwright(monkeypatch):
    """Stub async_playwright + browser.launch so unit tests don't need Chromium installed."""
    fake_browser = MagicMock()
    fake_browser.close = AsyncMock()

    fake_pw = MagicMock()
    fake_pw.chromium.launch = AsyncMock(return_value=fake_browser)

    fake_ctx_mgr = MagicMock()
    fake_ctx_mgr.__aenter__ = AsyncMock(return_value=fake_pw)
    fake_ctx_mgr.__aexit__ = AsyncMock(return_value=None)

    monkeypatch.setattr("coder_scaletest.stages.s5_dashboard.async_playwright",
                        lambda: fake_ctx_mgr)
    return fake_browser


async def test_dashboard_loads_per_user(tmp_path, fake_playwright):
    ctx = _ctx(tmp_path)
    with patch.object(s5_dashboard, "_load_dashboard_for_user",
                      new=AsyncMock(return_value=42.0)):
        result = await s5_dashboard.run(ctx)
    assert result.attempts == 2
    assert result.ok == 2


async def test_dashboard_per_user_failure_isolated(tmp_path, fake_playwright):
    ctx = _ctx(tmp_path)
    calls = [0]

    async def half_fail(**kwargs):
        calls[0] += 1
        if calls[0] == 1:
            raise RuntimeError("playwright crashed")
        return 100.0

    with patch.object(s5_dashboard, "_load_dashboard_for_user",
                      new=AsyncMock(side_effect=half_fail)):
        result = await s5_dashboard.run(ctx)
    assert result.errors == 1
    assert result.ok == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/stages/test_s5_dashboard.py -v`
Expected: ImportError

- [ ] **Step 3: Implement stage 5**

Create `coder_scaletest/stages/s5_dashboard.py`:

```python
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
                            started_at=t0,
                            duration_ms=(time.time() - t0) * 1000,
                            status="ok", error=None,
                            extra={"time_to_ready_ms": ttr},
                        )
                    except Exception as e:
                        rec = AttemptRecord(
                            stage=ID, user=user.username, workspace=None,
                            started_at=t0,
                            duration_ms=(time.time() - t0) * 1000,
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
```

Note: the test patches `_load_dashboard_for_user`, which lets the unit tests bypass Playwright entirely. The default skip-when-no-browser-installed behavior is handled by Playwright at runtime.

- [ ] **Step 4: Run tests to verify they pass**

Install Playwright browser (one-time setup for the test machine):

```bash
playwright install chromium
```

Run: `pytest tests/stages/test_s5_dashboard.py -v`
Expected: 2 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/stages/s5_dashboard.py tests/stages/test_s5_dashboard.py
git commit -m "feat(stages): s5_dashboard load-only via Playwright"
```

---

## Task 23: Runner orchestration (try/finally + exit code)

**Files:**
- Create: `coder_scaletest/runner.py`
- Test: `tests/integration/test_runner.py`

This is the most important test file in the project — it proves the cleanup-on-exception contract from spec §10.

- [ ] **Step 1: Write the failing tests**

Create `tests/integration/test_runner.py`:

```python
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coder_scaletest.coder.models import Agent, Template, User, Workspace
from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg, validate_config_local,
)
from coder_scaletest import runner


def _config(tmp_path, enabled=("s2_ssh",)):
    return Config(
        coder=CoderCfg(url="https://coder.test", admin_token="admin"),
        run=RunCfg(log_file=str(tmp_path / "run.log"),
                   results_dir=str(tmp_path / "results")),
        users=UsersCfg(count=2),
        workspaces=WorkspacesCfg(
            template_name="t", per_user=2, build_concurrency=2,
            ready_timeout_seconds=2,
            in_flight_file=str(tmp_path / "in-flight.jsonl"),
        ),
        stages=StagesCfg(enabled=list(enabled)),
        stage_ssh=StageEchoCfg(concurrency=2, timeout_seconds=2),
        stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(concurrency=1),
    )


def _patch_client(monkeypatch, *, list_users, list_templates, create_workspace,
                  get_workspace, delete_workspace, mint_user_key, revoke_user_key):
    """Patch CoderClient construction to return a MagicMock with given AsyncMocks."""
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    client.aclose = AsyncMock()
    client.list_users = list_users
    client.list_templates = list_templates
    client.find_template_by_name = AsyncMock(side_effect=lambda name: next(
        (t for t in await_value(list_templates) if t.name == name), None
    ))
    client.create_workspace = create_workspace
    client.get_workspace = get_workspace
    client.delete_workspace = delete_workspace
    client.cancel_build = AsyncMock()
    client.mint_user_key = mint_user_key
    client.revoke_user_key = revoke_user_key
    monkeypatch.setattr("coder_scaletest.runner.CoderClient",
                        MagicMock(return_value=client))
    return client


async def await_value(asyncmock):
    return await asyncmock()


def _ws(i, status="running"):
    return Workspace(id=f"w{i}", name=f"x{i}", owner=f"u{i % 2}",
                     build_status=status,
                     agents=[Agent(id=f"a{i}", status="connected")])


async def test_cleanup_runs_when_stage_3_raises(tmp_path, monkeypatch):
    """The whole point of the design: even if a stage explodes, cleanup deletes
    every workspace that was provisioned, and summary is written."""
    cfg = _config(tmp_path, enabled=("s2_ssh",))
    workspaces = [_ws(0), _ws(1), _ws(2), _ws(3)]
    list_users = AsyncMock(return_value=[User("u0", "u0", False), User("u1", "u1", False)])
    list_templates = AsyncMock(return_value=[Template("tid", "t")])
    create_ws = AsyncMock(side_effect=workspaces)
    get_ws = AsyncMock(side_effect=lambda wid: next(w for w in workspaces if w.id == wid))
    delete_ws = AsyncMock()
    mint = AsyncMock(side_effect=["k0-tok", "k1-tok"])
    revoke = AsyncMock()

    _patch_client(monkeypatch, list_users=list_users, list_templates=list_templates,
                  create_workspace=create_ws, get_workspace=get_ws,
                  delete_workspace=delete_ws, mint_user_key=mint, revoke_user_key=revoke)

    # After delete, get_workspace returns deleted
    async def get_ws_with_deleted(wid):
        if delete_ws.await_count > 0:
            return Workspace(id=wid, name="x", owner="u",
                             build_status="deleted", agents=[])
        return next(w for w in workspaces if w.id == wid)
    get_ws.side_effect = get_ws_with_deleted

    # Force stage 2 (s2_ssh) to raise
    with patch("coder_scaletest.stages.s2_ssh.run",
               new=AsyncMock(side_effect=RuntimeError("simulated stage crash"))):
        exit_code = await runner.run(cfg)

    # Cleanup must have run for all 4 workspaces
    assert delete_ws.await_count == 4
    # Tokens revoked
    assert revoke.await_count == 2
    # Summary written
    assert (Path(cfg.run.results_dir) / "summary.json").exists()
    # Non-zero exit because s2_ssh failed
    assert exit_code != 0


async def test_cleanup_handles_partial_provision(tmp_path, monkeypatch):
    """If s1_provision creates 2 then crashes on the 3rd, cleanup must still
    delete the 2 that were created."""
    cfg = _config(tmp_path, enabled=())  # skip stages 2-5; just provision then cleanup
    succeeded = [_ws(0), _ws(1)]
    list_users = AsyncMock(return_value=[
        User("u0", "u0", False), User("u1", "u1", False),
    ])
    list_templates = AsyncMock(return_value=[Template("tid", "t")])
    # 4 workspaces requested (2 users * per_user=2); first 2 succeed, rest fail
    create_ws = AsyncMock(side_effect=[
        succeeded[0], succeeded[1],
        Exception("quota"), Exception("quota"),
    ])

    deleted = []

    async def get_ws(wid):
        if wid in deleted:
            return Workspace(id=wid, name="x", owner="u",
                             build_status="deleted", agents=[])
        return next(w for w in succeeded if w.id == wid)

    async def delete_ws(wid):
        deleted.append(wid)

    _patch_client(monkeypatch, list_users=list_users, list_templates=list_templates,
                  create_workspace=create_ws, get_workspace=AsyncMock(side_effect=get_ws),
                  delete_workspace=AsyncMock(side_effect=delete_ws),
                  mint_user_key=AsyncMock(side_effect=["k0", "k1"]),
                  revoke_user_key=AsyncMock())

    await runner.run(cfg)

    assert sorted(deleted) == ["w0", "w1"]


async def test_summary_written_with_redacted_token(tmp_path, monkeypatch):
    cfg = _config(tmp_path, enabled=())
    list_users = AsyncMock(return_value=[
        User("u0", "u0", False), User("u1", "u1", False),
    ])
    list_templates = AsyncMock(return_value=[Template("tid", "t")])
    _patch_client(monkeypatch, list_users=list_users, list_templates=list_templates,
                  create_workspace=AsyncMock(side_effect=Exception("nope")),
                  get_workspace=AsyncMock(),
                  delete_workspace=AsyncMock(), mint_user_key=AsyncMock(side_effect=["k", "k"]),
                  revoke_user_key=AsyncMock())

    await runner.run(cfg)

    summary = (Path(cfg.run.results_dir) / "summary.json").read_text()
    assert "***REDACTED***" in summary
    assert "admin" not in summary  # the token value
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/integration/test_runner.py -v`
Expected: ImportError on `coder_scaletest.runner`

- [ ] **Step 3: Implement runner**

Create `coder_scaletest/runner.py`:

```python
import asyncio
import json
import logging
import time
from dataclasses import asdict
from pathlib import Path

from coder_scaletest.coder.auth import mint_tokens, revoke_tokens
from coder_scaletest.coder.client import CoderClient
from coder_scaletest.config import Config
from coder_scaletest.context import RunContext
from coder_scaletest.io.log import setup_logging
from coder_scaletest.stages import (
    s0_select_users, s1_provision, s2_ssh, s3_web_terminal,
    s4_app_traffic, s5_dashboard, s6_cleanup,
)

log = logging.getLogger("runner")

SUCCESS_THRESHOLD = 0.99


async def run(config: Config) -> int:
    setup_logging(config.run.log_file, config.run.log_level)
    output_dir = Path(config.run.results_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    log.info("starting run")
    started_at = time.time()
    exit_code = 0

    async with CoderClient(
        config.coder.url, config.coder.admin_token, verify=config.coder.verify_tls,
    ) as client:
        ctx = RunContext(config=config, client=client, output_dir=output_dir)
        ctx.started_at = started_at

        try:
            # Resolve template
            template = await client.find_template_by_name(config.workspaces.template_name)
            if template is None:
                raise RuntimeError(
                    f"template {config.workspaces.template_name!r} not found on cluster"
                )
            ctx.template_id = template.id
            log.info("resolved template %s -> %s",
                     config.workspaces.template_name, template.id)

            await s0_select_users.run(ctx)
            await mint_tokens(client, ctx.users, ctx.user_tokens)
            await s1_provision.run(ctx)

            enabled = set(config.stages.enabled)
            if "s2_ssh" in enabled:
                await s2_ssh.run(ctx)
            if "s3_web_terminal" in enabled:
                await s3_web_terminal.run(ctx)
            if "s4_app_traffic" in enabled:
                await s4_app_traffic.run(ctx)
            if "s5_dashboard" in enabled:
                await s5_dashboard.run(ctx)
        except Exception as e:
            log.error("run aborted by exception: %s", e, exc_info=True)
            exit_code = 1
        finally:
            try:
                await s6_cleanup.run(ctx)
            except Exception as e:
                log.error("cleanup raised: %s", e, exc_info=True)
            try:
                await revoke_tokens(client, ctx.user_tokens)
            except Exception as e:
                log.error("revoke raised: %s", e, exc_info=True)
            _write_summary(ctx, exit_code)

    if exit_code == 0:
        for stage_id, result in ctx.stage_results.items():
            if stage_id in ("s0_select_users", "s6_cleanup"):
                continue
            if result.attempts > 0 and result.ok / result.attempts < SUCCESS_THRESHOLD:
                exit_code = 1
                log.warning(
                    "stage %s success rate %.2f%% < threshold %.0f%%",
                    stage_id, 100 * result.ok / result.attempts,
                    100 * SUCCESS_THRESHOLD,
                )
    return exit_code


def _write_summary(ctx: RunContext, exit_code: int) -> None:
    summary = {
        "run_id": ctx.run_id,
        "started_at": ctx.started_at,
        "ended_at": time.time(),
        "exit_code": exit_code,
        "config": _redacted_config(ctx.config),
        "stage_results": {
            stage_id: asdict(r) for stage_id, r in ctx.stage_results.items()
        },
    }
    out = ctx.output_dir / "summary.json"
    out.write_text(json.dumps(summary, indent=2, default=str))
    log.info("summary written to %s (exit=%d)", out, exit_code)


def _redacted_config(config: Config) -> dict:
    d = {
        "coder": asdict(config.coder),
        "run": asdict(config.run),
        "users": asdict(config.users),
        "workspaces": asdict(config.workspaces),
        "stages": asdict(config.stages),
        "stage_ssh": asdict(config.stage_ssh),
        "stage_web_terminal": asdict(config.stage_web_terminal),
        "stage_app_traffic": asdict(config.stage_app_traffic),
        "stage_dashboard": asdict(config.stage_dashboard),
    }
    d["coder"]["admin_token"] = "***REDACTED***"
    return d
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/integration/test_runner.py -v`
Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add coder_scaletest/runner.py tests/integration/test_runner.py
git commit -m "feat(runner): orchestrate stages with always-run cleanup and summary"
```

---

## Task 24: CLI entry point (`--config`, `--cleanup-orphans`)

**Files:**
- Create: `coder_scaletest/cli.py`
- Test: `tests/unit/test_cli.py`

- [ ] **Step 1: Write the failing tests**

Create `tests/unit/test_cli.py`:

```python
from unittest.mock import AsyncMock, patch

import pytest

from coder_scaletest import cli


def test_help_lists_exit_codes(capsys):
    with pytest.raises(SystemExit):
        cli.main(["--help"])
    out = capsys.readouterr().out
    assert "--config" in out
    assert "--cleanup-orphans" in out
    assert "exit code" in out.lower()


def test_default_config_path(monkeypatch):
    """Without --config, CLI uses ./config.toml."""
    captured = {}

    def fake_load(path):
        captured["path"] = str(path)
        raise SystemExit(0)  # bail out before runner.run

    monkeypatch.setattr("coder_scaletest.cli.load_config", fake_load)
    with pytest.raises(SystemExit):
        cli.main([])
    assert captured["path"].endswith("config.toml")


def test_cleanup_orphans_dispatches_to_orphan_mode(monkeypatch, tmp_path):
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text("""
[coder]
url = "https://coder.test"
admin_token = "tk"
[users]
count = 1
[workspaces]
template_name = "t"
""")
    orphan_file = tmp_path / "orphans.jsonl"
    orphan_file.write_text("")

    called = {"orphan": False, "run": False}

    async def fake_run_orphans(*args, **kwargs):
        called["orphan"] = True
        return 0

    async def fake_run(_cfg):
        called["run"] = True
        return 0

    monkeypatch.setattr("coder_scaletest.cli.s6_cleanup.run_orphans",
                        fake_run_orphans)
    monkeypatch.setattr("coder_scaletest.cli.runner.run", fake_run)

    rc = cli.main([
        "--config", str(cfg_path),
        "--cleanup-orphans", str(orphan_file),
    ])
    assert rc == 0
    assert called["orphan"] is True
    assert called["run"] is False
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/unit/test_cli.py -v`
Expected: ImportError

- [ ] **Step 3: Implement CLI**

Create `coder_scaletest/cli.py`:

```python
import argparse
import asyncio
from pathlib import Path

from coder_scaletest import runner
from coder_scaletest.coder.client import CoderClient
from coder_scaletest.config import load_config, validate_config_local
from coder_scaletest.io.log import setup_logging
from coder_scaletest.stages import s6_cleanup

EPILOG = """\
Exit codes:
  0   all enabled stages had >= 99% success and cleanup completed
  1   a stage was below the success threshold OR a fatal error occurred
      (cleanup may still have left orphans; see workspaces in_flight_file)
"""


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="coder-scaletest",
        description="Run short-burst load tests against a Coder cluster on Kubernetes.",
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "--config", default="./config.toml", type=Path,
        help="Path to TOML config file (default: ./config.toml).",
    )
    p.add_argument(
        "--cleanup-orphans", type=Path, default=None,
        help="Recovery mode: skip stages 0-5 entirely, read this JSONL "
             "(produced by stage 1) and delete every workspace listed.",
    )
    return p


def main(argv=None) -> int:
    args = _build_parser().parse_args(argv)
    config = load_config(args.config)
    validate_config_local(config)

    if args.cleanup_orphans:
        return asyncio.run(_run_orphans(config, args.cleanup_orphans))
    return asyncio.run(runner.run(config))


async def _run_orphans(config, in_flight_file: Path) -> int:
    setup_logging(config.run.log_file, config.run.log_level)
    async with CoderClient(
        config.coder.url, config.coder.admin_token, verify=config.coder.verify_tls,
    ) as client:
        failures = await s6_cleanup.run_orphans(
            client, in_flight_file,
            build_concurrency=config.workspaces.build_concurrency,
            ready_timeout_seconds=config.workspaces.ready_timeout_seconds,
        )
    return 0 if failures == 0 else 1
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/unit/test_cli.py -v`
Expected: 3 passed

- [ ] **Step 5: Verify the runtime entry works**

```bash
python -m coder_scaletest --help
```

Expected: usage text including `--config`, `--cleanup-orphans`, and the exit-codes epilog.

- [ ] **Step 6: Commit**

```bash
git add coder_scaletest/cli.py tests/unit/test_cli.py
git commit -m "feat(cli): --config and --cleanup-orphans entry points"
```

---

## Task 25: Orphan-resume integration test

**Files:**
- Modify: `tests/integration/test_runner.py` (add orphan-resume test)

This is the fourth runner-resilience test from spec §11.

- [ ] **Step 1: Write the failing test**

Append to `tests/integration/test_runner.py`:

```python
async def test_cleanup_orphans_from_in_flight_file(tmp_path, monkeypatch):
    """Operator runs --cleanup-orphans <file> after a hard crash; verify
    every workspace ID in the file is deleted and the file is truncated."""
    from coder_scaletest.stages import s6_cleanup

    in_flight = tmp_path / "orphans.jsonl"
    in_flight.write_text(
        '{"workspace_id":"orphan-1","user":"a","name":"x"}\n'
        '{"workspace_id":"orphan-2","user":"b","name":"y"}\n'
        '{"workspace_id":"orphan-3","user":"c","name":"z"}\n'
    )
    deleted = []

    client = MagicMock()
    client.delete_workspace = AsyncMock(side_effect=lambda wid: deleted.append(wid))
    client.get_workspace = AsyncMock(return_value=Workspace(
        id="x", name="x", owner="a", build_status="deleted", agents=[],
    ))

    failures = await s6_cleanup.run_orphans(
        client, in_flight, build_concurrency=2, ready_timeout_seconds=2,
    )
    assert failures == 0
    assert sorted(deleted) == ["orphan-1", "orphan-2", "orphan-3"]
    assert in_flight.read_text() == ""
```

- [ ] **Step 2: Run test to verify it passes (s6_cleanup.run_orphans already exists)**

Run: `pytest tests/integration/test_runner.py::test_cleanup_orphans_from_in_flight_file -v`
Expected: PASS

- [ ] **Step 3: Commit**

```bash
git add tests/integration/test_runner.py
git commit -m "test(runner): orphan-resume integration test (spec §11)"
```

---

## Task 26: `config.toml.example` and README updates

**Files:**
- Create: `config.toml.example`
- Modify: `README.md`

- [ ] **Step 1: Create the example config**

Create `config.toml.example`:

```toml
# coder-scaletest configuration. Copy to ./config.toml and edit before use.
# Run with: python -m coder_scaletest --config ./config.toml

[coder]
url = "https://coder.example.com"
admin_token = "coder-session-xxxxxxxx"   # admin role required (mints per-user tokens)
verify_tls = true                        # set false for self-signed clusters

[run]
log_file = "./out/run.log"
results_dir = "./out/results"            # JSONL files + summary.json land here
log_level = "INFO"

[users]
count = 50                               # how many existing users to pick
filter_regex = "^load-test-"             # optional: only pick matching usernames
exclude_admins = true                    # skip admin/owner roles
selection = "first"                      # "first" | "random"

[workspaces]
template_name = "ubuntu-dev"             # must exist on the cluster; with the tcp-echo app
per_user = 2                             # workspaces per selected user
name_prefix = "scaletest"                # workspaces named "<prefix>-<user>-<index>-<run_id>"
ready_timeout_seconds = 600
build_concurrency = 20                   # max in-flight create-workspace API calls
in_flight_file = "./out/workspaces-in-flight.jsonl"   # used by --cleanup-orphans
parameters = {}                          # template parameters, e.g., { region = "us-west-1" }

[stages]
enabled = ["s2_ssh", "s3_web_terminal", "s4_app_traffic", "s5_dashboard"]
                                         # s0 (select), s1 (provision), s6 (cleanup) ALWAYS run

[stage.ssh]
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.web_terminal]
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.app_traffic]
app_slug = "tcp-echo"                    # must be a TCP-echo app baked into the template
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.dashboard]
concurrency = 10                         # cap on concurrent Chromium instances (memory-bound)
page_load_timeout_seconds = 60
ready_selector = "[data-testid='workspaces-table']"   # verify against your Coder version
headless = true
```

- [ ] **Step 2: Update README**

Replace `README.md` content with:

```markdown
# coder-scale-testing

Python load testing tool for a Coder cluster on Kubernetes. Drives the Coder REST API directly so it never creates Coder users (uses existing ones).

## Install

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
playwright install chromium     # required for the dashboard stage
```

## Run

```bash
cp config.toml.example config.toml
# edit config.toml — set coder.url, admin_token, workspaces.template_name
python -m coder_scaletest --config ./config.toml
```

Output:
- `./out/run.log` — human-readable log (tokens redacted)
- `./out/results/<stage>.jsonl` — one record per attempt
- `./out/results/summary.json` — final per-stage aggregate + exit code
- `./out/workspaces-in-flight.jsonl` — used to recover from hard crashes

## Recover from a hard crash

If the test process is killed before cleanup runs (SIGKILL, OOM, machine reboot), workspaces are left on the cluster. Recover them:

```bash
python -m coder_scaletest --config ./config.toml \
    --cleanup-orphans ./out/workspaces-in-flight.jsonl
```

## Methodology

Six serial stages:

0. Find existing users (filter, exclude admins, take first/random N).
1. Provision N×M workspaces (`per_user`) under those users using one configured template.
2. SSH echo: open SSH session per workspace, `echo <random-alnum>`, verify round-trip.
3. Web terminal: open PTY WebSocket, send echo, verify round-trip.
4. Workspace app traffic: open the workspace's `tcp-echo` app via the Coder app proxy WebSocket, round-trip random bytes.
5. Dashboard: open the Coder dashboard in a headless Chromium per simulated user (load-only, time to ready selector).
6. Cleanup: delete every workspace this run created (always runs, even on Ctrl-C).

**Important:** stages run serially, so each stage measures per-stage scale in isolation. The tool does NOT simulate realistic concurrent mixed load.

## Exit codes

- `0` — all enabled stages had ≥ 99% success rate
- `1` — a stage fell below the threshold OR a fatal error occurred (check the log + summary; if `out/workspaces-in-flight.jsonl` is non-empty, run `--cleanup-orphans` to reap)

## References

- [Coder scale testing](https://coder.com/docs/admin/infrastructure/scale-testing)
- [Coder REST API](https://coder.com/docs/reference/api)
```

- [ ] **Step 3: Verify all tests still pass**

Run: `pytest -v`
Expected: every prior test passes (~50 total)

- [ ] **Step 4: Commit**

```bash
git add config.toml.example README.md
git commit -m "docs: example config and operator README"
```

---

## Task 27: Smoke test scaffold

**Files:**
- Create: `tests/smoke/README.md`
- Create: `tests/smoke/config.toml.example`

The smoke test is manual — it runs the full flow against a real cluster with `users.count = 2, per_user = 1`. Not in CI.

- [ ] **Step 1: Write the smoke test instructions**

Create `tests/smoke/README.md`:

```markdown
# Smoke Tests (manual)

These are NOT in CI. They run against a real Coder cluster with admin credentials and create real workspaces.

## Setup

Create `tests/smoke/config.toml` (gitignored) by copying `config.toml.example` from this directory and filling in:

- `coder.url` — your test cluster URL
- `coder.admin_token` — admin session token
- `workspaces.template_name` — a template that has the `tcp-echo` app baked in
- `users.filter_regex` — a regex matching at least 2 existing users intended for load testing

## Run

```bash
python -m coder_scaletest --config tests/smoke/config.toml
```

Expected:
- All 6 stages run
- Exit code 0
- `out/results/summary.json` shows ok counts matching expected attempts
- `out/workspaces-in-flight.jsonl` is empty after cleanup

## Verify SIGINT cleanup

In a second terminal, kill the running test process while stage 1 is in flight:

```bash
ps aux | grep coder_scaletest
kill -INT <pid>
```

Expected: process exits within ~10s, all workspaces deleted, summary written, in-flight file truncated.

## Verify hard-crash recovery

Run a small test, then `kill -9` it during stage 1. Workspaces will be orphaned on the cluster. Recover:

```bash
python -m coder_scaletest --config tests/smoke/config.toml \
    --cleanup-orphans out/workspaces-in-flight.jsonl
```

Expected: every workspace in the file is deleted; file is truncated; cluster has no leftover scaletest workspaces.
```

- [ ] **Step 2: Copy the example config to the smoke directory**

```bash
cp config.toml.example tests/smoke/config.toml.example
```

- [ ] **Step 3: Commit**

```bash
git add tests/smoke/
git commit -m "docs(smoke): manual smoke test instructions"
```

---

## Task 28: Final test sweep + summary

- [ ] **Step 1: Run the full test suite**

Run: `pytest -v`
Expected: every test passes; no warnings other than from third-party libs.

- [ ] **Step 2: Verify the package is importable end-to-end**

```bash
python -c "from coder_scaletest.runner import run; print('runner ok')"
python -c "from coder_scaletest.cli import main; print('cli ok')"
python -m coder_scaletest --help
```

Expected: all three succeed, `--help` lists `--config`, `--cleanup-orphans`, exit codes.

- [ ] **Step 3: Optional — install pre-commit-style sanity check**

```bash
pip install ruff
ruff check coder_scaletest/ tests/
```

Fix any errors that surface.

- [ ] **Step 4: Final commit**

```bash
git add -A
git commit -m "chore: final cleanup; all tests passing" || echo "nothing to commit"
git log --oneline
```

Expected: a clean linear history of ~28 commits, one per task.

---

## What's intentionally left out (TODOS)

These are MEDIUM/LOW findings from the autoplan review. Add as follow-ups, not blockers for v0.1:

- `--dry-run` mode (validate config + cluster reachability without making changes)
- Per-stage progress logs (e.g., "stage 1: 47/100 ready")
- `ready_selector` validation against the live Coder before stage 5 starts
- Backoff on workspace polling for very long builds
- JSONL crash-safety test using a separate file handle
- SIGINT-during-cleanup behavior (covered by smoke test, not unit-tested)
- Default value documentation in config.py docstrings
- Config schema migration path (we ship v1 — when v2 lands, what happens?)

Add to `TODOS.md` after v0.1 ships if desired.
