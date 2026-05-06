# Coder Scale Testing Tool — Design

**Status:** Draft for implementation
**Date:** 2026-05-05

## 1. Purpose

A Python tool that performs short-burst load tests against a Coder cluster running on Kubernetes. Drives the Coder REST API directly (the `coder exp scaletest` CLI is unsuitable because it would create test users, which is disallowed). All parameters are read from a TOML config file. Authenticated with a single admin-role Coder session token.

## 2. Goals & Non-Goals

**Goals**
- Exercise the cluster across six serial stages: user selection, workspace provisioning, SSH, web terminal, workspace app traffic, dashboard load, cleanup.
- Scale configurably from small dev runs (~10 users) to large stress runs (1,000+ users).
- Produce machine-analyzable per-attempt results plus a human-readable log.
- Always clean up the workspaces it created, even on Ctrl-C or unhandled errors.
- Never create or delete Coder users.

**Non-Goals**
- Long-running soak tests (this is a short-burst tool).
- Sustained traffic generation (each stage runs once and finishes).
- A web UI or daemon mode.
- Test orchestration across multiple Coder clusters.
- Replacing the official `coder exp scaletest` for environments where user creation is allowed.

## 3. Constraints & Decisions

| ID | Decision |
|----|----------|
| C1 | Single admin Coder session token; no per-user tokens come from outside |
| C2 | Use existing Coder users only — never create or delete users |
| C3 | Workspace lifecycle is owned by the test: provision at start, delete at end |
| C4 | Single workspace template (configurable name); every workspace uses it |
| C5 | Per-user session tokens minted at runtime via the admin API and revoked on exit |
| C6 | "Echo back" verification uses stock shell behavior (`echo <random>` over SSH/PTY) and a TCP echo app for the workspace-app stage |
| C7 | Dashboard stage performs a load-only check per simulated user (open dashboard, wait for ready selector, close) |
| C8 | Output is a human-readable log plus per-stage JSONL result files |
| C9 | Per-attempt failure isolation; a stage runs to completion regardless of individual failures; cleanup always runs |
| C10 | Concurrency model is asyncio with bounded semaphores per stage; Chromium pool is the most memory-bound and gets its own cap |
| C11 | Workspace IDs are persisted to a JSONL file at provision time so that a separate `--cleanup-orphans` invocation can reap workspaces leaked by a hard crash (SIGKILL, OOM, machine reboot) that bypasses `finally` |
| C12 | Workspace names use a per-run timestamp suffix (`<prefix>-<user>-<index>-<run_id>`) so re-running the tool, or running it while leftover workspaces from a prior crashed run still exist, never produces 409 name collisions |

## 4. Architecture

### 4.1 Approach

A single-process asyncio program. The runner walks the six stages in order, sharing one async HTTP client and a per-user token cache across stages. Cleanup runs in `finally` so it survives both unhandled exceptions and SIGINT/SIGTERM.

### 4.2 Module Layout

```
coder_scaletest/
  __init__.py
  __main__.py            # `python -m coder_scaletest`
  cli.py                 # argparse → loads config, calls runner.run()
  config.py              # TOML parsing + dataclass schema + validation
  runner.py              # orchestrates stages 0→6, owns JSONL writers, top-level try/finally
  context.py             # RunContext dataclass passed to each stage
  coder/
    client.py            # async REST client (httpx) — only methods we use
    auth.py              # ephemeral per-user token minting + cache
    models.py            # dataclasses for User, Workspace, Template, Agent, App
    workspace.py         # workspace lifecycle helpers (create, wait-for-ready, delete)
  stages/
    base.py              # Stage protocol + StageResult dataclass + AttemptRecord
    s0_select_users.py
    s1_provision.py
    s2_ssh.py
    s3_web_terminal.py
    s4_app_traffic.py
    s5_dashboard.py
    s6_cleanup.py
  io/
    log.py               # logging config (stdout + file)
    jsonl.py             # async JSONL writer per stage
  concurrency.py         # bounded_gather helper
tests/
  unit/
  integration/
  smoke/                 # manual; not run in CI
config.toml.example
pyproject.toml
README.md
```

### 4.3 Run Lifecycle

`RunContext` initializes `users`, `user_tokens`, and `workspaces` as empty collections so the `finally` block can always run safely, even if a stage fails before populating them. Stages that create resources (s1_provision, mint_tokens) append to these collections incrementally as each resource is created — they do not return everything at the end. That way, if a stage is interrupted halfway through, cleanup still sees and tears down whatever was created so far.

**Critical ordering invariant for s1_provision:** for each workspace, the sequence MUST be (1) `POST /users/{u}/workspaces` to create, (2) append the returned workspace object to `ctx.workspaces` AND write a line to the in-flight JSONL file (C11), (3) only THEN poll for ready. If steps (2) and (3) are reversed, a crash between create and ready-poll leaves an unrecorded workspace on the cluster — both `finally` cleanup and `--cleanup-orphans` will miss it.

```python
async def run(config: Config) -> int:
    setup_logging(config.run.log_file, config.run.log_level)
    async with CoderClient(config.coder.url, config.coder.admin_token,
                           verify=config.coder.verify_tls) as client:
        ctx = RunContext(config=config, client=client, output_dir=config.run.results_dir)
        # ctx.users: list[User] = [], ctx.user_tokens: dict[str, str] = {},
        # ctx.workspaces: list[Workspace] = []  — populated incrementally below
        try:
            await s0_select_users.run(ctx)                       # appends to ctx.users
            await mint_tokens(client, ctx)                       # populates ctx.user_tokens
            await s1_provision.run(ctx)                          # appends to ctx.workspaces as each is created
            if "s2_ssh"          in config.stages.enabled: await s2_ssh.run(ctx)
            if "s3_web_terminal" in config.stages.enabled: await s3_web_terminal.run(ctx)
            if "s4_app_traffic"  in config.stages.enabled: await s4_app_traffic.run(ctx)
            if "s5_dashboard"    in config.stages.enabled: await s5_dashboard.run(ctx)
        finally:
            await s6_cleanup.run(ctx)                            # deletes any workspace in ctx.workspaces
            await revoke_tokens(client, ctx)                     # revokes any token in ctx.user_tokens
            write_summary(ctx)
    return exit_code_from_results(ctx)
```

Stages 0, 1, and 6 always run because the others depend on them. Stages 2–5 are individually toggleable via `config.stages.enabled`.

## 5. Configuration Schema

`config.toml`:

```toml
[coder]
url = "https://coder.example.com"
admin_token = "coder-session-xxxxxxxx"
verify_tls = true

[run]
log_file = "./out/run.log"
results_dir = "./out/results"
log_level = "INFO"

[users]
count = 50
filter_regex = "^load-test-"     # optional
exclude_admins = true
selection = "first"              # "first" | "random"

[workspaces]
template_name = "ubuntu-dev"
per_user = 2
name_prefix = "scaletest"
ready_timeout_seconds = 600
build_concurrency = 20
in_flight_file = "./out/workspaces-in-flight.jsonl"   # written at provision time, read by --cleanup-orphans
parameters = {}                                       # template parameters, e.g., { region = "us-west-1", disk_gb = 10 }

[stages]
enabled = ["s2_ssh", "s3_web_terminal", "s4_app_traffic", "s5_dashboard"]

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
app_slug = "tcp-echo"            # must exist in the template; expects a TCP echo endpoint
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.dashboard]
concurrency = 10                 # cap on concurrent Chromium instances
page_load_timeout_seconds = 60
ready_selector = "[data-testid='workspaces-table']"
headless = true
```

**Validation rules** (enforced in `config.py` before any stage runs):
- `coder.url` is a valid URL.
- `users.count` ≥ 1 and `workspaces.per_user` ≥ 1.
- `workspaces.template_name` resolves to a real template (verified via API at startup).
- `users.count` ≤ number of users matching the filter — checked at the end of stage 0; fails fast otherwise.
- Every entry in `stages.enabled` matches a known stage id from {`s2_ssh`, `s3_web_terminal`, `s4_app_traffic`, `s5_dashboard`}.
- All `concurrency` values ≥ 1.

## 6. Stage Interface

`stages/base.py`:

```python
@dataclass
class AttemptRecord:
    stage: str
    user: str
    workspace: str | None        # None for stage 0 and per-user stage 5
    started_at: float            # epoch seconds
    duration_ms: float
    status: str                  # "ok" | "error" | "timeout"
    error: str | None            # short class name + message
    extra: dict = field(default_factory=dict)   # per-stage metrics

@dataclass
class StageResult:
    stage_id: str
    started_at: float
    ended_at: float
    attempts: int
    ok: int
    errors: int
    timeouts: int

class Stage(Protocol):
    id: str
    async def run(self, ctx: RunContext) -> StageResult: ...
```

Each stage writes one `AttemptRecord` per per-user/per-workspace operation to its dedicated JSONL file as it happens (streamed and flushed). The `StageResult` is the in-memory aggregate the runner uses for the summary.

## 7. Per-Stage Specifications

### 7.1 s0_select_users
- `GET /users` paginated; apply `filter_regex` and `exclude_admins`.
- Take the first or a random N according to `users.selection`.
- Emit one `AttemptRecord` per selected user (`status=ok`).
- Fail fast if fewer than `users.count` matched.

### 7.2 s1_provision
- For each (user, index):
  1. `POST /users/{user}/workspaces` with the resolved `template_id`, `workspaces.parameters`, and name `<prefix>-<user>-<index>-<run_id>` where `run_id` is a per-run timestamp like `20260505T143022Z`. The timestamp suffix prevents 409 collisions with leftover workspaces from prior crashed runs (C12).
  2. Append the returned workspace object to `ctx.workspaces` AND write a one-line JSON record `{"workspace_id": ..., "user": ..., "name": ..., "created_at": ...}` to `workspaces.in_flight_file` (flushed). This MUST happen before any polling starts.
  3. Poll `GET /workspaces/{id}` until `latest_build.status == "running"` and every agent reports `status == "connected"`, or `ready_timeout_seconds` elapses.
- Bounded by `workspaces.build_concurrency`.
- `extra`: `build_time_ms`, `agent_connect_time_ms`, `workspace_id`.
- `StageResult.extra` (in summary.json) includes `requested` (count of (user, index) pairs attempted), `created` (workspaces successfully created via POST), and `ready` (workspaces that reached running+connected state). Operators must see all three to interpret downstream stage attempt counts; e.g., if quota rejected creates, `created < requested` and the difference is reported plainly.

### 7.3 s2_ssh
- Connect via `asyncssh` over Coder's SSH proxy endpoint, authenticated with the per-user session token.
- Open a session, `echo <random N-byte string>`, read stdout, verify the string matches.
- Bounded by `stage.ssh.concurrency`.
- `extra`: `connect_ms`, `echo_ms`, `bytes_sent`, `bytes_received`.

### 7.4 s3_web_terminal
- Open the PTY WebSocket on the workspace agent with the per-user token.
- Send `echo <random>\n`, read frames until the random string appears, verify.
- Bounded by `stage.web_terminal.concurrency`.
- `extra`: `connect_ms`, `echo_ms`.

### 7.5 s4_app_traffic
- Look up the app id by `app_slug` on the agent.
- Open the app proxy WebSocket and round-trip `echo_payload_bytes` of random bytes against the template's TCP echo app.
- Bounded by `stage.app_traffic.concurrency`.
- `extra`: `connect_ms`, `roundtrip_ms`.

### 7.6 s5_dashboard
- For each user (bounded by `stage.dashboard.concurrency`):
  - Launch a fresh Playwright browser context.
  - Set the `coder_session_token` cookie to the per-user token.
  - `goto(coder.url)`, wait for `stage.dashboard.ready_selector`.
  - Record `time_to_ready_ms`. Close the browser context.
- One browser context per user; never reuse, so memory does not leak.

### 7.7 s6_cleanup
- `DELETE /workspaces/{id}` for every workspace in `ctx.workspaces`, including ones whose provisioning partially failed.
- Poll until deletion completes or `workspaces.ready_timeout_seconds` elapses. Workspaces in transitional states (e.g., `latest_build.status == "starting"`) MUST first be allowed to reach a terminal state — or have their build cancelled via `PATCH /workspacebuilds/{id}/cancel` if the spec for that endpoint exists in the target Coder version — before issuing the delete; Coder rejects deletes against in-flight builds.
- Bounded by `workspaces.build_concurrency`.
- Always runs (in the runner's `finally`). Errors are logged but never raised.
- On successful deletion of every workspace, truncate `workspaces.in_flight_file` to empty (the run is fully cleaned up). If any deletes failed, leave the file intact so the operator can re-run with `--cleanup-orphans <file>` later.

**Orphan-recovery mode (`--cleanup-orphans <file>`):** an alternate entry point that skips stages 0–5 entirely. It reads the JSONL file written by s1_provision, attempts `DELETE /workspaces/{id}` for each ID, and truncates the file on success. This is the recovery path when the test process is killed (SIGKILL, OOM, machine reboot) and `finally` never ran (C11).

### 7.8 Open Implementation Detail

Exact Coder API URL templates and auth conventions for the SSH proxy, PTY WebSocket, and app proxy WebSocket need to be pinned down against the live Coder API docs during implementation. The stage interfaces and config schema do not change with those details; only the URL strings and header conventions do.

## 8. Concurrency Model

Single helper in `concurrency.py`:

```python
async def bounded_gather(coros: Iterable[Coroutine], limit: int) -> list:
    sem = asyncio.Semaphore(limit)
    async def _wrap(c):
        async with sem:
            return await c
    return await asyncio.gather(*(_wrap(c) for c in coros), return_exceptions=True)
```

Every stage uses `bounded_gather` with its own configured limit. `return_exceptions=True` so one failed task never cancels its peers. Stage 5 wraps Playwright `browser.new_context()` calls with the same helper using `dashboard.concurrency`.

## 9. Output

- `out/run.log` — stdlib logging, dual handler (stdout + file). Format: `<ts> <level> <stage> <user/ws> <message>`.
- `out/results/<stage_id>.jsonl` — one file per stage. Each line is one `AttemptRecord` as JSON. Files are opened in append mode and flushed after every write, so a Ctrl-C still leaves valid JSONL on disk.
- `out/summary.json` — written in the runner's `finally` block, after cleanup. Contains: a snapshot of the loaded config (with `coder.admin_token` redacted), every stage's `StageResult`, total wall-clock time, and the exit code.

## 10. Error Handling

| Failure class | Behavior |
|---|---|
| Per-attempt error inside a stage | Caught in the per-task coroutine, recorded with `status=error\|timeout` and a short error string. Stage continues. |
| Stage-fatal error (template not found, too few users matched) | Raised; runner catches, logs, sets exit code to non-zero, jumps to `finally`. |
| `KeyboardInterrupt` / `SIGTERM` | Propagates through asyncio, hits `finally`, cleanup runs, summary is written. |
| Cleanup error | Logged; never raised. The summary shows leftover workspaces, if any. |

**Exit code:** `0` if every enabled stage's success rate is ≥ 99%; `1` otherwise. Cleanup failures do not affect the exit code; they appear in the summary.

## 11. Testing Strategy

- **Unit (`tests/unit/`)** — pure logic: config validation, JSONL writer correctness, `bounded_gather` semantics, `AttemptRecord` aggregation, error-classification helpers. `pytest` + `pytest-asyncio`. No network.
- **Integration (`tests/integration/`)** — `CoderClient` against a mocked HTTP server (`respx` for httpx). Verify pagination, token minting, error responses. No real Coder.
- **Stage tests** — each stage tested with its API/transport mocked at the boundary: stub `asyncssh.connect` for SSH, a local WS server for PTY/app stages, Playwright stubbed at `browser_type.launch()` (or pointed at a tiny local HTTP server serving a fake dashboard with the expected selector).
- **Runner / cleanup-resilience tests (`tests/integration/test_runner.py`)** — these exist specifically to exercise the always-run-cleanup contract from §10:
  - **Cleanup-on-exception:** mock stages 0/1 to succeed and create N workspaces in `ctx`, mock stage 3 to raise mid-run; assert s6_cleanup ran with all N workspaces, the `in_flight_file` was truncated on success, and `summary.json` was written.
  - **Partial-state cleanup:** mock s1_provision to create K workspaces successfully then raise on the (K+1)-th; assert `ctx.workspaces` contains exactly K, `in_flight_file` contains exactly K records, and s6_cleanup tears down all K.
  - **Token revocation on partial mint failure:** mock `mint_tokens` to succeed for users 1..K then fail; assert revoke is called for tokens 1..K only.
  - **In-flight file resume:** seed an `in_flight_file` with three workspace IDs (no live `ctx`), invoke the `--cleanup-orphans` entry point, assert all three deletes are attempted and the file is truncated on success.
- **Smoke (`tests/smoke/`)** — full flow against a real cluster with `users.count = 2, per_user = 1`. Manual; not in CI. Also covers SIGINT handling (asyncio signal interaction is too subtle to unit-test reliably).

## 12. Dependencies

| Library | Purpose |
|---|---|
| `httpx` | Async REST client |
| `asyncssh` | SSH stage |
| `websockets` | PTY and app-proxy WebSocket stages |
| `playwright` | Dashboard stage (Chromium) |
| `aiofiles` | Async JSONL writer |
| `tomllib` (stdlib, Py ≥ 3.11) | TOML parsing |
| `pytest`, `pytest-asyncio`, `respx` | Testing |

Python 3.11+ required.

**Post-install step:** after `pip install`, the user MUST run `playwright install chromium` to download the headless browser binary. Stage 5 will fail with `Executable doesn't exist at ...` if this step is skipped. The README and `--help` output must call this out explicitly.

## 13. CLI Interface

`python -m coder_scaletest [OPTIONS]`

| Flag | Default | Purpose |
|------|---------|---------|
| `--config <path>` | `./config.toml` | Path to TOML config file. Required if not in current directory. |
| `--cleanup-orphans <file>` | (none) | Alternate mode: skip stages 0–5, read `<file>` (the JSONL produced by s1_provision), delete each workspace listed, truncate file on success. Used to recover from hard crashes that bypass `finally`. |
| `--help` | — | Show flags AND exit code semantics from §10. |

`--cleanup-orphans` and the normal run are mutually exclusive: providing the flag skips everything except the cleanup. It still requires `--config` to know which Coder cluster to talk to.

## 14. Implementation Prerequisites

Before any other implementation task, complete a one-shot verification spike against the target Coder cluster:

1. With the admin token, call `POST /users/{some_existing_user}/keys` and confirm the response returns a usable session token (200 OK with a token field).
2. With that minted token, call any per-user endpoint (e.g., `GET /users/me`) and confirm it works.
3. Call `DELETE /users/{user}/keys/{key_id}` to confirm revocation works.

If step 1 returns 403 or the API doesn't exist on the target Coder version, the per-user-token strategy (C5) is unworkable on this cluster and the design must be revisited before any other code is written. This spike protects every subsequent task from being built on an unverified premise.
