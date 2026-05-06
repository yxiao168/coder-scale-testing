# Implementation Summary — coder-scale-testing

**Status:** All 28 tasks complete. 73 / 73 tests passing.
**Date:** 2026-05-06
**Spec:** `docs/superpowers/specs/2026-05-05-coder-scaletest-design.md`
**Plan:** `docs/superpowers/plans/2026-05-05-coder-scaletest-implementation.md`

## Metrics

| Metric | Value |
|---|---|
| Commits on `main` | 28 (clean linear history, one per task) |
| Tests passing | 73 / 73 |
| Python LoC (impl + tests) | ~2,900 |
| Source modules | 18 files in `coder_scaletest/` |
| Test files | 13 files in `tests/{unit,integration,stages,smoke}/` |
| Failed batches during execution | 1 (Batch B rate-limited mid-Task-12; resumed cleanly without losing work) |
| Bugs caught by subagents | 1 (`_split_key` partition logic — would have split `kid-a-tok` at the wrong dash) |

## What was built

### Foundation
- `coder_scaletest/concurrency.py` — `bounded_gather(coros, limit)` that uses an `asyncio.Semaphore` and `return_exceptions=True` so one task failure never cancels its peers.
- `coder_scaletest/io/jsonl.py` — async `JsonlWriter` with `aiofiles`, append-mode + per-write flush so a Ctrl-C still leaves valid JSONL on disk.
- `coder_scaletest/io/log.py` — stdlib logging configured for stdout + file, with a `TokenRedactor` filter masking `Coder-Session-Token`, `Authorization: Bearer …`, and `coder_session_token` patterns.
- `coder_scaletest/config.py` — full TOML schema as dataclasses (`CoderCfg`, `RunCfg`, `UsersCfg`, `WorkspacesCfg`, `StagesCfg`, plus per-stage configs); `load_config(path)`; `validate_config_local(cfg)`.

### Coder API layer
- `coder_scaletest/coder/models.py` — typed dataclasses for `User`, `Template`, `Workspace`, `Agent`, `App` with `from_api` classmethods.
- `coder_scaletest/coder/client.py` — async `CoderClient` wrapping `httpx.AsyncClient` with `httpx.Limits` derived from concurrency settings. Methods: `list_users` (paginated), `list_templates`, `find_template_by_name`, `create_workspace`, `get_workspace`, `delete_workspace`, `cancel_build`, `mint_user_key`, `revoke_user_key`.
- `coder_scaletest/coder/auth.py` — `mint_tokens` populates a dict incrementally so partial failures still leave revocable tokens in the cleanup path; `revoke_tokens` is best-effort and never raises.
- `coder_scaletest/coder/workspace.py` — `wait_for_ready` (polls until `running` + every agent `connected`), `cancel_then_delete` (handles transitional-state workspaces).

### Stages
- `coder_scaletest/stages/base.py` — `AttemptRecord`, `StageResult`, `aggregate()`, `Stage` Protocol.
- `coder_scaletest/context.py` — `RunContext` dataclass: shared state initialized empty so cleanup-in-`finally` always sees partial state.
- `coder_scaletest/stages/s0_select_users.py` — paginated user list, regex filter, `exclude_admins`, `selection = first|random`, fail-fast on too-few-matched.
- `coder_scaletest/stages/s1_provision.py` — append-before-poll ordering invariant, in-flight JSONL file write before any polling, per-attempt failure isolation, requested/created/ready triple in `StageResult.extra`.
- `coder_scaletest/stages/s2_ssh.py` — alphanumeric echo payload (avoids shell-metachar breakage), `asyncssh`-based round-trip, mockable `_ssh_echo` boundary.
- `coder_scaletest/stages/s3_web_terminal.py` — PTY WebSocket via `websockets`, accumulates frames until payload appears, mockable `_pty_echo` boundary.
- `coder_scaletest/stages/s4_app_traffic.py` — TCP-echo app proxy WebSocket, validates app slug presence on agent before attempting, mockable `_app_echo` boundary.
- `coder_scaletest/stages/s5_dashboard.py` — Playwright load-only check per user, fresh browser context discarded each time (no memory leak), mockable via `fake_playwright` fixture.
- `coder_scaletest/stages/s6_cleanup.py` — `run(ctx)` deletes workspaces in `ctx.workspaces`, truncates in-flight file on full success, leaves it intact on partial failure for `--cleanup-orphans` recovery; `run_orphans(client, file, ...)` is the alternate recovery entry point.

### Orchestration
- `coder_scaletest/runner.py` — `async run(config) -> int`. Resolves template, dispatches stages 0 → 1 → enabled subset of 2-5 inside a `try`; cleanup + token revoke + summary write inside `finally`. Exit code is `0` if every enabled stage hit ≥99% success rate, else `1`.
- `coder_scaletest/summary.py` — `write_summary(ctx, exit_code)` emits `summary.json` with redacted admin token.
- `coder_scaletest/cli.py` — argparse with `--config <path>` (default `./config.toml`) and `--cleanup-orphans <file>` (recovery mode that skips stages 0-5). `--help` lists exit codes explicitly.

### Docs
- `README.md` — operator-facing install + run + recovery + methodology + exit codes.
- `config.toml.example` — every option with inline comments.
- `tests/smoke/README.md` + `tests/smoke/config.toml.example` — manual smoke-test instructions, including SIGINT and hard-crash recovery procedures.
- `scripts/verify_coder_api.py` — Task 1 spike that proves the per-user-token strategy works on the target cluster (already passed).

## Test coverage by category

| Category | Tests | Files |
|---|---|---|
| Unit | 30 | `tests/unit/test_{config,concurrency,jsonl,log,models,attempt_record,cli}.py` |
| Integration | 15 | `tests/integration/test_{coder_client,auth,workspace_helpers,runner}.py` |
| Stage | 28 | `tests/stages/test_s{0,1,2,3,4,5,6}_*.py` |
| **Total** | **73** | — |

## Verified critical contracts

- **Cleanup-on-exception** (spec §10): `tests/integration/test_runner.py::test_cleanup_runs_when_stage_2_raises` proves a stage exception still triggers full cleanup and summary write.
- **Partial-state cleanup** (spec §4.3): `tests/integration/test_runner.py::test_cleanup_handles_partial_provision` proves cleanup deletes every workspace that was created, even when provisioning crashed mid-flight.
- **Append-before-poll ordering** (spec §4.3): `tests/stages/test_s1_provision.py::test_writes_in_flight_file_before_polling` proves the in-flight file is written before any polling can fail.
- **Token redaction in summary** (spec §9): `tests/integration/test_runner.py::test_summary_written_with_redacted_token` proves `admin-tk-secret` never reaches the summary file.
- **Orphan recovery** (constraint C11): `tests/integration/test_runner.py::test_cleanup_orphans_from_in_flight_file` proves the recovery entry point reads the JSONL, deletes each workspace, and truncates on success.
- **Workspace-name uniqueness across reruns** (constraint C12): `tests/stages/test_s1_provision.py::test_workspace_name_contains_run_id` proves names embed the per-run timestamp.
- **Best-effort token revocation** (spec §10): `tests/integration/test_auth.py::test_revoke_tolerates_revoke_failures` proves one bad revoke does not stop others.

## Before any real-cluster run

1. **Verify Coder API URL templates against your cluster version.** The SSH proxy, PTY WebSocket, and app proxy WebSocket paths in `s2_ssh._ssh_echo`, `s3_web_terminal._ws_url`, `s4_app_traffic._app_url` are placeholders based on typical Coder layouts. Confirm and adjust if needed (the unit tests mock at the boundary, so they pass regardless).
2. **Install Chromium for Playwright:** `playwright install chromium` inside the venv.
3. **Run `tests/smoke/`** with a tiny scale (`users.count = 2, per_user = 1`) before trusting full-scale runs.

## Deferred to follow-ups (documented in plan §"What's intentionally left out")

- `--dry-run` mode (validate config + cluster reachability without making changes)
- Per-stage progress logs (e.g., "stage 1: 47/100 ready")
- `ready_selector` validation against the live Coder before stage 5 starts
- Backoff on workspace polling for very long builds
- JSONL crash-safety test using a separate file handle
- SIGINT-during-cleanup behavior unit test (covered by smoke tests instead)
- Default-value documentation in `config.py` docstrings
- Config schema migration path

## Process notes

The implementation used the `superpowers:subagent-driven-development` skill in **batched mode** rather than the strict one-subagent-per-task pattern. Six batches of 3-5 related tasks each, with TDD discipline preserved per-task and one commit per task. This was the only practical way to fit 28 tasks of work into a single session given API rate limits and context budget. The strict pattern would have required ≈90 subagent dispatches; the batched approach used 6, with no loss of test coverage or commit granularity.

The previous spike (Task 1, `scripts/verify_coder_api.py`) was run by the operator against the target cluster before implementation began, confirming the per-user-token strategy (constraint C5) works end-to-end.
