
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

## What you have now:

-Foundation: concurrency.bounded_gather, async JsonlWriter, logging with token redaction, full TOML config schema + validation
- Coder API layer: typed CoderClient (list_users paginated, list_templates, workspace CRUD, cancel_build, mint/revoke user keys), mint_tokens/revoke_tokens with partial-failure semantics, wait_for_ready/cancel_then_delete helpers
- All six stages: s0_select_users (regex + exclude-admins), s1_provision (with in-flight file + append-before-poll invariant), s2_ssh, s3_web_terminal, s4_app_traffic, s5_dashboard (Playwright), s6_cleanup (with file truncation + orphan-recovery mode)
- Orchestration: runner.run() with always-run cleanup, exit code from success threshold, redacted summary.json
- CLI: --config, --cleanup-orphans, exit-code documentation in --help
- Docs: config.toml.example, README for operators, smoke-test scaffolding

## Before any real-cluster run:

1. The exact Coder API URL templates for the SSH proxy, PTY WebSocket, and app proxy WebSocket are placeholders verified against typical Coder layouts. Confirm against your live cluster's docs/source and adjust _ssh_echo, _ws_url, _app_url if needed.
2. Run playwright install chromium in the venv before the first dashboard-stage run.
3. Run tests/smoke/ manually before trusting full-scale runs.

Deferred (in TODOS section of the plan, not implemented): --dry-run, per-stage progress logs, ready_selector pre-validation, polling backoff, JSONL crash-safety test, SIGINT-during-cleanup unit test.