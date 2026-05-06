# Smoke Tests (manual)

These are NOT in CI. They run against a real Coder cluster with admin credentials and create real workspaces.

## Setup

Create `tests/smoke/config.toml` (gitignored) by copying `config.toml.example` from this directory and filling in:

- `coder.url` - your test cluster URL
- `coder.admin_token` - admin session token
- `workspaces.template_name` - a template that has the `tcp-echo` app baked in
- `users.filter_regex` - a regex matching at least 2 existing users intended for load testing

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
