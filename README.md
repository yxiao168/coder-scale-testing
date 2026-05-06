# coder-scale-testing

Python load testing tool for a Coder cluster on Kubernetes. Drives the Coder REST API directly so it never creates Coder users (uses existing ones).

## Install

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
playwright install chromium     # required for the dashboard stage
```

## Run

```bash
cp config.toml.example config.toml
# edit config.toml - set coder.url, admin_token, workspaces.template_name
python -m coder_scaletest --config ./config.toml
```

Output:
- `./out/run.log` - human-readable log (tokens redacted)
- `./out/results/<stage>.jsonl` - one record per attempt
- `./out/results/summary.json` - final per-stage aggregate + exit code
- `./out/workspaces-in-flight.jsonl` - used to recover from hard crashes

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

- `0` - all enabled stages had >= 99% success rate
- `1` - a stage fell below the threshold OR a fatal error occurred (check the log + summary; if `out/workspaces-in-flight.jsonl` is non-empty, run `--cleanup-orphans` to reap)

## References

- [Coder scale testing](https://coder.com/docs/admin/infrastructure/scale-testing)
- [Coder REST API](https://coder.com/docs/reference/api)
