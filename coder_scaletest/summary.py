import json
import logging
import time
from dataclasses import asdict

from coder_scaletest.config import Config
from coder_scaletest.context import RunContext

log = logging.getLogger("summary")


def write_summary(ctx: RunContext, exit_code: int) -> None:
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
