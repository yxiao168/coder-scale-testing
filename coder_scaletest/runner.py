import logging
import time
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
from coder_scaletest.summary import write_summary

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
            write_summary(ctx, exit_code)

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
