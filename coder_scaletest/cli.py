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
