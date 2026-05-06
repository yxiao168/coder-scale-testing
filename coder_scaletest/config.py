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
    selection: str = "first"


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
