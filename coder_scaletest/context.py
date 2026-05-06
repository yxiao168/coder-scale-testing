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
    template_id: str = ""
    users: list[User] = field(default_factory=list)
    user_tokens: dict[str, str] = field(default_factory=dict)
    workspaces: list[Workspace] = field(default_factory=list)
    stage_results: dict[str, StageResult] = field(default_factory=dict)
    started_at: float = 0.0
