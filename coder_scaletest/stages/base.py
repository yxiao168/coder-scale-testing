from dataclasses import dataclass, field, asdict
from typing import Protocol


@dataclass
class AttemptRecord:
    stage: str
    user: str
    workspace: str | None
    started_at: float
    duration_ms: float
    status: str  # "ok" | "error" | "timeout"
    error: str | None
    extra: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class StageResult:
    stage_id: str
    started_at: float
    ended_at: float
    attempts: int
    ok: int
    errors: int
    timeouts: int
    extra: dict = field(default_factory=dict)


def aggregate(stage_id: str, records: list[AttemptRecord], *,
              started_at: float, ended_at: float, extra: dict | None = None) -> StageResult:
    return StageResult(
        stage_id=stage_id,
        started_at=started_at,
        ended_at=ended_at,
        attempts=len(records),
        ok=sum(1 for r in records if r.status == "ok"),
        errors=sum(1 for r in records if r.status == "error"),
        timeouts=sum(1 for r in records if r.status == "timeout"),
        extra=extra or {},
    )


class Stage(Protocol):
    id: str

    async def run(self, ctx) -> StageResult: ...
