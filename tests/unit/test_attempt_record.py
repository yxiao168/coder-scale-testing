from coder_scaletest.stages.base import AttemptRecord, StageResult, aggregate


def test_attempt_record_to_dict():
    rec = AttemptRecord(
        stage="s2_ssh", user="alice", workspace="w1",
        started_at=1700000000.0, duration_ms=42.5, status="ok", error=None,
        extra={"connect_ms": 10},
    )
    d = rec.to_dict()
    assert d["stage"] == "s2_ssh"
    assert d["user"] == "alice"
    assert d["workspace"] == "w1"
    assert d["status"] == "ok"
    assert d["extra"]["connect_ms"] == 10


def test_aggregate_counts_status():
    records = [
        AttemptRecord(stage="x", user="a", workspace=None, started_at=0, duration_ms=1,
                      status="ok", error=None),
        AttemptRecord(stage="x", user="b", workspace=None, started_at=0, duration_ms=1,
                      status="ok", error=None),
        AttemptRecord(stage="x", user="c", workspace=None, started_at=0, duration_ms=1,
                      status="error", error="boom"),
        AttemptRecord(stage="x", user="d", workspace=None, started_at=0, duration_ms=1,
                      status="timeout", error="took too long"),
    ]
    res = aggregate("x", records, started_at=100.0, ended_at=110.0)
    assert isinstance(res, StageResult)
    assert res.attempts == 4
    assert res.ok == 2
    assert res.errors == 1
    assert res.timeouts == 1
