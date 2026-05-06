from unittest.mock import AsyncMock, patch

import pytest

from coder_scaletest import cli


def test_help_lists_exit_codes(capsys):
    with pytest.raises(SystemExit):
        cli.main(["--help"])
    out = capsys.readouterr().out
    assert "--config" in out
    assert "--cleanup-orphans" in out
    assert "exit code" in out.lower()


def test_default_config_path(monkeypatch):
    """Without --config, CLI uses ./config.toml."""
    captured = {}

    def fake_load(path):
        captured["path"] = str(path)
        raise SystemExit(0)

    monkeypatch.setattr("coder_scaletest.cli.load_config", fake_load)
    with pytest.raises(SystemExit):
        cli.main([])
    assert captured["path"].endswith("config.toml")


def test_cleanup_orphans_dispatches_to_orphan_mode(monkeypatch, tmp_path):
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text("""
[coder]
url = "https://coder.test"
admin_token = "tk"
[users]
count = 1
[workspaces]
template_name = "t"
""")
    orphan_file = tmp_path / "orphans.jsonl"
    orphan_file.write_text("")

    called = {"orphan": False, "run": False}

    async def fake_run_orphans(*args, **kwargs):
        called["orphan"] = True
        return 0

    async def fake_run(_cfg):
        called["run"] = True
        return 0

    monkeypatch.setattr("coder_scaletest.cli.s6_cleanup.run_orphans",
                        fake_run_orphans)
    monkeypatch.setattr("coder_scaletest.cli.runner.run", fake_run)

    rc = cli.main([
        "--config", str(cfg_path),
        "--cleanup-orphans", str(orphan_file),
    ])
    assert rc == 0
    assert called["orphan"] is True
    assert called["run"] is False
