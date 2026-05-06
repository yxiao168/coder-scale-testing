import pytest

from coder_scaletest.config import Config, load_config


def write(tmp_path, content):
    p = tmp_path / "config.toml"
    p.write_text(content)
    return p


def test_loads_full_config(tmp_path):
    cfg_path = write(tmp_path, """
[coder]
url = "https://coder.example.com"
admin_token = "tk-abc"
verify_tls = true

[run]
log_file = "./out/run.log"
results_dir = "./out/results"
log_level = "INFO"

[users]
count = 50
filter_regex = "^load-test-"
exclude_admins = true
selection = "first"

[workspaces]
template_name = "ubuntu-dev"
per_user = 2
name_prefix = "scaletest"
ready_timeout_seconds = 600
build_concurrency = 20
in_flight_file = "./out/workspaces-in-flight.jsonl"
parameters = { region = "us-west-1" }

[stages]
enabled = ["s2_ssh", "s5_dashboard"]

[stage.ssh]
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.web_terminal]
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.app_traffic]
app_slug = "tcp-echo"
concurrency = 100
attempts_per_workspace = 1
echo_payload_bytes = 64
timeout_seconds = 30

[stage.dashboard]
concurrency = 10
page_load_timeout_seconds = 60
ready_selector = "[data-testid='workspaces-table']"
headless = true
""")
    cfg = load_config(cfg_path)
    assert isinstance(cfg, Config)
    assert cfg.coder.url == "https://coder.example.com"
    assert cfg.users.count == 50
    assert cfg.workspaces.parameters == {"region": "us-west-1"}
    assert cfg.stages.enabled == ["s2_ssh", "s5_dashboard"]
    assert cfg.stage_ssh.concurrency == 100
    assert cfg.stage_dashboard.headless is True


def test_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "missing.toml")


def test_unknown_top_level_section_raises(tmp_path):
    cfg_path = write(tmp_path, """
[coder]
url = "x"
admin_token = "y"

[bogus]
""")
    with pytest.raises(ValueError, match="unknown.*bogus"):
        load_config(cfg_path)


from coder_scaletest.config import (
    CoderCfg, Config, RunCfg, UsersCfg, WorkspacesCfg, StagesCfg,
    StageEchoCfg, StageAppCfg, StageDashboardCfg, validate_config_local,
)


def _ok_config():
    return Config(
        coder=CoderCfg(url="https://coder.example.com", admin_token="tk"),
        run=RunCfg(),
        users=UsersCfg(count=10),
        workspaces=WorkspacesCfg(template_name="t"),
        stages=StagesCfg(enabled=["s2_ssh"]),
        stage_ssh=StageEchoCfg(),
        stage_web_terminal=StageEchoCfg(),
        stage_app_traffic=StageAppCfg(),
        stage_dashboard=StageDashboardCfg(),
    )


def test_valid_config_passes():
    validate_config_local(_ok_config())


def test_bad_url_rejected():
    cfg = _ok_config()
    cfg.coder.url = "not-a-url"
    with pytest.raises(ValueError, match="coder.url"):
        validate_config_local(cfg)


def test_user_count_must_be_positive():
    cfg = _ok_config()
    cfg.users.count = 0
    with pytest.raises(ValueError, match="users.count"):
        validate_config_local(cfg)


def test_per_user_must_be_positive():
    cfg = _ok_config()
    cfg.workspaces.per_user = 0
    with pytest.raises(ValueError, match="per_user"):
        validate_config_local(cfg)


def test_unknown_stage_in_enabled_rejected():
    cfg = _ok_config()
    cfg.stages.enabled = ["s2_ssh", "s99_bogus"]
    with pytest.raises(ValueError, match="s99_bogus"):
        validate_config_local(cfg)


def test_concurrency_must_be_positive():
    cfg = _ok_config()
    cfg.stage_ssh.concurrency = 0
    with pytest.raises(ValueError, match="stage_ssh.concurrency"):
        validate_config_local(cfg)


def test_selection_must_be_first_or_random():
    cfg = _ok_config()
    cfg.users.selection = "magic"
    with pytest.raises(ValueError, match="selection"):
        validate_config_local(cfg)
