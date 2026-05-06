import logging

from coder_scaletest.io.log import TokenRedactor, setup_logging


def test_redactor_masks_session_tokens(caplog):
    redactor = TokenRedactor()
    record = logging.LogRecord(
        name="x", level=logging.INFO, pathname="", lineno=0,
        msg="auth: Coder-Session-Token: abcdef1234567890 done",
        args=(), exc_info=None,
    )
    assert redactor.filter(record) is True
    assert "abcdef1234567890" not in record.getMessage()
    assert "***REDACTED***" in record.getMessage()


def test_redactor_handles_authorization_header():
    redactor = TokenRedactor()
    record = logging.LogRecord(
        name="x", level=logging.INFO, pathname="", lineno=0,
        msg="Authorization: Bearer xxx_super_secret_token",
        args=(), exc_info=None,
    )
    redactor.filter(record)
    assert "xxx_super_secret_token" not in record.getMessage()


def test_setup_logging_writes_to_file(tmp_path):
    log_file = tmp_path / "run.log"
    setup_logging(log_file, "INFO")
    logging.getLogger("test").info("hello")
    for h in logging.getLogger().handlers:
        h.flush()
    assert "hello" in log_file.read_text()
