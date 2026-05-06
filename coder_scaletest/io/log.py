import logging
import re
import sys
from pathlib import Path

_TOKEN_PATTERNS = [
    re.compile(r"(Coder-Session-Token\s*[:=]\s*)(\S+)", re.IGNORECASE),
    re.compile(r"(Authorization\s*[:=]\s*Bearer\s+)(\S+)", re.IGNORECASE),
    re.compile(r"(coder_session_token\s*[:=]\s*)(\S+)", re.IGNORECASE),
]


class TokenRedactor(logging.Filter):
    """Filter that masks Coder session tokens and Bearer tokens in log messages."""

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        for pattern in _TOKEN_PATTERNS:
            msg = pattern.sub(r"\1***REDACTED***", msg)
        record.msg = msg
        record.args = None
        return True


def setup_logging(log_file: Path | str, level: str = "INFO") -> None:
    """Configure root logger with stdout + file handlers; both have token redaction."""
    log_file = Path(log_file)
    log_file.parent.mkdir(parents=True, exist_ok=True)

    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    redactor = TokenRedactor()

    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()

    stdout = logging.StreamHandler(sys.stdout)
    stdout.setFormatter(fmt)
    stdout.addFilter(redactor)
    root.addHandler(stdout)

    fileh = logging.FileHandler(log_file, mode="a")
    fileh.setFormatter(fmt)
    fileh.addFilter(redactor)
    root.addHandler(fileh)

    logging.getLogger("httpx").setLevel(logging.INFO)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
