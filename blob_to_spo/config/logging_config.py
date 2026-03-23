"""
logging_config.py
-----------------
Configures structured, coloured console logging plus a rotating file handler.
Import `get_logger(__name__)` in every module.
"""

import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

try:
    import colorlog
    _HAS_COLORLOG = True
except ImportError:
    _HAS_COLORLOG = False


# ---------------------------------------------------------------------------
# Colour map for console handler
# ---------------------------------------------------------------------------
_COLOUR_MAP = {
    "DEBUG":    "cyan",
    "INFO":     "green",
    "WARNING":  "yellow",
    "ERROR":    "red",
    "CRITICAL": "bold_red",
}

_LOG_FORMAT = (
    "%(asctime)s | %(levelname)-8s | %(name)-30s | %(message)s"
)
_COLOUR_FORMAT = (
    "%(log_color)s%(asctime)s | %(levelname)-8s%(reset)s | "
    "%(name)-30s | %(message)s"
)
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def configure_logging(
    level: str = "INFO",
    log_dir: Optional[str] = "logs",
    log_filename: str = "pipeline.log",
    max_bytes: int = 10 * 1024 * 1024,   # 10 MB per file
    backup_count: int = 5,
) -> None:
    """
    Call once at application start-up (from run.py).
    Sets up:
      • Coloured StreamHandler → stdout
      • RotatingFileHandler   → logs/<log_filename>
    """
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    # ── Console handler ────────────────────────────────────────────────────
    if _HAS_COLORLOG:
        console_fmt = colorlog.ColoredFormatter(
            _COLOUR_FORMAT,
            datefmt=_DATE_FORMAT,
            log_colors=_COLOUR_MAP,
            reset=True,
            style="%",
        )
    else:
        console_fmt = logging.Formatter(_LOG_FORMAT, datefmt=_DATE_FORMAT)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(console_fmt)
    console_handler.setLevel(getattr(logging, level.upper(), logging.INFO))

    # ── File handler ───────────────────────────────────────────────────────
    handlers: list[logging.Handler] = [console_handler]

    if log_dir:
        Path(log_dir).mkdir(parents=True, exist_ok=True)
        log_path = Path(log_dir) / log_filename
        file_fmt = logging.Formatter(_LOG_FORMAT, datefmt=_DATE_FORMAT)
        file_handler = RotatingFileHandler(
            log_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setFormatter(file_fmt)
        file_handler.setLevel(logging.DEBUG)   # always capture DEBUG in file
        handlers.append(file_handler)

    # Remove any previously added handlers (safe for repeated calls in tests)
    root.handlers.clear()
    for h in handlers:
        root.addHandler(h)

    # Quiet noisy third-party loggers
    for noisy in ("azure", "urllib3", "requests", "msal", "office365"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """Return a module-level logger.  Call as: logger = get_logger(__name__)"""
    return logging.getLogger(name)