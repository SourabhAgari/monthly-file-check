import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional


class _StructuredJsonFormatter(logging.Formatter):
    """Emits one JSON object per log record for structured log sinks."""

    def format(self, record: logging.LogRecord) -> str:
        entry: Dict[str, Any] = {
            "timestamp": datetime.now(tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        # Caller location — useful for Databricks driver logs
        entry["location"] = f"{record.pathname}:{record.lineno}"

        # Support passing structured fields via `extra={"context": {...}}`
        context: Optional[Dict] = getattr(record, "context", None)
        if context:
            entry["context"] = context

        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)

        return json.dumps(entry)


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Return a logger that writes structured JSON to stdout.

    Idempotent — calling this multiple times with the same name returns
    the same logger without adding duplicate handlers.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(_StructuredJsonFormatter())
        logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger
