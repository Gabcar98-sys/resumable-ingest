"""Structured logging with a correlation id, on the standard library alone.

One JSON object per line in production, a readable line locally. The correlation id lives in a
:class:`~contextvars.ContextVar`, which is what makes it survive an ``await`` without being
threaded through every function signature — with asyncio that is the whole point.
"""

from __future__ import annotations

import json
import logging
import sys
import uuid
from contextvars import ContextVar
from typing import Any

_correlation_id: ContextVar[str] = ContextVar("correlation_id", default="-")

# Everything LogRecord defines on its own. Anything else an emitter attached is a field we put
# there on purpose, so it belongs in the output.
#
# This set is also the list of names that must never appear in an `extra=` dict. `logging`
# refuses to let one shadow a record attribute and raises KeyError from `makeRecord` — at the
# call site, before any handler or formatter is reached. Several of the reserved names are the
# obvious word for a field worth logging (`filename`, `module`, `name`, `process`, `args`), so
# the mistake is easy to make and presents as a 500 from a logging call on the success path.
_RESERVED = frozenset(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {
    "message",
    "asctime",
    "taskName",
}


def new_correlation_id() -> str:
    cid = uuid.uuid4().hex[:12]
    _correlation_id.set(cid)
    return cid


def set_correlation_id(cid: str) -> None:
    _correlation_id.set(cid)


def get_correlation_id() -> str:
    return _correlation_id.get()


class _CorrelationFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = _correlation_id.get()
        return True


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "correlation_id": getattr(record, "correlation_id", "-"),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED and key != "correlation_id":
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class _TextFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__(
            fmt="%(asctime)s %(levelname)-5s [%(correlation_id)s] %(name)s — %(message)s",
            datefmt="%H:%M:%S",
        )


def configure(level: str = "INFO", as_json: bool = True) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter() if as_json else _TextFormatter())
    handler.addFilter(_CorrelationFilter())

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level.upper())

    # uvicorn installs its own colourising handlers on import. Left alone, every request is
    # logged twice: once as JSON through the root logger and once in uvicorn's own format.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = True
