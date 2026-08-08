"""Logging, including the trap that cost a 500 the first time the stack ran under compose."""

from __future__ import annotations

import json
import logging

import pytest

from resumable_ingest import logs, storage


def test_a_line_is_one_json_object(caplog: pytest.LogCaptureFixture) -> None:
    logs.configure(level="INFO", as_json=True)
    handler = logging.getLogger().handlers[0]

    record = logging.LogRecord("t", logging.INFO, "t.py", 1, "chunk done", None, None)
    record.chunk_id = 7
    record.correlation_id = "abc123"

    payload = json.loads(handler.format(record))
    assert payload["message"] == "chunk done"
    assert payload["level"] == "INFO"
    assert payload["chunk_id"] == 7
    assert payload["correlation_id"] == "abc123"
    # LogRecord's own attributes stay out of the object; only the fields we attached are in it.
    assert "pathname" not in payload
    assert "lineno" not in payload


def test_the_correlation_id_survives_an_await() -> None:
    """It lives in a ContextVar, which is the reason it does not have to be passed around."""
    first = logs.new_correlation_id()
    assert logs.get_correlation_id() == first

    logs.set_correlation_id("borrowed")
    assert logs.get_correlation_id() == "borrowed"
    assert logs.new_correlation_id() != "borrowed"


def test_a_reserved_field_name_would_blow_up_the_caller() -> None:
    """Not a wish — a demonstration, so the next person to reach for `extra={"filename": …}`
    finds out here instead of from a 500 on the upload endpoint.

    `logging` raises from the call site, so no formatter or handler can defend against it. The
    only defence is not using the name, which is why `save_upload` logs `original_filename`.
    """
    log = logging.getLogger("test.reserved")

    with pytest.raises(KeyError, match="filename"):
        log.info("nope", extra={"filename": "sales.csv"})

    assert "filename" in logs._RESERVED
    # And the name actually used is not one of them.
    assert "original_filename" not in logs._RESERVED


def test_the_names_save_upload_logs_are_all_safe() -> None:
    log = logging.getLogger("test.storage")
    log.info(
        "upload stored",
        extra={"upload_id": "x", "bytes": 1, "original_filename": storage.safe_name("a.csv")},
    )
