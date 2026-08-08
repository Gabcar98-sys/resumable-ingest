"""Turning a slice of CSV text into rows to keep and rows to explain.

A rejected row is not an exception. It is a fact about the file, with a line number and the name
of the rule that caught it, and it goes to a table so that whoever uploaded the file can be told
precisely what to fix. Raising instead would abort a chunk of 5,000 good rows over one bad one.

Rules are checked syntactically before relationally, for the same reason ``pos-ledger-api`` does
it: a row whose quantity is the word "twelve" should be reported as a malformed quantity, not as
a product that does not exist.
"""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

REQUIRED = ("sku", "quantity", "unit_price", "sold_at")

#: Every export tool in the world agrees on ISO and on nothing else. These are the three shapes
#: that actually turned up in the files this repository is modelled on.
_TIMESTAMP_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%d/%m/%Y")


@dataclass(frozen=True, slots=True)
class Accepted:
    line_no: int
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Rejected:
    line_no: int
    rule: str
    detail: str
    raw: str


def _parse_timestamp(value: str) -> datetime | None:
    """ISO first, then the two formats real exports keep producing.

    Naive inputs are read as UTC. That is a decision, not a default: guessing the uploader's
    timezone is how a day's sales end up on the wrong day, and the API documents the assumption
    rather than hiding it.
    """
    parsed: datetime | None = None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        for fmt in _TIMESTAMP_FORMATS:
            try:
                parsed = datetime.strptime(value, fmt)  # noqa: DTZ007 — tzinfo attached below
                break
            except ValueError:
                continue

    if parsed is None:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _check(fields: dict[str, str], line_no: int, raw: str) -> Accepted | Rejected:
    for name in REQUIRED:
        if not (fields.get(name) or "").strip():
            return Rejected(line_no, "missing_required", f"{name} is empty", raw)

    try:
        quantity = int(fields["quantity"].strip())
    except ValueError:
        return Rejected(line_no, "quantity_not_a_number", fields["quantity"].strip(), raw)
    if quantity <= 0:
        return Rejected(line_no, "quantity_not_positive", str(quantity), raw)

    try:
        unit_price = Decimal(fields["unit_price"].strip())
    except InvalidOperation:
        return Rejected(line_no, "price_not_a_number", fields["unit_price"].strip(), raw)
    if unit_price < 0:
        return Rejected(line_no, "price_negative", str(unit_price), raw)

    sold_at = _parse_timestamp(fields["sold_at"].strip())
    if sold_at is None:
        return Rejected(line_no, "bad_timestamp", fields["sold_at"].strip(), raw)

    return Accepted(
        line_no,
        {
            "sku": fields["sku"].strip(),
            "quantity": quantity,
            # Money as a string in the payload, never a float. 0.1 + 0.2 is a bug report.
            "unit_price": str(unit_price),
            "sold_at": sold_at.astimezone(UTC).isoformat(),
            "channel": (fields.get("channel") or "").strip() or None,
        },
    )


def parse_slice(text: str, header: str, first_line: int) -> tuple[list[Accepted], list[Rejected]]:
    """Parse one chunk. ``first_line`` is the physical line number of its first row."""
    columns = next(csv.reader([header]))
    accepted: list[Accepted] = []
    rejected: list[Rejected] = []

    reader = csv.reader(io.StringIO(text, newline=""))
    for offset, values in enumerate(reader):
        line_no = first_line + offset
        raw = ",".join(values)

        if not values or values == [""]:
            rejected.append(Rejected(line_no, "blank_line", "", raw))
            continue
        if len(values) != len(columns):
            rejected.append(
                Rejected(
                    line_no,
                    "wrong_field_count",
                    f"expected {len(columns)}, got {len(values)}",
                    raw,
                )
            )
            continue

        outcome = _check(dict(zip(columns, values, strict=True)), line_no, raw)
        if isinstance(outcome, Accepted):
            accepted.append(outcome)
        else:
            rejected.append(outcome)

    return accepted, rejected
