"""One test per rule, because "the file had errors" is not a useful thing to tell anyone."""

from __future__ import annotations

import pytest

from resumable_ingest.rows import Accepted, Rejected, parse_slice
from tests.factories import HEADER


def parse_one(line: str) -> Accepted | Rejected:
    accepted, rejected = parse_slice(line + "\n", HEADER, first_line=2)
    outcomes: list[Accepted | Rejected] = [*accepted, *rejected]
    return outcomes[0]


def test_a_good_row_is_normalised() -> None:
    outcome = parse_one("SKU-1,3,19.90,2026-03-04 11:22:33,web")
    assert isinstance(outcome, Accepted)
    assert outcome.line_no == 2
    assert outcome.payload == {
        "sku": "SKU-1",
        "quantity": 3,
        # A string, not a float: money that round-trips through binary is money that is wrong.
        "unit_price": "19.90",
        "sold_at": "2026-03-04T11:22:33+00:00",
        "channel": "web",
    }


@pytest.mark.parametrize(
    ("line", "rule"),
    [
        ("SKU-1,3,19.90,2026-03-04 11:22:33", "wrong_field_count"),
        ("SKU-1,3,19.90,2026-03-04 11:22:33,web,extra", "wrong_field_count"),
        (",3,19.90,2026-03-04 11:22:33,web", "missing_required"),
        ("SKU-1,,19.90,2026-03-04 11:22:33,web", "missing_required"),
        ("SKU-1,twelve,19.90,2026-03-04 11:22:33,web", "quantity_not_a_number"),
        ("SKU-1,0,19.90,2026-03-04 11:22:33,web", "quantity_not_positive"),
        ("SKU-1,-2,19.90,2026-03-04 11:22:33,web", "quantity_not_positive"),
        ("SKU-1,3,free,2026-03-04 11:22:33,web", "price_not_a_number"),
        ("SKU-1,3,-1.00,2026-03-04 11:22:33,web", "price_negative"),
        ("SKU-1,3,19.90,not-a-date,web", "bad_timestamp"),
        ("SKU-1,3,19.90,2026-13-45 11:22:33,web", "bad_timestamp"),
    ],
)
def test_each_rule_names_itself(line: str, rule: str) -> None:
    outcome = parse_one(line)
    assert isinstance(outcome, Rejected)
    assert outcome.rule == rule
    assert outcome.raw  # the row is kept, so the operator can see what was sent


def test_syntax_is_judged_before_meaning() -> None:
    """A row with a malformed quantity *and* a bad date is a malformed quantity.

    Reporting whichever rule happened to run first makes the error report unstable, and an
    operator fixing one column at a time never converges.
    """
    outcome = parse_one("SKU-1,twelve,19.90,not-a-date,web")
    assert isinstance(outcome, Rejected)
    assert outcome.rule == "quantity_not_a_number"


@pytest.mark.parametrize(
    ("written", "expected"),
    [
        ("2026-03-04 11:22:33", "2026-03-04T11:22:33+00:00"),
        ("2026-03-04", "2026-03-04T00:00:00+00:00"),
        ("04/03/2026", "2026-03-04T00:00:00+00:00"),
        ("2026-03-04T11:22:33+00:00", "2026-03-04T11:22:33+00:00"),
        # Offsets are respected and normalised, rather than trusted as local time.
        ("2026-03-04T06:22:33-05:00", "2026-03-04T11:22:33+00:00"),
    ],
)
def test_the_dates_real_exports_produce(written: str, expected: str) -> None:
    outcome = parse_one(f"SKU-1,3,19.90,{written},web")
    assert isinstance(outcome, Accepted)
    assert outcome.payload["sold_at"] == expected


def test_channel_is_optional() -> None:
    outcome = parse_one("SKU-1,3,19.90,2026-03-04,")
    assert isinstance(outcome, Accepted)
    assert outcome.payload["channel"] is None


def test_line_numbers_are_the_file_s_own() -> None:
    """A chunk starting at line 5,001 reports its first bad row as 5,001, not as 1."""
    text = "SKU-1,3,19.90,2026-03-04,web\nSKU-2,nope,19.90,2026-03-04,web\n"
    accepted, rejected = parse_slice(text, HEADER, first_line=5001)

    assert [a.line_no for a in accepted] == [5001]
    assert [r.line_no for r in rejected] == [5002]


def test_quoted_commas_do_not_split_a_row() -> None:
    outcome = parse_one('SKU-1,3,19.90,2026-03-04,"web, mobile"')
    assert isinstance(outcome, Accepted)
    assert outcome.payload["channel"] == "web, mobile"
