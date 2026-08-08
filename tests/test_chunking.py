"""Where the file gets cut.

Off-by-one errors here are silent: they do not raise, they drop the last row of every file, or
they hand a worker half a line and it reports a malformed record that was never malformed.
"""

from __future__ import annotations

from itertools import pairwise
from pathlib import Path

import pytest

from resumable_ingest.chunking import plan_chunks, read_header, read_slice
from tests.factories import HEADER, write_csv


def test_chunks_tile_the_file_with_no_gaps(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    write_csv(path, 1000)
    total, chunks = plan_chunks(path, chunk_rows=250)

    assert total == 1000
    assert [c.row_count for c in chunks] == [250, 250, 250, 250]
    assert [c.line_from for c in chunks] == [2, 252, 502, 752]

    # End to end, byte for byte: the ranges have to partition the data region exactly.
    assert chunks[0].byte_from == len(HEADER) + 1
    for earlier, later in pairwise(chunks):
        assert earlier.byte_to == later.byte_from
    assert chunks[-1].byte_to == path.stat().st_size


def test_a_ragged_last_chunk_keeps_its_rows(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    write_csv(path, 1001)
    total, chunks = plan_chunks(path, chunk_rows=250)

    assert total == 1001
    assert [c.row_count for c in chunks] == [250, 250, 250, 250, 1]


def test_a_file_with_no_trailing_newline_keeps_its_last_row(tmp_path: Path) -> None:
    """The regression this function exists to not have.

    Plenty of exporters end the file on the last character of the last record. Counting rows by
    counting newlines loses it, and the loss is invisible: 199,999 of 200,000 looks like success.
    """
    path = tmp_path / "f.csv"
    write_csv(path, 10, trailing_newline=False)
    total, chunks = plan_chunks(path, chunk_rows=4)

    assert total == 10
    assert sum(c.row_count for c in chunks) == 10
    assert chunks[-1].byte_to == path.stat().st_size


def test_header_only_file_has_nothing_to_do(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    path.write_text(HEADER + "\n", encoding="utf-8", newline="")
    assert plan_chunks(path, chunk_rows=250) == (0, [])


def test_empty_file_has_nothing_to_do(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    path.write_bytes(b"")
    assert plan_chunks(path, chunk_rows=250) == (0, [])


def test_block_size_does_not_change_the_answer(tmp_path: Path) -> None:
    """The block reader must not lose a newline that lands on a block boundary."""
    path = tmp_path / "f.csv"
    write_csv(path, 500)
    reference = plan_chunks(path, chunk_rows=64)

    for block in (1, 2, 7, 64, 4096):
        assert plan_chunks(path, chunk_rows=64, block_size=block) == reference


def test_a_slice_is_whole_lines(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    write_csv(path, 100)
    _, chunks = plan_chunks(path, chunk_rows=30)

    for chunk in chunks:
        text = read_slice(path, chunk.byte_from, chunk.byte_to)
        assert text.startswith("SKU-")
        assert len(text.splitlines()) == chunk.row_count

    assert read_header(path) == HEADER


def test_chunk_rows_must_be_positive(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    write_csv(path, 10)
    with pytest.raises(ValueError, match="at least 1"):
        plan_chunks(path, chunk_rows=0)
