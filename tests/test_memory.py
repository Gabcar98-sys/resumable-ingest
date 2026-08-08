"""The second claim: the file never gets held in memory.

"Streaming" is the easiest word in the world to put in a README and one of the easier things to
get wrong — one `read()` without an argument, one list comprehension over the reader, and a
service that handled 2 MB files for a year falls over the first time somebody sends 2 GB. So it
is asserted rather than described.

tracemalloc counts Python allocations, which is what this is about: the file is read in fixed
blocks, and nothing derived from it is accumulated.
"""

from __future__ import annotations

import tracemalloc
from collections.abc import Callable
from pathlib import Path

import pytest

from resumable_ingest.chunking import plan_chunks, read_header, read_slice
from resumable_ingest.rows import parse_slice
from tests.factories import write_csv

MEDIUM_ROWS = 20_000
BIG_ROWS = 200_000

#: Deliberately smaller than the default, so that both fixtures span many blocks. Measured
#: against a file that fits in one block, planning looks *cheaper*, which flatters the result
#: for the wrong reason — the second block is where the steady state actually starts.
BLOCK = 64 * 1024


def peak_bytes[T](work: Callable[[], T]) -> tuple[T, int]:
    tracemalloc.start()
    try:
        result = work()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return result, peak


@pytest.mark.slow
def test_planning_a_file_ten_times_bigger_costs_the_same_memory(tmp_path: Path) -> None:
    medium = tmp_path / "medium.csv"
    big = tmp_path / "big.csv"
    write_csv(medium, MEDIUM_ROWS)
    write_csv(big, BIG_ROWS)

    size_ratio = big.stat().st_size / medium.stat().st_size
    assert size_ratio > 9, "the two fixtures have to be an order of magnitude apart"

    (medium_total, _), medium_peak = peak_bytes(
        lambda: plan_chunks(medium, chunk_rows=5_000, block_size=BLOCK)
    )
    (big_total, big_chunks), big_peak = peak_bytes(
        lambda: plan_chunks(big, chunk_rows=5_000, block_size=BLOCK)
    )

    assert medium_total == MEDIUM_ROWS
    assert big_total == BIG_ROWS
    assert len(big_chunks) == BIG_ROWS // 5_000

    # Not "smaller than the file" — flat. The only thing that grows with the file is the list
    # of chunk descriptors: one small object per 5,000 rows.
    assert big_peak < medium_peak * 1.5, (
        f"planning grew from {medium_peak:,} to {big_peak:,} bytes "
        f"while the file grew {size_ratio:.0f}x"
    )


@pytest.mark.slow
def test_planning_is_bounded_by_the_block_and_not_by_the_file(tmp_path: Path) -> None:
    """The absolute statement, which is the one worth making.

    Two blocks are alive for an instant on every iteration — the one being read into and the one
    still bound to the loop variable — so the ceiling is twice the block size and not once. That
    is measured rather than assumed, and it is why the bound below is generous rather than tight.
    """
    big = tmp_path / "big.csv"
    write_csv(big, BIG_ROWS)

    _, peak = peak_bytes(lambda: plan_chunks(big, chunk_rows=5_000, block_size=BLOCK))

    assert peak < 4 * BLOCK, f"peaked at {peak:,} bytes with a {BLOCK:,}-byte block"
    assert peak < big.stat().st_size / 10


@pytest.mark.slow
def test_processing_costs_a_chunk_not_a_file(tmp_path: Path) -> None:
    """A worker's memory is set by `chunk_rows`, and the file it came from is irrelevant.

    This is why chunks exist at all: it is what lets a 2 GB upload be processed by a container
    with a 256 MB limit.
    """
    big = tmp_path / "big.csv"
    write_csv(big, BIG_ROWS)
    header = read_header(big)
    _, chunks = plan_chunks(big, chunk_rows=5_000)

    def process(index: int) -> int:
        text = read_slice(big, chunks[index].byte_from, chunks[index].byte_to)
        accepted, rejected = parse_slice(text, header, chunks[index].line_from)
        return len(accepted) + len(rejected)

    (first_rows, first_peak) = peak_bytes(lambda: process(0))
    (last_rows, last_peak) = peak_bytes(lambda: process(len(chunks) - 1))

    assert first_rows == last_rows == 5_000
    # The last chunk of the file costs what the first one did — position in the file buys
    # nothing and costs nothing.
    assert last_peak < first_peak * 1.5
    # And an entire chunk stays far below the size of the file it came from.
    assert first_peak < big.stat().st_size
