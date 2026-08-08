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
def test_the_block_is_what_moves_the_peak_and_the_file_is_not(tmp_path: Path) -> None:
    """The other half of the claim, and the half that is easy to fake.

    The test above shows the peak does not follow the file. On its own that is also what a
    constant would look like, so this one shows what the peak *does* follow: the same file read
    with an eight-times-larger block costs proportionally more.

    Deliberately no absolute ceiling. The first version asserted `peak < 4 * BLOCK`, passed on
    Windows at 250 KB and failed in CI at 267 KB — a number picked to fit one machine, dressed
    up as a property. More than two blocks are live at the peak (the buffered reader keeps its
    own), and rather than model that, this measures the relationship the claim is actually about.
    """
    big = tmp_path / "big.csv"
    write_csv(big, BIG_ROWS)

    _, small_block = peak_bytes(lambda: plan_chunks(big, chunk_rows=5_000, block_size=BLOCK))
    _, large_block = peak_bytes(lambda: plan_chunks(big, chunk_rows=5_000, block_size=BLOCK * 8))

    grew_by = large_block - small_block
    assert grew_by > BLOCK, (
        f"an eight-times-larger block cost only {grew_by:,} more bytes — "
        "if the block does not move the peak, something else is holding the file"
    )
    assert grew_by < 32 * BLOCK, f"grew by {grew_by:,} bytes, far more than the extra blocks"

    # And with the small block, the whole 8 MB file is planned in a fraction of its own size.
    assert small_block < big.stat().st_size / 20, (
        f"peaked at {small_block:,} bytes for a {big.stat().st_size:,}-byte file"
    )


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
