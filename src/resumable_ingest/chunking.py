"""Where to cut the file.

A chunk is a byte range that begins and ends on a line boundary. Working the ranges out once, at
upload time, is what lets a worker seek straight to its own slice instead of reading — and
discarding — everything before it. With four workers and no byte ranges, the fourth one reads
the whole file to reach its share; the cost of that is quadratic in the number of workers.

The walk reads the file in blocks and remembers only the offsets it is about to write down, so
planning a 2 GB file costs the same memory as planning a 2 KB one.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

BLOCK_SIZE = 1 << 20  # 1 MiB


@dataclass(frozen=True, slots=True)
class ChunkSpec:
    seq: int
    byte_from: int
    byte_to: int
    #: Physical line number of the first data row, header counted as line 1. Rejects are
    #: reported with this number, so it has to be the number an editor would show.
    line_from: int
    row_count: int


def _newline_offsets(fh: BinaryIO, block_size: int) -> Iterator[int]:
    """Every ``\\n`` position in the file, in order."""
    base = 0
    while block := fh.read(block_size):
        start = 0
        while (found := block.find(b"\n", start)) != -1:
            yield base + found
            start = found + 1
        base += len(block)


def plan_chunks(
    path: Path, chunk_rows: int, block_size: int = BLOCK_SIZE
) -> tuple[int, list[ChunkSpec]]:
    """Return ``(total data rows, chunks)`` for a CSV whose first line is a header.

    A file whose last line has no trailing newline still ends in a row, and that row is counted.
    Getting this wrong silently drops the last record of every file some tools produce.
    """
    if chunk_rows < 1:
        raise ValueError("chunk_rows must be at least 1")

    size = path.stat().st_size
    chunks: list[ChunkSpec] = []

    with path.open("rb") as fh:
        offsets = _newline_offsets(fh, block_size)

        header_end = next(offsets, None)
        if header_end is None:
            # No newline anywhere: a header with no rows, or an empty file. Either way there
            # is nothing to hand to a worker.
            return 0, []

        data_start = header_end + 1
        seq = 0
        total = 0
        chunk_start = data_start
        rows_here = 0
        first_line = 2
        line_no = 1
        last_line_end = data_start

        for newline in offsets:
            line_no += 1
            total += 1
            rows_here += 1
            last_line_end = newline + 1

            if rows_here == chunk_rows:
                chunks.append(ChunkSpec(seq, chunk_start, last_line_end, first_line, rows_here))
                seq += 1
                chunk_start = last_line_end
                first_line = line_no + 1
                rows_here = 0

    if last_line_end < size:
        # The tail with no newline after it.
        total += 1
        rows_here += 1

    if rows_here:
        chunks.append(ChunkSpec(seq, chunk_start, size, first_line, rows_here))

    return total, chunks


def read_header(path: Path) -> str:
    """The first line, without its newline. Workers need it to name the fields they parse."""
    with path.open("rb") as fh:
        return fh.readline().decode("utf-8-sig", errors="replace").rstrip("\r\n")


def read_slice(path: Path, byte_from: int, byte_to: int) -> str:
    """The bytes of one chunk, decoded.

    ``utf-8`` with replacement rather than strict: one invalid byte in a 200,000-row export
    should cost the operator one rejected row, not the whole file.
    """
    with path.open("rb") as fh:
        fh.seek(byte_from)
        return fh.read(byte_to - byte_from).decode("utf-8", errors="replace")
