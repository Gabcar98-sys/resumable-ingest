"""Building the files the tests ingest.

Deterministic on purpose — a fixture that changes between runs turns "the count is wrong" into a
question about the fixture. Every row is derived from its index, so a failure can be reproduced
by looking at the line number the assertion printed.
"""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.rows import TupleRow, dict_row

from resumable_ingest.chunking import plan_chunks
from resumable_ingest.config import Settings
from resumable_ingest.db import Pool
from resumable_ingest.queue import create_job

HEADER = "sku,quantity,unit_price,sold_at,channel"

CHANNELS = ("store", "web", "phone")


def csv_line(index: int) -> str:
    """A good row. `index` is 0-based over the data rows."""
    return (
        f"SKU-{index % 997:04d},"
        f"{index % 9 + 1},"
        f"{(index % 5000) / 100:.2f},"
        f"2026-0{index % 9 + 1}-1{index % 9} 08:{index % 60:02d}:00,"
        f"{CHANNELS[index % 3]}"
    )


def write_csv(
    path: Path,
    rows: int,
    *,
    bad_every: int = 0,
    trailing_newline: bool = True,
) -> int:
    """Write a CSV and return how many of its rows are meant to be rejected.

    `bad_every` plants a row the parser must refuse — a quantity that is a word, which is the
    single most common thing an exported spreadsheet does to a numeric column.
    """
    bad = 0
    # Written a line at a time rather than joined: the memory test builds a 200,000-row file,
    # and a fixture that needs the whole thing resident to write it would be an odd way to open
    # an argument about bounded memory.
    with path.open("w", encoding="utf-8", newline="") as fh:
        fh.write(HEADER)
        for index in range(rows):
            if bad_every and index % bad_every == 0:
                fh.write(f"\nSKU-{index:04d},twelve,10.00,2026-01-01 00:00:00,store")
                bad += 1
            else:
                fh.write("\n" + csv_line(index))
        if trailing_newline:
            fh.write("\n")
    return bad


async def enqueue(
    conn: AsyncConnection[TupleRow], settings: Settings, path: Path
) -> tuple[UUID, int, int]:
    """Plan and enqueue a file the way the upload endpoint will. Returns (job, rows, chunks)."""
    total, chunks = plan_chunks(path, settings.chunk_rows)
    job_id = await create_job(
        conn,
        filename=path.name,
        stored_path=str(path),
        byte_size=path.stat().st_size,
        total_rows=total,
        chunks=chunks,
    )
    return job_id, total, len(chunks)


async def counts(p: Pool, job_id: UUID) -> dict[str, int]:
    """Everything an assertion in this suite needs, in one round trip."""
    async with p.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT (SELECT count(*) FROM ingest_rows    WHERE job_id = %(j)s) AS accepted,"
            "       (SELECT count(*) FROM ingest_rejects WHERE job_id = %(j)s) AS rejected,"
            "       (SELECT count(DISTINCT line_no) FROM ingest_rows WHERE job_id = %(j)s)"
            "                                                        AS distinct_lines,"
            "       (SELECT count(*) FROM ingest_chunks WHERE job_id = %(j)s) AS chunks,"
            "       (SELECT count(*) FROM ingest_chunks"
            "         WHERE job_id = %(j)s AND status = 'done')      AS chunks_done,"
            "       (SELECT count(*) FROM ingest_chunks"
            "         WHERE job_id = %(j)s AND status = 'dead')      AS chunks_dead",
            {"j": job_id},
        )
        row = await cur.fetchone()

    assert row is not None
    return {key: int(value) for key, value in row.items()}
