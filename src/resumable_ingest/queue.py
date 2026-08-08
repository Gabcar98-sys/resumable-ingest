"""The queue, which is a table.

No broker. A chunk is a row, claiming it is an ``UPDATE`` guarded by ``FOR UPDATE SKIP LOCKED``,
and finishing it is part of the same transaction that writes its rows. That last property is the
one worth the whole design: there is no moment at which a chunk is marked done but its rows are
not there, or its rows are there and it is not marked done. Redis or RabbitMQ would each have
put that boundary between two systems, and the gap between them is where the duplicates live.

See ADR-0001 (Postgres is the queue) and ADR-0002 (why exactly-once is a property of the writes,
not of the queue).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.rows import TupleRow, dict_row
from psycopg.types.json import Jsonb

from .chunking import ChunkSpec
from .db import Pool
from .rows import Accepted, Rejected

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Claim:
    chunk_id: int
    job_id: UUID
    seq: int
    byte_from: int
    byte_to: int
    line_from: int
    row_count: int
    attempts: int
    stored_path: str


# The inner SELECT is the queue. SKIP LOCKED is what lets N workers run the identical statement
# at the same instant and each walk away with a different row instead of queueing behind each
# other — without it this is a single-worker system with extra containers.
#
# `lease_expires_at NULLS FIRST` puts never-claimed chunks ahead of expired ones, so a healthy
# backlog is drained before the leftovers of a crash are retried. The partial index on
# (lease_expires_at NULLS FIRST, id) exists to make this exact ORDER BY free.
_CLAIM = """
UPDATE ingest_chunks AS c
   SET status           = 'running',
       claimed_by       = %(worker)s,
       lease_expires_at = now() + make_interval(secs => %(lease)s),
       attempts         = c.attempts + 1
  FROM ingest_jobs AS j
 WHERE j.id = c.job_id
   AND c.id = (
         SELECT id
           FROM ingest_chunks
          WHERE attempts < %(max_attempts)s
            AND (status = 'pending' OR (status = 'running' AND lease_expires_at < now()))
          ORDER BY lease_expires_at NULLS FIRST, id
          FOR UPDATE SKIP LOCKED
          LIMIT 1
       )
RETURNING c.id, c.job_id, c.seq, c.byte_from, c.byte_to, c.line_from, c.row_count,
          c.attempts, j.stored_path
"""


async def create_job(
    conn: AsyncConnection[TupleRow],
    *,
    filename: str,
    stored_path: str,
    byte_size: int,
    total_rows: int,
    chunks: list[ChunkSpec],
) -> UUID:
    """Insert the job and its chunks in one transaction.

    Both or neither: a job whose chunks are half written is a job that reports itself finished
    after processing part of the file.
    """
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "INSERT INTO ingest_jobs (filename, stored_path, byte_size, total_rows, status) "
            "VALUES (%s, %s, %s, %s, %s) RETURNING id",
            (filename, stored_path, byte_size, total_rows, "pending" if chunks else "completed"),
        )
        row = await cur.fetchone()
        if row is None:  # pragma: no cover — INSERT … RETURNING always returns
            raise RuntimeError("the job insert returned no id")
        job_id: UUID = row["id"]

        if chunks:
            await cur.executemany(
                "INSERT INTO ingest_chunks "
                "(job_id, seq, byte_from, byte_to, line_from, row_count) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                [(job_id, c.seq, c.byte_from, c.byte_to, c.line_from, c.row_count) for c in chunks],
            )

    return job_id


async def claim_chunk(
    pool: Pool, worker_id: str, lease_seconds: int, max_attempts: int
) -> Claim | None:
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            _CLAIM,
            {"worker": worker_id, "lease": lease_seconds, "max_attempts": max_attempts},
        )
        row = await cur.fetchone()

    if row is None:
        return None
    return Claim(
        chunk_id=row["id"],
        job_id=row["job_id"],
        seq=row["seq"],
        byte_from=row["byte_from"],
        byte_to=row["byte_to"],
        line_from=row["line_from"],
        row_count=row["row_count"],
        attempts=row["attempts"],
        stored_path=row["stored_path"],
    )


async def renew_lease(pool: Pool, chunk_id: int, worker_id: str, lease_seconds: int) -> bool:
    """Push the deadline out. False means the claim was already lost.

    The ``claimed_by`` check is not decoration: if this worker stalled long enough for the lease
    to expire, another worker owns the chunk now, and quietly extending a lease it no longer
    holds would let two workers believe they own it at once.
    """
    async with pool.connection() as conn:
        cur = await conn.execute(
            "UPDATE ingest_chunks "
            "   SET lease_expires_at = now() + make_interval(secs => %(lease)s) "
            " WHERE id = %(id)s AND claimed_by = %(worker)s AND status = 'running'",
            {"id": chunk_id, "worker": worker_id, "lease": lease_seconds},
        )
        return cur.rowcount == 1


async def commit_chunk(
    conn: AsyncConnection[TupleRow],
    claim: Claim,
    accepted: list[Accepted],
    rejected: list[Rejected],
) -> None:
    """Write the rows and close the chunk, atomically.

    ``ON CONFLICT DO NOTHING`` is the exactly-once guarantee, and it is why this is
    ``executemany`` and not ``COPY``. COPY is several times faster and cannot express a conflict
    clause; a reprocessed chunk would abort on the first primary-key collision. Speed that turns
    a retry into an error is not speed worth having.
    """
    async with conn.transaction():
        if accepted:
            await conn.cursor().executemany(
                "INSERT INTO ingest_rows (job_id, line_no, payload) VALUES (%s, %s, %s) "
                "ON CONFLICT DO NOTHING",
                [(claim.job_id, a.line_no, Jsonb(a.payload)) for a in accepted],
            )
        if rejected:
            await conn.cursor().executemany(
                "INSERT INTO ingest_rejects (job_id, line_no, rule, detail, raw) "
                "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                [(claim.job_id, r.line_no, r.rule, r.detail, r.raw) for r in rejected],
            )
        await conn.execute(
            "UPDATE ingest_chunks "
            "   SET status = 'done', lease_expires_at = NULL, last_error = NULL "
            " WHERE id = %s",
            (claim.chunk_id,),
        )


async def release_chunk(pool: Pool, claim: Claim, error: str, max_attempts: int) -> None:
    """Hand a failed chunk back, or bury it.

    A chunk that has burned every attempt becomes ``dead`` rather than staying claimable
    forever: one row that reliably crashes the parser must not keep a worker busy for the rest
    of the deployment's life.
    """
    status = "dead" if claim.attempts >= max_attempts else "pending"
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE ingest_chunks "
            "   SET status = %(status)s, claimed_by = NULL, lease_expires_at = NULL, "
            "       last_error = %(error)s "
            " WHERE id = %(id)s",
            {"id": claim.chunk_id, "status": status, "error": error[:2000]},
        )
    log.warning(
        "chunk released",
        extra={"chunk_id": claim.chunk_id, "status": status, "attempts": claim.attempts},
    )


async def settle_job(conn: AsyncConnection[TupleRow], job_id: UUID) -> str | None:
    """Mark the job finished once no chunk of it is outstanding. Returns the new status.

    ``failed`` when any chunk was buried — the file was processed as far as it could be, and
    saying "completed" about it would be a lie the operator only discovers by counting rows.
    """
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "UPDATE ingest_jobs AS j"
            "   SET status = CASE WHEN s.dead > 0 THEN 'failed'::job_status"
            "                     ELSE 'completed'::job_status END,"
            "       finished_at = now()"
            "  FROM (SELECT count(*) FILTER (WHERE status NOT IN ('done', 'dead')) AS open,"
            "               count(*) FILTER (WHERE status = 'dead')                AS dead"
            "          FROM ingest_chunks WHERE job_id = %(job)s) AS s"
            " WHERE j.id = %(job)s AND s.open = 0 AND j.finished_at IS NULL"
            " RETURNING j.status",
            {"job": job_id},
        )
        row = await cur.fetchone()

    return None if row is None else str(row["status"])


async def job_progress(conn: AsyncConnection[TupleRow], job_id: UUID) -> dict[str, Any] | None:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT j.id, j.filename, j.status, j.total_rows, j.byte_size,"
            "       j.created_at, j.finished_at,"
            "       count(c.*)                                        AS chunks,"
            "       count(c.*) FILTER (WHERE c.status = 'done')       AS chunks_done,"
            "       count(c.*) FILTER (WHERE c.status = 'dead')       AS chunks_dead,"
            "       (SELECT count(*) FROM ingest_rows    r WHERE r.job_id = j.id) AS rows_accepted,"
            "       (SELECT count(*) FROM ingest_rejects x WHERE x.job_id = j.id) AS rows_rejected"
            "  FROM ingest_jobs j LEFT JOIN ingest_chunks c ON c.job_id = j.id"
            " WHERE j.id = %(job)s"
            " GROUP BY j.id",
            {"job": job_id},
        )
        return await cur.fetchone()
