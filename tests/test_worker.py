"""The tests this repository exists to be able to point at.

Everything here runs against a real PostgreSQL. There is no way to fake it: `SKIP LOCKED` and
`ON CONFLICT DO NOTHING` are the implementation, so a test that stubs the database is a test
that would pass against no implementation at all.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from uuid import UUID

import pytest
from psycopg.rows import dict_row

from resumable_ingest.config import Settings
from resumable_ingest.db import Pool
from resumable_ingest.queue import claim_chunk, job_progress
from resumable_ingest.worker import process_chunk
from tests.factories import counts, enqueue, write_csv

# Big enough that a worker is still busy when the test gets round to killing it, small enough
# that the suite stays under a minute. At 250 rows per chunk this is 240 chunks.
KILL_TEST_ROWS = 60_000


async def drain(p: Pool, settings: Settings, worker_id: str, idle_rounds: int = 5) -> int:
    """Work the queue in-process until it stays empty. Returns chunks processed.

    A worker that finds nothing does not stop immediately: with SKIP LOCKED an empty result
    means "nothing free right now", which during a race is different from "nothing left".
    """
    processed = 0
    idle = 0
    while idle < idle_rounds:
        claim = await claim_chunk(p, worker_id, settings.lease_seconds, settings.max_attempts)
        if claim is None:
            idle += 1
            await asyncio.sleep(0.05)
            continue
        idle = 0
        await process_chunk(p, settings, claim, worker_id)
        processed += 1
    return processed


async def line_coverage(p: Pool, job_id: UUID) -> dict[str, int | None]:
    """Every line the job wrote, accepted or rejected, counted two ways.

    If `written` equals `distinct` there are no duplicates; if both equal the row count and the
    range runs from 2 to rows+1 without a hole, there are no gaps either. That pair of facts is
    the whole claim on the front of the README.
    """
    async with p.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "WITH touched AS ("
            "  SELECT line_no FROM ingest_rows    WHERE job_id = %(j)s"
            "  UNION ALL"
            "  SELECT line_no FROM ingest_rejects WHERE job_id = %(j)s"
            ")"
            "SELECT count(*) AS written, count(DISTINCT line_no) AS distinct_lines,"
            "       min(line_no) AS first_line, max(line_no) AS last_line FROM touched",
            {"j": job_id},
        )
        row = await cur.fetchone()

    assert row is not None
    return dict(row)


async def eventually(
    p: Pool,
    job_id: UUID,
    predicate: Callable[[dict[str, int]], bool],
    timeout: float,
    what: str,
) -> dict[str, int]:
    deadline = time.monotonic() + timeout
    seen: dict[str, int] = {}
    while time.monotonic() < deadline:
        seen = await counts(p, job_id)
        if predicate(seen):
            return seen
        await asyncio.sleep(0.05)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}; last saw {seen}")


def spawn_worker(settings: Settings, worker_id: str) -> subprocess.Popen[bytes]:
    """A real worker, in its own process, configured the way the container is."""
    env = os.environ | {
        "INGEST_DATABASE_URL": settings.database_url,
        "INGEST_UPLOAD_DIR": str(settings.upload_dir),
        "INGEST_CHUNK_ROWS": str(settings.chunk_rows),
        "INGEST_LEASE_SECONDS": str(settings.lease_seconds),
        "INGEST_MAX_ATTEMPTS": str(settings.max_attempts),
        "INGEST_WORKER_ID": worker_id,
        "INGEST_LOG_JSON": "false",
    }
    return subprocess.Popen(
        [sys.executable, "-m", "resumable_ingest", "worker"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


# ---------------------------------------------------------------------------------------------


async def test_one_worker_takes_the_whole_file(db: Pool, settings: Settings, uploads: Path) -> None:
    path = uploads / "sales.csv"
    bad = write_csv(path, 1000, bad_every=100)

    async with db.connection() as conn:
        job_id, total, chunks = await enqueue(conn, settings, path)

    assert (total, chunks) == (1000, 4)
    assert await drain(db, settings, "solo") == 4

    seen = await counts(db, job_id)
    assert seen["accepted"] == 1000 - bad
    assert seen["rejected"] == bad
    assert seen["chunks_done"] == 4

    async with db.connection() as conn:
        progress = await job_progress(conn, job_id)
    assert progress is not None
    assert progress["status"] == "completed"


async def test_four_workers_process_each_row_exactly_once(
    db: Pool, settings: Settings, uploads: Path
) -> None:
    """Four workers, one file, and no coordination between them beyond the table.

    The assertion that matters is not that it finished — it is that `written == distinct`. Two
    workers landing on the same chunk is allowed by design; two rows for one line is not.
    """
    path = uploads / "sales.csv"
    write_csv(path, 5000, bad_every=250)

    async with db.connection() as conn:
        job_id, total, chunks = await enqueue(conn, settings, path)

    done = await asyncio.gather(*(drain(db, settings, f"worker-{i}") for i in range(4)))

    assert sum(done) == chunks, "every chunk claimed once, and none claimed twice"
    assert min(done) > 0, "all four workers actually did work"

    coverage = await line_coverage(db, job_id)
    assert coverage["written"] == total
    assert coverage["distinct_lines"] == total
    assert (coverage["first_line"], coverage["last_line"]) == (2, total + 1)


async def test_an_expired_lease_goes_back_in_the_queue(
    db: Pool, settings: Settings, uploads: Path
) -> None:
    """Nothing tells the database that a worker died. The deadline passing is the only signal."""
    path = uploads / "sales.csv"
    write_csv(path, 250)
    async with db.connection() as conn:
        await enqueue(conn, settings, path)

    first = await claim_chunk(db, "gone", settings.lease_seconds, settings.max_attempts)
    assert first is not None

    # While the lease holds, the chunk is nobody else's.
    assert await claim_chunk(db, "other", settings.lease_seconds, settings.max_attempts) is None

    await asyncio.sleep(settings.lease_seconds + 0.5)

    second = await claim_chunk(db, "other", settings.lease_seconds, settings.max_attempts)
    assert second is not None
    assert second.chunk_id == first.chunk_id
    assert second.attempts == first.attempts + 1


async def test_a_chunk_that_always_fails_is_buried(
    db: Pool, settings: Settings, uploads: Path
) -> None:
    """One unreadable file must not become an infinite supply of work.

    After `max_attempts` the chunk is dead and the job says `failed` — which is the honest
    answer. Reporting `completed` on a file that was only partly read is the failure mode this
    whole design is trying not to have.
    """
    path = uploads / "sales.csv"
    write_csv(path, 250)
    async with db.connection() as conn:
        job_id, _, _ = await enqueue(conn, settings, path)
        # Point the job at a file that is not there: every attempt now raises.
        await conn.execute(
            "UPDATE ingest_jobs SET stored_path = %s WHERE id = %s",
            (str(uploads / "vanished.csv"), job_id),
        )

    assert await drain(db, settings, "unlucky") == settings.max_attempts

    seen = await counts(db, job_id)
    assert seen["chunks_dead"] == 1
    assert seen["accepted"] == 0

    async with db.connection() as conn:
        progress = await job_progress(conn, job_id)
    assert progress is not None
    assert progress["status"] == "failed"


@pytest.mark.slow
async def test_a_killed_worker_costs_nothing_but_time(
    db: Pool, settings: Settings, uploads: Path
) -> None:
    """Kill the worker mid-file. Start another. The file finishes, exactly once, end to end.

    SIGKILL, not an exception and not a cancelled task: a process that is shot runs no cleanup,
    releases no lease and closes no connection. That is the case the design has to survive, and
    the only way to test it is to actually do it.
    """
    path = uploads / "big.csv"
    expected_bad = write_csv(path, KILL_TEST_ROWS, bad_every=500)

    async with db.connection() as conn:
        job_id, total, chunks = await enqueue(conn, settings, path)
    assert total == KILL_TEST_ROWS

    victim = spawn_worker(settings, "victim")
    try:
        await eventually(
            db, job_id, lambda c: c["chunks_done"] >= 3, timeout=60, what="the worker to get going"
        )
    finally:
        victim.kill()
    victim.wait(timeout=30)

    at_death = await counts(db, job_id)
    assert at_death["chunks_done"] < chunks, "the kill has to land mid-file to prove anything"

    # Nobody is running. Whatever the victim was holding is still marked claimed, and stays
    # that way until its lease runs out — there is no cleanup path, because there was no
    # cleanup.
    await asyncio.sleep(0.2)
    assert (await counts(db, job_id))["chunks_done"] == at_death["chunks_done"]

    survivor = spawn_worker(settings, "survivor")
    try:
        await eventually(
            db,
            job_id,
            lambda c: c["chunks_done"] == c["chunks"],
            timeout=180,
            what="the survivor to finish the file",
        )
    finally:
        survivor.terminate()
        survivor.wait(timeout=30)

    seen = await counts(db, job_id)
    assert seen["accepted"] == total - expected_bad
    assert seen["rejected"] == expected_bad

    coverage = await line_coverage(db, job_id)
    assert coverage["written"] == total, "no gaps: every line of the file was accounted for"
    assert coverage["distinct_lines"] == total, "no duplicates: no line was written twice"
    assert (coverage["first_line"], coverage["last_line"]) == (2, total + 1)

    async with db.connection() as conn:
        progress = await job_progress(conn, job_id)
    assert progress is not None
    assert progress["status"] == "completed"
