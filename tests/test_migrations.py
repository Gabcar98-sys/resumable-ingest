"""The migration runner: it applies, it records, and it does not apply twice."""

from __future__ import annotations

from psycopg import AsyncConnection
from psycopg.rows import dict_row

from resumable_ingest.db import Pool
from resumable_ingest.migrate import apply_migrations


async def test_schema_is_there(db: Pool) -> None:
    async with db.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
        )
        tables = {row["table_name"] for row in await cur.fetchall()}

    assert {"ingest_jobs", "ingest_chunks", "ingest_rows", "ingest_rejects"} <= tables


async def test_rerunning_applies_nothing(database_url: str) -> None:
    """The session fixture already migrated. A second pass must be a no-op, not an error."""
    conn: AsyncConnection[tuple[object, ...]] = await AsyncConnection.connect(database_url)
    try:
        assert await apply_migrations(conn) == []
    finally:
        await conn.close()


async def test_a_row_cannot_be_ingested_twice(db: Pool) -> None:
    """The primary key of ingest_rows *is* the exactly-once guarantee. Prove it directly.

    Everything else in this repository — leases, retries, SKIP LOCKED — is about not wasting
    work. This is the constraint that makes duplicated work harmless, so it gets its own test
    with no machinery around it.
    """
    async with db.connection() as conn:
        await conn.execute(
            "INSERT INTO ingest_jobs (id, filename, stored_path, byte_size, total_rows) "
            "VALUES ('11111111-1111-1111-1111-111111111111', 'x.csv', '/tmp/x.csv', 10, 1)"
        )
        for _ in range(3):
            await conn.execute(
                "INSERT INTO ingest_rows (job_id, line_no, payload) "
                "VALUES ('11111111-1111-1111-1111-111111111111', 42, '{\"a\": 1}') "
                "ON CONFLICT DO NOTHING"
            )

        cur = await conn.execute("SELECT count(*) FROM ingest_rows")
        row = await cur.fetchone()

    assert row is not None
    assert row[0] == 1, "three inserts of the same line must leave one row"
