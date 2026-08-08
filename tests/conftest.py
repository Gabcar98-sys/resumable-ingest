"""One PostgreSQL container for the whole session, one clean schema per test.

Testcontainers rather than a `services:` block in CI, because the tests then behave identically
on a laptop and on a runner, and because the kill test needs a database whose lifetime it owns.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from psycopg import AsyncConnection
from testcontainers.community.postgres import PostgresContainer

from resumable_ingest.config import Settings
from resumable_ingest.db import Pool, install_windows_event_loop_policy, pool
from resumable_ingest.migrate import apply_migrations

# Must happen before any event loop exists, so at import time rather than inside a fixture.
install_windows_event_loop_policy()

TABLES = ("ingest_rejects", "ingest_rows", "ingest_chunks", "ingest_jobs")


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    # driver=None asks for a plain `postgresql://` URL; the default is a SQLAlchemy one with
    # `+psycopg2` in it, which psycopg refuses.
    with PostgresContainer("postgres:16-alpine", driver=None) as container:
        url = container.get_connection_url()

        async def migrate() -> None:
            conn = await AsyncConnection.connect(url)
            try:
                await apply_migrations(conn)
            finally:
                await conn.close()

        asyncio.run(migrate())
        yield url


@pytest.fixture
def uploads(tmp_path: Path) -> Path:
    directory = tmp_path / "uploads"
    directory.mkdir()
    return directory


@pytest.fixture
def settings(database_url: str, uploads: Path) -> Settings:
    """Short leases and small chunks: the tests are about the mechanism, not about throughput."""
    return Settings(
        database_url=database_url,
        upload_dir=uploads,
        log_json=False,
        lease_seconds=2,
        chunk_rows=250,
        max_attempts=3,
    )


@pytest.fixture
async def db(settings: Settings) -> AsyncIterator[Pool]:
    """A pool against an empty schema.

    Truncated before the test rather than after: a failing test leaves its rows behind to be
    looked at, and the next one still starts clean.
    """
    async with pool(settings) as p:
        async with p.connection() as conn:
            await conn.execute(f"TRUNCATE {', '.join(TABLES)} CASCADE")
        yield p
