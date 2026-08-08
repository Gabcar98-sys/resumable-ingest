"""Numbered ``.sql`` files, applied in name order, recorded in a table.

Alembic exists and is good, and it earns its keep when there is an ORM whose models can be
diffed against the database. There is no ORM here — the schema *is* the design — so autogenerate
would have nothing to read, and what would be left is a migration runner with a plugin system.
This is that runner, in forty lines. The trade is that there is no downgrade: forward only, and
a mistake is fixed by a new file. See ADR-0005.
"""

from __future__ import annotations

import logging
from pathlib import Path

from psycopg import AsyncConnection
from psycopg.rows import TupleRow

log = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).parent / "migrations"

# An arbitrary but fixed number. Two containers starting at the same moment both try to
# migrate; this makes the second one wait for the first instead of racing it into a duplicate
# CREATE TABLE. It is a transaction-scoped lock, so a crash mid-migration releases it.
_LOCK_KEY = 0x1E6E57  # "ingest", squinting


async def apply_migrations(conn: AsyncConnection[TupleRow]) -> list[str]:
    """Apply every migration not yet recorded. Returns the names of the ones that ran."""
    applied: list[str] = []

    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK_KEY,))
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "  name       text        PRIMARY KEY,"
            "  applied_at timestamptz NOT NULL DEFAULT now()"
            ")"
        )
        cur = await conn.execute("SELECT name FROM schema_migrations")
        done = {row[0] for row in await cur.fetchall()}

        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in done:
                continue
            log.info("applying migration", extra={"migration": path.name})
            # One execute for a file with several statements: psycopg sends it as a single
            # simple-query, which is allowed precisely because no parameters are bound here.
            await conn.execute(path.read_text(encoding="utf-8"))
            await conn.execute("INSERT INTO schema_migrations (name) VALUES (%s)", (path.name,))
            applied.append(path.name)

    return applied
