"""The connection pool, and the one Windows footgun that costs an afternoon.

Row factories are chosen per cursor rather than on the pool. Setting ``dict_row`` pool-wide
makes every cursor claim to yield tuples while yielding dicts, and the type checker believes
the claim. Asking for it at the cursor gives ``AsyncCursor[DictRow]``, which is true.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from psycopg import AsyncConnection
from psycopg.rows import TupleRow
from psycopg_pool import AsyncConnectionPool

from .config import Settings

Pool = AsyncConnectionPool[AsyncConnection[TupleRow]]


def install_windows_event_loop_policy() -> None:
    """Use the selector loop on Windows.

    psycopg's async connections wait on the socket with ``loop.add_reader``, which the default
    Proactor loop does not implement. Without this, every connection attempt on Windows dies
    with ``NotImplementedError`` from somewhere deep in asyncio, and the traceback says nothing
    about psycopg. Linux and macOS are unaffected; CI never hits this line.
    """
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@asynccontextmanager
async def pool(settings: Settings, *, wait: bool = True) -> AsyncIterator[Pool]:
    """Open a pool for the lifetime of the block, and close it on the way out.

    ``open=False`` then ``await open()`` on purpose: opening in the constructor happens on
    whatever loop is current at import time, which is rarely the one that will use it.

    ``wait`` decides what an unreachable database means at startup. A worker or a migration has
    nothing to do without one, so it waits. The API does not: an instance that refuses to boot
    during a database blip crashloops, and an orchestrator that could have taken it out of
    rotation on a failing readiness probe instead spends the outage restarting containers. So
    the API starts, answers ``/health``, and reports itself unready until the pool connects.
    """
    p: Pool = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.pool_min_size,
        max_size=settings.pool_max_size,
        open=False,
    )
    await p.open(wait=wait, timeout=30)
    try:
        yield p
    finally:
        await p.close()
