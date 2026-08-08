"""One entry point, three commands.

The API and the worker are the same image started differently, so there is exactly one thing to
build, tag and deploy. ``migrate`` is separate because in anything with more than one instance
it belongs to the release pipeline rather than to startup.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from . import logs
from .config import get_settings
from .db import install_windows_event_loop_policy, pool
from .migrate import apply_migrations

log = logging.getLogger(__name__)


async def _migrate() -> int:
    settings = get_settings()
    async with pool(settings) as p, p.connection() as conn:
        applied = await apply_migrations(conn)
    if applied:
        log.info("migrations applied", extra={"count": len(applied), "names": applied})
    else:
        log.info("schema already up to date")
    return 0


def _serve() -> int:
    import uvicorn

    settings = get_settings()
    # log_config=None keeps uvicorn from replacing the handlers configured in main().
    uvicorn.run(
        "resumable_ingest.api:app",
        host="0.0.0.0",  # noqa: S104 — it runs in a container; the perimeter is elsewhere
        port=8000,
        log_config=None,
        access_log=True,
    )
    _ = settings
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="resumable-ingest")
    parser.add_argument(
        "command",
        choices=("api", "worker", "migrate"),
        help="api: serve HTTP · worker: drain the chunk queue · migrate: apply pending SQL",
    )
    args = parser.parse_args(argv)

    settings = get_settings()
    logs.configure(level=settings.log_level, as_json=settings.log_json)
    install_windows_event_loop_policy()

    if args.command == "migrate":
        return asyncio.run(_migrate())
    if args.command == "api":
        return _serve()

    from .worker import run_worker

    return asyncio.run(run_worker())


if __name__ == "__main__":
    sys.exit(main())
