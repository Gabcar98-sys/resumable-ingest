"""The loop: claim a chunk, process it, mark it done in the same transaction that wrote its rows.

What makes this survive being killed is not error handling — a killed process runs no error
handler. It is that the only durable state change is one transaction. Kill the process before it
commits and nothing happened; the lease runs out and someone re-claims the chunk. Kill it after
and the chunk is done, its rows are in, and the same lease expiry hands nobody anything.

The window in between, where a chunk is claimed but its transaction is in flight, is the only
place two workers can end up on the same chunk. That is allowed, and it is not a bug: both write
the same ``(job_id, line_no)`` keys, the second set collides, and the file still ends up with
each row exactly once. See ADR-0002.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import socket
from pathlib import Path

from .chunking import read_header, read_slice
from .config import Settings, get_settings
from .db import Pool, pool
from .logs import new_correlation_id
from .queue import Claim, claim_chunk, commit_chunk, release_chunk, renew_lease, settle_job
from .rows import parse_slice

log = logging.getLogger(__name__)

#: How long to wait before asking for work again when the queue is empty. Deliberately a poll
#: and not LISTEN/NOTIFY: a quarter second of latency on a batch job nobody is watching is not
#: worth a second code path that has to be kept correct when connections drop. See ADR-0001.
IDLE_POLL_SECONDS = 0.25


def _default_worker_id() -> str:
    """Hostname plus pid — under compose or ECS the hostname is the container id."""
    return f"{socket.gethostname()}-{os.getpid()}"


def _install_signal_handlers(stopping: asyncio.Event) -> None:
    """SIGTERM means finish the chunk in hand and stop, not drop it.

    A worker killed with SIGKILL is the interesting case and is handled by the lease. This is
    the polite one: an orchestrator draining a node gets a clean exit and no redone work.
    """
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stopping.set)
        except NotImplementedError:
            # Windows has no add_signal_handler. The fallback runs the handler off the loop,
            # which is fine for setting an Event.
            signal.signal(sig, lambda *_: stopping.set())


async def _renew_until_cancelled(p: Pool, claim: Claim, worker_id: str, lease_seconds: int) -> None:
    """Keep the claim alive while the chunk is being worked on.

    Renewed at a third of the lease so two renewals can be lost before it lapses. Losing it is
    logged rather than acted on: the work in flight is idempotent, so the worst case is that a
    chunk gets done twice, which costs time and changes no data.
    """
    interval = max(lease_seconds / 3, 0.5)
    while True:
        await asyncio.sleep(interval)
        if not await renew_lease(p, claim.chunk_id, worker_id, lease_seconds):
            log.warning(
                "lease lost while working",
                extra={"chunk_id": claim.chunk_id, "worker_id": worker_id},
            )
            return


async def process_chunk(p: Pool, settings: Settings, claim: Claim, worker_id: str) -> None:
    new_correlation_id()
    path = Path(claim.stored_path)
    renewal = asyncio.create_task(
        _renew_until_cancelled(p, claim, worker_id, settings.lease_seconds)
    )
    try:
        # Reading the file is blocking, and blocking the loop here would stop the renewal task
        # from running — the worker would lose its own lease while holding the CPU.
        header = await asyncio.to_thread(read_header, path)
        text = await asyncio.to_thread(read_slice, path, claim.byte_from, claim.byte_to)

        accepted, rejected = parse_slice(text, header, claim.line_from)

        async with p.connection() as conn:
            await commit_chunk(conn, claim, accepted, rejected)
            finished = await settle_job(conn, claim.job_id)

        log.info(
            "chunk done",
            extra={
                "chunk_id": claim.chunk_id,
                "job_id": str(claim.job_id),
                "seq": claim.seq,
                "accepted": len(accepted),
                "rejected": len(rejected),
                "attempt": claim.attempts,
            },
        )
        if finished:
            log.info("job finished", extra={"job_id": str(claim.job_id), "status": finished})

    # Broad on purpose: one malformed chunk must not take the worker down. It goes back to the
    # queue with the reason attached, and the attempt counter is what stops it looping forever.
    except Exception as exc:
        log.exception("chunk failed", extra={"chunk_id": claim.chunk_id})
        await release_chunk(p, claim, repr(exc), settings.max_attempts)

        # The chunk that just failed may have been the job's last outstanding one, and if that
        # attempt buried it, nothing else is coming to notice. Settling only on the success
        # path left such a job reporting `pending` for ever — with every chunk dead.
        async with p.connection() as conn:
            buried = await settle_job(conn, claim.job_id)
        if buried:
            log.info("job finished", extra={"job_id": str(claim.job_id), "status": buried})
    finally:
        renewal.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await renewal


async def _sleep_unless_stopping(stopping: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stopping.wait(), timeout=seconds)


async def run_worker(settings: Settings | None = None) -> int:
    settings = settings or get_settings()
    worker_id = settings.worker_id or _default_worker_id()

    stopping = asyncio.Event()
    _install_signal_handlers(stopping)

    log.info("worker up", extra={"worker_id": worker_id, "chunk_rows": settings.chunk_rows})
    processed = 0

    async with pool(settings) as p:
        while not stopping.is_set():
            claim = await claim_chunk(p, worker_id, settings.lease_seconds, settings.max_attempts)
            if claim is None:
                await _sleep_unless_stopping(stopping, IDLE_POLL_SECONDS)
                continue

            await process_chunk(p, settings, claim, worker_id)
            processed += 1

    log.info("worker down", extra={"worker_id": worker_id, "chunks_processed": processed})
    return 0
