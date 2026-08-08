"""The HTTP surface.

Upload is deliberately the only write. Everything after it is the workers' business, so the API
answers "what happened to my file" and nothing else — an endpoint that processed rows itself
would be a second implementation of the worker, with none of its guarantees.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI, File, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from . import __version__, logs
from .chunking import plan_chunks
from .config import Settings, get_settings
from .db import Pool, pool
from .queue import create_job, job_progress
from .storage import safe_name, save_upload

log = logging.getLogger(__name__)

CORRELATION_HEADER = "X-Correlation-Id"


# --- what goes over the wire ------------------------------------------------------------------


class JobAccepted(BaseModel):
    job_id: UUID
    filename: str
    byte_size: int
    total_rows: int = Field(description="Data rows found in the file, header excluded.")
    chunks: int = Field(description="Units of work queued for the workers.")


class JobStatus(BaseModel):
    job_id: UUID
    filename: str
    status: str = Field(description="pending · running · completed · failed")
    total_rows: int
    byte_size: int
    chunks: int
    chunks_done: int
    chunks_dead: int = Field(
        description="Chunks that exhausted their retries. Non-zero means the job failed."
    )
    rows_accepted: int
    rows_rejected: int
    created_at: datetime
    finished_at: datetime | None


class RuleCount(BaseModel):
    rule: str
    count: int
    sample_lines: list[int] = Field(description="Line numbers in the uploaded file, header is 1.")


class Reject(BaseModel):
    line_no: int
    rule: str
    detail: str | None
    raw: str


class RejectReport(BaseModel):
    job_id: UUID
    total: int
    by_rule: list[RuleCount]
    items: list[Reject]
    next_after: int | None = Field(
        description="Pass as ?after= for the next page. Null when this was the last one."
    )


# --- wiring ------------------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    settings.upload_dir.mkdir(parents=True, exist_ok=True)
    async with pool(settings, wait=False) as p:
        app.state.pool = p
        log.info("api ready", extra={"upload_dir": str(settings.upload_dir)})
        yield


def get_pool(request: Request) -> Pool:
    p: Pool = request.app.state.pool
    return p


PoolDep = Annotated[Pool, Depends(get_pool)]
SettingsDep = Annotated[Settings, Depends(get_settings)]


def create_app() -> FastAPI:
    app = FastAPI(
        title="resumable-ingest",
        version=__version__,
        summary="Bulk CSV ingestion that survives the worker being killed mid-file.",
        description=(
            "Upload a CSV and it is split into chunks; workers claim chunks from a PostgreSQL "
            "queue and write rows keyed by `(job_id, line_no)`. Because that key is unique and "
            "the insert ignores conflicts, a chunk processed twice — after a crash, or by two "
            "workers at once — leaves the file with every row ingested exactly once.\n\n"
            "Timestamps without an offset are read as UTC."
        ),
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def correlate(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        """Adopt the caller's correlation id, or mint one, and send it back out.

        A client that sent an id can find its own request in the logs; one that did not gets an
        id in the response header it can quote in a bug report.
        """
        incoming = request.headers.get(CORRELATION_HEADER)
        cid = incoming or logs.new_correlation_id()
        logs.set_correlation_id(cid)
        response = await call_next(request)
        response.headers[CORRELATION_HEADER] = cid
        return response

    # --- probes ---------------------------------------------------------------------------

    @app.get("/health", tags=["probes"], summary="Liveness — answers without a database")
    async def health() -> dict[str, str]:
        """Is the process up.

        Deliberately does not touch PostgreSQL. If liveness needed the database, one database
        blip would make the orchestrator restart every healthy instance at once, which is the
        opposite of what a restart is for.
        """
        return {"status": "ok", "version": __version__}

    @app.get("/ready", tags=["probes"], summary="Readiness — needs the database")
    async def ready(p: PoolDep) -> Response:
        """Can this instance serve traffic. Reaching PostgreSQL is the whole of it."""
        try:
            async with p.connection() as conn:
                await conn.execute("SELECT 1")
        except Exception as exc:  # noqa: BLE001 — reported, not swallowed
            log.warning("readiness failed", extra={"error": str(exc)})
            return JSONResponse({"status": "unavailable", "database": "unreachable"}, 503)
        return JSONResponse({"status": "ok", "database": "reachable"})

    # --- jobs -----------------------------------------------------------------------------

    @app.post(
        "/api/v1/jobs",
        tags=["jobs"],
        status_code=202,
        summary="Upload a CSV and queue it",
        response_model=JobAccepted,
    )
    async def upload(
        p: PoolDep,
        settings: SettingsDep,
        file: Annotated[UploadFile, File(description="CSV whose first line is a header.")],
    ) -> JobAccepted:
        """202, not 201: the rows do not exist yet and pretending otherwise invites a client to
        read them back immediately and find nothing. Poll `GET /api/v1/jobs/{id}`.

        The body is streamed to disk in 1 MiB blocks and then walked once to find the chunk
        boundaries, so the response time grows with the file and the memory does not.
        """
        name = safe_name(file.filename)
        _, path, size = await save_upload(file, settings.upload_dir, file.filename)

        total_rows, chunks = plan_chunks(path, settings.chunk_rows)
        if total_rows == 0:
            path.unlink(missing_ok=True)
            raise HTTPException(422, "the file has a header and no data rows")

        async with p.connection() as conn:
            job_id = await create_job(
                conn,
                filename=name,
                stored_path=str(path),
                byte_size=size,
                total_rows=total_rows,
                chunks=chunks,
            )

        log.info(
            "job queued",
            extra={"job_id": str(job_id), "rows": total_rows, "chunks": len(chunks)},
        )
        return JobAccepted(
            job_id=job_id,
            filename=name,
            byte_size=size,
            total_rows=total_rows,
            chunks=len(chunks),
        )

    @app.get(
        "/api/v1/jobs/{job_id}",
        tags=["jobs"],
        summary="How far along a job is",
        response_model=JobStatus,
    )
    async def status(p: PoolDep, job_id: UUID) -> JobStatus:
        async with p.connection() as conn:
            row = await job_progress(conn, job_id)
        if row is None:
            raise HTTPException(404, "no such job")
        return JobStatus(job_id=row.pop("id"), **row)

    @app.get(
        "/api/v1/jobs/{job_id}/rejects",
        tags=["jobs"],
        summary="Which rows were refused, and by which rule",
        response_model=RejectReport,
    )
    async def rejects(
        p: PoolDep,
        job_id: UUID,
        rule: Annotated[str | None, Query(description="Show only this rule.")] = None,
        after: Annotated[int, Query(ge=0, description="Line number to resume after.")] = 0,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> RejectReport:
        """The summary first, the rows second.

        Nobody fixes a 60,000-row file one line at a time. They fix the rule that produced 900
        of the failures, re-export, and upload again — so the grouping is the answer and the
        individual rows are the evidence. Paged by line number rather than OFFSET: the pages
        stay stable while workers are still writing rejects into the same job.
        """
        async with p.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT 1 FROM ingest_jobs WHERE id = %s", (job_id,))
            if await cur.fetchone() is None:
                raise HTTPException(404, "no such job")

            await cur.execute(
                "SELECT rule, count(*) AS count,"
                "       (array_agg(line_no ORDER BY line_no))[1:5] AS sample_lines"
                "  FROM ingest_rejects WHERE job_id = %s GROUP BY rule ORDER BY count DESC",
                (job_id,),
            )
            by_rule = [RuleCount(**row) for row in await cur.fetchall()]

            await cur.execute(
                "SELECT line_no, rule, detail, raw FROM ingest_rejects"
                " WHERE job_id = %(job)s AND line_no > %(after)s"
                "   AND (%(rule)s::text IS NULL OR rule = %(rule)s)"
                " ORDER BY line_no LIMIT %(limit)s",
                {"job": job_id, "after": after, "rule": rule, "limit": limit},
            )
            items = [Reject(**row) for row in await cur.fetchall()]

        return RejectReport(
            job_id=job_id,
            total=sum(r.count for r in by_rule),
            by_rule=by_rule,
            items=items,
            next_after=items[-1].line_no if len(items) == limit else None,
        )

    @app.get("/api/v1/jobs", tags=["jobs"], summary="Recent jobs")
    async def recent(
        p: PoolDep, limit: Annotated[int, Query(ge=1, le=100)] = 20
    ) -> list[dict[str, Any]]:
        async with p.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT id, filename, status, total_rows, created_at, finished_at"
                "  FROM ingest_jobs ORDER BY created_at DESC LIMIT %s",
                (limit,),
            )
            return list(await cur.fetchall())

    return app


app = create_app()
