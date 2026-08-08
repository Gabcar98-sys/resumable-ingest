# resumable-ingest

**Kill the worker halfway through a 200,000-row file. Start it again. The file finishes with every
row processed exactly once — no gaps, no duplicates.** Python 3.13, FastAPI, PostgreSQL as the
queue, and a test that proves it by actually killing the process.

[![CI](https://github.com/Gabcar98-sys/resumable-ingest/actions/workflows/ci.yml/badge.svg)](https://github.com/Gabcar98-sys/resumable-ingest/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Python 3.13](https://img.shields.io/badge/Python-3.13-3776AB)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791)

## Why this exists

Somebody sends a file. It is large, it is partly wrong, and it has to end up in a database exactly
once — including when the process reading it is killed halfway through, which on any orchestrator
that can reschedule a container is a Tuesday rather than a disaster.

That job is easy to write and hard to make true. The usual version reads the file into memory,
loops over the rows, and works perfectly until the day it is handed a file ten times bigger or the
pod is evicted at row 140,000. Then it either loses the tail of the file or ingests the first half
twice, and both failures are silent — the count looks plausible and nobody checks.

This repository is that job written so that neither can happen, with the guarantees expressed as
tests instead of prose. It is the third and largest of a set that keeps circling the same problem:

| | |
| --- | --- |
| [IngestaWeb](https://github.com/Gabcar98-sys/Portafolio/tree/main/IngestaWeb) | The same validation and reconciliation entirely in the browser, no backend |
| [pos-ledger-api](https://github.com/Gabcar98-sys/pos-ledger-api) | `POST /api/v1/imports` — one request, one transaction, small files |
| **this** | At scale, on a queue, with the worker dying |

## Stack

| | |
| --- | --- |
| **API** | FastAPI on Python 3.13, async throughout, OpenAPI at `/docs` |
| **Queue** | PostgreSQL 16 — a table claimed with `FOR UPDATE SKIP LOCKED` ([ADR-0001](docs/adr/0001-postgres-is-the-queue.md)) |
| **Data** | `psycopg` 3 async, SQL written out in full, no ORM ([ADR-0005](docs/adr/0005-numbered-sql-migrations-and-no-orm.md)) |
| **Guarantee** | At-least-once delivery + idempotent writes ([ADR-0002](docs/adr/0002-exactly-once-is-a-property-of-the-write.md)) |
| **Logging** | JSON to stdout, correlation id carried through a `ContextVar`, standard library only |
| **Tests** | pytest + **Testcontainers** running a real PostgreSQL; the kill test kills a real process |
| **Quality** | `ruff` (incl. bandit rules) and `mypy --strict`, both enforced in CI |
| **Container** | Multi-stage Dockerfile, non-root, one image run three ways |

## Run it in 60 seconds

```bash
git clone https://github.com/Gabcar98-sys/resumable-ingest && cd resumable-ingest
docker compose up
```

That is the whole setup — database, schema, API and **two** workers. Nothing to install, no
connection string to edit. Then open **<http://localhost:8000/docs>**.

```bash
curl -F "file=@sales.csv" http://localhost:8000/api/v1/jobs
curl http://localhost:8000/api/v1/jobs/<id>
```

> If the host already runs PostgreSQL on 5432, start it as `POSTGRES_PORT=55432 docker compose up`
> — otherwise the container's port mapping loses to the local instance and the errors make no
> sense.

### The demo worth doing

Upload something large, then kill a worker while it is running:

```bash
docker compose kill worker
```

Watch the other one pick up the abandoned chunk when its lease runs out, then bring the dead one
back with `docker compose up -d worker`. The final `rows_accepted + rows_rejected` equals the
number of rows in the file. It equals it whether you do this once or ten times.

## How it works

```mermaid
flowchart LR
    client([client])

    subgraph api["FastAPI"]
        upload["POST /jobs<br/>stream to disk · plan chunks"]
        status["GET /jobs/:id<br/>GET /jobs/:id/rejects"]
    end

    subgraph pg["PostgreSQL 16"]
        jobs[["ingest_jobs"]]
        chunks[["ingest_chunks<br/><b>the queue</b><br/>lease · attempts"]]
        rows[["ingest_rows<br/><b>PK (job_id, line_no)</b>"]]
        rejects[["ingest_rejects<br/>rule · line_no"]]
    end

    subgraph workers["workers · N replicas"]
        w1["claim → read slice → parse"]
    end

    vol[("shared volume<br/>uploads")]

    client --> upload --> vol
    upload --> jobs
    upload --> chunks
    client --> status --> rows

    w1 -->|"FOR UPDATE SKIP LOCKED"| chunks
    vol -.->|"seek to byte range"| w1
    w1 -->|"ON CONFLICT DO NOTHING"| rows
    w1 --> rejects
```

An upload is walked once to find where each chunk of 5,000 lines starts and ends in bytes, and
those ranges become rows in `ingest_chunks`. Workers claim a chunk, seek straight to their slice,
parse it, and write the rows — **all inside the transaction that also marks the chunk done**.

## What's interesting here

### The kill test

```python
victim = spawn_worker(settings, "victim")
await eventually(db, job_id, lambda c: c["chunks_done"] >= 3, ...)
victim.kill()
```

A real subprocess, a real `SIGKILL`. A process that is shot runs no cleanup, releases no lease and
closes no connection — that is precisely the case worth testing, and mocking it away is how a
system ends up with recovery code that has never once run. A second worker starts, and the
assertions at the end are:

```python
assert coverage["written"] == total  # no gaps
assert coverage["distinct_lines"] == total  # no duplicates
```

### Exactly-once is a lie unless you say what you mean

There is no such thing as exactly-once delivery, and a system claiming it is doing something else
and naming it after the result. What happens here is **at-least-once delivery with idempotent
writes**: `ingest_rows` is keyed by `(job_id, line_no)` and every insert carries `ON CONFLICT DO
NOTHING`, so a chunk processed twice — after a crash, or by two workers whose leases overlapped —
produces the same rows as a chunk processed once.

That is also why the inserts are `executemany` and not `COPY`. `COPY` is faster and cannot express
a conflict clause, so a retried chunk would abort on the first collision. Speed that turns a retry
into an error is not speed worth having. [ADR-0002](docs/adr/0002-exactly-once-is-a-property-of-the-write.md).

### Constant memory, asserted rather than described

"Streaming" is the easiest word to put in a README and one of the easier things to get wrong. So
`tests/test_memory.py` measures it with `tracemalloc`: a file ten times larger plans in the same
peak memory, and the peak is bounded by the read block rather than by the file.

Measuring it turned up something worth knowing — the ceiling is **twice** the block size, not
once, because for an instant on every iteration two blocks are alive: the one being read into and
the one still bound to the loop variable. The test asserts the real bound, not the tidy one.

### Rejected rows are data

A bad row is not an exception. `GET /api/v1/jobs/{id}/rejects` answers with a summary grouped by
rule first — `quantity_not_a_number: 900` — and the individual rows second, with the line numbers
they had in the uploaded file. Nobody fixes a 60,000-row file one line at a time; they fix the
rule that produced 900 of the failures and re-export. Syntax is judged before meaning, so the
report is stable between runs. [ADR-0004](docs/adr/0004-rejected-rows-are-data.md).

## Tests

```bash
uv sync --extra dev
uv run pytest
```

**56 tests**, all of the database ones against a real PostgreSQL 16 started by Testcontainers —
real row locks, real unique violations, real `SKIP LOCKED`. There is no in-memory substitute that
would mean anything: the implementation *is* those three features, so a stubbed test would pass
against no implementation at all.

They need a running Docker daemon and nothing else; CI uses the runner's.

What they cover beyond the happy paths: the kill and recovery, four workers racing for one file's
chunks, a lease expiring and the chunk going back in the queue, a chunk that always fails being
buried after `max_attempts` and the job reported `failed` rather than `completed`, every rejection
rule by name, line numbers surviving chunk boundaries, a file with no trailing newline keeping its
last row, and path traversal in an uploaded filename.

## Decisions

| # | Decision |
| --- | --- |
| [0001](docs/adr/0001-postgres-is-the-queue.md) | The queue is a table; no broker |
| [0002](docs/adr/0002-exactly-once-is-a-property-of-the-write.md) | Exactly-once is a property of the write, not the delivery |
| [0003](docs/adr/0003-chunks-leases-and-one-transaction.md) | Leased chunks, finished in the transaction that writes their rows |
| [0004](docs/adr/0004-rejected-rows-are-data.md) | A rejected row is data, not an exception |
| [0005](docs/adr/0005-numbered-sql-migrations-and-no-orm.md) | Numbered `.sql` migrations, and no ORM above them |
| [0006](docs/adr/0006-uploads-live-on-a-shared-volume.md) | Uploads on a shared volume — and why that is the first thing to replace |

## Endpoints

| | |
| --- | --- |
| `POST /api/v1/jobs` | Upload a CSV. 202 with the row and chunk counts; 422 if it has no data rows |
| `GET /api/v1/jobs` | Recent jobs |
| `GET /api/v1/jobs/{id}` | Progress: chunks done, rows accepted, rows rejected, status |
| `GET /api/v1/jobs/{id}/rejects?rule=&after=&limit=` | Grouped by rule, then paged by line number |
| `GET /health` · `GET /ready` | Liveness without a database; readiness with one |

## Configuration

Every setting is an environment variable prefixed `INGEST_`, and every one has a default that
works against the compose stack.

| | | |
| --- | --- | --- |
| `INGEST_DATABASE_URL` | `postgresql://ingest:ingest@localhost:5432/ingest` | |
| `INGEST_UPLOAD_DIR` | `./uploads` | Shared between the API and the workers |
| `INGEST_CHUNK_ROWS` | `5000` | Rows per unit of work — and the most work a crash can cost |
| `INGEST_LEASE_SECONDS` | `30` | How long a claim survives a silent worker |
| `INGEST_MAX_ATTEMPTS` | `5` | After this a chunk is buried and the job is `failed` |
| `INGEST_LOG_JSON` | `true` | `false` for readable lines while developing |

## License

MIT — see [LICENSE](LICENSE).
