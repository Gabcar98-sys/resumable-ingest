# 1. PostgreSQL is the queue

**Status:** accepted · **Date:** 2026-08-07

## Context

The work in this system is "process rows 5,001 to 10,000 of that file". Something has to hand
those units out to whichever worker is free, exactly once where possible and more than once
rather than never where not, and has to notice when a worker takes one and never comes back.

That is a queue, and the reflex is to reach for one: Redis with RQ, RabbitMQ, Celery over either,
SQS if it is going to run on AWS anyway. All of them work. Each of them adds a second piece of
durable state to a system that already has one.

The problem with the second piece is not operational, it is that the two pieces cannot be written
to together. Acknowledging a message and committing the rows it produced are two writes to two
systems, and there is no ordering of them that is safe: acknowledge first and a crash loses the
rows, commit first and a crash redelivers a message whose work is already done. Every queue-based
pipeline has this seam, and every one of them ends up solving it in the database anyway, with an
idempotency key.

## Decision

The queue is a table, `ingest_chunks`, and claiming from it is one statement:

```sql
UPDATE ingest_chunks SET status = 'running', claimed_by = …, lease_expires_at = now() + …
 WHERE id = (SELECT id FROM ingest_chunks
              WHERE status = 'pending' OR (status = 'running' AND lease_expires_at < now())
              ORDER BY lease_expires_at NULLS FIRST, id
              FOR UPDATE SKIP LOCKED LIMIT 1)
```

`SKIP LOCKED` is what makes this a queue rather than a bottleneck: N workers run the identical
statement at the same instant and each walks away with a different row, because a locked row is
passed over instead of waited on. Without it this is a single-worker system with extra containers.

The payoff is in [ADR-0003](0003-chunks-leases-and-one-transaction.md): finishing a chunk is part
of the same transaction that writes its rows, so the seam described above does not exist here.
There is no acknowledgement to lose, because there is no second system to acknowledge to.

Polling, at 250 ms, rather than `LISTEN`/`NOTIFY`. A quarter of a second of latency on a batch
job nobody is watching is not worth a second code path that has to stay correct across dropped
connections and missed notifications while the queue is draining.

## Consequences

- One piece of durable state. `docker compose up` is a database and two processes, backups are
  one `pg_dump`, and "is the queue up" and "is the database up" are the same question.
- The queue is queryable. "Which chunks are stuck, on which worker, retried how many times" is a
  `SELECT` — with a broker it is a management UI, if the broker has one.
- This does not scale to millions of messages a second, and nothing here needs to. The ceiling is
  a few thousand claims a second on modest hardware, which for chunks of 5,000 rows is tens of
  millions of rows a second of nominal throughput. The real ceiling is the inserts.
- Every idle worker runs four queries a second against an empty table. It is an indexed lookup
  hitting the partial index and nothing else, but it is not free, and at a hundred workers it
  would be the argument for `LISTEN`/`NOTIFY`.
- The claim query and the index that serves it have to be kept in agreement by hand:
  `ORDER BY lease_expires_at NULLS FIRST, id` matches the partial index in `0001_ingest_schema.sql`
  exactly, and changing one without the other silently turns every claim into a sequential scan.
