# 2. Exactly-once is a property of the write, not of the delivery

**Status:** accepted · **Date:** 2026-08-07

## Context

The claim on the front of this repository is that a killed worker costs no duplicated rows and no
missing ones. It would be easy to write that as "exactly-once delivery", and it would be false.

Exactly-once delivery does not exist. A worker that has finished its work and is about to record
that fact can die in between, and nothing on either side can tell that case apart from a worker
that died before starting. Whatever the queue does next is a guess. Systems that advertise
exactly-once are doing what is described below and naming it after the outcome instead of the
mechanism.

So the question is not how to deliver a chunk exactly once. It is how to make delivering it twice
cost nothing.

## Decision

Delivery is at-least-once, and every write is idempotent.

`ingest_rows` is keyed by `(job_id, line_no)` and nothing else. That key is not a constraint added
for safety on top of a design — it *is* the design. Line 5,001 of job X is one row in the
database or it is not, and no amount of reprocessing changes which. The same holds for
`ingest_rejects`, so a redone chunk does not report the same bad row twice either.

Every insert carries `ON CONFLICT DO NOTHING`. Reprocessing a chunk of 5,000 rows of which 5,000
are already present is a no-op that costs one index probe per row.

This is also why the inserts are `executemany` and not `COPY`. `COPY` is several times faster and
cannot express a conflict clause; a reprocessed chunk would abort on the first collision with a
unique violation. Throughput that turns a retry into an error is not throughput worth having, and
the chunk is a batch already, which is where most of the win was.

## Consequences

- Two workers can hold the same chunk — after a lease expires under a worker that was only slow,
  not dead — and the result is identical to one worker holding it. The race is allowed rather
  than prevented, which is much cheaper than preventing it.
- The guarantee survives things the queue knows nothing about. Replay the whole file into the
  same job and the row count does not move.
- It depends on `line_no` being the physical line number in the uploaded file and being stable
  across runs. That is why chunks store byte offsets worked out once at upload, and why
  `plan_chunks` counts a final line with no trailing newline — an off-by-one there would shift
  every line number in the last chunk and quietly break the key's meaning.
- The guarantee is about *this* database. If a worker also called an external API per row, that
  call would have no such key and the property would not extend to it. Nothing here does, and
  anything added later would have to bring its own idempotency key.
- `tests/test_worker.py::test_a_killed_worker_costs_nothing_but_time` asserts the outcome by
  killing a real process, and `test_a_row_cannot_be_ingested_twice` asserts the mechanism
  directly, with no machinery around it.
