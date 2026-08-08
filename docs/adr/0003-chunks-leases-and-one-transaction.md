# 3. Chunks, leases, and putting the whole chunk in one transaction

**Status:** accepted · **Date:** 2026-08-07

## Context

Three things had to be decided together, because each one only makes sense given the others: how
big a unit of work is, how the system finds out that a worker holding one has died, and where the
transaction boundary goes.

Nothing tells a database that a process was killed. The connection eventually drops, but a dropped
connection is indistinguishable from a slow network, and a worker that is merely paused looks
exactly like one that is gone. There is no event to subscribe to. The only thing available is
time: a claim that was supposed to be renewed and was not.

## Decision

**A chunk is a byte range covering `chunk_rows` lines**, worked out in a single pass at upload
time by `plan_chunks`. Byte ranges rather than line numbers alone, so a worker can seek straight
to its slice; without them the fourth worker has to read and discard everything the first three
are working on, and the cost of starting up is quadratic in the number of workers.

5,000 rows by default. The number is a bet on how much work it is acceptable to redo: small
chunks mean more queue round-trips, large ones mean more repeated work when a worker dies part of
the way through one. 5,000 rows puts the redo cost under a second.

**A claim is a lease with a deadline**, `lease_expires_at`, renewed by the working process at a
third of its length so two renewals can be lost before it lapses. An expired lease is what the
claim query treats as available, so nothing has to detect a death — the chunk simply becomes
claimable again. Recovery is not a code path; it is the absence of one.

**A chunk is finished inside the same transaction that writes its rows.** This is the part that
matters:

```python
async with conn.transaction():
    ...insert rows...
    ...insert rejects...
    UPDATE ingest_chunks SET status = 'done' WHERE id = …
```

There is no instant at which the rows are committed and the chunk is not marked done, or the
other way round. Kill the process before the commit and nothing happened at all; kill it after
and the work is complete. The dangerous middle state that every two-system pipeline has does not
exist, because there is only one system — which is the point of
[ADR-0001](0001-postgres-is-the-queue.md).

**Retries are immediate, and capped.** A released chunk goes straight back to `pending` with no
backoff, and after `max_attempts` claims it becomes `dead` and the job is reported `failed`. No
backoff because the two cases both argue for it: a transient failure is best retried at once, and
a permanent one should burn through its attempts quickly and be buried rather than occupy a
worker on a timer for minutes. The cap is what bounds the damage.

## Consequences

- A killed worker costs the redo of at most one chunk plus the remainder of its lease. With the
  defaults that is a few seconds. `test_a_killed_worker_costs_nothing_but_time` measures exactly
  this by killing a real process mid-file.
- A worker that is slow rather than dead can lose its lease and have a second worker start the
  same chunk. That is tolerated, not prevented — see
  [ADR-0002](0002-exactly-once-is-a-property-of-the-write.md) for why it costs nothing.
- The lease length is a real trade-off: short leases recover faster and are quicker to steal a
  chunk from a worker that was only busy; long ones are safer and leave work stalled for longer
  after a crash. Two seconds in the tests, thirty in production.
- Because the whole chunk is one transaction, a chunk cannot be partially applied — so
  `chunk_rows` also bounds the size of the largest transaction the system ever runs. Raising it
  to a million would work and would hold locks for a long time.
- Losing the lease mid-work is logged and otherwise ignored. Aborting instead would be strictly
  worse: it throws away work that was about to be committed harmlessly.
