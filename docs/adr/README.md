# Architecture decision records

Short records of the choices that were not obvious, kept because the reasoning is worth more than
the outcome — anyone can see *what* was built by reading the code; these say what the alternative
was and what it cost to turn it down.

| # | Decision | The trade |
| --- | --- | --- |
| [0001](0001-postgres-is-the-queue.md) | The queue is a table, claimed with `FOR UPDATE SKIP LOCKED` | No broker to operate; every idle worker polls, and this is not a million-message system |
| [0002](0002-exactly-once-is-a-property-of-the-write.md) | At-least-once delivery, idempotent writes | The race is tolerated rather than prevented, which only works while every write has a key |
| [0003](0003-chunks-leases-and-one-transaction.md) | Leased chunks, finished in the transaction that writes their rows | A crash costs one chunk of redone work; a slow worker can be robbed of one |
| [0004](0004-rejected-rows-are-data.md) | Refused rows go to a table with the rule that refused them | A file that is wrong in every row stores a copy of itself |
| [0005](0005-numbered-sql-migrations-and-no-orm.md) | Numbered `.sql` files, `psycopg` and no ORM | No downgrades, and no path off PostgreSQL |
| [0006](0006-uploads-live-on-a-shared-volume.md) | Uploads on a shared volume, read-only to workers | `docker compose up` works; a shared filesystem is the first thing that would have to go |

The two claims these add up to are asserted rather than described, in
[`tests/test_worker.py`](../../tests/test_worker.py) and
[`tests/test_memory.py`](../../tests/test_memory.py).
