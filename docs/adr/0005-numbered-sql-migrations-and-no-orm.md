# 5. Numbered SQL files for migrations, and no ORM above them

**Status:** accepted · **Date:** 2026-08-07

## Context

The Python default is SQLAlchemy with Alembic, and it is a good default. Alembic earns its keep
when there is a set of ORM models that can be diffed against the live schema to generate a
migration.

This system has no such models. Its schema *is* its design: a partial index whose column order
matches one `ORDER BY`, a composite primary key that is the correctness argument of the whole
repository, a check constraint saying a running chunk must have a deadline. None of that is
expressible as model attributes, and none of it is what autogenerate produces. What would be left
of Alembic here is a migration runner with a plugin system.

The same question applies one layer up. An ORM's value is that it keeps application objects and
tables in step. The queries in this system are the claim statement in
[ADR-0001](0001-postgres-is-the-queue.md), one `INSERT … ON CONFLICT DO NOTHING`, and a couple of
aggregates. Expressing those through a query builder makes them longer and harder to compare
against an `EXPLAIN`.

## Decision

Migrations are `.sql` files in `src/resumable_ingest/migrations/`, applied in filename order, and
recorded in a `schema_migrations` table. The runner is `migrate.py`, about forty lines. It takes
a transaction-scoped advisory lock first, so two containers starting at the same instant do not
race each other into the same `CREATE TABLE`.

Forward only. There is no downgrade; a mistake is corrected by a new file.

Data access is `psycopg` 3 with SQL written out in full. No ORM, no query builder, no repository
layer.

Migrating is its own command — `python -m resumable_ingest migrate` — and its own one-shot
container in compose, rather than something the API does on startup. With an API and two workers
booting simultaneously, migrating on startup means three processes racing for the same DDL. The
advisory lock would in fact save them, and depending on a lock to rescue an ordering that could
simply have been made explicit is a bad habit to build into a template.

## Consequences

- The schema is readable as one file, in the language it is actually written in, with the
  reasoning in comments next to the constraint it explains.
- Row factories are chosen per cursor rather than pool-wide. Setting `dict_row` on the pool makes
  every cursor claim to yield tuples while yielding dicts, and the type checker believes the
  claim; asking at the cursor gives `AsyncCursor[DictRow]`, which is true.
- No downgrades, and no protection against writing a migration that locks a large table. Both are
  acceptable at this size and would not be at ten times it.
- Porting to another database would mean rewriting the queries. `FOR UPDATE SKIP LOCKED`,
  `ON CONFLICT`, `jsonb` and `make_interval` are all PostgreSQL; there is no seam here and there
  was never going to be one worth having.
- Every query is visible to `EXPLAIN` without turning on a logger to find out what was generated.
