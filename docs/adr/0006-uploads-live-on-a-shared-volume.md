# 6. Uploads live on a shared volume, and that is the part that would change first

**Status:** accepted · **Date:** 2026-08-07

## Context

Workers read their chunks by byte range out of the uploaded file, which means the file has to be
reachable from every worker, not just from the API process that received it.

The honest production answer is object storage: the API streams the upload to S3, workers fetch
their byte range with a ranged `GET`, and nothing shares a filesystem. S3 supports exactly the
`Range` request this design needs, so the shape of the code would not change much.

Doing that here would mean either depending on a live AWS account, which this repository does not
have, or running MinIO in compose, which adds a container and a set of credentials to a demo
whose whole promise is `docker compose up`.

## Decision

The API writes uploads to `INGEST_UPLOAD_DIR`, which under compose is a named volume mounted into
the API read-write and into every worker **read-only**. A worker reads files and writes rows; it
has no business being able to change what was uploaded.

Files are streamed to disk in 1 MiB blocks and named after a fresh uuid. The client-supplied
filename is kept only to show back in the API, and only after `safe_name` has reduced it to a
bare name — split on both separators explicitly, because on Linux a backslash is an ordinary
character and `Path(r"..\..\etc\hosts").name` is the entire string.

`storage.py` is deliberately the only module that knows where the bytes are. Swapping it for S3
means changing `save_upload` and the two functions in `chunking.py` that open the file, and
nothing else.

## Consequences

- `docker compose up` and nothing else, which was the requirement this decision is bought with.
- **This is the part that does not scale, and it is the first thing to replace.** A shared
  filesystem across nodes means EFS or an NFS mount, both of which are slower and more fragile
  than a ranged `GET`. Stating that plainly is more useful than pretending a volume was the
  design intent.
- Nothing deletes the files. A job is finished but its upload stays, on purpose: it is what makes
  a reject report inspectable afterwards, and re-running a job against it possible. Retention is
  an operational decision with no correct default, so there is no cleanup job pretending there is
  one.
- The read-only mount is a real guard, not a gesture: a bug in a worker that opened a file for
  writing would fail immediately rather than corrupt the input for every other worker holding a
  chunk of it.
