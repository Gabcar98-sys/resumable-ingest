"""Crash-safe bulk CSV ingestion.

A file is split into chunks at upload time, the chunks are a queue in PostgreSQL, and workers
claim them with ``FOR UPDATE SKIP LOCKED``. Nothing here is exactly-once *delivery* — that does
not exist. A chunk may be handed out more than once; every row lands once anyway, because
``ingest_rows`` is keyed by ``(job_id, line_no)`` and the insert is ``ON CONFLICT DO NOTHING``.
"""

__version__ = "0.1.0"
