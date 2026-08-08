"""Settings, from the environment and nowhere else.

There is no configuration file to edit before running this. Every value below has a default
that works against the ``docker compose`` stack, and every one can be overridden with an
``INGEST_``-prefixed environment variable.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="INGEST_", env_file=".env", extra="ignore")

    database_url: str = "postgresql://ingest:ingest@localhost:5432/ingest"

    #: Where uploaded files are written. The API writes them, the workers read them, so in
    #: compose this is a shared volume. In a real deployment it would be object storage —
    #: see ADR-0006, which is about why it deliberately is not, here.
    upload_dir: Path = Path("./uploads")

    #: Rows per chunk. Small chunks mean more queue round-trips; large ones mean more work
    #: repeated when a worker dies mid-chunk. 5.000 puts the redo cost under a second.
    chunk_rows: int = 5_000

    #: How long a claim is good for. A worker renews it while it works; if the process dies,
    #: the lease runs out and the chunk becomes claimable again. This is the only mechanism
    #: by which "the worker is gone" ever becomes a fact the system knows.
    lease_seconds: int = 30

    #: Give up on a chunk after this many attempts and mark it dead, rather than letting one
    #: poisonous chunk be retried until the end of time.
    max_attempts: int = 5

    pool_min_size: int = 1
    pool_max_size: int = 8

    log_level: str = "INFO"
    #: Human-readable lines locally, one JSON object per line everywhere else.
    log_json: bool = True

    #: Identifies this process in ``ingest_chunks.claimed_by``. Defaults to the hostname,
    #: which under compose or ECS is the container id — enough to find the logs.
    worker_id: str = ""


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
