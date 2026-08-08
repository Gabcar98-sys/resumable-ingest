"""Getting the upload onto disk without ever holding it in memory.

The file is the one thing in this system that has no size limit worth assuming. Everything here
works in fixed-size blocks so that a 2 GB upload costs the same resident memory as a 2 KB one —
which is the second claim on the front of the README, and the one a load test finds out about.

Workers read these files by byte range, so they must land somewhere every process can see. Under
compose that is a shared volume. In a real deployment it would be object storage, and the only
part that would change is this module — see ADR-0006.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Protocol
from uuid import UUID, uuid4

log = logging.getLogger(__name__)

BLOCK_SIZE = 1 << 20  # 1 MiB

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")

# Both separators, always, rather than `Path(name).name`. On Linux — which is where this runs —
# a backslash is an ordinary character, so `Path(r"..\..\etc\hosts").name` is the entire string.
# The developer's Windows machine says "hosts" and the container says the whole path, and the
# test that was supposed to prove the sanitising works passes on the laptop either way.
_SEPARATORS = re.compile(r"[\\/]")


class AsyncReadable(Protocol):
    """The part of Starlette's UploadFile this module actually uses."""

    async def read(self, size: int = -1, /) -> bytes: ...


def safe_name(filename: str | None) -> str:
    """Reduce a client-supplied filename to something that cannot escape the upload directory.

    Only ever used for display and for the stored file's suffix; the name on disk is a uuid.
    Even so: a name arriving over HTTP is attacker-controlled, and `../../etc/cron.d/x` is what
    happens when it is joined to a path unexamined.
    """
    stem = _SEPARATORS.split((filename or "").strip())[-1]
    cleaned = _UNSAFE.sub("_", stem).strip("._")
    return cleaned[:200] or "upload.csv"


async def save_upload(
    source: AsyncReadable, directory: Path, filename: str | None, block: int = BLOCK_SIZE
) -> tuple[UUID, Path, int]:
    """Stream the body to a new file. Returns ``(id, path, bytes written)``.

    Written synchronously inside the coroutine on purpose: a 1 MiB write into the page cache
    costs microseconds, and handing each block to a thread would spend more time on the handoff
    than on the write.
    """
    directory.mkdir(parents=True, exist_ok=True)
    upload_id = uuid4()
    path = directory / f"{upload_id}.csv"

    written = 0
    try:
        with path.open("wb") as fh:
            while chunk := await source.read(block):
                fh.write(chunk)
                written += len(chunk)
    except BaseException:
        # A half-written file must not survive to be planned and handed to a worker.
        path.unlink(missing_ok=True)
        raise

    # `original_filename` and not `filename`: LogRecord already has a `filename` attribute, and
    # `logging` raises KeyError from the call site rather than letting a formatter deal with it.
    # See the note on `_RESERVED` in logs.py.
    log.info(
        "upload stored",
        extra={
            "upload_id": str(upload_id),
            "bytes": written,
            "original_filename": safe_name(filename),
        },
    )
    return upload_id, path, written
