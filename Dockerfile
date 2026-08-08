# syntax=docker/dockerfile:1

# Two stages. The builder resolves the lockfile into a virtualenv; the runtime copies that
# virtualenv and the source, and nothing else. uv, the compiler toolchain and the package
# index all stay behind — there is nothing in the shipped image that could install anything.

FROM python:3.13-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.12.3 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Dependencies before source, from the lockfile alone. Editing a Python file then rebuilds one
# layer instead of re-resolving every package.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project

COPY src/ ./src/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev


FROM python:3.13-slim AS runtime

# A fixed high uid rather than the image default: the process writes nothing outside the
# uploads volume, so it has no reason to be able to.
RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --from=builder --chown=app:app /app/src /app/src

# Created here, owned by `app`, even though nothing in the image writes to it. When Docker first
# mounts an empty named volume over a directory that exists in the image, it copies that
# directory's ownership and mode onto the volume. Without this line the volume is created owned
# by root, and the API — running as uid 10001 — gets EACCES on the first upload, from a path that
# looks perfectly normal in `docker inspect`.
RUN mkdir -p /var/lib/ingest/uploads && chown app:app /var/lib/ingest/uploads

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    INGEST_UPLOAD_DIR=/var/lib/ingest/uploads

USER app
EXPOSE 8000

# No hardcoded role: compose runs this same image three times — migrate, api, worker.
ENTRYPOINT ["python", "-m", "resumable_ingest"]
CMD ["api"]
