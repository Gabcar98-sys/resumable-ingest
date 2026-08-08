"""The HTTP surface, against a real database and a real worker.

The app is built per test with its pool injected instead of running the lifespan: the pool the
tests already have is the one truncated between them, and letting the app open a second one
would leave rows behind that the next test would find.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from uuid import UUID

import pytest
from httpx import ASGITransport, AsyncClient

from resumable_ingest.api import CORRELATION_HEADER, create_app
from resumable_ingest.config import Settings, get_settings
from resumable_ingest.db import Pool
from resumable_ingest.storage import safe_name
from tests.factories import HEADER, write_csv
from tests.test_worker import drain


@pytest.fixture
async def client(db: Pool, settings: Settings) -> AsyncIterator[AsyncClient]:
    app = create_app()
    app.state.pool = db
    app.dependency_overrides[get_settings] = lambda: settings
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://ingest.test") as c:
        yield c


async def upload(client: AsyncClient, path: Path) -> dict[str, object]:
    with path.open("rb") as fh:
        response = await client.post("/api/v1/jobs", files={"file": (path.name, fh, "text/csv")})
    assert response.status_code == 202, response.text
    body: dict[str, object] = response.json()
    return body


async def test_health_does_not_need_the_database(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


async def test_ready_does(client: AsyncClient) -> None:
    response = await client.get("/ready")
    assert response.status_code == 200
    assert response.json()["database"] == "reachable"


async def test_upload_queues_the_file(client: AsyncClient, tmp_path: Path) -> None:
    path = tmp_path / "sales.csv"
    write_csv(path, 1000)

    body = await upload(client, path)
    assert body["total_rows"] == 1000
    assert body["chunks"] == 4
    assert body["filename"] == "sales.csv"

    # 202 and not 201: nothing has been ingested yet, and the status endpoint says so.
    status = await client.get(f"/api/v1/jobs/{body['job_id']}")
    assert status.status_code == 200
    assert status.json()["status"] == "pending"
    assert status.json()["rows_accepted"] == 0


async def test_a_file_with_no_rows_is_refused(client: AsyncClient, tmp_path: Path) -> None:
    path = tmp_path / "empty.csv"
    path.write_text(HEADER + "\n", encoding="utf-8", newline="")

    with path.open("rb") as fh:
        response = await client.post("/api/v1/jobs", files={"file": ("empty.csv", fh, "text/csv")})

    assert response.status_code == 422
    assert "no data rows" in response.text


@pytest.mark.parametrize(
    ("sent", "stored"),
    [
        ("../../etc/passwd", "passwd"),
        (r"..\..\windows\system32\drivers\etc\hosts", "hosts"),
        ("....//....//evil.csv", "evil.csv"),
        (None, "upload.csv"),
        ("  .hidden  ", "hidden"),
        ("a" * 400, "a" * 200),
    ],
)
def test_a_hostile_filename_is_reduced_to_a_name(sent: str | None, stored: str) -> None:
    """Directly, because by the time a request reaches the endpoint Starlette has already
    stripped the directories — so the endpoint test below cannot tell a working `safe_name`
    from one that does nothing."""
    assert safe_name(sent) == stored


async def test_the_file_on_disk_is_named_by_us_not_by_the_caller(
    client: AsyncClient, tmp_path: Path, uploads: Path
) -> None:
    """The stored name is a uuid; the sent name is only ever shown back."""
    path = tmp_path / "sales.csv"
    write_csv(path, 10)

    with path.open("rb") as fh:
        response = await client.post(
            "/api/v1/jobs", files={"file": ("../../etc/passwd", fh, "text/csv")}
        )

    assert response.status_code == 202
    assert response.json()["filename"] == "passwd"

    stored = list(uploads.glob("*.csv"))
    assert len(stored) == 1
    assert stored[0].parent == uploads
    UUID(stored[0].stem)  # raises if the name on disk came from anywhere but uuid4()


async def test_status_follows_the_workers(
    client: AsyncClient, db: Pool, settings: Settings, tmp_path: Path
) -> None:
    path = tmp_path / "sales.csv"
    bad = write_csv(path, 1000, bad_every=100)
    body = await upload(client, path)

    await drain(db, settings, "api-test")

    status = (await client.get(f"/api/v1/jobs/{body['job_id']}")).json()
    assert status["status"] == "completed"
    assert status["chunks_done"] == status["chunks"] == 4
    assert status["rows_accepted"] == 1000 - bad
    assert status["rows_rejected"] == bad
    assert status["finished_at"] is not None


async def test_rejects_are_grouped_by_rule(
    client: AsyncClient, db: Pool, settings: Settings, tmp_path: Path
) -> None:
    """What an operator needs is "900 rows have a malformed quantity", not 900 rows."""
    path = tmp_path / "sales.csv"
    bad = write_csv(path, 1000, bad_every=10)
    body = await upload(client, path)
    await drain(db, settings, "api-test")

    report = (await client.get(f"/api/v1/jobs/{body['job_id']}/rejects")).json()
    assert report["total"] == bad
    assert [r["rule"] for r in report["by_rule"]] == ["quantity_not_a_number"]
    assert report["by_rule"][0]["count"] == bad
    assert report["by_rule"][0]["sample_lines"] == [2, 12, 22, 32, 42]

    # Line numbers are the file's own, so they can be pasted into an editor's "go to line".
    assert report["items"][0]["line_no"] == 2
    assert report["items"][0]["raw"].startswith("SKU-0000,twelve")


async def test_rejects_page_by_line_number(
    client: AsyncClient, db: Pool, settings: Settings, tmp_path: Path
) -> None:
    path = tmp_path / "sales.csv"
    write_csv(path, 1000, bad_every=10)
    body = await upload(client, path)
    await drain(db, settings, "api-test")

    first = (await client.get(f"/api/v1/jobs/{body['job_id']}/rejects?limit=10")).json()
    assert len(first["items"]) == 10
    assert first["next_after"] == first["items"][-1]["line_no"]

    second = (
        await client.get(
            f"/api/v1/jobs/{body['job_id']}/rejects?limit=10&after={first['next_after']}"
        )
    ).json()
    assert next(i["line_no"] for i in second["items"]) > first["next_after"]

    tail = (await client.get(f"/api/v1/jobs/{body['job_id']}/rejects?limit=500")).json()
    assert tail["next_after"] is None


async def test_unknown_job_is_404(client: AsyncClient) -> None:
    missing = "11111111-1111-1111-1111-111111111111"
    assert (await client.get(f"/api/v1/jobs/{missing}")).status_code == 404
    assert (await client.get(f"/api/v1/jobs/{missing}/rejects")).status_code == 404


async def test_the_correlation_id_comes_back(client: AsyncClient) -> None:
    mine = await client.get("/health", headers={CORRELATION_HEADER: "trace-me-42"})
    assert mine.headers[CORRELATION_HEADER] == "trace-me-42"

    theirs = await client.get("/health")
    assert theirs.headers[CORRELATION_HEADER]
