import asyncio
import json

import httpx
import pytest
from fastapi.testclient import TestClient
from fastapi.exceptions import RequestValidationError

from app.main import create_app


@pytest.fixture
def app():
    return create_app(queue_max_size=1, start_worker=False)


@pytest.fixture
def test_queue(app):
    return app.state.worker.queue


@pytest.fixture
def client(app):
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def job_data():
    return {
        "payment_reference": "PAY-123",
        "amount": 2500,
        "currency": "GBP",
        "order_id": "ORD-001",
    }


def test_health_check(client):
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}



def test_create_job_returns_id_and_queued_status(client):
    response = client.post(
        "/jobs",
        json={
            "payment_reference": "PAY-123",
            "amount": 2500,
            "currency": "GBP",
            "order_id": "ORD-001"
        }
    )

    assert response.status_code == 201

    data = response.json()

    assert "job_id" in data
    assert data["status"] == "queued"


def test_create_job_rejects_negative_amount(client):
    response = client.post(
        "/jobs",
        json={
            "payment_reference": "PAY-123",
            "amount": -500,
            "currency": "GBP",
            "order_id": "ORD-001"
        }
    )

    assert response.status_code == 422


def test_create_job_adds_job_to_queue(client, test_queue, job_data):
    response = client.post(
        "/jobs",
        json=job_data
    )

    assert response.status_code == 201
    assert response.json()["status"] == "queued"



    assert test_queue.qsize() == 1

    queued_job = test_queue.get_nowait()

    assert queued_job["job_id"] == response.json()["job_id"]
    assert queued_job["data"] == job_data


def test_full_queue_rejects_submission_and_preserves_first_job(client, test_queue, job_data):
    first = client.post("/jobs", json=job_data)
    assert first.status_code == 201

    rejected = client.post("/jobs", json=job_data)

    assert rejected.status_code == 503
    assert rejected.json() == {"detail": "Job queue is full"}
    assert test_queue.get_nowait()["job_id"] == first.json()["job_id"]
    assert test_queue.empty()
    assert client.post("/jobs", json=job_data).status_code == 201


@pytest.mark.parametrize("field", ["payment_reference", "order_id"])
def test_identifier_length_limit(client, test_queue, job_data, field):
    job_data[field] = "x" * 129
    response = client.post("/jobs", json=job_data)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", field]
    assert test_queue.empty()

    job_data[field] = " " + "x" * 128 + " "
    assert client.post("/jobs", json=job_data).status_code == 201
    assert test_queue.get_nowait()["data"][field] == "x" * 128


def test_job_body_byte_limit(client, test_queue, job_data):
    body = json.dumps(job_data).encode()
    body = body.ljust(4096)
    headers = {"Content-Type": "application/json"}
    assert client.post("/jobs", content=body + b" ", headers=headers).status_code == 413
    assert test_queue.empty()
    assert client.post("/jobs", content=body, headers=headers).status_code == 201


def test_streamed_job_body_is_limited_without_content_length(app, test_queue, job_data):
    async def chunks():
        yield json.dumps(job_data).encode().ljust(4096)
        yield b" "

    async def submit():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            return await client.post(
                "/jobs", content=chunks(), headers={"Content-Type": "application/json"}
            )

    response = asyncio.run(submit())
    assert "content-length" not in response.request.headers
    assert response.status_code == 413
    assert response.json() == {"detail": "Job payload too large"}
    assert test_queue.empty()


@pytest.mark.parametrize(
    "body",
    [
        '{"extra":' + "[" * 1200 + "0" + "]" * 1200 + "}",
        '{"payment_reference":"PAY-123","amount":1e1000,"currency":"GBP","order_id":"ORD-001"}',
        '{"payment_reference":"\\ud800","amount":2500,"currency":"GBP","order_id":"ORD-001"}',
        '{"\\ud800":0}',
    ],
    ids=["deep-nesting", "overflowing-amount", "surrogate-reference", "surrogate-field-name"],
)
@pytest.mark.parametrize("existing_job", [False, True], ids=["empty-store", "populated-store"])
def test_malformed_requests_return_422_without_changing_jobs(app, test_queue, job_data, body, existing_job):
    worker = app.state.worker
    stored_jobs = {}
    if existing_job:
        accepted = worker.submit(job_data)
        stored_jobs[accepted["job_id"]] = worker.get_job(accepted["job_id"])

    encoded_body = body.encode("utf-8")
    assert len(encoded_body) < 4096
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post(
            "/jobs", content=encoded_body, headers={"Content-Type": "application/json"}
        )
        assert response.status_code == 422
        detail = response.json()["detail"]
        assert detail
        for error in detail:
            assert set(error) == {"loc", "type", "msg"}
            assert error["loc"][0] == "body"
            assert error["type"] and error["msg"]
        json.dumps(response.json(), ensure_ascii=False, allow_nan=False).encode("utf-8")

        with worker._lock:
            assert worker._jobs == stored_jobs
            assert not worker._expires_at
        with test_queue.mutex:
            assert list(test_queue.queue) == list(stored_jobs.values())
            assert test_queue.unfinished_tasks == len(stored_jobs)


@pytest.mark.parametrize(
    "text,expected",
    [
        ("Invalid café 注文 ✅", "Invalid café 注文 ✅"),
        ("Invalid \ud800 reference \udfff", "Invalid \\ud800 reference \\udfff"),
    ],
    ids=["valid-unicode", "lone-surrogates"],
)
def test_validation_diagnostics_are_safe_utf8_json(app, text, expected):
    @app.get("/test-validation-diagnostics")
    def invalid_diagnostics():
        raise RequestValidationError(
            [{
                "loc": ("body", text, 0),
                "type": text,
                "msg": text,
                "input": object(),
                "ctx": {"error": ValueError("internal diagnostic")},
            }]
        )

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/test-validation-diagnostics")
        assert response.status_code == 422
        assert response.json() == {
            "detail": [{"loc": ["body", expected, 0], "type": expected, "msg": expected}]
        }
        json.dumps(response.json(), ensure_ascii=False, allow_nan=False).encode("utf-8")


def test_standard_validation_diagnostics_preserve_documented_fields(client, job_data):
    response = client.post("/jobs", json={**job_data, "amount": -1})
    assert response.status_code == 422
    assert response.json() == {
        "detail": [{
            "loc": ["body", "amount"],
            "type": "greater_than",
            "msg": "Input should be greater than 0",
        }]
    }


def test_non_validation_exceptions_are_not_concealed(app, client, job_data, monkeypatch):
    def fail_submission(data):
        raise ValueError("unexpected submission failure")

    monkeypatch.setattr(app.state.worker, "submit", fail_submission)
    with pytest.raises(ValueError, match="unexpected submission failure"):
        client.post("/jobs", json=job_data)
