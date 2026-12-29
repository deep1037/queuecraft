from fastapi.testclient import TestClient
from app.main import app, jobs, ready

client = TestClient(app)


def test_health():
    response = client.get("/health")
    assert response.status_code == 200


def test_priority_validation():
    response = client.post("/api/jobs", json={"payload": {}, "priority": 9})
    assert response.status_code == 400


def test_idempotency():
    first = client.post("/api/jobs", json={"payload": {"sleep_seconds": 0.01}, "idempotency_key": "demo"})
    second = client.post("/api/jobs", json={"payload": {"different": True}, "idempotency_key": "demo"})
    assert first.status_code == 202
    assert second.status_code == 200 or second.status_code == 202
    assert first.json()["id"] == second.json()["id"]


def test_persisted_job_is_shared_in_sqlite_store():
    response = client.post("/api/jobs", json={"payload": {"sleep_seconds": 0.01}, "idempotency_key": "persist-check"})
    job_id = response.json()["id"]
    fetched = client.get(f"/api/jobs/{job_id}")
    assert fetched.status_code == 200
    assert fetched.json()["id"] == job_id
