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


def test_sqlite_worker_does_not_execute_single_job_twice():
    import time
    import uuid
    import app.main as module
    key = str(uuid.uuid4())
    with TestClient(app) as running_client:
        result = running_client.post("/api/jobs", json={
            "payload": {"sleep_seconds": 0.01}, "idempotency_key": key,
        })
        jid = result.json()["id"]
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if running_client.get(f"/api/jobs/{jid}").json()["status"] == "completed":
                break
            time.sleep(0.03)
        time.sleep(0.2)
        histories = [item for item in module.history if item["id"] == jid]
        assert len(histories) == 1
        assert histories[0]["status"] == "completed"


def test_scheduled_retry_and_cancellation_are_durable():
    import time
    import uuid
    with TestClient(app) as running_client:
        r = running_client.post("/api/jobs", json={
            "payload": {"fail": True, "sleep_seconds": 0.01},
            "scheduled_at": time.time() + 0.2, "max_attempts": 2,
            "idempotency_key": str(uuid.uuid4()),
        })
        jid = r.json()["id"]
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            job = running_client.get(f"/api/jobs/{jid}").json()
            if job["status"] == "dead_letter":
                break
            time.sleep(0.05)
        assert job["status"] == "dead_letter"
        assert job["attempt"] == 2
        planned = running_client.post("/api/jobs", json={
            "scheduled_at": time.time() + 60, "idempotency_key": str(uuid.uuid4()),
        }).json()["id"]
        assert running_client.post(f"/api/jobs/{planned}/cancel").json()["status"] == "cancelled"
        assert running_client.get(f"/api/jobs/{planned}").json()["status"] == "cancelled"


def test_concurrent_claims_only_have_one_winner():
    import concurrent.futures
    import time
    from tempfile import TemporaryDirectory
    from pathlib import Path
    from app.store import SQLiteJobStore
    with TemporaryDirectory() as td:
        db = str(Path(td) / "test.db")
        store = SQLiteJobStore(db)
        job = {"id":"single","payload":{},"priority":1,"status":"queued",
               "scheduled_at":time.time()-1,"max_attempts":2,"timeout_seconds":30,
               "attempt":0,"created_at":"2027-01-01","worker_id":None,
               "completed_at":None,"error":None,"idempotency_key":"single"}
        assert store.insert(job)
        def claim(i):
            return SQLiteJobStore(db).claim(str(i))
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            results = list(pool.map(claim, range(5)))
        assert sum(result is not None for result in results) == 1
