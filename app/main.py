import asyncio
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from enum import IntEnum
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from app.store import SQLiteJobStore

app = FastAPI(title="QueueCraft", version="0.1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


class Priority(IntEnum):
    LOW = 3
    NORMAL = 2
    HIGH = 1


class JobRequest(BaseModel):
    payload: dict = Field(default_factory=dict)
    priority: int = 2
    scheduled_at: float | None = None
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout_seconds: int = Field(default=30, ge=1, le=3600)
    idempotency_key: str | None = None


jobs: dict[str, dict] = {}
ready: dict[int, deque[str]] = {1: deque(), 2: deque(), 3: deque()}
delayed: dict[str, dict] = {}
workers: dict[str, dict] = {}
history: deque[dict] = deque(maxlen=500)
job_store = SQLiteJobStore()
running: set[str] = set()
worker_tasks: list[asyncio.Task] = []


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


async def execute(job: dict, worker_id: str) -> None:
    running.add(job["id"])
    job["status"] = "running"
    job["worker_id"] = worker_id
    job["started_at"] = utcnow()
    job_store.update_status(job["id"], "running", worker_id=worker_id, started_at=job["started_at"])
    workers[worker_id]["current_job"] = job["id"]
    try:
        await asyncio.wait_for(simulate_job(job["payload"]), timeout=job["timeout_seconds"])
        job["status"] = "completed"
        job["completed_at"] = utcnow()
        job_store.update_status(job["id"], "completed", completed_at=job["completed_at"], worker_id=worker_id)
    except asyncio.TimeoutError:
        job["status"] = "failed"
        job["error"] = "timeout"
        await retry_or_dead_letter(job)
    except Exception as exc:
        job["status"] = "failed"
        job["error"] = str(exc)
        await retry_or_dead_letter(job)
    finally:
        running.discard(job["id"])
        workers[worker_id]["current_job"] = None
        workers[worker_id]["heartbeat"] = time.time()
        history.append({"id": job["id"], "status": job["status"], "attempt": job["attempt"],
                        "worker": worker_id, "time": utcnow()})


async def simulate_job(payload: dict) -> dict:
    await asyncio.sleep(float(payload.get("sleep_seconds", 0.05)))
    if payload.get("fail") is True:
        raise RuntimeError("simulated job failure")
    return {"ok": True}


async def retry_or_dead_letter(job: dict) -> None:
    job["attempt"] += 1
    if job["attempt"] < job["max_attempts"]:
        delay = min(2 ** (job["attempt"] - 1), 30)
        job["status"] = "scheduled"
        job["scheduled_at"] = time.time() + delay
        job_store.update_status(job["id"], "scheduled", attempt=job["attempt"],
                                scheduled_at=job["scheduled_at"], error=job["error"])
    else:
        job["status"] = "dead_letter"
        job["completed_at"] = utcnow()
        job_store.update_status(job["id"], "dead_letter", attempt=job["attempt"],
                                completed_at=job["completed_at"], error=job["error"])


async def worker_loop(worker_id: str) -> None:
    # SQLite is the single authoritative queue. Never fall back to a second
    # in-memory queue after a claim; that could execute the same job twice.
    while True:
        workers[worker_id]["heartbeat"] = time.time()
        job = job_store.claim(worker_id)
        if job:
            await execute(job, worker_id)
        else:
            await asyncio.sleep(0.05)


@app.on_event("startup")
async def startup() -> None:
    for index in range(2):
        worker_id = f"worker-{index + 1}"
        workers[worker_id] = {"id": worker_id, "heartbeat": time.time(), "current_job": None}
        worker_tasks.append(asyncio.create_task(worker_loop(worker_id)))


@app.on_event("shutdown")
async def shutdown() -> None:
    for task in worker_tasks:
        task.cancel()
    await asyncio.gather(*worker_tasks, return_exceptions=True)
    worker_tasks.clear()
    workers.clear()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "workers": len(workers), "queued": metrics()["jobs"]["queued"]}


@app.post("/api/jobs", status_code=202)
async def submit(req: JobRequest) -> dict:
    if req.priority not in (1, 2, 3):
        raise HTTPException(400, "priority must be 1 (high), 2 (normal), or 3 (low)")
    if req.idempotency_key:
        persisted = job_store.get_by_idempotency(req.idempotency_key)
        if persisted:
            return persisted
    job_id = str(uuid.uuid4())
    job = {"id": job_id, "payload": req.payload, "priority": req.priority,
           "status": "scheduled" if req.scheduled_at else "queued",
           "scheduled_at": req.scheduled_at or time.time(),
           "max_attempts": req.max_attempts, "timeout_seconds": req.timeout_seconds,
           "attempt": 0, "created_at": utcnow(), "worker_id": None,
           "completed_at": None, "error": None, "idempotency_key": req.idempotency_key}
    if not job_store.insert(job):
        if req.idempotency_key:
            persisted = job_store.get_by_idempotency(req.idempotency_key)
            if persisted:
                return persisted
        raise HTTPException(409, "Job already exists")
    return job


@app.get("/api/jobs")
def list_jobs() -> list[dict]:
    return job_store.list()


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str) -> dict:
    persisted = job_store.get(job_id)
    if persisted is None:
        raise HTTPException(404, "Job not found")
    return persisted


@app.post("/api/jobs/{job_id}/cancel")
def cancel(job_id: str) -> dict:
    if job_store.get(job_id) is None:
        raise HTTPException(404, "Job not found")
    if not job_store.cancel(job_id, utcnow()):
        raise HTTPException(409, "Only queued or scheduled jobs may be cancelled")
    return job_store.get(job_id)


@app.get("/api/workers")
def list_workers() -> list[dict]:
    now = time.time()
    return [{**worker, "alive": now - worker["heartbeat"] < 5} for worker in workers.values()]


@app.get("/api/history")
def get_history() -> list[dict]:
    return list(history)


@app.get("/api/metrics")
def metrics() -> dict:
    counts = {status: 0 for status in ("queued", "scheduled", "running", "completed", "failed", "dead_letter", "cancelled")}
    for job in job_store.list():
        counts[job["status"]] = counts.get(job["status"], 0) + 1
    return {"jobs": counts, "workers": len(workers), "delayed": counts["scheduled"]}


app.mount("/ui", StaticFiles(directory=str(Path(__file__).resolve().parent.parent / "static"), html=True), name="ui")
