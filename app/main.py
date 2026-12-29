import asyncio
import itertools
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
sequence = itertools.count()
idempotency: dict[str, str] = {}
running: set[str] = set()


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


async def enqueue(job: dict) -> None:
    run_at = job["scheduled_at"]
    if run_at and run_at > time.time():
        delayed[job["id"]] = job
    else:
        ready[job["priority"]].append(job["id"])


def next_job() -> dict | None:
    for priority in (1, 2, 3):
        if ready[priority]:
            return jobs[ready[priority].popleft()]
    return None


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
        delayed[job["id"]] = job
        job_store.update_status(job["id"], "scheduled", attempt=job["attempt"],
                                scheduled_at=job["scheduled_at"], error=job["error"])
    else:
        job["status"] = "dead_letter"
        job["completed_at"] = utcnow()
        job_store.update_status(job["id"], "dead_letter", attempt=job["attempt"],
                                completed_at=job["completed_at"], error=job["error"])


async def worker_loop(worker_id: str) -> None:
    while True:
        now = time.time()
        for job_id, job in list(delayed.items()):
            if job["scheduled_at"] <= now:
                del delayed[job_id]
                await enqueue(job)
        job = job_store.claim(worker_id)
        if job is None:
            job = next_job()
        if job:
            await execute(job, worker_id)
        else:
            await asyncio.sleep(0.05)


@app.on_event("startup")
async def startup() -> None:
    for index in range(2):
        worker_id = f"worker-{index + 1}"
        workers[worker_id] = {"id": worker_id, "heartbeat": time.time(), "current_job": None}
        asyncio.create_task(worker_loop(worker_id))


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "workers": len(workers), "queued": sum(len(q) for q in ready.values())}


@app.post("/api/jobs", status_code=202)
async def submit(req: JobRequest) -> dict:
    if req.priority not in (1, 2, 3):
        raise HTTPException(400, "priority must be 1 (high), 2 (normal), or 3 (low)")
    if req.idempotency_key and req.idempotency_key in idempotency:
        return jobs[idempotency[req.idempotency_key]]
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
    jobs[job_id] = job
    job_store.insert(job)
    if req.idempotency_key:
        idempotency[req.idempotency_key] = job_id
    await enqueue(job)
    return job


@app.get("/api/jobs")
def list_jobs() -> list[dict]:
    persisted = job_store.list()
    return persisted or list(jobs.values())


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str) -> dict:
    persisted = job_store.get(job_id)
    if persisted is None and job_id not in jobs:
        raise HTTPException(404, "Job not found")
    return persisted or jobs[job_id]


@app.post("/api/jobs/{job_id}/cancel")
def cancel(job_id: str) -> dict:
    job = jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    if job["status"] in {"completed", "dead_letter"}:
        raise HTTPException(409, "Terminal job cannot be cancelled")
    if job["id"] in running:
        raise HTTPException(409, "Running job cancellation is not supported by this local worker")
    job["status"] = "cancelled"
    job["completed_at"] = utcnow()
    job_store.update_status(job_id, "cancelled", completed_at=job["completed_at"])
    delayed.pop(job_id, None)
    for queue in ready.values():
        if job_id in queue:
            queue.remove(job_id)
    return job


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
    for job in jobs.values():
        counts[job["status"]] = counts.get(job["status"], 0) + 1
    return {"jobs": counts, "workers": len(workers), "delayed": len(delayed)}


app.mount("/ui", StaticFiles(directory=str(Path(__file__).resolve().parent.parent / "static"), html=True), name="ui")
