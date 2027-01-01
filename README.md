<div align="center">

# ⚙️ QueueCraft

### Durable background jobs, predictable retries and observable workers.

A Python/FastAPI backend engineering MVP with SQLite-backed priority scheduling, atomic job claims, asynchronous workers, retries, idempotency and dead-letter handling.

[![CI](https://github.com/deep1037/queuecraft/actions/workflows/ci.yml/badge.svg)](https://github.com/deep1037/queuecraft/actions) · [MIT License](LICENSE) · Python 3.11+ · SQLite · AsyncIO

**[🧪 Verified CI](https://github.com/deep1037/queuecraft/actions/runs/53188050604)** · [📐 System design](docs/SYSTEM_DESIGN.md)

</div>

## 🎯 Why QueueCraft?

Long-running operations should not block an API request. QueueCraft accepts jobs, persists them to SQLite, and lets an asynchronous worker pool process them independently. It demonstrates the core design decisions behind a task queue without requiring an external broker.

## ✨ Features

| Capability | Implementation |
| --- | --- |
| 🗄️ Durable queue | SQLite is the authoritative queue and status store |
| 🚦 Priority & scheduling | Due jobs claimed in priority and creation order; supports future Unix timestamps |
| 🔒 Atomic claiming | Transactional conditional update prevents competing claims for a single eligible job |
| 🔁 Retry & backoff | Failed/timed-out jobs rescheduled with bounded exponential backoff |
| ☠️ Dead letter | Terminal state after the configured failure/attempt limit |
| 🧩 Idempotency | Optional unique idempotency key returns the original persisted job |
| ✋ Cancellation | Only queued or scheduled jobs may transition to cancelled |
| 📈 Observability | Job ledger, status metrics, worker heartbeats and in-memory history |
| 🧪 Tests | Regression checks for duplicate execution, concurrent claims, retries and cancellation |

## 🏗️ Architecture

```mermaid
flowchart LR
    A[Client or dashboard] --> B[FastAPI job API]
    B --> C[(SQLite job store)]
    C --> D[Atomic due-job claim]
    D --> W1[Async worker 1]
    D --> W2[Async worker 2]
    W1 --> V{Job result}
    W2 --> V
    V -->|Success| X[Completed]
    V -->|Retry available| R[Scheduled backoff]
    V -->|Attempts exhausted| L[Dead letter]
    R --> C
    X --> C
    L --> C
    C --> O[Metrics and job ledger]
```

### 🔁 Job lifecycle

`queued/scheduled → running → completed`, or on failure `running → scheduled → … → dead_letter`.

SQLite is the single source of truth after the reliability fix; the worker no longer falls back to a competing in-memory queue. Retries can repeat handler work, so handler idempotency is still important. QueueCraft does not claim exactly-once delivery, automatic crash recovery for a running job, or distributed Redis throughput.

## 🚀 Run locally

```bash
git clone https://github.com/deep1037/queuecraft.git
cd queuecraft
python -m venv .venv
# macOS/Linux:
source .venv/bin/activate
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Open http://localhost:8000/ui/ for the dashboard or http://localhost:8000/docs for Swagger. The SQLite database is created locally; the implemented worker uses SQLite, not Redis or PostgreSQL. A Docker Compose configuration is supplied as scaffolding; additional services are not required for the local SQLite queue.

## 🔌 API

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/health` | Service health |
| POST | `/api/jobs` | Submit a job |
| GET | `/api/jobs` | List persisted jobs |
| GET | `/api/jobs/{job_id}` | Job state |
| POST | `/api/jobs/{job_id}/cancel` | Cancel eligible job |
| GET | `/api/workers` | Worker information |
| GET | `/api/history` | Recent processing history |
| GET | `/api/metrics` | Status counts |

```bash
curl -X POST http://localhost:8000/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{"payload":{"sleep_seconds":0.1},"priority":1,"max_attempts":3,"idempotency_key":"demo-1"}'
curl http://localhost:8000/api/metrics
```

Repeat the submission with the same idempotency key to retrieve the original job. To test the dead-letter state, submit a simulated payload containing `"fail":true`. Job handlers simulate delay/failure for education; the API does not execute arbitrary submitted code.

## 🧪 Verification

```bash
python -m pytest -q
python -m compileall -q app tests
```

Seven regression tests passed in the verified CI build. Notably, the concurrent claim fixture produced one winner across five competing claimants, and the single-job test checks that the job is not executed twice. The historical in-process microbenchmark is not representative of the updated SQLite-backed worker; database-backed load testing remains future work.

## 📁 Project layout

- `app/main.py` — HTTP API, worker lifecycle, retry and monitoring logic.
- `app/store.py` — SQLite schema, due-job claiming and status updates.
- `tests/test_api.py` — API and worker reliability regressions.
- `static/` — dashboard.
- `scripts/benchmark.py` — historical in-process benchmark harness.
- `docs/` — [system design](docs/SYSTEM_DESIGN.md), [interview notes](docs/INTERVIEW.md), [learning guide](docs/LEARN.md).

## 🗺️ Next steps

- [ ] Lease-based crash recovery and heartbeat expiry
- [ ] Explicit handler registry and idempotent side effects
- [ ] Persistent worker history and production observability
- [ ] Authentication and request quotas
- [ ] Database-backed concurrency/load benchmarks
- [ ] Separate broker-backed distributed workers

The MVP is designed for local learning and testing, not an unrestricted public worker service.

---

Built by **[Deepak Kumar Sharma](https://github.com/deep1037)** · [LinkedIn](https://www.linkedin.com/in/deepaksharmaaiml/)
