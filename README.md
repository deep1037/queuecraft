# queuecraft
Durable background job processing with SQLite, FastAPI, workers, and monitoring
# QueueCraft

QueueCraft is a local background-job processing MVP with a durable SQLite job store, asynchronous workers, priority queues, scheduled execution, retries, exponential backoff, cancellation, worker heartbeats and dead-letter handling.

## Run

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

Open `http://localhost:8000/ui/`.

## API example

```bash
curl -X POST http://localhost:8000/api/jobs \
  -H 'content-type: application/json' \
  -d '{"payload":{"sleep_seconds":0.1},"priority":1,"max_attempts":3}'
curl http://localhost:8000/api/metrics
```

## Verified benchmark

The local benchmark executed 500 in-process jobs with zero sleep:

```text
jobs=500 elapsed_seconds=0.0080 throughput_jobs_per_second=62599.48
```

This result measures in-process worker-loop overhead on the current machine, not network or distributed Redis/PostgreSQL throughput.

## Engineering guarantees

- SQLite atomically claims due jobs; the worker never processes the same job via a second in-memory queue. Handlers should remain idempotent because retries can repeat work.
- Crash recovery for jobs already marked running and distributed Redis/PostgreSQL workers are future work.
- Priority: high (1), normal (2), and low (3) jobs are claimed in priority and creation order.
- Retries use bounded exponential backoff and move to the dead-letter state after max attempts.
- Scheduled jobs are persisted and claimed when due.
- Cancellation is terminal only for queued or scheduled jobs; running cancellation is not claimed.

## Architecture

```mermaid
flowchart LR
  API[FastAPI API] --> Enqueue[SQLite Durable Queue]
  Enqueue --> W1[Worker 1]
  Enqueue --> W2[Worker 2]
  W1 --> History[History]
  W2 --> History
  W1 --> DLQ[Dead Letter]
```
