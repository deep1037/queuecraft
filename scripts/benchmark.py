import asyncio
import time

from app.main import execute, jobs, workers


async def main():
    count = 500
    workers["benchmark"] = {"id": "benchmark", "heartbeat": time.time(), "current_job": None}
    started = time.perf_counter()
    for index in range(count):
        job = {"id": f"benchmark-{index}", "payload": {"sleep_seconds": 0},
               "attempt": 1, "max_attempts": 1, "timeout_seconds": 5,
               "status": "queued", "worker_id": None, "started_at": None,
               "completed_at": None, "scheduled_at": time.time()}
        jobs[job["id"]] = job
    await asyncio.gather(*(execute(jobs[f"benchmark-{index}"], "benchmark") for index in range(count)))
    elapsed = time.perf_counter() - started
    print(f"jobs={count} elapsed_seconds={elapsed:.4f} throughput_jobs_per_second={count / elapsed:.2f}")


if __name__ == "__main__":
    asyncio.run(main())
