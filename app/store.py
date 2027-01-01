import json
import sqlite3
import threading
import time
from pathlib import Path


class SQLiteJobStore:
    def __init__(self, path: str = "queuecraft.db"):
        self.path = str(Path(path))
        self.lock = threading.RLock()
        self._init()

    def _connect(self):
        connection = sqlite3.connect(self.path, timeout=10, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        return connection

    def _init(self):
        with self._connect() as connection:
            connection.execute(
                """CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    scheduled_at REAL NOT NULL,
                    max_attempts INTEGER NOT NULL,
                    timeout_seconds INTEGER NOT NULL,
                    attempt INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    worker_id TEXT,
                    completed_at TEXT,
                    started_at TEXT,
                    error TEXT,
                    idempotency_key TEXT UNIQUE
                )"""
            )

    def insert(self, job: dict):
        with self.lock, self._connect() as connection:
            cursor = connection.execute(
                """INSERT OR IGNORE INTO jobs
                (id,payload,priority,status,scheduled_at,max_attempts,timeout_seconds,attempt,
                 created_at,worker_id,completed_at,error,idempotency_key)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (job["id"], json.dumps(job["payload"]), job["priority"], job["status"],
                 job["scheduled_at"], job["max_attempts"], job["timeout_seconds"], job["attempt"],
                 job["created_at"], job["worker_id"], job["completed_at"], job["error"],
                 job.get("idempotency_key")),
            )
            return cursor.rowcount == 1

    def get_by_idempotency(self, key: str):
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM jobs WHERE idempotency_key=?", (key,)).fetchone()
            return self._row(row) if row else None

    def _row(self, row):
        job = dict(row)
        job["payload"] = json.loads(job["payload"])
        return job

    def get(self, job_id: str):
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            return self._row(row) if row else None

    def list(self):
        with self._connect() as connection:
            rows = connection.execute("SELECT * FROM jobs ORDER BY created_at").fetchall()
            return [self._row(row) for row in rows]

    def update_status(self, job_id: str, status: str, **fields):
        allowed = {"attempt", "worker_id", "started_at", "completed_at", "error", "scheduled_at"}
        assignments = ["status=?"]
        values = [status]
        for key, value in fields.items():
            if key in allowed:
                assignments.append(f"{key}=?")
                values.append(value)
        values.append(job_id)
        with self.lock, self._connect() as connection:
            connection.execute(
                f"UPDATE jobs SET {','.join(assignments)} WHERE id=?",
                values,
            )

    def claim(self, worker_id: str):
        with self.lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM jobs WHERE status IN ('queued','scheduled') AND scheduled_at<=? "
                "ORDER BY priority, created_at LIMIT 1",
                (time.time(),),
            ).fetchone()
            if not row:
                return None
            job_id = row["id"]
            changed = connection.execute(
                "UPDATE jobs SET status='running', worker_id=? WHERE id=? AND status IN ('queued','scheduled')",
                (worker_id, job_id),
            ).rowcount
            if changed != 1:
                return None
            return self._row(row)


    def cancel(self, job_id: str, completed_at: str):
        """Only a queued/scheduled job can transition to cancelled."""
        with self.lock, self._connect() as connection:
            row = connection.execute(
                "UPDATE jobs SET status='cancelled', completed_at=? "
                "WHERE id=? AND status IN ('queued','scheduled')",
                (completed_at, job_id),
            )
            return row.rowcount == 1
