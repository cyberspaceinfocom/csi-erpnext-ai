import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone

DB_PATH = os.getenv("AUDIT_DB_PATH", "/app/automation_audit.db")


@contextmanager
def _conn():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=15)
    c.row_factory = sqlite3.Row
    try:
        with c:
            yield c
    finally:
        c.close()


def init_retry_table() -> None:
    with _conn() as c:
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS retry_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 3,
                status TEXT NOT NULL DEFAULT 'PENDING',
                last_error TEXT,
                updated_at TEXT NOT NULL
            )
            """
        )
        c.commit()


def enqueue_failed_job(job_type: str, payload: dict, error_msg: str, max_attempts: int = 3) -> int:
    init_retry_table()
    now = datetime.now(timezone.utc).isoformat()
    with _conn() as c:
        cur = c.execute(
            """
            INSERT INTO retry_queue (job_type, payload_json, attempts, max_attempts, status, last_error, updated_at)
            VALUES (?, ?, 1, ?, ?, ?, ?)
            """,
            (
                job_type,
                json.dumps(payload, default=str),
                max_attempts,
                "PENDING" if max_attempts > 1 else "DEAD_LETTER",
                str(error_msg)[:500],
                now,
            ),
        )
        c.commit()
        return int(cur.lastrowid)


def fetch_pending_jobs(limit: int = 20) -> list[dict]:
    init_retry_table()
    with _conn() as c:
        rows = c.execute(
            """
            SELECT * FROM retry_queue
            WHERE status = 'PENDING' AND attempts < max_attempts
            ORDER BY id ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def mark_job_result(job_id: int, success: bool, error_msg: str | None = None) -> None:
    init_retry_table()
    now = datetime.now(timezone.utc).isoformat()
    with _conn() as c:
        row = c.execute("SELECT attempts, max_attempts FROM retry_queue WHERE id = ?", (job_id,)).fetchone()
        if not row:
            return
        if success:
            c.execute(
                "UPDATE retry_queue SET status = 'DONE', last_error = NULL, updated_at = ? WHERE id = ?",
                (now, job_id),
            )
        else:
            next_attempts = int(row["attempts"]) + 1
            new_status = "DEAD_LETTER" if next_attempts >= int(row["max_attempts"]) else "PENDING"
            c.execute(
                "UPDATE retry_queue SET attempts = ?, status = ?, last_error = ?, updated_at = ? WHERE id = ?",
                (next_attempts, new_status, (str(error_msg)[:500] if error_msg else None), now, job_id),
            )
        c.commit()
