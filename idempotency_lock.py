import json
import os
import sqlite3
from contextlib import contextmanager
from typing import Iterator
from datetime import datetime, timezone

DB_PATH = os.getenv("AUDIT_DB_PATH", "/app/automation_audit.db")


@contextmanager
def _connect() -> Iterator[sqlite3.Connection]:
    parent_dir = os.path.dirname(DB_PATH)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=10000;")
    try:
        yield conn
    finally:
        conn.close()


def init_idempotency_table() -> None:
    with _connect() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                idempotency_key TEXT PRIMARY KEY,
                invoice_name TEXT,
                status TEXT NOT NULL DEFAULT 'IN_PROGRESS',
                response_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )


def acquire_idempotency_lock(key: str) -> dict:
    clean_key = (key or "").strip()
    if not clean_key:
        raise ValueError("idempotency key cannot be empty")

    init_idempotency_table()
    now = datetime.now(timezone.utc).isoformat()

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO idempotency_keys
                (idempotency_key, status, created_at, updated_at)
            VALUES (?, 'IN_PROGRESS', ?, ?)
            """,
            (clean_key, now, now),
        )
        if cur.rowcount == 1:
            conn.execute("COMMIT")
            return {"acquired": True, "key": clean_key, "status": "IN_PROGRESS"}

        row = conn.execute(
            "SELECT * FROM idempotency_keys WHERE idempotency_key = ?",
            (clean_key,),
        ).fetchone()
        conn.execute("COMMIT")

        existing = dict(row) if row else {}
        cached_response = None
        if existing.get("response_json"):
            try:
                cached_response = json.loads(existing["response_json"])
            except Exception:
                cached_response = None

        return {
            "acquired": False,
            "key": clean_key,
            "status": existing.get("status", "DUPLICATE"),
            "invoice_name": existing.get("invoice_name"),
            "cached_response": cached_response,
        }


def finalize_idempotency_key(
    key: str,
    invoice_name: str | None = None,
    status: str = "COMPLETED",
    response_payload: dict | None = None,
) -> None:
    clean_key = (key or "").strip()
    if not clean_key:
        return

    init_idempotency_table()
    now = datetime.now(timezone.utc).isoformat()
    encoded_resp = json.dumps(response_payload, default=str) if response_payload is not None else None

    with _connect() as conn:
        conn.execute(
            """
            UPDATE idempotency_keys
            SET invoice_name = COALESCE(?, invoice_name),
                status = ?,
                response_json = COALESCE(?, response_json),
                updated_at = ?
            WHERE idempotency_key = ?
            """,
            (invoice_name, status, encoded_resp, now, clean_key),
        )
