"""SQLite-backed asynchronous job queue with idle-aware resource guard."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator

DEFAULT_DB_PATH = os.getenv("AUDIT_DB_PATH", "/app/automation_audit.db")
MAX_CONCURRENT_JOBS = int(os.getenv("CSI_MAX_CONCURRENT_JOBS", "2"))
MIN_AVAILABLE_RAM_MB = int(os.getenv("CSI_MIN_AVAILABLE_RAM_MB", "1024"))
MAX_LOAD_RATIO = float(os.getenv("CSI_MAX_LOAD_RATIO", "1.5"))

HEAVY_ACTIONS = {"scrape_research", "mail_auto_process", "export_excel"}

JobHandler = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_system_telemetry() -> dict[str, Any]:
    """Read host/container RAM, swap/zram, and load average without external deps."""
    meminfo: dict[str, int] = {}
    meminfo_path = Path("/proc/meminfo")
    if meminfo_path.exists():
        for line in meminfo_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ":" not in line:
                continue
            key, val = line.split(":", 1)
            parts = val.strip().split()
            if parts and parts[0].isdigit():
                meminfo[key] = int(parts[0])  # kB

    mem_total_mb = round(meminfo.get("MemTotal", 0) / 1024, 1)
    mem_avail_mb = round(meminfo.get("MemAvailable", 0) / 1024, 1)
    swap_total_mb = round(meminfo.get("SwapTotal", 0) / 1024, 1)
    swap_free_mb = round(meminfo.get("SwapFree", 0) / 1024, 1)

    load_1m = 0.0
    loadavg_path = Path("/proc/loadavg")
    if loadavg_path.exists():
        first = loadavg_path.read_text(encoding="utf-8", errors="ignore").split()
        if first:
            try:
                load_1m = float(first[0])
            except ValueError:
                load_1m = 0.0

    cpu_count = os.cpu_count() or 1
    zram_active = False
    swaps_path = Path("/proc/swaps")
    if swaps_path.exists():
        zram_active = "zram" in swaps_path.read_text(encoding="utf-8", errors="ignore")

    return {
        "mem_total_mb": mem_total_mb,
        "mem_available_mb": mem_avail_mb,
        "swap_total_mb": swap_total_mb,
        "swap_used_mb": round(max(0.0, swap_total_mb - swap_free_mb), 1),
        "zram_active": zram_active,
        "load_1m": load_1m,
        "cpu_count": cpu_count,
    }


def check_system_resources(
    min_available_mb: int = MIN_AVAILABLE_RAM_MB,
    max_load_ratio: float = MAX_LOAD_RATIO,
    telemetry: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify server has enough headroom before starting heavy background jobs."""
    stats = telemetry if telemetry is not None else get_system_telemetry()
    mem_avail = float(stats.get("mem_available_mb", 0.0))
    load_1m = float(stats.get("load_1m", 0.0))
    cpu_count = int(stats.get("cpu_count", 1) or 1)
    max_load = round(cpu_count * max_load_ratio, 2)

    reasons: list[str] = []
    if mem_avail > 0 and mem_avail < min_available_mb:
        reasons.append(f"low_mem_available:{mem_avail}MB<{min_available_mb}MB")
    if load_1m > max_load:
        reasons.append(f"high_cpu_load:{load_1m}>{max_load}")

    return {
        "ok": len(reasons) == 0,
        "reason": "; ".join(reasons) if reasons else "healthy",
        "max_load": max_load,
        **stats,
    }


class JobQueueStore:
    """Thread-safe SQLite store for background agent jobs and idempotency."""

    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH) -> None:
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS agent_jobs (
                    job_id TEXT PRIMARY KEY,
                    action TEXT NOT NULL,
                    params_json TEXT NOT NULL,
                    command_text TEXT,
                    idempotency_key TEXT UNIQUE,
                    status TEXT NOT NULL DEFAULT 'pending',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 2,
                    worker_note TEXT,
                    result_json TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_agent_jobs_status_created ON agent_jobs (status, created_at)"
            )
            # Recover any stale 'running' jobs left over from an unexpected restart
            conn.execute(
                """
                UPDATE agent_jobs
                SET status = 'pending',
                    worker_note = 'requeued_after_restart',
                    updated_at = ?
                WHERE status = 'running' AND attempts < max_attempts
                """,
                (_utc_now(),),
            )
            conn.commit()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        d = dict(row)
        try:
            d["params"] = json.loads(d.pop("params_json") or "{}")
        except json.JSONDecodeError:
            d["params"] = {}
        raw_res = d.pop("result_json", None)
        if raw_res:
            try:
                d["result"] = json.loads(raw_res)
            except json.JSONDecodeError:
                d["result"] = raw_res
        else:
            d["result"] = None
        return d

    def enqueue(
        self,
        action: str,
        params: dict[str, Any] | None = None,
        command_text: str | None = None,
        idempotency_key: str | None = None,
        max_attempts: int = 2,
    ) -> tuple[dict[str, Any], bool]:
        """Insert a job or return existing job if idempotency_key matches."""
        now = _utc_now()
        clean_params = params or {}
        if idempotency_key:
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT * FROM agent_jobs WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if existing is not None:
                    return self._row_to_dict(existing) or {}, False

        job_id = f"job_{uuid.uuid4().hex[:12]}"
        with self._connect() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO agent_jobs (
                        job_id, action, params_json, command_text, idempotency_key,
                        status, attempts, max_attempts, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?)
                    """,
                    (
                        job_id,
                        action,
                        json.dumps(clean_params, ensure_ascii=False),
                        command_text,
                        idempotency_key,
                        max(1, int(max_attempts)),
                        now,
                        now,
                    ),
                )
                conn.commit()
            except sqlite3.IntegrityError:
                if idempotency_key:
                    existing = conn.execute(
                        "SELECT * FROM agent_jobs WHERE idempotency_key = ?",
                        (idempotency_key,),
                    ).fetchone()
                    if existing is not None:
                        return self._row_to_dict(existing) or {}, False
                raise
            row = conn.execute(
                "SELECT * FROM agent_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        return self._row_to_dict(row) or {}, True

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM agent_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        return self._row_to_dict(row)

    def list_jobs(self, limit: int = 25, status: str | None = None) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 200))
        with self._connect() as conn:
            if status:
                rows = conn.execute(
                    "SELECT * FROM agent_jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                    (status, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM agent_jobs ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [self._row_to_dict(r) for r in rows if r is not None]

    def summary(self) -> dict[str, int]:
        counts = {"pending": 0, "running": 0, "completed": 0, "failed": 0, "total": 0}
        with self._connect() as conn:
            for row in conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM agent_jobs GROUP BY status"
            ).fetchall():
                st = row["status"]
                cnt = int(row["cnt"])
                counts[st] = cnt
                counts["total"] += cnt
        return counts

    def recover_stale_running(self, max_age_minutes: int = 15) -> list[str]:
        """Requeue or fail jobs stuck in 'running' past max_age_minutes."""
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=max(1, int(max_age_minutes)))
        now = _utc_now()
        recovered: list[str] = []
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT job_id, started_at, attempts, max_attempts FROM agent_jobs WHERE status = 'running'"
            ).fetchall()
            for r in rows:
                started_raw = r["started_at"]
                if not started_raw:
                    continue
                try:
                    started_dt = datetime.fromisoformat(started_raw)
                    if started_dt.tzinfo is None:
                        started_dt = started_dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    continue
                if started_dt <= cutoff:
                    next_st = "pending" if int(r["attempts"]) < int(r["max_attempts"]) else "failed"
                    conn.execute(
                        """
                        UPDATE agent_jobs
                        SET status = ?,
                            worker_note = 'supervisor_recovered_stuck_job',
                            error = CASE WHEN ? = 'failed' THEN 'supervisor_stuck_timeout' ELSE error END,
                            finished_at = CASE WHEN ? = 'failed' THEN ? ELSE finished_at END,
                            updated_at = ?
                        WHERE job_id = ? AND status = 'running'
                        """,
                        (next_st, next_st, next_st, now, now, r["job_id"]),
                    )
                    recovered.append(r["job_id"])
            if recovered:
                conn.commit()
        return recovered

    def claim_next_pending(self, allow_heavy: bool = True) -> dict[str, Any] | None:
        """Atomically mark the oldest eligible pending job as running."""
        now = _utc_now()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT * FROM agent_jobs WHERE status = 'pending' ORDER BY created_at ASC LIMIT 10"
            ).fetchall()
            selected: sqlite3.Row | None = None
            for row in rows:
                if allow_heavy or row["action"] not in HEAVY_ACTIONS:
                    selected = row
                    break
            if selected is None:
                conn.rollback()
                return None

            updated = conn.execute(
                """
                UPDATE agent_jobs
                SET status = 'running',
                    attempts = attempts + 1,
                    started_at = COALESCE(started_at, ?),
                    updated_at = ?
                WHERE job_id = ? AND status = 'pending'
                """,
                (now, now, selected["job_id"]),
            ).rowcount
            conn.commit()
            if updated == 0:
                return None
            claimed = conn.execute(
                "SELECT * FROM agent_jobs WHERE job_id = ?", (selected["job_id"],)
            ).fetchone()
        return self._row_to_dict(claimed)

    def mark_completed(self, job_id: str, result: dict[str, Any], note: str | None = None) -> None:
        now = _utc_now()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE agent_jobs
                SET status = 'completed',
                    result_json = ?,
                    error = NULL,
                    worker_note = COALESCE(?, worker_note),
                    finished_at = ?,
                    updated_at = ?
                WHERE job_id = ?
                """,
                (json.dumps(result, ensure_ascii=False, default=str), note, now, now, job_id),
            )
            conn.commit()

    def mark_failed(self, job_id: str, error: str, retry_if_possible: bool = True) -> str:
        now = _utc_now()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT attempts, max_attempts FROM agent_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            can_retry = (
                retry_if_possible
                and row is not None
                and int(row["attempts"]) < int(row["max_attempts"])
            )
            next_status = "pending" if can_retry else "failed"
            conn.execute(
                """
                UPDATE agent_jobs
                SET status = ?,
                    error = ?,
                    worker_note = ?,
                    finished_at = CASE WHEN ? = 'failed' THEN ? ELSE finished_at END,
                    updated_at = ?
                WHERE job_id = ?
                """,
                (
                    next_status,
                    error[:2000],
                    "scheduled_retry" if can_retry else "terminal_failure",
                    next_status,
                    now,
                    now,
                    job_id,
                ),
            )
            conn.commit()
        return next_status


class BackgroundJobManager:
    """Async worker pool enforcing concurrency caps and system-load awareness."""

    def __init__(
        self,
        store: JobQueueStore,
        handler: JobHandler,
        max_concurrent: int = MAX_CONCURRENT_JOBS,
        poll_interval: float = 2.0,
    ) -> None:
        self.store = store
        self.handler = handler
        self.max_concurrent = max(1, int(max_concurrent))
        self.poll_interval = max(0.2, float(poll_interval))
        self._tasks: set[asyncio.Task[Any]] = set()
        self._loop_task: asyncio.Task[Any] | None = None
        self._stop_event = asyncio.Event()
        self.last_resource_check: dict[str, Any] = check_system_resources()

    @property
    def active_count(self) -> int:
        self._tasks = {t for t in self._tasks if not t.done()}
        return len(self._tasks)

    async def start(self) -> None:
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._stop_event.clear()
        self._loop_task = asyncio.create_task(self._run_loop(), name="csi-job-dispatcher")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
            self._loop_task = None
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()

    async def _execute_claimed(self, job: dict[str, Any]) -> None:
        job_id = job["job_id"]
        try:
            result = await self.handler(job["action"], job.get("params") or {})
            self.store.mark_completed(job_id, result)
        except Exception as exc:
            self.store.mark_failed(job_id, f"{type(exc).__name__}: {exc}", retry_if_possible=True)

    async def dispatch_once(self) -> dict[str, Any] | None:
        """Claim and start up to one eligible pending job if slots & RAM allow."""
        if self.active_count >= self.max_concurrent:
            return None
        res = check_system_resources()
        self.last_resource_check = res
        job = self.store.claim_next_pending(allow_heavy=bool(res["ok"]))
        if not job:
            return None
        task = asyncio.create_task(self._execute_claimed(job), name=f"csi-{job['job_id']}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return job

    async def run_one_blocking(self) -> dict[str, Any] | None:
        """Synchronously await one job execution (handy for tests & manual triggers)."""
        res = check_system_resources()
        self.last_resource_check = res
        job = self.store.claim_next_pending(allow_heavy=bool(res["ok"]))
        if not job:
            return None
        await self._execute_claimed(job)
        return self.store.get_job(job["job_id"])

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                dispatched = await self.dispatch_once()
                if dispatched is not None and self.active_count < self.max_concurrent:
                    continue
            except Exception:
                pass
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                continue
