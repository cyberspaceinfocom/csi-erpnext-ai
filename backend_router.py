"""
FastAPI APIRouter wiring Research Scraper, Obsidian Knowledge Globe, Excel Export,
Mail Auto-Process (Triage + Draft + ERP Lead Sync + Obsidian Log), Duplicate-Safe
ERPNext Operations, Hybrid LLM/Ollama Router, and Idle-Aware Background Job Queue.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import shutil
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel, Field

from hybrid_router import (
    ALLOWED_ACTIONS,
    AgentCommandRequest,
    MailAutoProcessRequest,
    MailTriageRequest,
    parse_command_hybrid,
    probe_llm_tiers,
    triage_unread_emails,
)
from job_queue import (
    BackgroundJobManager,
    JobQueueStore,
    check_system_resources,
)
from mcp_server import handle_mcp_request
from rag_engine import (
    RagAskRequest,
    RagReindexRequest,
    ask_obsidian_rag,
    init_rag_tables,
    reindex_obsidian,
    search_obsidian_rag,
)
from research_pipeline import (
    EXPORTS_ROOT,
    ExportExcelRequest,
    ScrapeRequest,
    export_project_to_excel,
    list_research_projects,
    run_research_pipeline,
)

try:
    import idempotency_lock as _idem_lock
except Exception:
    _idem_lock = None

router = APIRouter(tags=["hybrid-backend-agent"])


def _is_trusted_lan_request(request: Request) -> bool:
    import ipaddress as _ipaddr
    if request.headers.get("x-forwarded-for") or request.headers.get("x-real-ip"):
        return False
    host = (request.headers.get("host") or "").split(":")[0].lower()
    pub_domain = os.getenv("PUBLIC_DOMAIN", "").strip().lower()
    if pub_domain and host.endswith(pub_domain):
        return False
    client_ip = request.client.host if request.client else ""
    try:
        ip = _ipaddr.ip_address(client_ip)
        lan_cidr = os.getenv("TRUSTED_LAN_CIDR", "192.168.1.0/24").strip()
        return ip.is_loopback or ip in _ipaddr.ip_network("172.16.0.0/12") or (bool(lan_cidr) and ip in _ipaddr.ip_network(lan_cidr, strict=False))
    except Exception:
        return False


def _verify_api_token(request: Request) -> None:
    """Enforce CSI_MODULE_EXEC_TOKEN on public requests; auto-trust direct office LAN."""
    if _is_trusted_lan_request(request):
        return
    expected = (os.getenv("CSI_MODULE_EXEC_TOKEN") or os.getenv("MODULE_EXEC_API_TOKEN") or "").strip()
    if not expected:
        raise HTTPException(status_code=401, detail="API token not configured on server")
    provided = (request.headers.get("x-api-key") or "").strip()
    if not provided:
        auth = (request.headers.get("authorization") or "").strip()
        if auth.lower().startswith("bearer "):
            provided = auth[7:].strip()
    if not provided or not hmac.compare_digest(provided, expected):
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key token")


def _resolve_exports_root() -> Path:
    env_exp = os.getenv("CSI_EXPORTS_ROOT", "").strip()
    if env_exp:
        return Path(env_exp)
    if EXPORTS_ROOT.exists():
        return EXPORTS_ROOT
    return Path(__file__).resolve().parent / "exports"


def _get_rag_stats(db_path: Path) -> dict[str, int]:
    try:
        init_rag_tables(db_path)
        conn = sqlite3.connect(str(db_path), timeout=5)
        try:
            with conn:
                docs = int(conn.execute("SELECT COUNT(*) FROM rag_docs").fetchone()[0])
                chunks = int(conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0])
        finally:
            conn.close()
        return {"total_docs": docs, "total_chunks": chunks}
    except Exception:
        return {"total_docs": 0, "total_chunks": 0}


class JobEnqueueRequest(BaseModel):
    command: str | None = Field(default=None, min_length=2, max_length=2000)
    action: str | None = Field(default=None, max_length=64)
    params: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, max_length=128)
    max_attempts: int = Field(default=2, ge=1, le=5)


def _default_db_path() -> Path:
    env_db = os.getenv("AUDIT_DB_PATH", "").strip()
    if env_db:
        return Path(env_db)
    app_dir = Path("/app")
    if app_dir.exists() and os.access(app_dir, os.W_OK):
        return app_dir / "automation_audit.db"
    return Path(__file__).resolve().parent / "agent_jobs.db"


def _resolve_obsidian_root() -> Path:
    env_root = os.getenv("CSI_OBSIDIAN_ROOT", "").strip()
    if env_root:
        return Path(env_root)
    app_obs = Path("/app/obsidian_root")
    if app_obs.exists():
        return app_obs
    return Path(__file__).resolve().parent / "obsidian_root"


_JOB_STORE: JobQueueStore | None = None
_JOB_MANAGER: BackgroundJobManager | None = None


def get_job_store() -> JobQueueStore:
    global _JOB_STORE
    if _JOB_STORE is None:
        _JOB_STORE = JobQueueStore(_default_db_path())
    return _JOB_STORE


def get_job_manager() -> BackgroundJobManager:
    global _JOB_MANAGER
    if _JOB_MANAGER is None:
        _JOB_MANAGER = BackgroundJobManager(
            store=get_job_store(),
            handler=execute_agent_action,
        )
    return _JOB_MANAGER


def _erp_headers() -> dict[str, str]:
    key = os.getenv("ERP_API_KEY", "").strip()
    sec = os.getenv("ERP_API_SECRET", "").strip()
    return {
        "Authorization": f"token {key}:{sec}",
        "Content-Type": "application/json",
    }


def _normalize_erp_payload(doctype: str, params: dict[str, Any]) -> dict[str, Any]:
    """Map action parameters strictly onto ERPNext v16 DocType schemas."""
    if doctype == "Lead":
        lead_name = str(params.get("lead_name") or params.get("name") or "New Lead").strip()
        payload: dict[str, Any] = {
            "lead_name": lead_name,
            "company_name": params.get("company_name") or lead_name,
            "mobile_no": params.get("mobile_no"),
            "email_id": params.get("email_id"),
            "source": params.get("source") or "Walk In",
            "status": "Lead",
        }
        if params.get("notes"):
            notes_val = params["notes"]
            payload["notes"] = notes_val if isinstance(notes_val, list) else [{"note": str(notes_val)}]
        return {k: v for k, v in payload.items() if v not in (None, "")}

    if doctype == "Customer":
        cname = str(params.get("customer_name") or params.get("name") or "New Customer").strip()
        return {
            "customer_name": cname,
            "customer_group": params.get("customer_group") or "Commercial",
            "territory": params.get("territory") or "India",
        }

    if doctype == "Item":
        code = str(params.get("item_code") or params.get("code") or "").strip()
        name = str(params.get("item_name") or code or "Auto Item").strip()
        if not code:
            raise ValueError("item_code is required for ERP Item")
        return {
            "item_code": code,
            "item_name": name,
            "item_group": params.get("item_group") or "Services",
            "stock_uom": params.get("stock_uom") or "Nos",
            "standard_rate": float(params.get("standard_rate") or 0.0),
            "is_stock_item": int(params.get("is_stock_item") or 0),
        }

    if doctype == "Quotation":
        party = str(params.get("party_name") or "").strip()
        item_code = str(params.get("item_code") or "").strip()
        rate = float(params.get("rate") or 0.0)
        qty = float(params.get("qty") or 1.0)
        if not party or not item_code:
            raise ValueError("party_name and item_code are required for Quotation")
        payload = {
            "quotation_to": params.get("quotation_to") or "Customer",
            "party_name": party,
            "items": params.get("items") or [{"item_code": item_code, "qty": qty, "rate": rate}],
        }
        if params.get("valid_till"):
            payload["valid_till"] = params["valid_till"]
        return payload

    if doctype == "Payment Entry":
        party = str(params.get("party") or "").strip()
        paid_amount = float(params.get("paid_amount") or 0.0)
        ref_no = str(params.get("reference_no") or "").strip()
        ref_date = str(params.get("reference_date") or date.today().isoformat()).strip()
        if not party or paid_amount <= 0 or not ref_no:
            raise ValueError("party, paid_amount (>0), and reference_no are required for Payment Entry")
        return {
            "payment_type": "Receive",
            "party_type": "Customer",
            "party": party,
            "paid_amount": paid_amount,
            "received_amount": paid_amount,
            "mode_of_payment": params.get("mode_of_payment") or "Bank Draft",
            "reference_no": ref_no,
            "reference_date": ref_date,
        }

    if doctype == "Sales Invoice":
        customer = str(params.get("customer") or params.get("client_name") or params.get("party_name") or "").strip()
        item_code = str(params.get("item_code") or os.getenv("DEFAULT_ITEM_CODE", "IT-AMC-MONTHLY")).strip()
        qty = float(params.get("qty") or 1.0)
        rate = float(params.get("rate") or params.get("amount") or 0.0)
        if not customer or rate <= 0:
            raise ValueError("customer and rate/amount (>0) are required for Sales Invoice")
        return {
            "customer": customer,
            "company": params.get("company") or "Cyber Space Infocom",
            "posting_date": params.get("posting_date") or date.today().isoformat(),
            "items": params.get("items") or [{"item_code": item_code, "qty": qty, "rate": rate}],
        }

    if doctype == "Issue":
        subject = str(params.get("subject") or "").strip()
        customer = str(params.get("customer") or "").strip()
        if not subject or not customer:
            raise ValueError("customer and subject are required for Issue")
        payload = {
            "subject": subject,
            "customer": customer,
            "priority": params.get("priority") or "Medium",
            "description": params.get("description") or subject,
        }
        return {k: v for k, v in payload.items() if v not in (None, "")}

    return {k: v for k, v in params.items() if v not in (None, "")}


async def _find_erp_duplicate(
    client: httpx.AsyncClient,
    erp_url: str,
    doctype: str,
    payload: dict[str, Any],
) -> dict[str, Any] | None:
    checks: list[list[Any]] = []
    if doctype == "Lead":
        if payload.get("email_id"):
            checks.append([["email_id", "=", str(payload["email_id"]).strip().lower()]])
        if payload.get("mobile_no"):
            checks.append([["mobile_no", "=", str(payload["mobile_no"]).strip()]])
    elif doctype == "Customer" and payload.get("customer_name"):
        checks.append([["customer_name", "=", str(payload["customer_name"]).strip()]])
    elif doctype == "Item" and payload.get("item_code"):
        checks.append([["item_code", "=", str(payload["item_code"]).strip()]])
    elif doctype == "Payment Entry" and payload.get("reference_no"):
        checks.append([["reference_no", "=", str(payload["reference_no"]).strip()]])

    for filters in checks:
        chk = await client.get(
            f"{erp_url}/api/resource/{doctype}",
            params={"filters": json.dumps(filters), "limit_page_length": 1},
            headers=_erp_headers(),
        )
        if chk.status_code == 200 and chk.json().get("data"):
            return chk.json()["data"][0]
    return None


async def _erp_create_safe(
    doctype: str,
    params: dict[str, Any],
    idempotency_key: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    erp_url = os.getenv("ERPNEXT_URL", "http://127.0.0.1:8080").rstrip("/")
    clean_payload = _normalize_erp_payload(doctype, params)

    lock_key = idempotency_key
    if not lock_key and _idem_lock is not None:
        digest = hashlib.sha1(
            json.dumps({"doctype": doctype, "payload": clean_payload}, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]
        lock_key = f"{doctype.lower().replace(' ', '_')}:{digest}"

    acquired_lock = False
    if lock_key and _idem_lock is not None:
        try:
            _idem_lock.init_idempotency_table()
            state, cached = _idem_lock.acquire_idempotency_lock(lock_key)
            if state == "COMPLETED" and cached:
                return {"status": "idempotent_replay", "doctype": doctype, "cached": cached}
            if state == "PROCESSING":
                return {"status": "in_progress", "doctype": doctype, "idempotency_key": lock_key}
            acquired_lock = True
        except Exception:
            acquired_lock = False

    try:
        async with httpx.AsyncClient(timeout=15.0, transport=transport) as client:
            existing = await _find_erp_duplicate(client, erp_url, doctype, clean_payload)
            if existing is not None:
                res = {"status": "skipped_duplicate", "doctype": doctype, "existing": existing}
                if acquired_lock and _idem_lock is not None and lock_key:
                    _idem_lock.finalize_idempotency_key(lock_key, str(existing.get("name", "")), "COMPLETED", res)
                return res

            resp = await client.post(
                f"{erp_url}/api/resource/{doctype}",
                headers=_erp_headers(),
                json={"doctype": doctype, **clean_payload},
            )
            if resp.status_code not in (200, 201):
                raise HTTPException(status_code=502, detail=f"ERPNext error {resp.status_code}: {resp.text[:300]}")
            created_data = resp.json().get("data", {})
            res = {"status": "created", "doctype": doctype, "data": created_data}
            if acquired_lock and _idem_lock is not None and lock_key:
                _idem_lock.finalize_idempotency_key(lock_key, str(created_data.get("name", "")), "COMPLETED", res)
            return res
    except Exception:
        if acquired_lock and _idem_lock is not None and lock_key:
            try:
                _idem_lock.finalize_idempotency_key(lock_key, "", "FAILED", {"doctype": doctype})
            except Exception:
                pass
        raise


async def _fetch_erp_summary(transport: httpx.AsyncBaseTransport | None = None) -> dict[str, Any]:
    erp_url = os.getenv("ERPNEXT_URL", "http://127.0.0.1:8080").rstrip("/")
    doctypes = ("Lead", "Customer", "Item", "Quotation", "Sales Invoice")
    summary: dict[str, Any] = {}
    async with httpx.AsyncClient(timeout=12.0, transport=transport) as client:
        for dt in doctypes:
            r = await client.get(
                f"{erp_url}/api/resource/{dt}",
                params={"limit_page_length": 5, "order_by": "modified desc"},
                headers=_erp_headers(),
            )
            if r.status_code == 200:
                rows = r.json().get("data", [])
                summary[dt] = {"recent_count": len(rows), "recent": rows[:5]}
            else:
                summary[dt] = {"error_status": r.status_code}
    return {"status": "ok", "erp_url": erp_url, "doctypes": summary}


def _append_mail_obsidian_log(items: list[dict[str, Any]], obsidian_root: Path | None = None) -> str:
    root = obsidian_root or _resolve_obsidian_root()
    mem_dir = root / "CSI_Memory"
    mem_dir.mkdir(parents=True, exist_ok=True)
    today_str = date.today().isoformat()
    log_path = mem_dir / f"Email_Triage_{today_str}.md"
    now_str = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    lines = []
    if not log_path.exists():
        lines.append(f"# Headless Mail Triage Log ({today_str})\n\n")
    lines.append(f"## Run @ {now_str} ({len(items)} processed)\n")
    for item in items:
        lines.append(
            f"- **{item.get('category')}** | From: `{item.get('from')}` | "
            f"Subject: {item.get('subject')} | Draft: `{item.get('draft_saved')}` | "
            f"ERP Sync: `{item.get('erp_lead_status', 'none')}`\n"
        )
    lines.append("\n")
    with log_path.open("a", encoding="utf-8") as fh:
        fh.writelines(lines)
    return str(log_path)


async def run_mail_auto_process(
    req: MailAutoProcessRequest,
    obsidian_root: Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    triage_res = await triage_unread_emails(limit=req.limit, save_drafts=req.save_drafts)
    items = triage_res.get("items", [])

    leads_synced = 0
    for item in items:
        item["erp_lead_status"] = "skipped"
        if req.sync_erp_leads and item.get("category") == "sales_lead" and item.get("sender_email"):
            try:
                erp_res = await _erp_create_safe(
                    "Lead",
                    {
                        "lead_name": item.get("sender_name") or item["sender_email"],
                        "company_name": item.get("sender_name") or item["sender_email"],
                        "email_id": item["sender_email"],
                        "source": "Email Inquiry",
                        "notes": f"Subject: {item.get('subject')}\n{item.get('body_snippet', '')}",
                    },
                    transport=transport,
                )
                item["erp_lead_status"] = erp_res.get("status", "synced")
                if erp_res.get("status") == "created":
                    leads_synced += 1
            except Exception as exc:
                item["erp_lead_status"] = f"error:{exc}"

    obsidian_log_path = None
    if req.log_obsidian and items:
        obsidian_log_path = _append_mail_obsidian_log(items, obsidian_root=obsidian_root)

    return {
        **triage_res,
        "leads_created_in_erp": leads_synced,
        "obsidian_log": obsidian_log_path,
    }


async def build_agent_status(store: JobQueueStore | None = None) -> dict[str, Any]:
    s = store or get_job_store()
    mgr = get_job_manager()
    return {
        "status": "ok",
        "resources": check_system_resources(),
        "queue": {
            "counts": s.summary(),
            "active_workers": mgr.active_count,
            "max_concurrent": mgr.max_concurrent,
        },
        "llm_tiers": await probe_llm_tiers(),
        "rag": _get_rag_stats(Path(s.db_path)),
    }


async def run_supervisor_tick(
    store: JobQueueStore | None = None,
    obsidian_root: Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    """Watch worker queue, ERPNext, n8n agents, disk, and RAM during idle/normal operation."""
    s = store or get_job_store()
    recovered_jobs = s.recover_stale_running(max_age_minutes=15)
    if os.getenv("CSI_DISABLE_BG_WORKER", "0") != "1":
        await get_job_manager().start()

    resources = check_system_resources()
    usage = shutil.disk_usage("/")
    disk_free_gb = round(usage.free / (1024**3), 2)
    disk_used_pct = round((usage.used / usage.total) * 100, 1) if usage.total else 0.0

    erp_url = os.getenv("ERPNEXT_URL", "http://127.0.0.1:8080").rstrip("/")
    erp_online = False
    try:
        async with httpx.AsyncClient(timeout=5.0, transport=transport) as client:
            ping = await client.get(f"{erp_url}/api/method/ping")
            erp_online = ping.status_code == 200
    except Exception:
        erp_online = False

    n8n_url = os.getenv("N8N_URL", "http://127.0.0.1:5678").rstrip("/")
    n8n_key = os.getenv("N8N_API_KEY", "").strip()
    n8n_active_workflows: int | None = None
    n8n_recent_errors = 0
    if n8n_key:
        try:
            async with httpx.AsyncClient(timeout=5.0, transport=transport) as client:
                wr = await client.get(
                    f"{n8n_url}/api/v1/workflows",
                    headers={"X-N8N-API-KEY": n8n_key},
                )
                if wr.status_code == 200:
                    wfs = wr.json().get("data", [])
                    n8n_active_workflows = sum(1 for w in wfs if w.get("active"))
                er = await client.get(
                    f"{n8n_url}/api/v1/executions",
                    params={"limit": 10},
                    headers={"X-N8N-API-KEY": n8n_key},
                )
                if er.status_code == 200:
                    ex_rows = er.json().get("data", [])
                    n8n_recent_errors = sum(1 for ex in ex_rows if ex.get("status") == "error")
        except Exception:
            pass

    queue_counts = s.summary()
    warnings: list[str] = []
    if not resources.get("ok"):
        warnings.append(f"resource_pressure:{resources.get('reason')}")
    if disk_used_pct >= 88.0:
        warnings.append(f"high_disk_usage:{disk_used_pct}%")
    if not erp_online:
        warnings.append("erpnext_unreachable")
    if queue_counts.get("failed", 0) > 0:
        warnings.append(f"failed_jobs:{queue_counts['failed']}")
    if n8n_recent_errors > 0:
        warnings.append(f"n8n_recent_errors:{n8n_recent_errors}")
    if recovered_jobs:
        warnings.append(f"recovered_stuck_jobs:{len(recovered_jobs)}")

    # Only append to Obsidian when warnings/recoveries exist so idle cycles create zero disk bloat
    watch_log = None
    if warnings:
        root = obsidian_root or _resolve_obsidian_root()
        mem_dir = root / "CSI_Memory"
        mem_dir.mkdir(parents=True, exist_ok=True)
        today_str = date.today().isoformat()
        log_path = mem_dir / f"Supervisor_Watch_{today_str}.md"
        now_str = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
        header = f"# Supervisor Watch Log ({today_str})\n\n" if not log_path.exists() else ""
        line = (
            f"- **{now_str}** | Alerts: `{', '.join(warnings)}` | "
            f"RAM Free: `{resources.get('mem_available_mb')} MB` | "
            f"Disk Free: `{disk_free_gb} GB` | ERP: `{erp_online}`\n"
        )
        with log_path.open("a", encoding="utf-8") as fh:
            if header:
                fh.write(header)
            fh.write(line)
        watch_log = str(log_path)

    return {
        "status": "attention" if warnings else "healthy",
        "warnings": warnings,
        "recovered_jobs": recovered_jobs,
        "erp_online": erp_online,
        "disk": {"free_gb": disk_free_gb, "used_pct": disk_used_pct},
        "resources": resources,
        "queue": queue_counts,
        "n8n": {
            "active_workflows": n8n_active_workflows,
            "recent_errors": n8n_recent_errors,
        },
        "llm_tiers": await probe_llm_tiers(transport=transport),
        "watch_log": watch_log,
    }


async def execute_agent_action(
    action: str,
    params: dict[str, Any],
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Single clean dispatcher for synchronous commands and background worker jobs."""
    if action == "scrape_research":
        sreq = ScrapeRequest(**params)
        res = await run_research_pipeline(sreq)
        try:
            reindex_obsidian(db_path=_default_db_path(), vault=f"Research_{res.get('project', '')}")
        except Exception:
            pass
        return res
    if action == "export_excel":
        ereq = ExportExcelRequest(**params)
        return export_project_to_excel(ereq.project)
    if action == "list_projects":
        return list_research_projects()
    if action == "mail_triage":
        mreq = MailTriageRequest(**params)
        return await triage_unread_emails(limit=mreq.limit, save_drafts=mreq.save_drafts)
    if action == "mail_auto_process":
        mareq = MailAutoProcessRequest(**params)
        res = await run_mail_auto_process(mareq)
        try:
            if res.get("obsidian_log"):
                reindex_obsidian(db_path=_default_db_path(), vault="CSI_Memory")
        except Exception:
            pass
        return res
    if action == "rag_ask":
        rreq = RagAskRequest(**params)
        return await ask_obsidian_rag(
            question=rreq.question,
            vault=rreq.vault,
            limit=rreq.limit,
            db_path=_default_db_path(),
        )
    if action == "rag_reindex":
        xreq = RagReindexRequest(**params)
        return reindex_obsidian(db_path=_default_db_path(), vault=xreq.vault)
    if action == "erp_create_lead":
        return await _erp_create_safe("Lead", params, idempotency_key=idempotency_key)
    if action == "erp_create_customer":
        return await _erp_create_safe("Customer", params, idempotency_key=idempotency_key)
    if action == "erp_create_item":
        return await _erp_create_safe("Item", params, idempotency_key=idempotency_key)
    if action == "erp_create_quotation":
        return await _erp_create_safe("Quotation", params, idempotency_key=idempotency_key)
    if action == "erp_create_payment":
        return await _erp_create_safe("Payment Entry", params, idempotency_key=idempotency_key)
    if action == "erp_create_invoice":
        return await _erp_create_safe("Sales Invoice", params, idempotency_key=idempotency_key)
    if action == "erp_create_issue":
        return await _erp_create_safe("Issue", params, idempotency_key=idempotency_key)
    if action == "erp_summary":
        return await _fetch_erp_summary()
    if action == "job_status":
        s = get_job_store()
        return {
            "summary": s.summary(),
            "jobs": s.list_jobs(limit=int(params.get("limit", 20))),
        }
    if action == "system_health":
        return await build_agent_status()
    if action == "supervisor_tick":
        return await run_supervisor_tick()
    raise ValueError(f"Unsupported action: {action}")


@router.on_event("startup")
async def _startup_background_worker() -> None:
    if os.getenv("CSI_DISABLE_BG_WORKER", "0") != "1":
        await get_job_manager().start()


@router.on_event("shutdown")
async def _shutdown_background_worker() -> None:
    if _JOB_MANAGER is not None:
        await _JOB_MANAGER.stop()


def _resolve_ai_console_path() -> Path | None:
    here = Path(__file__).resolve().parent
    for cand in (here / "templates" / "ai_console.html", here / "ai_console.html"):
        if cand.exists():
            return cand
    return None


@router.get("/ai", response_class=HTMLResponse)
async def ai_console_page() -> HTMLResponse:
    path = _resolve_ai_console_path()
    if path is None:
        return HTMLResponse("<h1>AI Console template missing</h1>", status_code=500)
    return HTMLResponse(content=path.read_text(encoding="utf-8"))


@router.post("/api/research/scrape", dependencies=[Depends(_verify_api_token)])
async def api_research_scrape(req: ScrapeRequest) -> dict[str, Any]:
    try:
        res = await run_research_pipeline(req)
        try:
            reindex_obsidian(db_path=_default_db_path(), vault=f"Research_{res.get('project', '')}")
        except Exception:
            pass
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Research scrape failed: {exc}")


@router.post("/api/research/export-excel", dependencies=[Depends(_verify_api_token)])
async def api_research_export_excel(req: ExportExcelRequest) -> dict[str, Any]:
    try:
        return export_project_to_excel(req.project)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Excel export failed: {exc}")


@router.get("/api/research/download/{filename}", dependencies=[Depends(_verify_api_token)])
async def api_research_download(filename: str) -> FileResponse:
    safe_name = Path(filename).name
    if safe_name != filename or not safe_name.lower().endswith(".xlsx"):
        raise HTTPException(status_code=400, detail="Invalid export filename")
    root = _resolve_exports_root().resolve()
    target = (root / safe_name).resolve()
    if not str(target).startswith(str(root) + os.sep) or not target.is_file():
        raise HTTPException(status_code=404, detail="Excel file not found")
    return FileResponse(
        path=str(target),
        filename=safe_name,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


@router.get("/api/research/projects", dependencies=[Depends(_verify_api_token)])
async def api_research_projects() -> dict[str, Any]:
    return list_research_projects()


@router.post("/api/mail/triage-draft", dependencies=[Depends(_verify_api_token)])
async def api_mail_triage_draft(req: MailTriageRequest) -> dict[str, Any]:
    try:
        return await triage_unread_emails(limit=req.limit, save_drafts=req.save_drafts)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Mail triage failed: {exc}")


@router.post("/api/mail/auto-process", dependencies=[Depends(_verify_api_token)])
async def api_mail_auto_process(req: MailAutoProcessRequest) -> dict[str, Any]:
    try:
        res = await run_mail_auto_process(req)
        try:
            if res.get("obsidian_log"):
                reindex_obsidian(db_path=_default_db_path(), vault="CSI_Memory")
        except Exception:
            pass
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Mail auto-process failed: {exc}")


@router.post("/api/rag/reindex", dependencies=[Depends(_verify_api_token)])
async def api_rag_reindex(req: RagReindexRequest | None = None) -> dict[str, Any]:
    vault = req.vault if req else None
    return reindex_obsidian(db_path=_default_db_path(), vault=vault)


@router.get("/api/rag/search", dependencies=[Depends(_verify_api_token)])
async def api_rag_search(
    q: str = Query(..., min_length=2, max_length=500),
    vault: str | None = Query(default=None),
    limit: int = Query(default=6, ge=1, le=20),
) -> dict[str, Any]:
    return search_obsidian_rag(query=q, vault=vault, limit=limit, db_path=_default_db_path())


@router.post("/api/rag/ask", dependencies=[Depends(_verify_api_token)])
async def api_rag_ask(req: RagAskRequest) -> dict[str, Any]:
    return await ask_obsidian_rag(
        question=req.question,
        vault=req.vault,
        limit=req.limit,
        db_path=_default_db_path(),
    )


@router.post("/mcp", dependencies=[Depends(_verify_api_token)])
async def api_mcp_rpc(payload: dict[str, Any]) -> dict[str, Any]:
    async def _cmd_exec(cmd: str, async_job: bool, dry_run: bool) -> dict[str, Any]:
        return await api_agent_command(
            AgentCommandRequest(command=cmd, async_job=async_job, dry_run=dry_run)
        )

    return await handle_mcp_request(
        payload,
        execute_action=execute_agent_action,
        execute_command=_cmd_exec,
    )


@router.get("/api/agent/status", dependencies=[Depends(_verify_api_token)])
async def api_agent_status() -> dict[str, Any]:
    return await build_agent_status()


@router.post("/api/agent/supervisor-tick", dependencies=[Depends(_verify_api_token)])
async def api_agent_supervisor_tick() -> dict[str, Any]:
    return await run_supervisor_tick()


@router.post("/api/agent/jobs", dependencies=[Depends(_verify_api_token)])
async def api_agent_enqueue_job(req: JobEnqueueRequest) -> dict[str, Any]:
    plan: dict[str, Any]
    if req.action:
        if req.action not in ALLOWED_ACTIONS:
            raise HTTPException(status_code=400, detail=f"Invalid action: {req.action}")
        plan = {"action": req.action, "params": req.params, "parser": "direct_action"}
    elif req.command:
        plan = await parse_command_hybrid(req.command)
        if plan.get("action") == "unknown":
            raise HTTPException(status_code=400, detail="Unrecognized command; cannot enqueue")
    else:
        raise HTTPException(status_code=400, detail="Either command or action is required")

    if os.getenv("CSI_DISABLE_BG_WORKER", "0") != "1":
        await get_job_manager().start()

    job, created = get_job_store().enqueue(
        action=plan["action"],
        params=plan.get("params") or {},
        command_text=req.command,
        idempotency_key=req.idempotency_key,
        max_attempts=req.max_attempts,
    )
    return {
        "status": "queued" if created else "deduplicated",
        "plan": plan,
        "job": job,
    }


@router.get("/api/agent/jobs", dependencies=[Depends(_verify_api_token)])
async def api_agent_list_jobs(
    limit: int = Query(default=25, ge=1, le=200),
    status: str | None = Query(default=None),
) -> dict[str, Any]:
    store = get_job_store()
    return {
        "status": "ok",
        "summary": store.summary(),
        "jobs": store.list_jobs(limit=limit, status=status),
    }


@router.get("/api/agent/jobs/{job_id}", dependencies=[Depends(_verify_api_token)])
async def api_agent_get_job(job_id: str) -> dict[str, Any]:
    job = get_job_store().get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job not found: {job_id}")
    return {"status": "ok", "job": job}


@router.post("/api/agent/command", dependencies=[Depends(_verify_api_token)])
async def api_agent_command(req: AgentCommandRequest) -> dict[str, Any]:
    plan = await parse_command_hybrid(req.command)
    if req.dry_run:
        return {"status": "dry_run", "plan": plan}

    action = plan.get("action")
    params = plan.get("params") or {}
    if action == "unknown" or action not in ALLOWED_ACTIONS:
        return {"status": "unrecognized", "plan": plan}

    if req.async_job:
        if os.getenv("CSI_DISABLE_BG_WORKER", "0") != "1":
            await get_job_manager().start()
        job, created = get_job_store().enqueue(
            action=action,
            params=params,
            command_text=req.command,
            idempotency_key=req.idempotency_key,
        )
        return {
            "status": "queued" if created else "deduplicated",
            "plan": plan,
            "job": job,
        }

    try:
        res = await execute_agent_action(action, params, idempotency_key=req.idempotency_key)
        return {"status": "ok", "plan": plan, "result": res}
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"{action} failed: {exc}")
