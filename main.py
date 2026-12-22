from fastapi.responses import FileResponse as _FileResponse
import urllib.request
from idempotency_lock import acquire_idempotency_lock, finalize_idempotency_key
from billing_pipeline import (
    AUTO_SUBMIT_THRESHOLD,
    validate_invoice_request,
    submit_sales_invoice,
)

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import httpx
import pymysql
import smtplib
import subprocess
import sqlite3
from datetime import datetime, date
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
import os

app = FastAPI(title="CSI Automation & LLM Backend", version="2.0")

# === CSI EXTERNAL API AUTH MIDDLEWARE ===
import hmac as _hmac
import ipaddress as _ipaddress
from fastapi import Request as _AuthRequest
from fastapi.responses import JSONResponse as _AuthJSONResponse

_PUBLIC_PATHS = {"/", "/jarvis", "/ai", "/api/modules/map", "/api/auth/mode", "/favicon.ico"}

def _is_trusted_internal_client(request: _AuthRequest) -> bool:
    # Any request forwarded through an external reverse proxy MUST authenticate
    if request.headers.get("x-forwarded-for") or request.headers.get("x-real-ip"):
        return False
    host = (request.headers.get("host") or "").split(":")[0].lower()
    pub_domain = os.getenv("PUBLIC_DOMAIN", "").strip().lower()
    if pub_domain and host.endswith(pub_domain):
        return False
    client_ip = request.client.host if request.client else ""
    try:
        ip = _ipaddress.ip_address(client_ip)
        lan_cidr = os.getenv("TRUSTED_LAN_CIDR", "192.168.1.0/24").strip()
        return ip.is_loopback or ip in _ipaddress.ip_network("172.16.0.0/12") or (bool(lan_cidr) and ip in _ipaddress.ip_network(lan_cidr, strict=False))
    except Exception:
        return False

@app.middleware("http")
async def _csi_external_auth_guard(request: _AuthRequest, call_next):
    path = request.url.path
    if path in _PUBLIC_PATHS or path.startswith("/dept/") or path.startswith("/static/"):
        return await call_next(request)
    if path.startswith("/api/") or path in ("/openapi.json", "/docs", "/redoc", "/mcp"):
        if not _is_trusted_internal_client(request):
            expected = (
                os.getenv("CSI_MODULE_EXEC_TOKEN")
                or os.getenv("CSI_API_TOKEN")
                or os.getenv("MODULE_EXEC_API_TOKEN")
                or ""
            ).strip()
            provided = (request.headers.get("x-api-key") or "").strip()
            if not expected or not provided or not _hmac.compare_digest(provided, expected):
                return _AuthJSONResponse(
                    status_code=401,
                    content={"detail": "Invalid or missing X-API-Key token"},
                )
    return await call_next(request)


OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://127.0.0.1:11434")
DEFAULT_MODEL = os.getenv("DEFAULT_MODEL", "qwen2.5:latest")

# ERPNext MariaDB configuration
DB_HOST = os.getenv("DB_HOST", "csi-erpnext-db")
DB_USER = os.getenv("DB_USER", "erpnext")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_NAME = os.getenv("DB_NAME", "erpnext")

# ERPNext REST API configuration
ERPNEXT_URL = os.getenv("ERPNEXT_URL", "http://127.0.0.1:8080")
ERPNEXT_SITE_HOST = os.getenv("ERPNEXT_SITE_HOST", "erp.example.com")
ERP_API_KEY = os.getenv("ERP_API_KEY", "")
ERP_API_SECRET = os.getenv("ERP_API_SECRET", "")
DEFAULT_COMPANY = os.getenv("DEFAULT_COMPANY", "Your Company")
DEFAULT_ITEM_CODE = os.getenv("DEFAULT_ITEM_CODE", "SRV-IT-SUPPORT-AMC")
_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INVOICE_PDF_DIR = os.getenv("INVOICE_PDF_DIR", "/app/invoices" if os.path.isdir("/app/invoices") else os.path.join(_BASE_DIR, "invoices"))
TEST_INVOICE_PDF_DIR = os.getenv("TEST_INVOICE_PDF_DIR", "/app/test_invoices" if os.path.isdir("/app/test_invoices") else os.path.join(_BASE_DIR, "test_invoices"))

# Mailserver configuration
SMTP_HOST = os.getenv("SMTP_HOST", "127.0.0.1")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SENDER_EMAIL = os.getenv("MAIL_FROM", os.getenv("SMTP_USER", "noreply@example.com"))
MAIL_DOMAIN = os.getenv("MAIL_DOMAIN", SENDER_EMAIL.split("@")[-1] if "@" in SENDER_EMAIL else "example.com")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")

# Persistent SQLite audit ledger
AUDIT_DB_PATH = os.getenv("AUDIT_DB_PATH", "/app/automation_audit.db")


def init_audit_db():
    conn = sqlite3.connect(AUDIT_DB_PATH)
    with conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                event_type TEXT NOT NULL,
                reference_key TEXT,
                client_name TEXT,
                amount REAL,
                status TEXT NOT NULL,
                details TEXT
            )
        """)
    conn.close()


def log_audit(event_type: str, status: str, details: str, reference_key: str = "", client_name: str = "", amount: float | None = None):
    init_audit_db()
    conn = sqlite3.connect(AUDIT_DB_PATH)
    with conn:
        cur = conn.execute(
            """
            INSERT INTO audit_logs (created_at, event_type, reference_key, client_name, amount, status, details)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (datetime.utcnow().isoformat() + "Z", event_type, reference_key, client_name, amount, status, details)
        )
        # Auto-prune periodically to keep latest 5,000 rows
        if cur.lastrowid and (cur.lastrowid % 100 == 0):
            conn.execute("DELETE FROM audit_logs WHERE id NOT IN (SELECT id FROM audit_logs ORDER BY id DESC LIMIT 5000)")
    conn.close()


def get_db_connection():
    return pymysql.connect(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        port=3306,
        connect_timeout=5,
        cursorclass=pymysql.cursors.DictCursor
    )


def erp_headers() -> dict:
    if not ERP_API_KEY or not ERP_API_SECRET:
        raise RuntimeError("ERP_API_KEY / ERP_API_SECRET not loaded in service environment")
    return {
        "Host": ERPNEXT_SITE_HOST,
        "Authorization": f"token {ERP_API_KEY}:{ERP_API_SECRET}",
        "Content-Type": "application/json",
    }


class PromptRequest(BaseModel):
    prompt: str
    model: str = DEFAULT_MODEL
    system_instruction: str = "You are CSI JARVIS, an autonomous IT automation assistant for Cyber Space Infocom."


class InvoiceTriggerRequest(BaseModel):
    client_name: str
    amount: float
    client_email: str
    reference_id: str | None = None
    item_code: str = DEFAULT_ITEM_CODE
    description: str | None = None
    create_invoice: bool = False
    download_pdf: bool = False
    send_email: bool = False
    pdf_path: str | None = None


class InvoiceEmailRequest(BaseModel):
    client_email: str
    invoice_id: str
    pdf_path: str | None = None
    body_text: str | None = None


@app.on_event("startup")
def on_startup():
    os.makedirs(INVOICE_PDF_DIR, exist_ok=True)
    init_audit_db()
    log_audit("service_startup", "success", "CSI Automation Backend v2.0 started")


@app.get("/")
def health_check():
    return {
        "status": "online",
        "system": os.getenv("CSI_SERVER_NAME", "csi-erpnext-ai"),
        "service": "CSI ERPNext AI & Automation Backend",
        "version": "2.0",
        "erp_api_configured": bool(ERP_API_KEY and ERP_API_SECRET),
    }


@app.get("/api/system/containers")
def system_containers():
    """List running Docker containers and their status"""
    try:
        out = subprocess.check_output(
            ["docker", "ps", "--format", "{{.Names}}|{{.Status}}|{{.Image}}"],
            text=True,
            timeout=10
        ).strip().splitlines()
        containers = []
        for line in out:
            parts = line.split("|", 2)
            if len(parts) == 3:
                containers.append({"name": parts[0], "status": parts[1], "image": parts[2]})
        return {"status": "success", "count": len(containers), "containers": containers}
    except Exception:
        pass

    # Fallback via Docker Engine Unix socket if docker CLI is not installed
    sock_path = "/var/run/docker.sock"
    if not os.path.exists(sock_path):
        return {"status": "error", "message": "docker CLI not found and /var/run/docker.sock not mounted"}

    try:
        import http.client
        import json as _json
        conn = http.client.HTTPConnection("localhost")
        conn.sock = __import__("socket").socket(__import__("socket").AF_UNIX, __import__("socket").SOCK_STREAM)
        conn.sock.settimeout(10)
        conn.sock.connect(sock_path)
        conn.request("GET", "/containers/json")
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", errors="replace")
        conn.close()
        if resp.status != 200:
            return {"status": "error", "message": f"Docker socket HTTP {resp.status}: {raw[:200]}"}
        rows = _json.loads(raw)
        containers = []
        for c in rows:
            names = c.get("Names") or []
            name = names[0].lstrip("/") if names else c.get("Id", "")[:12]
            status = c.get("Status") or c.get("State") or "up"
            image = c.get("Image") or ""
            containers.append({"name": name, "status": status, "image": image})
        return {"status": "success", "count": len(containers), "containers": containers}
    except Exception as e:
        return {"status": "error", "message": str(e)}


@app.get("/api/db/test")
def test_db_connection():
    """Test connection to ERPNext MariaDB container"""
    try:
        connection = get_db_connection()
        with connection.cursor() as cursor:
            cursor.execute("SHOW TABLES;")
            tables = cursor.fetchall()
        connection.close()
        table_names = [list(t.values())[0] for t in tables]
        return {"status": "success", "database": DB_NAME, "table_count": len(table_names), "sample_tables": table_names[:10]}
    except Exception as e:
        return {"status": "error", "message": str(e)}


@app.get("/api/erp/summary")
def erp_summary():
    """Fetch counts of key ERPNext records (Customers, Items, Sales Invoices)"""
    try:
        connection = get_db_connection()
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) AS cnt FROM `tabCustomer` WHERE docstatus < 2;")
            customers = cursor.fetchone()["cnt"]
            cursor.execute("SELECT COUNT(*) AS cnt FROM `tabItem` WHERE docstatus < 2;")
            items = cursor.fetchone()["cnt"]
            cursor.execute("SELECT COUNT(*) AS cnt FROM `tabSales Invoice` WHERE docstatus < 2;")
            invoices = cursor.fetchone()["cnt"]
        connection.close()
        return {
            "status": "success",
            "customers": customers,
            "items": items,
            "sales_invoices": invoices
        }
    except Exception as e:
        return {"status": "error", "message": str(e)}


def _dispatch_mail(client_email: str, subject: str, body_text: str, pdf_path: str | None = None):
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = SENDER_EMAIL
    msg["To"] = client_email
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid(domain=MAIL_DOMAIN)
    msg.set_content(body_text)

    if pdf_path:
        if not os.path.exists(pdf_path):
            raise FileNotFoundError(f"PDF file not found: {pdf_path}")
        with open(pdf_path, "rb") as f:
            msg.add_attachment(
                f.read(),
                maintype="application",
                subtype="pdf",
                filename=os.path.basename(pdf_path),
            )

    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as server:
        server.ehlo()
        if server.has_extn("STARTTLS"):
            server.starttls()
            server.ehlo()
        if SMTP_PASSWORD:
            server.login(SENDER_EMAIL, SMTP_PASSWORD)
        server.send_message(msg)
        _append_to_sent_imap(msg.as_bytes())


@app.post("/api/mail/send-invoice")
def send_invoice_mail(req: InvoiceEmailRequest):
    """Send invoice email via configured SMTP server"""
    body = (
        req.body_text
        or (
            f"Dear Client,\n\n"
            f"Please find your Sales Invoice ({req.invoice_id}) details from {DEFAULT_COMPANY}.\n\n"
            f"Regards,\n{DEFAULT_COMPANY}"
        )
    )
    try:
        _dispatch_mail(
            client_email=req.client_email,
            subject=f"Sales Invoice - {req.invoice_id} | Cyber Space Infocom",
            body_text=body,
            pdf_path=req.pdf_path,
        )
        log_audit("mail_send", "success", f"Sent invoice {req.invoice_id} to {req.client_email}", reference_key=req.invoice_id)
        return {"status": "success", "sender": SENDER_EMAIL, "to": req.client_email, "invoice_id": req.invoice_id}
    except FileNotFoundError as e:
        log_audit("mail_send", "error", str(e), reference_key=req.invoice_id)
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        log_audit("mail_send", "error", f"SMTP error: {e}", reference_key=req.invoice_id)
        raise HTTPException(status_code=500, detail=f"SMTP error: {e}")


@app.get("/api/llm/models")
async def list_ollama_models():
    """Fetch live status and available local models from csi-ollama"""
    async with httpx.AsyncClient(timeout=8.0) as client:
        try:
            r = await client.get(f"{OLLAMA_HOST}/api/tags")
            r.raise_for_status()
            data = r.json()
            models = [m.get("name") for m in data.get("models", []) if m.get("name")]
            return {"status": "online", "host": OLLAMA_HOST, "default_model": DEFAULT_MODEL, "count": len(models), "models": models}
        except Exception as e:
            return {"status": "offline", "host": OLLAMA_HOST, "default_model": DEFAULT_MODEL, "count": 0, "models": [], "error": str(e)}


@app.post("/api/llm/generate")
async def generate_llm_response(req: PromptRequest):
    async with httpx.AsyncClient() as client:
        try:
            response = await client.post(
                f"{OLLAMA_HOST}/api/generate",
                json={
                    "model": req.model,
                    "prompt": req.prompt,
                    "system": req.system_instruction,
                    "stream": False
                },
                timeout=60.0
            )
            if response.status_code != 200:
                raise HTTPException(status_code=500, detail="Ollama generation failed")
            return response.json()
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/llm/summarize-erp")
async def summarize_erp_with_llm():
    """Fetch ERPNext summary and generate a brief operational note using Ollama"""
    try:
        connection = get_db_connection()
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) AS cnt FROM `tabCustomer` WHERE docstatus < 2;")
            customers = cursor.fetchone()["cnt"]
            cursor.execute("SELECT COUNT(*) AS cnt FROM `tabItem` WHERE docstatus < 2;")
            items = cursor.fetchone()["cnt"]
            cursor.execute("SELECT name, customer_name, grand_total, status FROM `tabSales Invoice` WHERE docstatus < 2 ORDER BY creation DESC LIMIT 5;")
            recent_invoices = cursor.fetchall()
        connection.close()

        prompt = (
            f"Summarize this ERPNext snapshot in 2 short lines for Cyber Space Infocom (amounts are in INR, not USD): "
            f"Customers={customers}, Items={items}, Recent Sales Invoices={recent_invoices}."
        )
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{OLLAMA_HOST}/api/generate",
                json={"model": DEFAULT_MODEL, "prompt": prompt, "stream": False},
                timeout=60.0
            )
            resp.raise_for_status()
            llm_text = resp.json().get("response", "").strip()

        return {
            "status": "success",
            "erp_counts": {"customers": customers, "items": items, "recent_invoices_count": len(recent_invoices)},
            "summary": llm_text
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


async def _create_draft_sales_invoice(client_name: str, amount: float, item_code: str, posting_date: str, description: str | None) -> dict:
    payload = {
        "doctype": "Sales Invoice",
        "company": DEFAULT_COMPANY,
        "customer": client_name,
        "posting_date": posting_date,
        "due_date": posting_date,
        "currency": "INR",
        "items": [
            {
                "item_code": item_code,
                "qty": 1,
                "rate": amount,
                "description": description or f"IT & Automation Service ({item_code})",
            }
        ],
    }
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(f"{ERPNEXT_URL}/api/resource/Sales%20Invoice", headers=erp_headers(), json=payload)
        if resp.status_code >= 400:
            raise RuntimeError(f"ERPNext create invoice failed ({resp.status_code}): {resp.text[:300]}")
        return resp.json().get("data", {})


async def _download_invoice_pdf(invoice_name: str, client_name: str = "") -> str:
    target_dir = TEST_INVOICE_PDF_DIR if "test" in (client_name or "").lower() else INVOICE_PDF_DIR
    os.makedirs(target_dir, exist_ok=True)
    out_path = os.path.join(target_dir, f"{invoice_name}.pdf")
    headers = {
        "Host": ERPNEXT_SITE_HOST,
        "Authorization": f"token {ERP_API_KEY}:{ERP_API_SECRET}",
    }
    params = {
        "doctype": "Sales Invoice",
        "name": invoice_name,
        "no_letterhead": "0",
        "format": "CSI Clean Invoice",
    }
    async with httpx.AsyncClient(timeout=60.0) as client:
        resp = await client.get(f"{ERPNEXT_URL}/api/method/frappe.utils.print_format.download_pdf", headers=headers, params=params)
        if resp.status_code != 200 or not resp.content.startswith(b"%PDF"):
            err_detail = ""
            try:
                payload = resp.json()
                parts = [str(payload.get(k) or "").strip() for k in ("exc_type", "_error_message", "exception")]
                err_detail = " - ".join([p for p in parts if p])
            except Exception:
                pass
            if not err_detail:
                err_detail = resp.text.strip()[:200] or f"HTTP {resp.status_code} empty response"
            raise RuntimeError(f"PDF download failed ({resp.status_code}): {err_detail}")
        with open(out_path, "wb") as f:
            f.write(resp.content)
    return out_path


@app.post("/api/automation/trigger-invoice")
async def trigger_erpnext_invoice(req: InvoiceTriggerRequest):
    """Idempotent lookup, safe Draft creation via ERPNext REST API, optional PDF download & email dispatch"""
    today_str = date.today().isoformat()
    ref_key = req.reference_id or f"{req.client_name.strip().lower()}|{req.amount:.2f}|{today_str}"
    lock_state = acquire_idempotency_lock(ref_key)
    if not lock_state["acquired"]:
        return {
            "status": "duplicate_blocked",
            "reference_key": ref_key,
            "invoice_name": lock_state.get("invoice_name"),
            "lock_status": lock_state.get("status"),
            "cached_response": lock_state.get("cached_response"),
        }

    try:
        connection = get_db_connection()
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT name, customer, grand_total, status, posting_date FROM `tabSales Invoice` WHERE customer_name = %s AND docstatus < 2 ORDER BY creation DESC LIMIT 5;",
                (req.client_name,)
            )
            matches = cursor.fetchall()
        connection.close()

        exact_dup = [
            m for m in matches
            if abs(float(m["grand_total"]) - req.amount) < 0.01 and str(m["posting_date"]) == today_str
        ]

        is_valid, val_errors = await validate_invoice_request(
            erpnext_url=ERPNEXT_URL,
            headers=erp_headers(),
            client_name=req.client_name,
            amount=req.amount,
            item_code=req.item_code,
            client_email=req.client_email,
        )
        if not is_valid:
            log_audit(
                event_type="trigger_invoice",
                status="validation_failed",
                details="; ".join(val_errors),
                reference_key=ref_key,
                client_name=req.client_name,
                amount=req.amount,
            )
            return {
                "status": "error",
                "action": "validation_failed",
                "errors": val_errors,
                "reference_key": ref_key,
            }

        created_invoice = None
        action_taken = "lookup_only"
        auto_submitted = False

        if exact_dup:
            target_invoice_id = exact_dup[0]["name"]
            action_taken = "skipped_duplicate"
        elif req.create_invoice:
            created_invoice = await _create_draft_sales_invoice(
                client_name=req.client_name,
                amount=req.amount,
                item_code=req.item_code,
                posting_date=today_str,
                description=req.description,
            )
            target_invoice_id = created_invoice.get("name", ref_key)
            action_taken = "created_draft"

            force_approve = bool(getattr(req, "force_approve", False))
            is_erp_inv = target_invoice_id.startswith(("ACC-SINV-", "SINV-"))
            if is_erp_inv and (
                float(req.amount) <= AUTO_SUBMIT_THRESHOLD or force_approve
            ):
                await submit_sales_invoice(ERPNEXT_URL, erp_headers(), target_invoice_id)
                action_taken = "submitted_invoice"
                auto_submitted = True
            elif is_erp_inv:
                action_taken = "created_draft_pending_hitl"
        else:
            target_invoice_id = matches[0]["name"] if matches else ref_key

        saved_pdf_path = req.pdf_path
        pdf_downloaded = False
        pdf_note = None
        if req.download_pdf and target_invoice_id.startswith(("ACC-SINV-", "SINV-")):
            try:
                saved_pdf_path = await _download_invoice_pdf(target_invoice_id, req.client_name)
                pdf_downloaded = True
            except Exception as pdf_err:
                pdf_note = f"PDF skipped ({str(pdf_err)[:140]})"
                saved_pdf_path = None

        mail_status = "skipped"
        if req.send_email:
            body = (
                f"Dear {req.client_name},\n\n"
                f"Please find your billing update for amount INR {req.amount:.2f} (Reference: {target_invoice_id}).\n\n"
                f"Regards,\nCyber Space Infocom\nMaking Technology Work For You"
            )
            _dispatch_mail(
                client_email=req.client_email,
                subject=f"Sales Invoice - {target_invoice_id} | Cyber Space Infocom",
                body_text=body,
                pdf_path=saved_pdf_path,
            )
            mail_status = "sent"

        log_audit(
            event_type="trigger_invoice",
            status="success",
            details=f"action={action_taken}; invoice={target_invoice_id}; pdf={pdf_downloaded}; mail={mail_status}; note={pdf_note or 'ok'}",
            reference_key=ref_key,
            client_name=req.client_name,
            amount=req.amount,
        )

        return {
            "status": "success",
            "action": action_taken,
            "idempotent_key": ref_key,
            "invoice_id": target_invoice_id,
            "client_name": req.client_name,
            "amount_inr": req.amount,
            "client_email": req.client_email,
            "pdf_path": saved_pdf_path,
            "pdf_downloaded": pdf_downloaded,
            "pdf_note": pdf_note,
            "mail_status": mail_status,
            "existing_erp_invoices": matches,
        }
    except Exception as e:
        log_audit(
            event_type="trigger_invoice",
            status="error",
            details=str(e),
            reference_key=ref_key,
            client_name=req.client_name,
            amount=req.amount,
        )
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/audit/recent")
def recent_audit_logs(limit: int = 10):
    """View recent automation audit records"""
    init_audit_db()
    conn = sqlite3.connect(AUDIT_DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("SELECT * FROM audit_logs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    conn.close()
    return {"status": "success", "count": len(rows), "logs": [dict(r) for r in rows]}


from fastapi.responses import HTMLResponse

def _append_to_sent_imap(raw_bytes: bytes) -> None:
    import imaplib, os, ssl, time
    imap_host = os.getenv("IMAP_HOST", "csi-mailserver")
    imap_port = int(os.getenv("IMAP_PORT", "993"))
    imap_user = os.getenv("IMAP_USER", os.getenv("SMTP_USER", SENDER_EMAIL))
    imap_pass = os.getenv("IMAP_PASSWORD", os.getenv("SMTP_PASSWORD", ""))
    if not imap_pass or not raw_bytes:
        return
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    if imap_port == 993:
        m = imaplib.IMAP4_SSL(imap_host, imap_port, ssl_context=ctx, timeout=15)
    else:
        m = imaplib.IMAP4(imap_host, imap_port, timeout=15)
        try:
            m.starttls(ssl_context=ctx)
        except Exception:
            pass
    try:
        m.login(imap_user, imap_pass)
        sent_box = "Sent"
        for cand in ("Sent", "INBOX.Sent", "Sent Items"):
            typ, _ = m.select(f"\"{cand}\"")
            if typ == "OK":
                sent_box = cand
                break
        m.append(f"\"{sent_box}\"", "\\Seen", imaplib.Time2Internaldate(time.time()), raw_bytes)
    finally:
        try:
            m.logout()
        except Exception:
            pass

from pathlib import Path
JARVIS_TEMPLATE_PATH = Path(__file__).resolve().parent / "templates" / "jarvis.html"

from fastapi import File, Form, UploadFile
import io, json, httpx
from urllib.parse import quote, unquote
import pandas as pd

STAGE2_DOCTYPES = [
    "Customer", "Supplier", "Item", "Warehouse", "Stock Entry",
    "Quotation", "Sales Order", "Sales Invoice", "Payment Entry",
    "Purchase Order", "Purchase Invoice", "Journal Entry"
]

def _init_stage2_tables():
    conn = sqlite3.connect(AUDIT_DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS stage2_batches (
            batch_id TEXT PRIMARY KEY,
            doctype TEXT NOT NULL,
            total_rows INTEGER NOT NULL,
            valid_rows_json TEXT NOT NULL,
            quarantine_rows_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PREVIEW',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    conn.close()

_init_stage2_tables()

def _num(val, default=0.0) -> float:
    try:
        return float(str(val).replace(",", "").strip())
    except Exception:
        return default

def _json_safe_row(r: dict) -> dict:
    return {str(k): (None if pd.isna(v) else (v.item() if hasattr(v, "item") else v)) for k, v in (r or {}).items()}

def _validate_row(doctype: str, row: dict) -> tuple[bool, str, dict]:
    cleaned = {str(k).strip(): ("" if pd.isna(v) else str(v).strip()) for k, v in (row or {}).items() if k is not None}
    non_empty = {k: v for k, v in cleaned.items() if v != ""}
    if not non_empty:
        return False, "Empty row", {}

    if doctype == "Customer":
        name = cleaned.get("customer_name") or cleaned.get("name") or ""
        if not name:
            return False, "Missing customer_name", cleaned
        return True, "OK", {
            "doctype": "Customer",
            "customer_name": name,
            "customer_group": cleaned.get("customer_group") or "Commercial",
            "territory": cleaned.get("territory") or "India",
            "gstin": cleaned.get("gstin") or "",
        }

    if doctype == "Supplier":
        name = cleaned.get("supplier_name") or cleaned.get("name") or ""
        if not name:
            return False, "Missing supplier_name", cleaned
        return True, "OK", {
            "doctype": "Supplier",
            "supplier_name": name,
            "supplier_group": cleaned.get("supplier_group") or "All Supplier Groups",
        }

    if doctype == "Item":
        code = cleaned.get("item_code") or ""
        if not code:
            return False, "Missing item_code", cleaned
        return True, "OK", {
            "doctype": "Item",
            "item_code": code,
            "item_name": cleaned.get("item_name") or code,
            "item_group": cleaned.get("item_group") or "Services",
            "stock_uom": cleaned.get("stock_uom") or "Nos",
            "standard_rate": _num(cleaned.get("standard_rate"), 0.0),
        }

    if doctype == "Warehouse":
        wh = cleaned.get("warehouse_name") or cleaned.get("name") or ""
        if not wh:
            return False, "Missing warehouse_name", cleaned
        return True, "OK", {"doctype": "Warehouse", "warehouse_name": wh}

    if doctype == "Stock Entry":
        purpose = cleaned.get("stock_entry_type") or cleaned.get("purpose") or "Material Receipt"
        item_code = cleaned.get("item_code") or ""
        qty = _num(cleaned.get("qty"), 0.0)
        if not item_code or qty <= 0:
            return False, "Missing item_code or qty > 0", cleaned
        return True, "OK", {
            "doctype": "Stock Entry",
            "stock_entry_type": purpose,
            "items": [{
                "item_code": item_code,
                "qty": qty,
                "t_warehouse": cleaned.get("t_warehouse") or cleaned.get("warehouse") or "",
                "s_warehouse": cleaned.get("s_warehouse") or "",
            }],
        }

    if doctype in ("Quotation", "Sales Order", "Sales Invoice"):
        party = cleaned.get("customer") or cleaned.get("party_name") or ""
        item_code = cleaned.get("item_code") or ""
        qty = _num(cleaned.get("qty"), 1.0)
        rate = _num(cleaned.get("rate") or cleaned.get("amount"), 0.0)
        if not party or not item_code or rate <= 0:
            return False, f"Missing customer, item_code, or positive rate/amount for {doctype}", cleaned
        out = {
            "doctype": doctype,
            "customer": party,
            "items": [{"item_code": item_code, "qty": qty, "rate": rate}],
        }
        if cleaned.get("posting_date"):
            out["posting_date"] = cleaned["posting_date"]
        return True, "OK", out

    if doctype in ("Purchase Order", "Purchase Invoice"):
        supplier = cleaned.get("supplier") or ""
        item_code = cleaned.get("item_code") or ""
        qty = _num(cleaned.get("qty"), 1.0)
        rate = _num(cleaned.get("rate") or cleaned.get("amount"), 0.0)
        if not supplier or not item_code or rate <= 0:
            return False, f"Missing supplier, item_code, or positive rate/amount for {doctype}", cleaned
        out = {
            "doctype": doctype,
            "supplier": supplier,
            "items": [{"item_code": item_code, "qty": qty, "rate": rate}],
        }
        if cleaned.get("posting_date"):
            out["posting_date"] = cleaned["posting_date"]
        return True, "OK", out

    if doctype == "Payment Entry":
        party_type = cleaned.get("party_type") or "Customer"
        party = cleaned.get("party") or ""
        paid_amount = _num(cleaned.get("paid_amount") or cleaned.get("amount"), 0.0)
        if not party or paid_amount <= 0:
            return False, "Missing party or paid_amount > 0", cleaned
        return True, "OK", {
            "doctype": "Payment Entry",
            "payment_type": cleaned.get("payment_type") or ("Receive" if party_type == "Customer" else "Pay"),
            "party_type": party_type,
            "party": party,
            "paid_amount": paid_amount,
            "received_amount": _num(cleaned.get("received_amount"), paid_amount),
        }

    if doctype == "Journal Entry":
        debit_acc = cleaned.get("debit_account") or ""
        credit_acc = cleaned.get("credit_account") or ""
        amt = _num(cleaned.get("amount"), 0.0)
        if not debit_acc or not credit_acc or amt <= 0:
            return False, "Missing debit_account, credit_account, or amount > 0", cleaned
        return True, "OK", {
            "doctype": "Journal Entry",
            "voucher_type": cleaned.get("voucher_type") or "Journal Entry",
            "posting_date": cleaned.get("posting_date") or "",
            "accounts": [
                {"account": debit_acc, "debit_in_account_currency": amt, "credit_in_account_currency": 0},
                {"account": credit_acc, "debit_in_account_currency": 0, "credit_in_account_currency": amt},
            ],
        }

    return False, f"Unsupported doctype: {doctype}", cleaned

@app.post("/api/stage2/batch-preview")
async def stage2_batch_preview(file: UploadFile = File(...), doctype: str = Form("Customer")):
    raw = await file.read()
    fname = (file.filename or "").lower()
    if fname.endswith(".xlsx") or fname.endswith(".xls"):
        df = pd.read_excel(io.BytesIO(raw), engine="openpyxl")
    else:
        df = pd.read_csv(io.BytesIO(raw))
    records = df.to_dict(orient="records")
    valid, quarantine = [], []
    seen_keys = set()
    for idx, r in enumerate(records, start=1):
        ok, reason, payload = _validate_row(doctype, r)
        if not ok:
            quarantine.append({"row": idx, "reason": reason, "raw": _json_safe_row(r)})
            continue
        dup_key = None
        if doctype == "Customer":
            dup_key = ("Customer", payload.get("customer_name", "").lower())
        elif doctype == "Supplier":
            dup_key = ("Supplier", payload.get("supplier_name", "").lower())
        elif doctype == "Item":
            dup_key = ("Item", payload.get("item_code", "").lower())
        elif doctype == "Warehouse":
            dup_key = ("Warehouse", payload.get("warehouse_name", "").lower())
        if dup_key and dup_key in seen_keys:
            quarantine.append({"row": idx, "reason": f"Duplicate {doctype} in batch", "raw": _json_safe_row(r)})
            continue
        if dup_key:
            seen_keys.add(dup_key)
        valid.append({"row": idx, "payload": payload})
    batch_id = f"B250-{int(pd.Timestamp.utcnow().timestamp())}"
    chunks = [valid[i:i+250] for i in range(0, len(valid), 250)]
    chunk_summary = [{"chunk": i + 1, "rows": len(c)} for i, c in enumerate(chunks)]
    conn = sqlite3.connect(AUDIT_DB_PATH)
    conn.execute(
        "INSERT INTO stage2_batches (batch_id, doctype, total_rows, valid_rows_json, quarantine_rows_json, status) VALUES (?, ?, ?, ?, ?, 'PREVIEW')",
        (batch_id, doctype, len(records), json.dumps(valid), json.dumps(quarantine))
    )
    conn.commit()
    conn.close()
    log_audit("STAGE2_BATCH_PREVIEW", "PREVIEW", f"{doctype}: {len(valid)} valid, {len(quarantine)} quarantined", reference_key=batch_id)
    return {
        "batch_id": batch_id,
        "doctype": doctype,
        "total_rows": len(records),
        "valid_count": len(valid),
        "quarantine_count": len(quarantine),
        "chunk_size": 250,
        "chunks_count": len(chunks),
        "chunk_summary": chunk_summary,
        "sample_valid": valid[:5],
        "sample_quarantine": quarantine[:10],
    }

@app.post("/api/stage2/batch-execute")
async def stage2_batch_execute(payload: dict):
    batch_id = (payload.get("batch_id") or "").strip()
    if not batch_id:
        return {"status": "error", "message": "batch_id required"}
    conn = sqlite3.connect(AUDIT_DB_PATH)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM stage2_batches WHERE batch_id = ?", (batch_id,)).fetchone()
    conn.close()
    if not row:
        return {"status": "error", "message": "Batch not found"}
    valid_items = json.loads(row["valid_rows_json"])
    created, failed = [], []
    raw_erp = (os.getenv("ERP_URL") or os.getenv("ERPNEXT_URL") or "http://127.0.0.1:8080").strip()
    base_url = raw_erp.rstrip("/")
    async with httpx.AsyncClient(timeout=20.0) as client:
        for item in valid_items:
            doc = item["payload"]
            dt = doc.get("doctype") or row["doctype"]
            try:
                resp = await client.post(f"{base_url}/api/resource/{dt}", json=doc, headers=erp_headers())
                if resp.status_code in (200, 201):
                    created.append(item["row"])
                else:
                    failed.append({"row": item["row"], "code": resp.status_code, "detail": resp.text[:200]})
            except Exception as exc:
                failed.append({"row": item["row"], "error": str(exc)})
    status = "EXECUTED" if not failed else "PARTIAL"
    conn = sqlite3.connect(AUDIT_DB_PATH)
    conn.execute("UPDATE stage2_batches SET status = ? WHERE batch_id = ?", (status, batch_id))
    conn.commit()
    conn.close()
    log_audit("STAGE2_BATCH_EXECUTE", status, f"Created={len(created)}, Failed={len(failed)}", reference_key=batch_id)
    observe_async(f"STAGE2_BATCH_EXECUTE {batch_id}", 0 if not failed else 1, f"status={status}, created={len(created)}, failed={len(failed)}", actor="JARVIS")
    return {"status": status, "batch_id": batch_id, "created_count": len(created), "failed_count": len(failed), "failures": failed[:20]}

@app.post("/api/stage2/master-preview")
async def stage2_master_preview(payload: dict):
    doctype = payload.get("doctype") or "Customer"
    entries = payload.get("entries") or []
    if not isinstance(entries, list) or not (1 <= len(entries) <= 10):
        return {"status": "error", "message": "Provide 1 to 10 entries in 'entries' list"}
    valid, errors = [], []
    for i, item in enumerate(entries, start=1):
        ok, reason, cleaned = _validate_row(doctype, item if isinstance(item, dict) else {})
        if ok:
            valid.append({"index": i, "payload": cleaned})
        else:
            errors.append({"index": i, "reason": reason})
    return {"doctype": doctype, "valid_count": len(valid), "error_count": len(errors), "preview": valid, "errors": errors}

@app.post("/api/stage2/master-execute")
async def stage2_master_execute(payload: dict):
    doctype = payload.get("doctype") or "Customer"
    entries = payload.get("entries") or []
    if not isinstance(entries, list) or not (1 <= len(entries) <= 10):
        return {"status": "error", "message": "Provide 1 to 10 entries"}
    base_url = (os.getenv("ERP_URL") or os.getenv("ERPNEXT_URL") or "http://127.0.0.1:8080").rstrip("/")
    results = []
    async with httpx.AsyncClient(timeout=20.0) as client:
        for i, item in enumerate(entries, start=1):
            ok, reason, cleaned = _validate_row(doctype, item if isinstance(item, dict) else {})
            if not ok:
                results.append({"index": i, "status": "skipped", "reason": reason})
                continue
            try:
                resp = await client.post(f"{base_url}/api/resource/{doctype}", json=cleaned, headers=erp_headers())
                results.append({"index": i, "http_status": resp.status_code, "ok": resp.status_code in (200, 201), "data": resp.json() if resp.headers.get("content-type","").startswith("application/json") else resp.text[:200]})
            except Exception as exc:
                results.append({"index": i, "ok": False, "error": str(exc)})
    log_audit("STAGE2_MASTER_EXECUTE", "EXECUTED", f"{doctype}: {len(results)} processed")
    return {"status": "done", "doctype": doctype, "results": results}


import re, html as _html_mod

from urllib.parse import urljoin

def _decode_cfemails(raw_html: str) -> list[str]:
    out = []
    for hx in re.findall(r'data-cfemail=["\']([0-9a-fA-F]{4,})["\']', raw_html or ""):
        try:
            key = int(hx[:2], 16)
            dec = "".join(chr(int(hx[i:i+2], 16) ^ key) for i in range(2, len(hx), 2))
            if "@" in dec:
                out.append(dec.strip())
        except Exception:
            continue
    return out


def _extract_contacts_from_html(url: str, raw_html: str) -> list[dict]:
    html_str = raw_html or ""
    cf_emails = _decode_cfemails(html_str)
    mailto_emails = re.findall(r"href=[\"']mailto:([^\"'?#]+)", html_str, re.I)
    no_script_html = re.sub(r"<(script|style|noscript)[^>]*>.*?</\1>", " ", html_str, flags=re.I | re.S)
    text_emails = re.findall(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", _html_mod.unescape(no_script_html))
    emails = sorted(set(e.strip() for e in (cf_emails + mailto_emails + text_emails) if e.strip()))

    raw_tel = [unquote(re.sub(r"[?#].*$", "", t)).strip() for t in re.findall(r"href=[\"']tel:([^\"']+)", html_str, re.I)]
    plain_text = _html_mod.unescape(re.sub(r"<[^>]+>", " ", no_script_html))
    raw_txt = [unquote(m).strip() for m in re.findall(r"(?:\+?\d[\d\s().-]{7,15}\d)", plain_text)]

    def _clean_phone(raw: str) -> str:
        s = re.sub(r"\s+", " ", unquote(str(raw or ""))).strip()
        s = re.sub(r"\.0$", "", s)
        digits = re.sub(r"\D", "", s)
        if len(digits) < 8:
            return ""
        has_plus = s.startswith("+")
        return ("+" + digits) if has_plus else digits

    seen_digits = set()
    phones = []
    for candidate in (raw_tel + raw_txt):
        cleaned = _clean_phone(candidate)
        if not cleaned:
            continue
        dkey = re.sub(r"\D", "", cleaned)
        if dkey in seen_digits:
            continue
        seen_digits.add(dkey)
        phones.append(cleaned)

    title_m = re.search(r"<title[^>]*>(.*?)</title>", html_str, re.I | re.S)
    raw_title = _html_mod.unescape(re.sub(r"\s+", " ", title_m.group(1))).strip() if title_m else url
    clean_title = re.sub(r"^(?:Contact(?:\s+Us)?\s*[|–—:-]\s*)", "", raw_title, flags=re.I).strip() or raw_title
    company_guess = re.split(r"\s*[|–—]\s*", clean_title)[0].strip() or clean_title

    contacts = []
    max_len = max(len(emails), len(phones), 1 if (emails or phones) else 0)
    for i in range(max_len):
        em = emails[i] if i < len(emails) else ""
        ph = phones[i] if i < len(phones) else ""
        if not em and not ph:
            continue
        contacts.append({
            "lead_name": f"{company_guess[:36]} #{i+1}" if max_len > 1 else company_guess[:50],
            "company_name": company_guess[:60],
            "email_id": em,
            "phone": ph,
            "source_url": url,
        })
    return contacts[:25]


_VALID_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
_BLOCKED_EMAIL_PREFIXES = (
    "noreply@",
    "no-reply@",
    "mailer-daemon@",
    "postmaster@",
    "abuse@",
    "privacy@",
    "cancellation@",
)
_BLOCKED_EMAIL_EXTENSIONS = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".css", ".js")

def _filter_valid_email_contacts(contacts: list[dict]) -> list[dict]:
    cleaned = []
    seen_emails = set()
    seen_phones = set()
    for c in contacts or []:
        if not isinstance(c, dict):
            continue
        em = (c.get("email_id") or "").strip().lower()
        ph = (c.get("phone") or "").strip()
        ph_digits = re.sub(r"\D", "", ph)
        valid_email = bool(em and _VALID_EMAIL_RE.match(em) and not em.startswith(_BLOCKED_EMAIL_PREFIXES) and not em.endswith(_BLOCKED_EMAIL_EXTENSIONS))
        valid_phone = (8 <= len(ph_digits) <= 15)
        if not valid_email and not valid_phone:
            continue
        if valid_email:
            if em in seen_emails:
                continue
            seen_emails.add(em)
        else:
            em = ""
            if ph_digits in seen_phones:
                continue
        if valid_phone:
            seen_phones.add(ph_digits)
        row = dict(c)
        row["email_id"] = em
        row["phone"] = ph if valid_phone else ""
        cleaned.append(row)
    return cleaned

@app.post("/api/stage5/scrape-preview")
async def stage5_scrape_preview(payload: dict):
    url = (payload.get("url") or "").strip()
    target_doctype = (payload.get("target_doctype") or "Lead").strip()
    if target_doctype not in ("Lead", "Customer"):
        target_doctype = "Lead"
    if not (url.startswith("http://") or url.startswith("https://")):
        return {"status": "error", "message": "Provide a valid http:// or https:// URL"}
    from urllib.parse import urlparse as _urlparse
    from research_pipeline import _is_public_host as _rp_is_public_host
    req_host = (_urlparse(url).hostname or "").lower()
    if not _rp_is_public_host(req_host):
        return {"status": "error", "message": f"Blocked non-public or internal host: {req_host}"}
    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            headers = {"User-Agent": "Mozilla/5.0 CSI-JARVIS-Scraper/1.0"}
            resp = await client.get(url, headers=headers)
            resp.raise_for_status()
            final_host = (_urlparse(str(resp.url)).hostname or "").lower()
            if not _rp_is_public_host(final_host):
                return {"status": "error", "message": f"Blocked redirect to non-public host: {final_host}"}
            raw_html = resp.text[:1500000]
            contacts = _extract_contacts_from_html(url, raw_html)
            checked_url = url
            if not contacts:
                contact_url = urljoin(url if url.endswith("/") else url + "/", "contact")
                if contact_url != url:
                    try:
                        c_resp = await client.get(contact_url, headers=headers)
                        if c_resp.status_code == 200:
                            c_contacts = _extract_contacts_from_html(contact_url, c_resp.text[:1500000])
                            if c_contacts:
                                contacts = c_contacts
                                checked_url = contact_url
                    except Exception:
                        pass
    except Exception as exc:
        return {"status": "error", "message": f"Fetch failed: {exc}"}
    contacts = _filter_valid_email_contacts(contacts)
    log_audit("STAGE5_SCRAPE_PREVIEW", "PREVIEW", f"{checked_url} -> {len(contacts)} contacts ({target_doctype})", reference_key=checked_url)
    return {
        "status": "preview_ready",
        "url": checked_url,
        "requested_url": url,
        "target_doctype": target_doctype,
        "count": len(contacts),
        "contacts": contacts,
    }

@app.post("/api/stage5/scrape-execute")
async def stage5_scrape_execute(payload: dict):
    target_doctype = (payload.get("target_doctype") or "Lead").strip()
    if target_doctype not in ("Lead", "Customer"):
        target_doctype = "Lead"
    raw_contacts = payload.get("contacts") or []
    if not isinstance(raw_contacts, list) or not raw_contacts:
        return {"status": "error", "message": "No approved contacts to push"}
    contacts = _filter_valid_email_contacts(raw_contacts)[:25]
    if not contacts:
        return {"status": "error", "message": "No contacts with a valid email or phone after filtering"}
    base_url = ERPNEXT_URL.rstrip("/")
    created, skipped_duplicates, failed = [], [], []
    existing_emails = set()
    existing_phones = set()
    existing_customers = set()
    async with httpx.AsyncClient(timeout=20.0) as client:
        if target_doctype == "Lead":
            candidate_emails = [c["email_id"] for c in contacts if c.get("email_id")]
            if candidate_emails:
                try:
                    dup_resp = await client.get(
                        f"{base_url}/api/resource/Lead",
                        params={
                            "fields": json.dumps(["email_id"]),
                            "filters": json.dumps([["email_id", "in", candidate_emails]]),
                            "limit_page_length": len(candidate_emails) + 10,
                        },
                        headers=erp_headers(),
                    )
                    if dup_resp.status_code == 200:
                        rows = dup_resp.json().get("data") or []
                        existing_emails = {
                            (r.get("email_id") or "").strip().lower()
                            for r in rows
                            if r.get("email_id")
                        }
                except Exception:
                    pass
            candidate_phones = [c["phone"] for c in contacts if c.get("phone")]
            if candidate_phones:
                try:
                    p_resp = await client.get(
                        f"{base_url}/api/resource/Lead",
                        params={
                            "fields": json.dumps(["phone"]),
                            "filters": json.dumps([["phone", "in", candidate_phones]]),
                            "limit_page_length": len(candidate_phones) + 10,
                        },
                        headers=erp_headers(),
                    )
                    if p_resp.status_code == 200:
                        existing_phones = {
                            re.sub(r"\D", "", (r.get("phone") or ""))
                            for r in (p_resp.json().get("data") or [])
                            if r.get("phone")
                        }
                except Exception:
                    pass
        elif target_doctype == "Customer":
            cand_names = [
                (c.get("lead_name") or c.get("company_name") or "").strip()
                for c in contacts
                if (c.get("lead_name") or c.get("company_name") or "").strip()
            ]
            if cand_names:
                try:
                    c_resp = await client.get(
                        f"{base_url}/api/resource/Customer",
                        params={
                            "fields": json.dumps(["customer_name"]),
                            "filters": json.dumps([["customer_name", "in", cand_names]]),
                            "limit_page_length": len(cand_names) + 10,
                        },
                        headers=erp_headers(),
                    )
                    if c_resp.status_code == 200:
                        existing_customers = {
                            (r.get("customer_name") or "").strip().lower()
                            for r in (c_resp.json().get("data") or [])
                            if r.get("customer_name")
                        }
                except Exception:
                    pass

        for idx, c in enumerate(contacts, start=1):
            em = (c.get("email_id") or "").strip().lower()
            ph = (c.get("phone") or "").strip()
            ph_digits = re.sub(r"\D", "", ph)
            if target_doctype == "Lead":
                if (em and em in existing_emails) or (not em and ph_digits and ph_digits in existing_phones):
                    skipped_duplicates.append({"index": idx, "email_id": em, "phone": ph})
                    continue
            if target_doctype == "Customer":
                cname = (c.get("lead_name") or c.get("company_name") or f"Scraped Client {idx}").strip()
                if cname.lower() in existing_customers:
                    skipped_duplicates.append({"index": idx, "customer_name": cname})
                    continue
                existing_customers.add(cname.lower())
                doc = {
                    "doctype": "Customer",
                    "customer_name": cname,
                    "customer_group": "Commercial",
                    "territory": "India",
                    "gst_category": "Unregistered",
                }
            else:
                doc = {
                    "doctype": "Lead",
                    "lead_name": c.get("lead_name") or f"Scraped Lead {idx}",
                    "company_name": c.get("company_name") or "",
                    "email_id": em,
                    "phone": c.get("phone") or "",
                }
            try:
                r = await client.post(f"{base_url}/api/resource/{target_doctype}", json=doc, headers=erp_headers())
                if r.status_code in (200, 201):
                    created.append(idx)
                    if em:
                        existing_emails.add(em)
                else:
                    failed.append({"index": idx, "code": r.status_code, "detail": r.text[:200]})
            except Exception as exc:
                failed.append({"index": idx, "error": str(exc)})
    status = "EXECUTED" if not failed else "PARTIAL"
    log_audit(
        "STAGE5_SCRAPE_EXECUTE",
        status,
        f"{target_doctype}: created={len(created)}, skipped_duplicates={len(skipped_duplicates)}, failed={len(failed)}",
    )
    return {
        "status": status,
        "target_doctype": target_doctype,
        "created_count": len(created),
        "skipped_duplicates_count": len(skipped_duplicates),
        "skipped_duplicates": skipped_duplicates,
        "failed_count": len(failed),
        "failures": failed,
    }


from payment_and_email_ops import get_overdue_invoices

@app.get("/api/automation/overdue-invoices")
async def api_overdue_invoices():
    base_url = ERPNEXT_URL.rstrip("/")
    data = await get_overdue_invoices(base_url, erp_headers(), buckets=(7, 15, 30))
    log_audit("OVERDUE_SCAN", "OK", f"7d={len(data['buckets']['7'])}, 15d={len(data['buckets']['15'])}, 30d={len(data['buckets']['30'])}")
    return data

@app.get("/jarvis", response_class=HTMLResponse)
async def jarvis_console():
    if not JARVIS_TEMPLATE_PATH.exists():
        return HTMLResponse("<h1>JARVIS template missing</h1>", status_code=500)
    return HTMLResponse(content=JARVIS_TEMPLATE_PATH.read_text(encoding="utf-8"))

class DevAgentProxyRequest(BaseModel):
    task: str
    filename: str
    dest_path: str
    restart_unit: str = ""


class ClientCreateRequest(BaseModel):
    customer_name: str
    contact_name: str = ""
    mobile_no: str = ""
    email_id: str = ""
    customer_type: str = "Company"
    customer_group: str = "Commercial"
    territory: str = "India"


@app.post("/api/clients/create")
async def create_erpnext_client(req: ClientCreateRequest):
    """Create a Customer record in ERPNext via REST API with duplicate check & audit log"""
    cname = req.customer_name.strip()
    if not cname:
        return {"status": "error", "detail": "customer_name is required"}

    async with httpx.AsyncClient(timeout=20.0) as client:
        try:
            check_r = await client.get(
                f"{ERPNEXT_URL}/api/resource/Customer/{quote(cname)}",
                headers=erp_headers(),
            )
            if check_r.status_code == 200:
                log_audit("CREATE_CLIENT", "EXISTS", f"Customer already exists: {cname}", client_name=cname)
                return {"status": "exists", "customer": cname, "data": check_r.json().get("data")}

            payload = {
                "doctype": "Customer",
                "customer_name": cname,
                "customer_type": req.customer_type,
                "customer_group": req.customer_group,
                "territory": req.territory,
            }
            if req.email_id.strip():
                payload["email_id"] = req.email_id.strip()
            if req.mobile_no.strip():
                payload["mobile_no"] = req.mobile_no.strip()

            create_r = await client.post(
                f"{ERPNEXT_URL}/api/resource/Customer",
                headers=erp_headers(),
                json=payload,
            )
            create_r.raise_for_status()
            created = create_r.json().get("data", {})
            log_audit("CREATE_CLIENT", "SUCCESS", f"Created customer: {cname}", client_name=cname)
            return {"status": "created", "customer": created.get("name", cname), "data": created}
        except httpx.HTTPStatusError as exc:
            detail = exc.response.text[:400]
            log_audit("CREATE_CLIENT", "ERROR", f"{cname}: {detail}", client_name=cname)
            return {"status": "error", "detail": detail}
        except Exception as exc:
            log_audit("CREATE_CLIENT", "ERROR", f"{cname}: {exc}", client_name=cname)
            return {"status": "error", "detail": str(exc)}


@app.post("/api/dev-agent/run")
def api_dev_agent_run(req: DevAgentProxyRequest):
    payload = json.dumps(req.model_dump()).encode("utf-8")
    http_req = urllib.request.Request(
        os.getenv("DEV_AGENT_URL", "http://127.0.0.1:8099/run-task"),
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(http_req, timeout=300) as resp:
            result = json.loads(resp.read().decode("utf-8"))
        log_audit("DEV_AGENT_RUN", result.get("status", "OK"), f"{req.filename} -> {req.dest_path}")
        return result
    except Exception as exc:
        log_audit("DEV_AGENT_RUN", "ERROR", f"{req.filename}: {exc}")
        return {"status": "error", "detail": str(exc)}

class LeadObsidianSyncRequest(BaseModel):
    company: str = "Unknown Company"
    contact_name: str = ""
    email: str = ""
    phone: str = ""
    city: str = ""
    source: str = "JARVIS Automation"
    notes: str = ""
    push_erpnext: bool = False

@app.post("/api/leads/sync-obsidian")
async def api_leads_sync_obsidian(req: LeadObsidianSyncRequest):
    import hashlib, re
    from pathlib import Path
    from datetime import datetime, timezone

    company = re.sub(r"\s+", " ", req.company or "Unknown Company").strip()
    contact = re.sub(r"\s+", " ", req.contact_name or company).strip()
    email = re.sub(r"\s+", "", req.email or "").lower()
    phone = re.sub(r"[^\d+]", "", req.phone or "")
    city = re.sub(r"\s+", " ", req.city or "").strip()
    source = re.sub(r"\s+", " ", req.source or "JARVIS Automation").strip()
    notes = (req.notes or "").strip()

    seed = f"{company.lower()}|{email}|{phone or contact.lower()}"
    lead_id = hashlib.sha1(seed.encode("utf-8")).hexdigest()[:12]
    slug = re.sub(r"[^a-z0-9_-]+", "-", f"{company}-{contact}".lower()).strip("-")[:60] or lead_id

    vault_dir = Path(os.getenv("CSI_OBSIDIAN_VAULT", "/app/obsidian_leads"))
    vault_dir.mkdir(parents=True, exist_ok=True)
    md_path = vault_dir / f"{slug}-{lead_id}.md"
    md_content = (
        f"---\nlead_id: \"{lead_id}\"\ncompany: \"{company}\"\ncontact: \"{contact}\"\n"
        f"city: \"{city}\"\nemail: \"{email}\"\nphone: \"{phone}\"\nsource: \"{source}\"\n"
        f"updated_at: \"{datetime.now(timezone.utc).isoformat()}\"\ntags: [csi-lead, automation]\n---\n\n"
        f"# {company} — {contact}\n\n- **City:** {city}\n- **Email:** {email or 'N/A'}\n"
        f"- **Phone:** {phone or 'N/A'}\n- **Source:** {source}\n\n## Notes\n{notes or 'N/A'}\n"
    )
    md_path.write_text(md_content, encoding="utf-8")

    erp_res = {"status": "skipped_dry_run"}
    if req.push_erpnext:
        payload = {
            "doctype": "Lead",
            "lead_name": contact,
            "company_name": company,
        }
        if email:
            payload["email_id"] = email
        if phone:
            payload["mobile_no"] = phone
        if city:
            payload["city"] = city
        if notes:
            payload["notes"] = [{"doctype": "CRM Note", "note": notes}]
        async with httpx.AsyncClient(timeout=15.0) as client:
            r = await client.post(f"{ERPNEXT_URL}/api/resource/Lead", headers=erp_headers(), json=payload)
            erp_res = {"status": "created" if r.status_code in (200, 201) else "error", "http_code": r.status_code, "body": r.text[:300]}

    log_audit("LEAD_OBSIDIAN_SYNC", erp_res.get("status", "OK"), f"{company} ({lead_id})")
    return {"status": "ok", "lead_id": lead_id, "note_path": str(md_path), "erpnext": erp_res}

N8N_BASE_URL = os.getenv("N8N_BASE_URL", "http://127.0.0.1:5678").rstrip("/")
N8N_API_KEY = os.getenv("N8N_API_KEY", "").strip()

def _n8n_headers():
    if not N8N_API_KEY:
        raise HTTPException(status_code=400, detail="N8N_API_KEY not set in csi-automation environment")
    return {"X-N8N-API-KEY": N8N_API_KEY, "Content-Type": "application/json"}

@app.get("/api/n8n/workflows")
async def api_n8n_list_workflows():
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.get(f"{N8N_BASE_URL}/api/v1/workflows", headers=_n8n_headers())
        if r.status_code != 200:
            raise HTTPException(status_code=r.status_code, detail=r.text[:300])
        items = r.json().get("data", [])
        return {
            "status": "ok",
            "count": len(items),
            "workflows": [{"id": w.get("id"), "name": w.get("name"), "active": w.get("active")} for w in items],
        }

class N8nToggleRequest(BaseModel):
    active: bool

@app.post("/api/n8n/workflows/{workflow_id}/toggle")
async def api_n8n_toggle_workflow(workflow_id: str, req: N8nToggleRequest):
    action = "activate" if req.active else "deactivate"
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(f"{N8N_BASE_URL}/api/v1/workflows/{workflow_id}/{action}", headers=_n8n_headers())
        if r.status_code not in (200, 201):
            raise HTTPException(status_code=r.status_code, detail=r.text[:300])
        log_audit("N8N_TOGGLE", action.upper(), workflow_id)
        return {"status": "ok", "workflow_id": workflow_id, "active": req.active}

class N8nWebhookRequest(BaseModel):
    payload: dict = {}

@app.post("/api/n8n/webhook/{webhook_path:path}")
async def api_n8n_trigger_webhook(webhook_path: str, req: N8nWebhookRequest):
    clean_path = webhook_path.lstrip("/")
    async with httpx.AsyncClient(timeout=30.0) as client:
        r = await client.post(f"{N8N_BASE_URL}/webhook/{clean_path}", json=req.payload)
        log_audit("N8N_WEBHOOK", str(r.status_code), clean_path)
        return {"status": "ok" if r.status_code < 400 else "error", "http_code": r.status_code, "response": r.text[:500]}

class GeneralMailRequest(BaseModel):
    to_email: str
    subject: str
    text: str

@app.post("/api/mail/send")
def api_send_general_mail(req: GeneralMailRequest):
    if not req.to_email or "@" not in req.to_email:
        raise HTTPException(status_code=400, detail="Valid to_email required")
    try:
        _dispatch_mail(req.to_email.strip(), req.subject.strip(), req.text)
        log_audit("mail_send", "ok", f"Sent reminder to {req.to_email}", reference_key=req.to_email)
        observe_async(f"POST /api/mail/send -> {req.to_email}", 0, f"Subject: {req.subject}", actor="JARVIS")
        return {"status": "ok", "to_email": req.to_email}
    except Exception as e:
        log_audit("mail_send", "error", f"SMTP error: {e}", reference_key=req.to_email)
        observe_async(f"POST /api/mail/send -> {req.to_email}", 1, f"SMTP error: {e}", actor="JARVIS")
        raise HTTPException(status_code=500, detail=f"SMTP error: {e}")


import sys as _sys, os as _os
if _os.path.isdir("/srv/csi-automation/friday"):
    _sys.path.append("/srv/csi-automation/friday")
from friday_observer import record_observation as _friday_record_obs
from jarvis_friday_hook import observe_async

@app.post("/api/friday/observe")
async def friday_observe(payload: dict):
    _friday_record_obs(payload)
    return {"status": "observed"}

@app.get("/api/friday/last-status")
async def friday_last_status():
    st_path = os.getenv("FRIDAY_STATUS_PATH", "/app/obsidian_root/CSI_Memory/Last_Status.md" if _os.path.exists("/app/obsidian_root/CSI_Memory/Last_Status.md") else os.path.join(_BASE_DIR, "Last_Status.md"))
    content = open(st_path, encoding="utf-8").read() if _os.path.exists(st_path) else ""
    return {"status": "ok", "last_status": content}




# === CSI FULL SYSTEM AUDIT ENDPOINT ===
@app.get("/api/system/full-audit")
async def api_system_full_audit(auto_heal: bool = True):
    import http.client, socket, json as _json, sqlite3
    from datetime import datetime

    sock_path = "/var/run/docker.sock"

    class _UnixConn(http.client.HTTPConnection):
        def __init__(self, path):
            super().__init__("localhost", timeout=15)
            self._sock_path = path

        def connect(self):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(self.timeout)
            sock.connect(self._sock_path)
            self.sock = sock

    def _docker_req(method: str, url: str):
        conn = _UnixConn(sock_path)
        try:
            conn.request(method, url)
            resp = conn.getresponse()
            body = resp.read().decode("utf-8", errors="replace")
            return resp.status, body
        finally:
            conn.close()

    tracked = [
        "csi-automation",
        "n8n",
        "csi-erpnext-app",
        "csi-erpnext-db",
        "nginx-proxy-manager",
        "csi-mailserver",
    ]
    services = []
    healed = []
    issues = 0

    for name in tracked:
        try:
            st_code, raw = _docker_req("GET", f"/containers/{name}/json")
            if st_code == 404:
                services.append({"name": name, "status": "missing", "health": "none"})
                issues += 1
                continue
            if st_code != 200:
                services.append({"name": name, "status": f"http_{st_code}", "health": "none"})
                issues += 1
                continue
            info = _json.loads(raw)
            state = info.get("State") or {}
            st = state.get("Status") or "unknown"
            hl_obj = state.get("Health") or {}
            hl = hl_obj.get("Status") if hl_obj else "none"
            bad = (st != "running") or (hl == "unhealthy")
            if bad and auto_heal and name != "csi-automation":
                rc_code, _ = _docker_req("POST", f"/containers/{name}/restart?t=10")
                ok_restart = rc_code in (200, 204)
                healed.append({"name": name, "http_code": rc_code, "ok": ok_restart})
                if not ok_restart:
                    issues += 1
            elif bad:
                issues += 1
            services.append({"name": name, "status": st, "health": hl})
        except Exception as exc:
            issues += 1
            services.append({"name": name, "status": "error", "health": str(exc)[:120]})

    watchdog_present = os.path.exists("/usr/local/bin/csi-24x7-watchdog.sh")

    audit_count = 0
    try:
        dbp = os.getenv("AUDIT_DB_PATH", "/app/automation_audit.db")
        if os.path.exists(dbp):
            c = sqlite3.connect(dbp)
            audit_count = c.execute("SELECT COUNT(*) FROM audit_logs").fetchone()[0]
            c.close()
    except Exception:
        audit_count = -1

    summary_line = f"services={len(services)} issues={issues} healed={len(healed)} watchdog={watchdog_present} audit_rows={audit_count}"
    try:
        log_audit("full_system_audit", "ok" if issues == 0 else "degraded", summary_line)
        observe_async("GET /api/system/full-audit", 0 if issues == 0 else 1, summary_line, actor="FRIDAY")
    except Exception:
        pass

    return {
        "status": "healthy" if issues == 0 else "degraded",
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "watchdog_script_present": watchdog_present,
        "audit_db_total_rows": audit_count,
        "healed": healed,
        "services": services,
    }


# === CSI INVOICE ACTION ENDPOINT ===
class InvoiceActionRequest(BaseModel):
    action: str  # "cancel" or "delete"

@app.post("/api/invoices/{invoice_name}/action")
async def invoice_action(invoice_name: str, req: InvoiceActionRequest):
    act = (req.action or "").strip().lower()
    if act not in ("cancel", "delete"):
        raise HTTPException(status_code=400, detail="action must be 'cancel' or 'delete'")

    inv_code = quote(invoice_name.strip(), safe="")
    base_url = ERPNEXT_URL.rstrip("/")
    hdrs = erp_headers()

    async with httpx.AsyncClient(timeout=25.0) as client:
        gr = await client.get(f"{base_url}/api/resource/Sales Invoice/{inv_code}", headers=hdrs)
        if gr.status_code == 404:
            raise HTTPException(status_code=404, detail=f"Sales Invoice '{invoice_name}' not found")
        if gr.status_code != 200:
            raise HTTPException(status_code=gr.status_code, detail=gr.text[:300])

        doc = (gr.json() or {}).get("data") or {}
        docstatus = int(doc.get("docstatus", 0))

        if act == "cancel":
            if docstatus == 2:
                msg = f"Invoice {invoice_name} is already cancelled."
            else:
                if docstatus == 0:
                    sr = await client.put(
                        f"{base_url}/api/resource/Sales Invoice/{inv_code}",
                        headers=hdrs,
                        json={"docstatus": 1},
                    )
                    if sr.status_code not in (200, 202):
                        raise HTTPException(status_code=sr.status_code, detail=f"Submit before cancel failed: {sr.text[:250]}")
                cr = await client.put(
                    f"{base_url}/api/resource/Sales Invoice/{inv_code}",
                    headers=hdrs,
                    json={"docstatus": 2},
                )
                if cr.status_code not in (200, 202):
                    raise HTTPException(status_code=cr.status_code, detail=f"Cancel failed: {cr.text[:250]}")
                msg = f"Cancelled Sales Invoice {invoice_name}."
            log_audit("INVOICE_CANCEL", "OK", msg, reference_key=invoice_name)
            try:
                observe_async(f"POST /api/invoices/{invoice_name}/action (cancel)", 0, msg, actor="JARVIS")
            except Exception:
                pass
            return {"status": "ok", "action": "cancel", "invoice": invoice_name, "message": msg}

        # act == "delete"
        if docstatus == 1:
            cr = await client.put(
                f"{base_url}/api/resource/Sales Invoice/{inv_code}",
                headers=hdrs,
                json={"docstatus": 2},
            )
            if cr.status_code not in (200, 202):
                raise HTTPException(status_code=cr.status_code, detail=f"Cancel before delete failed: {cr.text[:250]}")
        dr = await client.delete(f"{base_url}/api/resource/Sales Invoice/{inv_code}", headers=hdrs)
        if dr.status_code not in (200, 202):
            raise HTTPException(status_code=dr.status_code, detail=f"Delete failed: {dr.text[:250]}")
        msg = f"Deleted Sales Invoice {invoice_name}."
        log_audit("INVOICE_DELETE", "OK", msg, reference_key=invoice_name)
        try:
            observe_async(f"POST /api/invoices/{invoice_name}/action (delete)", 0, msg, actor="JARVIS")
        except Exception:
            pass
        return {"status": "ok", "action": "delete", "invoice": invoice_name, "message": msg}




# === CSI SERVER-SIDE NEWS & PIPER TTS ENDPOINTS ===
from fastapi.responses import Response as _FastAPIResponse

@app.get("/api/jarvis/news")
async def api_jarvis_news(lang: str = "en"):
    import xml.etree.ElementTree as ET
    lcode = (lang or "en").strip().lower()
    if lcode.startswith("hi"):
        rss_url = "https://news.google.com/rss?hl=hi&gl=IN&ceid=IN:hi"
    elif lcode.startswith("gu"):
        rss_url = "https://news.google.com/rss?hl=gu&gl=IN&ceid=IN:gu"
    else:
        rss_url = "https://news.google.com/rss?hl=en-IN&gl=IN&ceid=IN:en"

    async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as client:
        resp = await client.get(rss_url, headers={"User-Agent": "Mozilla/5.0 CSI-JARVIS/1.0"})
        resp.raise_for_status()
        root = ET.fromstring(resp.text)
        headlines = []
        for item in root.findall(".//item")[:5]:
            t = (item.findtext("title") or "").strip()
            if t:
                headlines.append(t)
        return {"status": "ok", "lang": lcode, "headlines": headlines}


class JarvisTTSRequest(BaseModel):
    text: str


@app.post("/api/jarvis/tts")
async def api_jarvis_tts(req: JarvisTTSRequest):
    import asyncio, json as _json, io, wave
    clean_text = (req.text or "").strip()[:450]
    if not clean_text:
        raise HTTPException(status_code=400, detail="text required")

    try:
        piper_host = os.getenv("PIPER_TTS_HOST", "127.0.0.1")
        piper_port = int(os.getenv("PIPER_TTS_PORT", "10200"))
        reader, writer = await asyncio.wait_for(asyncio.open_connection(piper_host, piper_port), timeout=3.0)
    except Exception:
        raise HTTPException(status_code=503, detail="Piper TTS voice service is currently offline (port 10200)")
    try:
        hdr = _json.dumps({"type": "synthesize", "data": {"text": clean_text}, "version": "1.5.2"}, ensure_ascii=False) + "\n"
        writer.write(hdr.encode("utf-8"))
        await writer.drain()

        pcm_chunks = bytearray()
        sample_rate = 22050
        sample_width = 2
        channels = 1

        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=20.0)
            if not line:
                break
            line_str = line.decode("utf-8", errors="replace").strip()
            if not line_str:
                continue
            evt = _json.loads(line_str)
            etype = evt.get("type")
            dlen = int(evt.get("data_length") or 0)
            plen = int(evt.get("payload_length") or 0)

            edata = {}
            if dlen > 0:
                raw_data = await asyncio.wait_for(reader.readexactly(dlen), timeout=20.0)
                edata = _json.loads(raw_data.decode("utf-8", errors="replace"))
            elif isinstance(evt.get("data"), dict):
                edata = evt.get("data") or {}

            payload = await asyncio.wait_for(reader.readexactly(plen), timeout=20.0) if plen > 0 else b""

            if etype == "audio-start":
                sample_rate = int(edata.get("rate") or 22050)
                sample_width = int(edata.get("width") or 2)
                channels = int(edata.get("channels") or 1)
            elif etype == "audio-chunk":
                if payload:
                    pcm_chunks.extend(payload)
            elif etype == "audio-stop":
                break
            elif etype == "error":
                raise HTTPException(status_code=502, detail=str(edata))

        buf = io.BytesIO()
        with wave.open(buf, "wb") as wf:
            wf.setnchannels(channels)
            wf.setsampwidth(sample_width)
            wf.setframerate(sample_rate)
            wf.writeframes(bytes(pcm_chunks))

        return _FastAPIResponse(content=buf.getvalue(), media_type="audio/wav")
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

# --- Multi-Module ERPNext Easy Entry Endpoints ---
import os as _os
import httpx as _httpx
from fastapi import HTTPException as _HTTPException
from pydantic import BaseModel as _BaseModel
from typing import Optional as _Optional

_ERP_URL = _os.getenv("ERPNEXT_URL", "http://127.0.0.1:8080")
_ERP_KEY = _os.getenv("ERP_API_KEY") or os.getenv("ERPNEXT_API_KEY", "")
_ERP_SECRET = _os.getenv("ERP_API_SECRET") or os.getenv("ERPNEXT_API_SECRET", "")
_ERP_HEADERS = {
    "Authorization": f"token {_ERP_KEY}:{_ERP_SECRET}",
    "Content-Type": "application/json",
    "Accept": "application/json",
}

async def erp_post(doctype: str, payload: dict):
    async with _httpx.AsyncClient(timeout=20.0) as client:
        res = await client.post(f"{_ERP_URL}/api/resource/{doctype}", json=payload, headers=_ERP_HEADERS)
        if res.status_code >= 400:
            raise _HTTPException(status_code=res.status_code, detail=res.text)
        return res.json().get("data", {})

class LeadCreateIn(_BaseModel):
    lead_name: str
    company_name: _Optional[str] = None
    mobile_no: _Optional[str] = None
    email_id: _Optional[str] = None
    source: str = "Walk In"
    notes: _Optional[str] = None

@app.post("/api/leads/create")
async def api_leads_create(data: LeadCreateIn):
    payload = {
        "lead_name": data.lead_name,
        "company_name": data.company_name or data.lead_name,
        "mobile_no": data.mobile_no,
        "email_id": data.email_id,
        "source": data.source,
        "status": "Lead",
    }
    if data.notes:
        payload["notes"] = [{"note": data.notes}]
    created = await erp_post("Lead", {k: v for k, v in payload.items() if v})
    return {"status": "success", "doctype": "Lead", "id": created.get("name")}

class QuotationCreateIn(_BaseModel):
    party_name: str
    item_code: str
    qty: float = 1.0
    rate: float
    valid_till: _Optional[str] = None

@app.post("/api/quotations/create")
async def api_quotations_create(data: QuotationCreateIn):
    payload = {
        "quotation_to": "Customer",
        "party_name": data.party_name,
        "items": [{"item_code": data.item_code, "qty": data.qty, "rate": data.rate}],
    }
    if data.valid_till:
        payload["valid_till"] = data.valid_till
    created = await erp_post("Quotation", payload)
    return {"status": "success", "doctype": "Quotation", "id": created.get("name")}

class PaymentCreateIn(_BaseModel):
    party: str
    paid_amount: float
    mode_of_payment: str = "Bank Draft"
    reference_no: str
    reference_date: str

@app.post("/api/payments/create")
async def api_payments_create(data: PaymentCreateIn):
    payload = {
        "payment_type": "Receive",
        "party_type": "Customer",
        "party": data.party,
        "paid_amount": data.paid_amount,
        "received_amount": data.paid_amount,
        "mode_of_payment": data.mode_of_payment,
        "reference_no": data.reference_no,
        "reference_date": data.reference_date,
    }
    created = await erp_post("Payment Entry", payload)
    return {"status": "success", "doctype": "Payment Entry", "id": created.get("name")}

class ItemCreateIn(_BaseModel):
    item_code: str
    item_name: str
    item_group: str = "Services"
    stock_uom: str = "Nos"
    standard_rate: float = 0.0
    is_stock_item: int = 0

@app.post("/api/items/create")
async def api_items_create(data: ItemCreateIn):
    created = await erp_post("Item", data.model_dump())
    return {"status": "success", "doctype": "Item", "id": created.get("name")}

class IssueCreateIn(_BaseModel):
    subject: str
    customer: str
    priority: str = "Medium"
    description: _Optional[str] = None

@app.post("/api/issues/create")
async def api_issues_create(data: IssueCreateIn):
    created = await erp_post("Issue", {k: v for k, v in data.model_dump().items() if v})
    return {"status": "success", "doctype": "Issue", "id": created.get("name")}

# --- Config-Driven Module Map & Safe Executor ---
import json as _json
from pathlib import Path as _Path

_MAP_FILE = _Path(os.getenv("MODULE_MAP_FILE", str(_Path(__file__).resolve().parent / "module_map.json")))
_ALLOWED_DOCTYPES = {"Customer", "Sales Invoice", "Lead", "Quotation", "Payment Entry", "Item", "Issue", "Stock Entry", "Employee", "Attendance", "Project", "Task", "Supplier", "Leave Application", "Asset", "Quality Goal", "BOM", "Sales Order", "Purchase Order", "Purchase Invoice", "Delivery Note", "Journal Entry"}

import hmac as _hmac
from fastapi import Request as _FastAPIRequest

def _verify_module_exec_token(request: _FastAPIRequest):
    if _is_trusted_internal_client(request):
        return
    expected = (os.getenv("CSI_MODULE_EXEC_TOKEN") or os.getenv("MODULE_EXEC_API_TOKEN") or "").strip()
    if not expected:
        raise _HTTPException(status_code=401, detail="Module execution token not configured on server")
    provided = (request.headers.get("x-api-key") or "").strip()
    if not provided:
        auth = (request.headers.get("authorization") or "").strip()
        if auth.lower().startswith("bearer "):
            provided = auth[7:].strip()
    if not provided or not _hmac.compare_digest(provided, expected):
        raise _HTTPException(status_code=401, detail="Invalid or missing module execution token")

def _load_module_map():
    if not _MAP_FILE.exists():
        return {"version": "0.0.0", "modules": []}
    return _json.loads(_MAP_FILE.read_text(encoding="utf-8"))

@app.get("/favicon.ico")
def favicon_svg():
    svg = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect width="64" height="64" rx="14" fill="#0f172a"/><text x="50%" y="54%" dominant-baseline="middle" text-anchor="middle" fill="#38bdf8" font-family="sans-serif" font-weight="700" font-size="28">CSI</text></svg>'
    return _FastAPIResponse(content=svg, media_type="image/svg+xml")

@app.get("/api/auth/mode")
def get_auth_mode(request: _FastAPIRequest):
    return {"lan_auto_auth": _is_trusted_internal_client(request)}

@app.get("/api/modules/map")
def get_module_map():
    return _load_module_map()


@app.get("/dept/{dept_name}")
def dept_portal(dept_name: str):
    cfg = _load_module_map()
    d = dept_name.strip().lower()
    if d not in (cfg.get("departments") or {}):
        raise _HTTPException(status_code=404, detail="Unknown department")
    return _FileResponse("templates/jarvis.html")

@app.post("/api/modules/exec")
async def exec_mapped_module(req: dict, request: _FastAPIRequest):
    _verify_module_exec_token(request)
    mod_id = str(req.get("module_id") or "").strip()
    raw_data = req.get("data") if isinstance(req.get("data"), dict) else {}
    dept = str(req.get("department") or "").strip().lower()
    cfg = _load_module_map()
    mod = next((m for m in cfg.get("modules", []) if m.get("id") == mod_id), None)
    if not mod:
        raise _HTTPException(status_code=404, detail="Unknown module_id")
    if dept and dept not in (mod.get("departments") or []):
        try:
            log_audit("MODULE_EXEC_BLOCKED", "blocked", f"dept={dept or "none"} mod={mod_id}", reference_key=mod_id)
        except Exception:
            pass
        raise _HTTPException(status_code=403, detail="Module not allowed for this department")
    doctype = mod.get("doctype")
    if doctype not in _ALLOWED_DOCTYPES:
        raise _HTTPException(status_code=400, detail="Disallowed doctype")
    allowed = set(mod.get("allowed_fields") or [])
    clean = {k: v for k, v in raw_data.items() if k in allowed and v is not None and v != ""}
    # --- PATCHED: Customer / Sales Invoice / Stock Entry safe mappings ---
    if doctype == "Customer":
        creq = ClientCreateRequest(
            customer_name=str(clean.get("customer_name") or ""),
            contact_name=str(clean.get("contact_name") or ""),
            mobile_no=str(clean.get("mobile_no") or ""),
            email_id=str(clean.get("email_id") or ""),
            customer_type=str(clean.get("customer_type") or "Company"),
            customer_group=str(clean.get("customer_group") or "Commercial"),
            territory=str(clean.get("territory") or "India"),
        )
        res = await create_erpnext_client(creq)
        if res.get("status") == "error":
            raise _HTTPException(status_code=400, detail=res.get("detail") or "Customer creation failed")
        return {"status": "success", "doctype": "Customer", "id": res.get("customer"), "result": res}
    if doctype == "Sales Invoice":
        ireq = InvoiceTriggerRequest(
            client_name=str(clean.get("client_name") or ""),
            amount=float(clean.get("amount") or 0),
            client_email=str(clean.get("client_email") or ""),
            reference_id=clean.get("reference_id"),
            item_code=str(clean.get("item_code") or DEFAULT_ITEM_CODE),
            description=clean.get("description"),
            create_invoice=bool(clean.get("create_invoice", True)),
            download_pdf=bool(clean.get("download_pdf", False)),
            send_email=bool(clean.get("send_email", False)),
        )
        return await trigger_erpnext_invoice(ireq)
    if doctype == "Stock Entry":
        item_row = {
            "item_code": clean.get("item_code"),
            "qty": float(clean.get("qty", 1)),
        }
        if clean.get("s_warehouse"):
            item_row["s_warehouse"] = clean["s_warehouse"]
        if clean.get("t_warehouse"):
            item_row["t_warehouse"] = clean["t_warehouse"]
        payload = {
            "stock_entry_type": clean.get("stock_entry_type") or "Material Receipt",
            "items": [item_row],
        }
        if clean.get("posting_date"):
            payload["posting_date"] = clean["posting_date"]
        created = await erp_post("Stock Entry", payload)
        doc_id = created.get("name", "")
        try:
            log_audit("MODULE_EXEC", "success", f"dept={dept or 'all'} mod={mod_id} doctype=Stock Entry", reference_key=doc_id)
        except Exception:
            pass
        return {"status": "success", "doctype": "Stock Entry", "id": doc_id}
    if doctype == "Lead" and "notes" in clean and isinstance(clean["notes"], str):
        clean["notes"] = [{"note": clean["notes"]}]
    if doctype == "Quotation":
        payload = {
            "quotation_to": "Customer",
            "party_name": clean.get("party_name"),
            "items": [{"item_code": clean.get("item_code"), "qty": float(clean.get("qty", 1)), "rate": float(clean.get("rate", 0))}],
        }
        if clean.get("valid_till"):
            payload["valid_till"] = clean["valid_till"]
        created = await erp_post("Quotation", payload)
        return {"status": "success", "doctype": "Quotation", "id": created.get("name")}
    if doctype == "Payment Entry":
        amt = float(clean.get("paid_amount", 0))
        payload = {
            "payment_type": "Receive",
            "party_type": "Customer",
            "party": clean.get("party"),
            "paid_amount": amt,
            "received_amount": amt,
            "mode_of_payment": clean.get("mode_of_payment", "Bank Draft"),
            "reference_no": clean.get("reference_no"),
            "reference_date": clean.get("reference_date"),
        }
        created = await erp_post("Payment Entry", payload)
        return {"status": "success", "doctype": "Payment Entry", "id": created.get("name")}
    if doctype in ("Sales Order", "Purchase Order", "Purchase Invoice", "Delivery Note"):
        item_row = {
            "item_code": clean.get("item_code"),
            "qty": float(clean.get("qty", 1)),
        }
        if clean.get("rate") is not None and clean.get("rate") != "":
            item_row["rate"] = float(clean["rate"])
        if clean.get("warehouse"):
            item_row["warehouse"] = clean["warehouse"]
        payload = {"items": [item_row]}
        for key in ("customer", "supplier", "transaction_date", "delivery_date", "schedule_date", "posting_date", "bill_no", "bill_date"):
            if clean.get(key):
                payload[key] = clean[key]
        created = await erp_post(doctype, payload)
        doc_id = created.get("name", "")
        try:
            log_audit("MODULE_EXEC", "success", f"dept={dept or 'all'} mod={mod_id} doctype={doctype}", reference_key=doc_id)
        except Exception:
            pass
        return {"status": "success", "doctype": doctype, "id": doc_id}
    if doctype == "Journal Entry":
        amt = float(clean.get("amount", 0))
        payload = {
            "voucher_type": "Journal Entry",
            "accounts": [
                {"account": clean.get("debit_account"), "debit_in_account_currency": amt, "credit_in_account_currency": 0},
                {"account": clean.get("credit_account"), "debit_in_account_currency": 0, "credit_in_account_currency": amt},
            ],
        }
        if clean.get("posting_date"):
            payload["posting_date"] = clean["posting_date"]
        if clean.get("user_remark"):
            payload["user_remark"] = clean["user_remark"]
        created = await erp_post("Journal Entry", payload)
        doc_id = created.get("name", "")
        try:
            log_audit("MODULE_EXEC", "success", f"dept={dept or 'all'} mod={mod_id} doctype=Journal Entry", reference_key=doc_id)
        except Exception:
            pass
        return {"status": "success", "doctype": "Journal Entry", "id": doc_id}

    created = await erp_post(doctype, clean)
    doc_id = created.get("name", "")
    try:
        log_audit("MODULE_EXEC", "success", f"dept={dept or "all"} mod={mod_id} doctype={doctype}", reference_key=doc_id)
    except Exception:
        pass
    return {"status": "success", "doctype": doctype, "id": doc_id}


from backend_router import router as hybrid_router
app.include_router(hybrid_router)
