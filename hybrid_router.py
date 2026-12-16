"""
Hybrid Multi-Tier Router (Deterministic -> Cloud LLM -> Local Ollama Fallback)
& Headless IMAP Mail Triage/Draft Engine. Zero UI, strict JSON schema, zero stoppage.
"""

from __future__ import annotations

import email
import imaplib
import json
import os
import re
from datetime import date
from email.header import decode_header
from email.message import EmailMessage
from email.utils import parseaddr
from typing import Any
from urllib.parse import urlparse

import httpx
from pydantic import BaseModel, Field

URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
PHONE_RE = re.compile(r"(?:\+?91[\s-]?)?[6-9]\d{9}")

ALLOWED_ACTIONS = {
    "scrape_research",
    "export_excel",
    "list_projects",
    "mail_triage",
    "mail_auto_process",
    "erp_create_lead",
    "erp_create_customer",
    "erp_create_item",
    "erp_create_quotation",
    "erp_create_payment",
    "erp_create_invoice",
    "erp_create_issue",
    "erp_summary",
    "job_status",
    "system_health",
    "supervisor_tick",
    "rag_ask",
    "rag_reindex",
}


class AgentCommandRequest(BaseModel):
    command: str = Field(..., min_length=2, max_length=2000)
    dry_run: bool = False
    async_job: bool = False
    idempotency_key: str | None = Field(default=None, max_length=128)


class MailTriageRequest(BaseModel):
    limit: int = Field(default=5, ge=1, le=20)
    save_drafts: bool = True


class MailAutoProcessRequest(BaseModel):
    limit: int = Field(default=5, ge=1, le=20)
    save_drafts: bool = True
    sync_erp_leads: bool = True
    log_obsidian: bool = True


def _decode_mime_header(raw_val: str | None) -> str:
    if not raw_val:
        return ""
    parts = []
    for chunk, enc in decode_header(raw_val):
        if isinstance(chunk, bytes):
            parts.append(chunk.decode(enc or "utf-8", errors="replace"))
        else:
            parts.append(chunk)
    return re.sub(r"\s+", " ", "".join(parts)).strip()


def _extract_email_text(msg: email.message.Message) -> str:
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            disp = str(part.get("Content-Disposition") or "")
            if ctype == "text/plain" and "attachment" not in disp:
                payload = part.get_payload(decode=True) or b""
                charset = msg.get_content_charset() or part.get_content_charset() or "utf-8"
                return payload.decode(charset, errors="replace").strip()[:2000]
        return ""
    payload = msg.get_payload(decode=True) or b""
    charset = msg.get_content_charset() or "utf-8"
    raw = payload.decode(charset, errors="replace").strip()
    if msg.get_content_type() == "text/html":
        raw = re.sub(r"<[^>]+>", " ", raw)
    return re.sub(r"\s+", " ", raw).strip()[:2000]


def _parse_json_lenient(text: str) -> dict[str, Any]:
    cleaned = (text or "").strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass
    match = re.search(r"\{.*\}", cleaned, flags=re.DOTALL)
    if match:
        parsed = json.loads(match.group(0))
        if isinstance(parsed, dict):
            return parsed
    raise ValueError("No valid JSON object in LLM response")


def _ollama_candidate_hosts() -> list[str]:
    env_host = os.getenv("OLLAMA_HOST", "").strip().rstrip("/")
    candidates = []
    if env_host:
        candidates.append(env_host)
    for fallback in ("http://127.0.0.1:11434", "http://host.docker.internal:11434"):
        if fallback not in candidates:
            candidates.append(fallback)
    return candidates


async def probe_llm_tiers(transport: httpx.AsyncBaseTransport | None = None) -> dict[str, Any]:
    """Report availability of Deterministic, Cloud LLM, and Local Ollama fallback tiers."""
    gemini_configured = bool(os.getenv("GEMINI_API_KEY", "").strip())
    openai_configured = bool(os.getenv("OPENAI_API_KEY", "").strip())
    ollama_enabled = os.getenv("OLLAMA_ENABLED", "1").strip().lower() not in {"0", "false", "no"}
    ollama_model = os.getenv("OLLAMA_FALLBACK_MODEL", "llama3.2:1b").strip()

    ollama_online = False
    ollama_host_used: str | None = None
    available_models: list[str] = []

    if ollama_enabled:
        async with httpx.AsyncClient(timeout=1.5, transport=transport) as client:
            for host in _ollama_candidate_hosts():
                try:
                    resp = await client.get(f"{host}/api/tags")
                    if resp.status_code == 200:
                        ollama_online = True
                        ollama_host_used = host
                        available_models = [
                            str(m.get("name", ""))
                            for m in resp.json().get("models", [])
                            if m.get("name")
                        ]
                        break
                except Exception:
                    continue

    return {
        "tier1_deterministic": "ready",
        "tier2_cloud": {
            "gemini": "configured" if gemini_configured else "unconfigured",
            "openai": "configured" if openai_configured else "unconfigured",
        },
        "tier3_ollama": {
            "enabled": ollama_enabled,
            "status": "online" if ollama_online else "offline",
            "host": ollama_host_used,
            "configured_model": ollama_model,
            "available_models": available_models[:10],
        },
    }


async def call_hybrid_llm(
    system_prompt: str,
    user_prompt: str,
    expect_json: bool = True,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any] | str | None:
    """Try Cloud LLM first, then seamlessly fall back to Local Ollama on failure/429/missing key."""
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
    openai_key = os.getenv("OPENAI_API_KEY", "").strip()

    if gemini_key:
        try:
            model = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
            body: dict[str, Any] = {
                "systemInstruction": {"parts": [{"text": system_prompt}]},
                "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
                "generationConfig": {"temperature": 0.1},
            }
            if expect_json:
                body["generationConfig"]["responseMimeType"] = "application/json"
            async with httpx.AsyncClient(timeout=20.0, transport=transport) as client:
                r = await client.post(url, params={"key": gemini_key}, json=body)
                r.raise_for_status()
                text = r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
                return _parse_json_lenient(text) if expect_json else text
        except Exception:
            pass

    if openai_key:
        try:
            base = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
            model = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
            body = {
                "model": model,
                "temperature": 0.1,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
            }
            if expect_json:
                body["response_format"] = {"type": "json_object"}
            async with httpx.AsyncClient(timeout=20.0, transport=transport) as client:
                r = await client.post(
                    f"{base}/chat/completions",
                    headers={"Authorization": f"Bearer {openai_key}"},
                    json=body,
                )
                r.raise_for_status()
                text = r.json()["choices"][0]["message"]["content"].strip()
                return _parse_json_lenient(text) if expect_json else text
        except Exception:
            pass

    # Tier-3: Local Ollama Fallback (immune to external API rate limits)
    ollama_enabled = os.getenv("OLLAMA_ENABLED", "1").strip().lower() not in {"0", "false", "no"}
    if ollama_enabled:
        ollama_model = os.getenv("OLLAMA_FALLBACK_MODEL", "llama3.2:1b").strip()
        keep_alive = os.getenv("OLLAMA_KEEP_ALIVE", "5m").strip()
        ollama_timeout = float(os.getenv("OLLAMA_TIMEOUT_SEC", "35.0"))
        payload: dict[str, Any] = {
            "model": ollama_model,
            "stream": False,
            "keep_alive": keep_alive,
            "options": {"temperature": 0.1},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        if expect_json:
            payload["format"] = "json"
        async with httpx.AsyncClient(timeout=ollama_timeout, transport=transport) as client:
            for host in _ollama_candidate_hosts():
                try:
                    r = await client.post(f"{host}/api/chat", json=payload)
                    r.raise_for_status()
                    text = str(r.json().get("message", {}).get("content", "")).strip()
                    if not text:
                        continue
                    return _parse_json_lenient(text) if expect_json else text
                except Exception:
                    continue

    return None


_LABEL_STOP = (
    r"(?=\s+(?:name|lead|company|org|email|mobile|phone|group|item_group|territory|"
    r"code|item_code|item_name|item|uom|qty|rate|amount|paid|customer|party|client|"
    r"for|ref|reference|utr|txn|mode|from|subject|priority|description|desc|issue|ticket)\s*[:=]|[,;\n]|$)"
)


def _extract_after_label(cmd: str, labels: tuple[str, ...]) -> str:
    for lbl in labels:
        m = re.search(rf"\b{lbl}\s*[:=]\s*(.+?){_LABEL_STOP}", cmd, flags=re.IGNORECASE)
        if m:
            return m.group(1).strip().strip("\"'")
    return ""


def _extract_amount(cmd: str) -> float | None:
    m = re.search(
        r"(?:rs\.?|inr|₹|rate|amount|price|paid)\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?)",
        cmd,
        flags=re.IGNORECASE,
    )
    if m:
        return float(m.group(1))
    return None


def parse_command_deterministic(command: str) -> dict[str, Any]:
    cmd = (command or "").strip()
    low = cmd.lower()

    urls = URL_RE.findall(cmd)
    if urls and any(w in low for w in ("scrap", "crawl", "research", "obsidian", "globe", "scan", "extract")):
        url = urls[0].rstrip(".,)")
        host = (urlparse(url).hostname or "site").replace("www.", "")
        export_xl = any(w in low for w in ("excel", "xlsx", "sheet", "export"))
        return {
            "action": "scrape_research",
            "params": {
                "url": url,
                "project": host,
                "max_pages": 25,
                "max_depth": 2,
                "export_excel": export_xl or True,
            },
            "parser": "deterministic",
        }

    if any(w in low for w in ("excel", "xlsx", "export")) and not urls:
        tokens = [
            t
            for t in re.findall(r"[a-zA-Z0-9._-]+", cmd)
            if t.lower() not in ("export", "to", "excel", "xlsx", "me", "karo", "kar", "do", "ka", "data", "file")
        ]
        proj = tokens[-1] if tokens else ""
        return {
            "action": "export_excel",
            "params": {"project": proj},
            "parser": "deterministic",
        }

    if any(w in low for w in ("list project", "list research", "show project", "projects")):
        return {"action": "list_projects", "params": {}, "parser": "deterministic"}

    if any(w in low for w in ("job status", "queue status", "background job", "jobs list", "list jobs")):
        return {"action": "job_status", "params": {"limit": 20}, "parser": "deterministic"}

    if any(w in low for w in ("system health", "server status", "agent status", "ram status", "llm status")):
        return {"action": "system_health", "params": {}, "parser": "deterministic"}

    if any(w in low for w in ("supervisor", "watchdog", "check all agents", "server watch")):
        return {"action": "supervisor_tick", "params": {}, "parser": "deterministic"}

    if any(w in low for w in ("erp summary", "erp status", "erp overview", "erp report")):
        return {"action": "erp_summary", "params": {}, "parser": "deterministic"}

    if "rag" in low and any(w in low for w in ("reindex", "rebuild", "refresh", "sync")):
        return {"action": "rag_reindex", "params": {}, "parser": "deterministic"}

    if any(w in low for w in ("obsidian", "rag", "knowledge base", "vault")) and any(
        w in low for w in ("search", "ask", "pucho", "batao", "find", "kya", "query")
    ):
        return {"action": "rag_ask", "params": {"question": cmd, "limit": 5}, "parser": "deterministic"}

    if re.search(r"\b(mail|email|emails|inbox)\b", low) and any(
        w in low for w in ("unread", "inbox", "triage", "reply", "draft", "auto process", "auto-process")
    ):
        if any(w in low for w in ("auto", "lead", "erp", "obsidian", "process", "sync")):
            return {
                "action": "mail_auto_process",
                "params": {"limit": 5, "save_drafts": True, "sync_erp_leads": True, "log_obsidian": True},
                "parser": "deterministic",
            }
        if any(w in low for w in ("reply", "draft", "triage", "check", "read")):
            return {
                "action": "mail_triage",
                "params": {"limit": 5, "save_drafts": True},
                "parser": "deterministic",
            }

    # Deterministic ERPNext creation shortcuts
    emails = EMAIL_RE.findall(cmd)
    phones = PHONE_RE.findall(cmd)

    if any(w in low for w in ("invoice", "bill")) and any(w in low for w in ("create", "add", "banao", "daal", "make", "new", "generate", "trigger")):
        customer = _extract_after_label(cmd, ("customer", "client", "party", "for"))
        item_code = _extract_after_label(cmd, ("item", "item_code", "product", "service")) or os.getenv("DEFAULT_ITEM_CODE", "IT-AMC-MONTHLY")
        qty_m = re.search(r"qty\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?)", cmd, flags=re.IGNORECASE)
        qty = float(qty_m.group(1)) if qty_m else 1.0
        rate = _extract_amount(cmd) or 0.0
        if customer and rate > 0:
            return {
                "action": "erp_create_invoice",
                "params": {
                    "customer": customer,
                    "item_code": item_code,
                    "qty": qty,
                    "rate": rate,
                },
                "parser": "deterministic",
            }

    if any(w in low for w in ("ticket", "issue", "support")) and any(w in low for w in ("create", "add", "banao", "daal", "log", "open", "new")):
        customer = _extract_after_label(cmd, ("customer", "client", "party", "for"))
        subject = _extract_after_label(cmd, ("subject", "issue", "ticket", "problem"))
        priority = _extract_after_label(cmd, ("priority",)) or "Medium"
        desc = _extract_after_label(cmd, ("description", "desc")) or cmd[:300]
        if customer and subject:
            return {
                "action": "erp_create_issue",
                "params": {
                    "customer": customer,
                    "subject": subject,
                    "priority": priority.title(),
                    "description": desc,
                },
                "parser": "deterministic",
            }

    if any(w in low for w in ("quotation", "quote")) and any(w in low for w in ("create", "add", "banao", "daal", "make", "new")):
        party = _extract_after_label(cmd, ("customer", "party", "client", "for"))
        item_code = _extract_after_label(cmd, ("item", "item_code", "product", "service"))
        qty_m = re.search(r"qty\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?)", cmd, flags=re.IGNORECASE)
        qty = float(qty_m.group(1)) if qty_m else 1.0
        rate = _extract_amount(cmd) or 0.0
        if party and item_code and rate > 0:
            return {
                "action": "erp_create_quotation",
                "params": {
                    "party_name": party,
                    "item_code": item_code,
                    "qty": qty,
                    "rate": rate,
                },
                "parser": "deterministic",
            }

    if "payment" in low and any(w in low for w in ("create", "add", "banao", "daal", "record", "log", "entry")):
        party = _extract_after_label(cmd, ("customer", "party", "client", "from"))
        amt = _extract_amount(cmd) or 0.0
        ref_no = _extract_after_label(cmd, ("ref", "reference", "utr", "txn")) or f"AUTO-{date.today().strftime('%Y%m%d')}"
        if party and amt > 0:
            return {
                "action": "erp_create_payment",
                "params": {
                    "party": party,
                    "paid_amount": amt,
                    "mode_of_payment": _extract_after_label(cmd, ("mode",)) or "Bank Draft",
                    "reference_no": ref_no,
                    "reference_date": date.today().isoformat(),
                },
                "parser": "deterministic",
            }

    if "lead" in low and any(w in low for w in ("create", "add", "banao", "daal", "entry", "new")):
        name = _extract_after_label(cmd, ("name", "lead", "company"))
        if not name and emails:
            name = emails[0].split("@")[0].replace(".", " ").title()
        return {
            "action": "erp_create_lead",
            "params": {
                "lead_name": name or "New Lead",
                "company_name": _extract_after_label(cmd, ("company", "org")) or name or "New Lead",
                "email_id": emails[0] if emails else None,
                "mobile_no": phones[0] if phones else None,
                "source": "Walk In",
                "notes": cmd[:300],
            },
            "parser": "deterministic",
        }

    if "customer" in low and any(w in low for w in ("create", "add", "banao", "daal", "entry", "new")):
        cname = _extract_after_label(cmd, ("customer", "name", "company"))
        return {
            "action": "erp_create_customer",
            "params": {
                "customer_name": cname or "New Customer",
                "customer_group": _extract_after_label(cmd, ("group",)) or "Commercial",
                "territory": _extract_after_label(cmd, ("territory",)) or "India",
            },
            "parser": "deterministic",
        }

    if "item" in low and any(w in low for w in ("create", "add", "banao", "daal", "entry", "new")):
        code = _extract_after_label(cmd, ("code", "item_code", "item", "name"))
        name = _extract_after_label(cmd, ("name", "item_name", "item")) or code
        rate = _extract_amount(cmd) or 0.0
        return {
            "action": "erp_create_item",
            "params": {
                "item_code": code or "ITEM-AUTO-01",
                "item_name": name or code or "Auto Item",
                "item_group": _extract_after_label(cmd, ("group", "item_group")) or "Services",
                "stock_uom": _extract_after_label(cmd, ("uom",)) or "Nos",
                "standard_rate": rate,
                "is_stock_item": 0,
            },
            "parser": "deterministic",
        }

    return {"action": "unknown", "params": {"raw": cmd}, "parser": "deterministic"}


async def parse_command_hybrid(
    command: str,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    # Fast path: deterministic first avoids wasting LLM calls on unambiguous commands
    det = parse_command_deterministic(command)
    if det.get("action") != "unknown":
        return det

    system_prompt = (
        "You are a backend task router for Cyber Space Infocom (CSI). "
        "Return strict JSON with keys: action, params. "
        "Allowed actions: "
        "1) scrape_research (params: url, project, max_pages, max_depth, export_excel) "
        "2) export_excel (params: project) "
        "3) list_projects (params: {}) "
        "4) mail_triage (params: limit, save_drafts) "
        "5) mail_auto_process (params: limit, save_drafts, sync_erp_leads, log_obsidian) "
        "6) erp_create_lead (params: lead_name, company_name, email_id, mobile_no, source, notes) "
        "7) erp_create_customer (params: customer_name, customer_group, territory) "
        "8) erp_create_item (params: item_code, item_name, item_group, stock_uom, standard_rate, is_stock_item) "
        "9) erp_create_quotation (params: party_name, item_code, qty, rate, valid_till) "
        "10) erp_create_payment (params: party, paid_amount, mode_of_payment, reference_no, reference_date) "
        "11) erp_summary (params: {}) "
        "12) job_status (params: {limit}) "
        "13) system_health (params: {}) "
        "14) rag_ask (params: {question, vault, limit}) "
        "15) rag_reindex (params: {vault}) "
        "16) erp_create_invoice (params: {customer, item_code, qty, rate}) "
        "17) erp_create_issue (params: {customer, subject, priority, description}) "
        "18) unknown (params: {reason})."
    )
    try:
        llm_res = await call_hybrid_llm(
            system_prompt,
            command,
            expect_json=True,
            transport=transport,
        )
        if isinstance(llm_res, dict) and llm_res.get("action") in ALLOWED_ACTIONS:
            if not isinstance(llm_res.get("params"), dict):
                llm_res["params"] = {}
            llm_res["parser"] = "hybrid_llm"
            return llm_res
    except Exception:
        pass
    return det


def _classify_email_deterministic(subject: str, sender: str, body: str) -> dict[str, str]:
    blob = f"{subject} {body}".lower()
    sender_low = sender.lower()
    if any(w in blob or w in sender_low for w in ("unsubscribe", "newsletter", "webinar", "promotional", "no-reply", "noreply")):
        return {"category": "newsletter_or_automated", "should_draft": "no", "reply_body": ""}
    if any(w in blob for w in ("invoice", "payment", "receipt", "billing", "gst")):
        return {
            "category": "billing_invoice",
            "should_draft": "yes",
            "reply_body": (
                "Hello,\n\nThank you for your email regarding billing/invoicing. "
                "Our accounts team has logged your request and will share an update shortly.\n\n"
                "Best regards,\nCyber Space Infocom"
            ),
        }
    if any(w in blob for w in ("quote", "quotation", "price", "proposal", "service", "inquiry", "requirement")):
        return {
            "category": "sales_lead",
            "should_draft": "yes",
            "reply_body": (
                "Hello,\n\nThank you for reaching out to Cyber Space Infocom. "
                "We have received your inquiry and our team will connect with you shortly with details.\n\n"
                "Best regards,\nCyber Space Infocom"
            ),
        }
    return {
        "category": "general_support",
        "should_draft": "yes",
        "reply_body": (
            "Hello,\n\nThank you for contacting Cyber Space Infocom. "
            "We have received your message and will respond shortly.\n\n"
            "Best regards,\nCyber Space Infocom"
        ),
    }


async def triage_unread_emails(limit: int = 5, save_drafts: bool = True) -> dict[str, Any]:
    imap_host = os.getenv("IMAP_HOST", os.getenv("SMTP_HOST", "127.0.0.1"))
    imap_port = int(os.getenv("IMAP_PORT", "993"))
    imap_user = os.getenv("IMAP_USER", os.getenv("SMTP_USER", "")).strip()
    imap_pass = os.getenv("IMAP_PASSWORD", os.getenv("SMTP_PASSWORD", "")).strip()

    if not imap_user or not imap_pass:
        raise ValueError("IMAP_USER / SMTP_USER and password must be configured in environment")

    conn = imaplib.IMAP4_SSL(imap_host, imap_port)
    results: list[dict[str, Any]] = []
    try:
        conn.login(imap_user, imap_pass)
        conn.select("INBOX", readonly=True)
        status, data = conn.search(None, "UNSEEN")
        if status != "OK":
            return {"status": "error", "message": "IMAP UNSEEN search failed"}

        uids = (data[0] or b"").split()[-limit:]
        for uid in reversed(uids):
            typ, msg_data = conn.fetch(uid, "(BODY.PEEK[])")
            if typ != "OK" or not msg_data or not isinstance(msg_data[0], tuple):
                continue
            msg = email.message_from_bytes(msg_data[0][1])
            subject = _decode_mime_header(msg.get("Subject"))
            sender = _decode_mime_header(msg.get("From"))
            sender_name, sender_email = parseaddr(sender)
            reply_to = _decode_mime_header(msg.get("Reply-To")) or sender
            msg_id = _decode_mime_header(msg.get("Message-ID"))
            body = _extract_email_text(msg)

            cls_info = _classify_email_deterministic(subject, sender, body)
            if cls_info["should_draft"] == "yes":
                try:
                    llm_out = await call_hybrid_llm(
                        "Draft a polite, concise business reply for Cyber Space Infocom. "
                        "Return strict JSON: {category, should_draft: 'yes'|'no', reply_body}. "
                        "Set should_draft='no' for newsletters, OTPs, and no-reply notifications.",
                        f"From: {sender}\nSubject: {subject}\nBody:\n{body[:1200]}",
                        expect_json=True,
                    )
                    if isinstance(llm_out, dict) and llm_out.get("category"):
                        cls_info = {
                            "category": str(llm_out.get("category")),
                            "should_draft": str(llm_out.get("should_draft", "yes")).lower(),
                            "reply_body": str(llm_out.get("reply_body", cls_info["reply_body"])),
                        }
                except Exception:
                    pass

            draft_saved = False
            if save_drafts and cls_info["should_draft"] == "yes" and cls_info["reply_body"]:
                draft = EmailMessage()
                draft["From"] = imap_user
                draft["To"] = reply_to
                draft["Subject"] = subject if subject.lower().startswith("re:") else f"Re: {subject}"
                if msg_id:
                    draft["In-Reply-To"] = msg_id
                    draft["References"] = msg_id
                draft.set_content(cls_info["reply_body"])
                app_res = conn.append("Drafts", "\\Draft \\Seen", None, draft.as_bytes())
                draft_saved = app_res[0] == "OK"

            results.append(
                {
                    "uid": uid.decode(errors="ignore"),
                    "from": sender,
                    "sender_name": sender_name or (sender_email.split("@")[0] if sender_email else "Unknown"),
                    "sender_email": sender_email.lower(),
                    "subject": subject,
                    "body_snippet": body[:300],
                    "category": cls_info["category"],
                    "draft_saved": draft_saved,
                    "reply_preview": cls_info["reply_body"][:300],
                }
            )
    finally:
        try:
            conn.logout()
        except Exception:
            pass

    return {
        "status": "ok",
        "account": imap_user,
        "processed_count": len(results),
        "items": results,
    }
