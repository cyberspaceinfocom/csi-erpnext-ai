import imaplib
import os
import re
from datetime import date, datetime
import httpx

BOUNCE_PATTERNS = re.compile(
    r"(delivery status notification|undeliverable|returned mail|user unknown|mailbox unavailable|550\s+5\.1\.1|550\s+5\.4\.1)",
    re.IGNORECASE,
)
EMAIL_EXTRACT = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


async def reconcile_invoice_payment(
    erpnext_url: str,
    headers: dict,
    invoice_name: str,
    paid_amount: float | None = None,
    mode_of_payment: str = "Bank Transfer",
    reference_no: str | None = None,
    posting_date: str | None = None,
) -> dict:
    pay_date = posting_date or date.today().isoformat()
    async with httpx.AsyncClient(timeout=30.0) as client:
        inv_resp = await client.get(
            f"{erpnext_url}/api/resource/Sales%20Invoice/{invoice_name}",
            headers=headers,
        )
        if inv_resp.status_code >= 400:
            raise RuntimeError(
                f"Failed to fetch Sales Invoice {invoice_name} ({inv_resp.status_code}): {inv_resp.text[:200]}"
            )

        inv = inv_resp.json().get("data", {})
        outstanding = float(inv.get("outstanding_amount") or 0.0)
        if outstanding <= 0:
            return {
                "status": "already_paid",
                "invoice_name": invoice_name,
                "outstanding_amount": outstanding,
                "invoice_status": inv.get("status", "Paid"),
            }

        amount_to_pay = float(paid_amount) if paid_amount is not None else outstanding
        if amount_to_pay <= 0 or amount_to_pay > outstanding + 0.01:
            raise ValueError(f"Invalid paid_amount {amount_to_pay} for outstanding {outstanding}")

        pe_payload = {
            "doctype": "Payment Entry",
            "payment_type": "Receive",
            "company": inv.get("company"),
            "party_type": "Customer",
            "party": inv.get("customer"),
            "posting_date": pay_date,
            "mode_of_payment": mode_of_payment,
            "paid_amount": amount_to_pay,
            "received_amount": amount_to_pay,
            "paid_to": inv.get("debit_to"),
            "reference_no": reference_no or f"AUTO-{invoice_name}-{pay_date}",
            "reference_date": pay_date,
            "references": [
                {
                    "reference_doctype": "Sales Invoice",
                    "reference_name": invoice_name,
                    "total_amount": float(inv.get("grand_total") or amount_to_pay),
                    "outstanding_amount": outstanding,
                    "allocated_amount": amount_to_pay,
                }
            ],
            "docstatus": 1,
        }

        pe_resp = await client.post(
            f"{erpnext_url}/api/resource/Payment%20Entry",
            headers=headers,
            json=pe_payload,
        )
        if pe_resp.status_code >= 400:
            raise RuntimeError(
                f"Payment Entry failed for {invoice_name} ({pe_resp.status_code}): {pe_resp.text[:300]}"
            )

        pe_data = pe_resp.json().get("data", {})
        return {
            "status": "reconciled",
            "invoice_name": invoice_name,
            "payment_entry": pe_data.get("name"),
            "paid_amount": amount_to_pay,
            "docstatus": pe_data.get("docstatus", 1),
        }


async def get_overdue_invoices(
    erpnext_url: str,
    headers: dict,
    buckets: tuple[int, ...] = (7, 15, 30),
) -> dict:
    today = date.today()
    fields = '["name","customer","customer_name","contact_email","grand_total","outstanding_amount","due_date","status"]'
    filters = '[["Sales Invoice","docstatus","=",1],["Sales Invoice","outstanding_amount",">",0]]'

    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.get(
            f"{erpnext_url}/api/resource/Sales%20Invoice",
            headers=headers,
            params={"fields": fields, "filters": filters, "limit_page_length": 200},
        )
        if resp.status_code >= 400:
            raise RuntimeError(f"Failed to query overdue invoices ({resp.status_code}): {resp.text[:200]}")
        rows = resp.json().get("data", [])

    grouped = {str(b): [] for b in buckets}
    for r in rows:
        due_str = r.get("due_date")
        if not due_str:
            continue
        try:
            due_dt = datetime.strptime(str(due_str)[:10], "%Y-%m-%d").date()
        except ValueError:
            continue
        days_overdue = (today - due_dt).days
        for b in sorted(buckets, reverse=True):
            if days_overdue >= b:
                r["days_overdue"] = days_overdue
                grouped[str(b)].append(r)
                break

    return {"as_of": today.isoformat(), "buckets": grouped}


def scan_mail_bounces(limit: int = 50) -> dict:
    imap_host = os.getenv("IMAP_HOST", os.getenv("SMTP_HOST", "127.0.0.1"))
    imap_port = int(os.getenv("IMAP_PORT", "993"))
    imap_user = os.getenv("IMAP_USER", os.getenv("SMTP_USER", "noreply@example.com"))
    imap_pass = os.getenv("IMAP_PASSWORD", os.getenv("SMTP_PASSWORD", ""))

    if not imap_pass:
        return {"scanned": 0, "bounces": [], "note": "IMAP_PASSWORD / SMTP_PASSWORD not set"}

    bounces: list[dict] = []
    imap_ctx = (
        imaplib.IMAP4_SSL(imap_host, imap_port, timeout=15)
        if imap_port == 993
        else imaplib.IMAP4(imap_host, imap_port, timeout=15)
    )
    with imap_ctx as m:
        if imap_port != 993:
            try:
                m.starttls()
            except Exception:
                pass
        m.login(imap_user, imap_pass)
        m.select("INBOX")
        typ, data = m.search(None, "ALL")
        msg_ids = (data[0].split() if typ == "OK" and data and data[0] else [])[-limit:]

        for mid in reversed(msg_ids):
            f_typ, f_data = m.fetch(mid, "(BODY.PEEK[HEADER.FIELDS (SUBJECT FROM)] BODY.PEEK[TEXT])")
            if f_typ != "OK" or not f_data:
                continue
            raw_blob = b"".join(
                part[1] for part in f_data if isinstance(part, tuple) and len(part) > 1
            ).decode("utf-8", errors="ignore")
            if BOUNCE_PATTERNS.search(raw_blob):
                emails = [
                    e
                    for e in EMAIL_EXTRACT.findall(raw_blob)
                    if not e.lower().endswith("@" + os.getenv("MAIL_DOMAIN", "example.com").lower())
                ]
                bounces.append(
                    {
                        "imap_id": mid.decode("utf-8", errors="ignore"),
                        "suspected_recipient": emails[0] if emails else None,
                        "all_extracted_emails": emails[:5],
                    }
                )

    return {"scanned": len(msg_ids), "bounces": bounces}
