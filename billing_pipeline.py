from urllib.parse import quote
import os
import re
import httpx
from invoice_auto import send_invoice_email

AUTO_SUBMIT_THRESHOLD = float(os.getenv("AUTO_SUBMIT_THRESHOLD", "10000.0"))
EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


async def validate_invoice_request(
    erpnext_url: str,
    headers: dict,
    client_name: str,
    amount: float,
    item_code: str,
    client_email: str | None = None,
) -> tuple[bool, list[str]]:
    errors: list[str] = []

    if not client_name or not client_name.strip():
        errors.append("client_name is required")
    if amount is None or float(amount) <= 0:
        errors.append("amount must be greater than 0")
    if not item_code or not item_code.strip():
        errors.append("item_code is required")
    if client_email and not EMAIL_REGEX.match(client_email.strip()):
        errors.append(f"invalid client_email format: {client_email}")

    if client_name and client_name.strip():
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.get(
                    f"{erpnext_url}/api/resource/Customer/{quote(client_name.strip(), safe='')}",
                    headers=headers,
                )
                if resp.status_code == 404:
                    errors.append(f"Customer '{client_name}' not found in ERPNext")
                elif resp.status_code >= 400:
                    errors.append(f"Customer lookup error ({resp.status_code}) in ERPNext")
                else:
                    cust_data = resp.json().get("data", {})
                    if cust_data.get("disabled"):
                        errors.append(f"Customer '{client_name}' is disabled in ERPNext")
        except Exception as e:
            errors.append(f"ERPNext customer check failed: {e}")

    return (len(errors) == 0, errors)


async def submit_sales_invoice(erpnext_url: str, headers: dict, invoice_name: str) -> dict:
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.put(
            f"{erpnext_url}/api/resource/Sales%20Invoice/{quote(str(invoice_name).strip(), safe='')}",
            headers=headers,
            json={"docstatus": 1},
        )
        if resp.status_code >= 400:
            raise RuntimeError(f"ERPNext submit failed for {invoice_name} ({resp.status_code}): {resp.text[:300]}")
        data = resp.json().get("data", {})
        return {
            "invoice_name": invoice_name,
            "docstatus": data.get("docstatus", 1),
            "status": data.get("status", "Submitted"),
        }


async def process_post_draft_workflow(
    erpnext_url: str,
    headers: dict,
    invoice_name: str,
    amount: float,
    download_pdf_fn,
    client_name: str = "",
    client_email: str | None = None,
    auto_send_email: bool = True,
    force_approve: bool = False,
) -> dict:
    if float(amount) > AUTO_SUBMIT_THRESHOLD and not force_approve:
        return {
            "action": "PENDING_HITL_APPROVAL",
            "invoice_name": invoice_name,
            "docstatus": 0,
            "amount": float(amount),
            "threshold": AUTO_SUBMIT_THRESHOLD,
            "reason": f"Amount INR {amount:,.2f} exceeds auto-submit threshold INR {AUTO_SUBMIT_THRESHOLD:,.2f}",
        }

    submit_res = await submit_sales_invoice(erpnext_url, headers, invoice_name)
    pdf_path = await download_pdf_fn(invoice_name, client_name)

    email_res = None
    if auto_send_email and client_email:
        email_res = send_invoice_email(client_email.strip(), invoice_name, pdf_path)

    return {
        "action": "SUBMITTED_AND_DISPATCHED",
        "invoice_name": invoice_name,
        "docstatus": submit_res["docstatus"],
        "invoice_status": submit_res["status"],
        "pdf_path": pdf_path,
        "email": email_res,
    }
