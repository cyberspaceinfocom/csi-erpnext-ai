import json
from urllib.parse import quote
import re
import httpx


def normalize_phone(phone: str | None) -> str:
    if not phone:
        return ""
    digits = re.sub(r"\D+", "", str(phone))
    if len(digits) > 10 and digits.startswith("91"):
        digits = digits[-10:]
    return digits


def is_duplicate_lead(
    row: dict,
    existing_emails: set[str],
    existing_phones: set[str],
    existing_names: set[str],
) -> tuple[bool, str | None]:
    em = (row.get("email_id") or row.get("email") or "").strip().lower()
    ph = normalize_phone(row.get("phone") or row.get("mobile_no"))
    nm = (row.get("lead_name") or row.get("company_name") or row.get("name") or "").strip().lower()

    if em and em in existing_emails:
        return True, f"duplicate_email:{em}"
    if ph and ph in existing_phones:
        return True, f"duplicate_phone:{ph}"
    if nm and nm in existing_names:
        return True, f"duplicate_name:{nm}"
    return False, None


async def convert_lead_to_customer(
    erpnext_url: str,
    headers: dict,
    lead_name: str,
    customer_group: str = "Commercial",
    territory: str = "India",
) -> dict:
    async with httpx.AsyncClient(timeout=30.0) as client:
        lead_resp = await client.get(
            f"{erpnext_url}/api/resource/Lead/{quote(str(lead_name).strip(), safe='')}",
            headers=headers,
        )
        if lead_resp.status_code >= 400:
            raise RuntimeError(f"Lead lookup failed for {lead_name} ({lead_resp.status_code}): {lead_resp.text[:200]}")

        lead = lead_resp.json().get("data", {})
        company_or_person = (lead.get("company_name") or lead.get("lead_name") or lead_name).strip()

        existing_resp = await client.get(
            f"{erpnext_url}/api/resource/Customer",
            headers=headers,
            params={"filters": json.dumps([["Customer", "customer_name", "=", company_or_person]])},
        )
        if existing_resp.status_code < 400:
            found = existing_resp.json().get("data", [])
            if found:
                cust_id = found[0]["name"]
                await client.put(
                    f"{erpnext_url}/api/resource/Lead/{quote(str(lead_name).strip(), safe='')}",
                    headers=headers,
                    json={"status": "Converted"},
                )
                return {"status": "already_exists", "lead": lead_name, "customer": cust_id}

        cust_payload = {
            "doctype": "Customer",
            "customer_name": company_or_person,
            "customer_type": "Company" if lead.get("company_name") else "Individual",
            "customer_group": customer_group,
            "territory": territory,
            "email_id": lead.get("email_id"),
            "mobile_no": lead.get("mobile_no") or lead.get("phone"),
            "lead_name": lead_name,
        }
        create_resp = await client.post(
            f"{erpnext_url}/api/resource/Customer",
            headers=headers,
            json=cust_payload,
        )
        if create_resp.status_code >= 400:
            raise RuntimeError(f"Customer creation failed ({create_resp.status_code}): {create_resp.text[:300]}")

        cust_data = create_resp.json().get("data", {})
        await client.put(
            f"{erpnext_url}/api/resource/Lead/{quote(str(lead_name).strip(), safe='')}",
            headers=headers,
            json={"status": "Converted"},
        )
        return {
            "status": "converted",
            "lead": lead_name,
            "customer": cust_data.get("name"),
        }


async def sync_field_ops_event(
    erpnext_url: str,
    headers: dict,
    source_system: str,
    customer_name: str,
    task_subject: str,
    work_status: str = "Completed",
    billable_amount: float = 0.0,
    item_code: str = "CCTV-FIELD-SVC",
) -> dict:
    updated_task = None
    async with httpx.AsyncClient(timeout=20.0) as client:
        search_resp = await client.get(
            f"{erpnext_url}/api/resource/Task",
            headers=headers,
            params={
                "fields": '["name","subject","status"]',
                "filters": json.dumps([["Task", "subject", "like", f"%{task_subject[:40]}%"]]),
                "limit_page_length": 5,
            },
        )
        if search_resp.status_code < 400:
            tasks = search_resp.json().get("data", [])
            if tasks:
                t_name = tasks[0]["name"]
                erp_status = "Completed" if work_status.lower() in ("completed", "done", "closed") else "Working"
                upd = await client.put(
                    f"{erpnext_url}/api/resource/Task/{quote(str(t_name).strip(), safe='')}",
                    headers=headers,
                    json={"status": erp_status},
                )
                if upd.status_code < 400:
                    updated_task = {"task_name": t_name, "status": erp_status}

    ready_for_billing = bool(work_status.lower() in ("completed", "done", "closed") and float(billable_amount) > 0)
    return {
        "source_system": source_system,
        "customer_name": customer_name,
        "task_subject": task_subject,
        "task_sync": updated_task or {"status": "no_matching_task"},
        "ready_for_billing": ready_for_billing,
        "billing_payload": {
            "client_name": customer_name,
            "amount": float(billable_amount),
            "item_code": item_code,
            "description": f"{source_system.upper()} Field/CCTV Task: {task_subject}",
            "create_invoice": True,
        }
        if ready_for_billing
        else None,
    }
