# CSI ERPNext AI & Automation

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776ab?style=flat-square)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?style=flat-square)](https://fastapi.tiangolo.com/)
[![MCP Ready](https://img.shields.io/badge/MCP-JSON--RPC%20Server-8b5cf6?style=flat-square)](mcp_server.py)

**Self-Hosted ERPNext AI Agent, Mapped Data-Entry Portal (`/jarvis`), Hybrid Local/Cloud LLM Router, RAG Engine (`/ai`), and MCP JSON-RPC Server (`/mcp`).**

Built by **Cyber Space Infocom** ([www.cyberspaceinfocom.com/csi-erpnext-ai](https://www.cyberspaceinfocom.com/csi-erpnext-ai)) — automate ERPNext invoicing, CRM/lead sync, payment & email workflows, CSV batch imports, and AI-assisted operations with **100% local Ollama support** (plus optional Gemini / OpenAI fallback) and zero vendor lock-in.

---

## Key Features

- **Mapped ERPNext Data-Entry Portal (`/jarvis`):** Config-driven forms powered by `module_map.json` across 20+ ERPNext Doctypes (Customer, Lead, Quotation, Sales Order, Sales Invoice, Payment Entry, Purchase Order/Invoice, Item, Issue, Stock Entry, Employee, Attendance, Project, Task, Asset, BOM, Journal Entry).
- **MCP JSON-RPC Server (`/mcp`):** Expose ERPNext operations, knowledge RAG search, and background automation pipelines directly to MCP-compatible AI clients and coding agents.
- **AI Agent & Local RAG Console (`/ai`):** Lightweight SQLite-backed incremental Markdown/Obsidian RAG index (`rag_engine.py`, `<20 MB RAM`) paired with a hybrid LLM router (`hybrid_router.py`) supporting **local Ollama** + optional **Gemini / OpenAI**.
- **Automated Business Pipelines:**
  - **Billing & Invoicing (`billing_pipeline.py`, `invoice_auto.py`):** Automated invoice creation, PDF handling, and SMTP/IMAP Sent-folder archiving.
  - **CRM & Ops Sync (`crm_and_ops_sync.py`):** Lead deduplication, Obsidian note sync, and ERPNext CRM integration.
  - **Payment & Email Operations (`payment_and_email_ops.py`):** Automated payment tracking and email dispatch.
  - **Stage-2 CSV Batch Validator & Executor:** Preview, validate, and safely push bulk master/transaction rows into ERPNext.
- **Production Reliability Built In:**
  - **SQLite Audit Ledger (`automation_audit.db`):** Full audit trail of automated executions.
  - **Idempotency Locks (`idempotency_lock.py`):** Prevents duplicate invoice/record creation on retries.
  - **Background Job Queue & Retry Queue (`job_queue.py`, `retry_queue.py`):** Resource-aware concurrency (`CSI_MAX_CONCURRENT_JOBS`, RAM & CPU load guardrails).
  - **Proxy-Aware Auth Middleware:** Enforces `X-API-Key` (`CSI_MODULE_EXEC_TOKEN`) on all external / reverse-proxied API and MCP calls.

---

## Quick Start (Docker Compose)

```bash
git clone https://github.com/cyberspaceinfocom/csi-erpnext-ai.git
cd csi-erpnext-ai

cp .env.example .env
# Edit .env with your ERPNEXT_URL, ERP_API_KEY, ERP_API_SECRET, and CSI_MODULE_EXEC_TOKEN

mkdir -p data invoices exports obsidian_vault
docker compose up -d --build
```

Once running:
- **Health Check:** `http://127.0.0.1:8085/`
- **Mapped ERPNext Portal:** `http://127.0.0.1:8085/jarvis`
- **AI Agent & RAG Console:** `http://127.0.0.1:8085/ai`
- **MCP JSON-RPC Endpoint:** `http://127.0.0.1:8085/mcp`

---

## Quick Start (Local Python)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Fill in .env
uvicorn main:app --host 127.0.0.1 --port 8085
```

---

## Architecture Overview

| Module | Purpose |
|---|---|
| `main.py` | FastAPI app, auth middleware, ERPNext REST helpers, `/jarvis`, `/ai`, Stage-2 CSV executor |
| `backend_router.py` | Background job manager, RAG stats/query APIs, export & module execution endpoints |
| `hybrid_router.py` | Hybrid LLM router (local Ollama primary with optional Gemini/OpenAI fallback) |
| `mcp_server.py` | Model Context Protocol (MCP) JSON-RPC endpoint (`/mcp`) for ERPNext tools |
| `rag_engine.py` | Lightweight incremental Markdown/Obsidian RAG indexer & retriever |
| `billing_pipeline.py` / `invoice_auto.py` | Automated invoice generation & SMTP/IMAP dispatch |
| `crm_and_ops_sync.py` / `payment_and_email_ops.py` | CRM lead sync, payment ops, and email automation |
| `job_queue.py` / `idempotency_lock.py` / `retry_queue.py` | Persistent job queue, idempotency protection, and automatic retry logic |
| `module_map.json` | Declarative schema mapping ERPNext Doctypes to UI forms & API actions |

---

## License & Security

- Licensed under the **MIT License** — see [LICENSE](LICENSE).
- See [SECURITY.md](SECURITY.md) for deployment hardening and vulnerability reporting.
