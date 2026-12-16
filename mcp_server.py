"""
Lightweight MCP (Model Context Protocol) JSON-RPC 2.0 HTTP Handler for csi-automation.
Zero extra containers or RAM: exposes CSI Research, Obsidian RAG, Mail Auto-Process,
ERPNext Summary, and Hybrid Command Runner on POST /mcp.
"""

from __future__ import annotations

import json
from typing import Any, Awaitable, Callable

MCP_PROTOCOL_VERSION = "2024-11-05"

MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "csi_scrape_research",
        "description": "Crawl a public website into an isolated Obsidian Knowledge Globe and export a 4-sheet Excel workbook.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "url": {"type": "string", "description": "Target HTTP/HTTPS URL"},
                "project": {"type": "string", "description": "Optional project folder name"},
                "max_pages": {"type": "integer", "default": 25, "minimum": 1, "maximum": 100},
                "max_depth": {"type": "integer", "default": 2, "minimum": 0, "maximum": 4},
                "export_excel": {"type": "boolean", "default": True},
            },
            "required": ["url"],
        },
    },
    {
        "name": "csi_rag_ask",
        "description": "Search and answer questions across all Obsidian vaults (Research sites, Clients, Leads, Memory, Ops).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "question": {"type": "string", "description": "Natural-language question or search query"},
                "vault": {"type": "string", "description": "Optional vault subfolder filter (e.g. Research_example.com)"},
                "limit": {"type": "integer", "default": 5, "minimum": 1, "maximum": 15},
            },
            "required": ["question"],
        },
    },
    {
        "name": "csi_mail_auto_process",
        "description": "Triage unread IMAP emails: save drafts, sync duplicate-safe ERPNext leads, and append daily Obsidian log.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "default": 5, "minimum": 1, "maximum": 20},
                "save_drafts": {"type": "boolean", "default": True},
                "sync_erp_leads": {"type": "boolean", "default": True},
                "log_obsidian": {"type": "boolean", "default": True},
            },
        },
    },
    {
        "name": "csi_erp_summary",
        "description": "Read-only summary of recent ERPNext Leads, Customers, Items, Quotations, and Sales Invoices.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "csi_agent_command",
        "description": "Execute or enqueue a natural-language backend command in English or Hinglish.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Command text"},
                "async_job": {"type": "boolean", "default": False},
                "dry_run": {"type": "boolean", "default": False},
            },
            "required": ["command"],
        },
    },
    {
        "name": "csi_system_status",
        "description": "Inspect server RAM, zram, CPU load, background job queue summary, and LLM tier status.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]

TOOL_ACTION_MAP = {
    "csi_scrape_research": "scrape_research",
    "csi_rag_ask": "rag_ask",
    "csi_mail_auto_process": "mail_auto_process",
    "csi_erp_summary": "erp_summary",
    "csi_system_status": "system_health",
}

ActionExecutor = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]
CommandExecutor = Callable[[str, bool, bool], Awaitable[dict[str, Any]]]


def _rpc_result(req_id: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _rpc_error(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


async def handle_mcp_request(
    payload: dict[str, Any],
    execute_action: ActionExecutor,
    execute_command: CommandExecutor,
) -> dict[str, Any]:
    if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0":
        return _rpc_error(None, -32600, "Invalid Request: expected JSON-RPC 2.0 object")

    req_id = payload.get("id")
    method = str(payload.get("method") or "").strip()
    params = payload.get("params") if isinstance(payload.get("params"), dict) else {}

    if method == "initialize":
        return _rpc_result(
            req_id,
            {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "csi-backend-mcp", "version": "1.0.0"},
            },
        )

    if method in ("notifications/initialized", "ping"):
        return _rpc_result(req_id, {})

    if method == "tools/list":
        return _rpc_result(req_id, {"tools": MCP_TOOLS})

    if method == "tools/call":
        tool_name = str(params.get("name") or "").strip()
        args = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        if not tool_name:
            return _rpc_error(req_id, -32602, "Missing tool name")

        try:
            if tool_name == "csi_agent_command":
                out = await execute_command(
                    str(args.get("command") or ""),
                    bool(args.get("async_job", False)),
                    bool(args.get("dry_run", False)),
                )
            elif tool_name in TOOL_ACTION_MAP:
                out = await execute_action(TOOL_ACTION_MAP[tool_name], args)
            else:
                return _rpc_error(req_id, -32601, f"Unknown tool: {tool_name}")

            return _rpc_result(
                req_id,
                {
                    "content": [{"type": "text", "text": json.dumps(out, indent=2, default=str)}],
                    "isError": False,
                },
            )
        except Exception as exc:
            return _rpc_result(
                req_id,
                {
                    "content": [{"type": "text", "text": f"Tool error: {exc}"}],
                    "isError": True,
                },
            )

    return _rpc_error(req_id, -32601, f"Method not found: {method}")
