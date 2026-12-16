"""
Zero-bloat Obsidian & Research Knowledge RAG Engine using SQLite FTS5 + Hybrid LLM.
Indexes Markdown notes incrementally across your configured Obsidian/notes vault (<20 MB RAM).
"""

from __future__ import annotations

import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import httpx
from pydantic import BaseModel, Field

from hybrid_router import call_hybrid_llm

SKIP_DIRS = {".obsidian", ".git", ".trash", "node_modules", "__pycache__"}


class RagAskRequest(BaseModel):
    question: str = Field(..., min_length=2, max_length=2000)
    vault: str | None = Field(default=None, max_length=120)
    limit: int = Field(default=5, ge=1, le=15)


class RagReindexRequest(BaseModel):
    vault: str | None = Field(default=None, max_length=120)


def _resolve_db_path(db_path: str | Path | None = None) -> Path:
    if db_path is not None:
        return Path(db_path)
    env_db = os.getenv("AUDIT_DB_PATH", "").strip()
    if env_db:
        return Path(env_db)
    app_dir = Path("/app")
    if app_dir.exists() and os.access(app_dir, os.W_OK):
        return app_dir / "automation_audit.db"
    return Path(__file__).resolve().parent / "agent_jobs.db"


def _resolve_obsidian_root(obsidian_root: str | Path | None = None) -> Path:
    if obsidian_root is not None:
        return Path(obsidian_root)
    env_root = os.getenv("CSI_OBSIDIAN_ROOT", "").strip()
    if env_root:
        return Path(env_root)
    app_obs = Path("/app/obsidian_root")
    if app_obs.exists():
        return app_obs
    return Path(__file__).resolve().parent / "obsidian_root"


@contextmanager
def _connect(db_path: Path) -> Iterator[sqlite3.Connection]:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def init_rag_tables(db_path: Path) -> None:
    with _connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS rag_docs (
                rel_path TEXT PRIMARY KEY,
                vault TEXT NOT NULL,
                title TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                chunk_count INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks USING fts5(
                rel_path UNINDEXED,
                vault UNINDEXED,
                title,
                content,
                tokenize='porter unicode61'
            )
            """
        )
        conn.commit()


def _extract_title(md_text: str, fallback_name: str) -> str:
    for line in md_text.splitlines():
        s = line.strip()
        if s.startswith("#"):
            cleaned = s.lstrip("#").strip()
            if cleaned:
                return cleaned[:160]
    return fallback_name


def chunk_markdown(text: str, max_chars: int = 900, overlap: int = 120) -> list[str]:
    cleaned = re.sub(r"\n{3,}", "\n\n", (text or "").strip())
    if not cleaned:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]

    chunks: list[str] = []
    paragraphs = cleaned.split("\n\n")
    buf = ""
    for para in paragraphs:
        p = para.strip()
        if not p:
            continue
        if len(buf) + len(p) + 2 <= max_chars:
            buf = f"{buf}\n\n{p}".strip() if buf else p
        else:
            if buf:
                chunks.append(buf)
                tail = buf[-overlap:] if overlap > 0 and len(buf) > overlap else ""
                buf = f"{tail}\n\n{p}".strip() if tail and len(tail) + len(p) + 2 <= max_chars else p
            else:
                # Single huge paragraph: slice cleanly
                start = 0
                step = max(200, max_chars - overlap)
                while start < len(p):
                    chunks.append(p[start : start + max_chars])
                    start += step
                buf = ""
    if buf:
        chunks.append(buf)
    return chunks


def reindex_obsidian(
    obsidian_root: str | Path | None = None,
    db_path: str | Path | None = None,
    vault: str | None = None,
) -> dict[str, Any]:
    root = _resolve_obsidian_root(obsidian_root)
    db = _resolve_db_path(db_path)
    init_rag_tables(db)

    if not root.exists():
        return {
            "status": "ok",
            "obsidian_root": str(root),
            "files_scanned": 0,
            "indexed_updated": 0,
            "deleted": 0,
            "total_docs": 0,
            "total_chunks": 0,
        }

    scan_base = (root / Path(vault).name) if vault else root
    md_files: dict[str, tuple[Path, str, int]] = {}
    if scan_base.exists():
        for cur, dirs, files in os.walk(scan_base):
            dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
            for fn in files:
                if not fn.lower().endswith(".md"):
                    continue
                fp = Path(cur) / fn
                try:
                    rel = fp.relative_to(root).as_posix()
                    mtime_ns = fp.stat().st_mtime_ns
                except Exception:
                    continue
                v_name = rel.split("/", 1)[0] if "/" in rel else "root"
                md_files[rel] = (fp, v_name, mtime_ns)

    updated = 0
    deleted = 0
    with _connect(db) as conn:
        if vault:
            existing_rows = conn.execute(
                "SELECT rel_path, mtime_ns FROM rag_docs WHERE vault = ?", (Path(vault).name,)
            ).fetchall()
        else:
            existing_rows = conn.execute("SELECT rel_path, mtime_ns FROM rag_docs").fetchall()
        existing = {r["rel_path"]: int(r["mtime_ns"]) for r in existing_rows}

        # Delete removed notes
        for old_rel in set(existing.keys()) - set(md_files.keys()):
            conn.execute("DELETE FROM rag_docs WHERE rel_path = ?", (old_rel,))
            conn.execute("DELETE FROM rag_chunks WHERE rel_path = ?", (old_rel,))
            deleted += 1

        # Upsert new or modified notes
        for rel, (fp, v_name, mtime_ns) in md_files.items():
            if existing.get(rel) == mtime_ns:
                continue
            try:
                raw = fp.read_text(encoding="utf-8", errors="replace")
            except Exception:
                continue
            title = _extract_title(raw, fp.stem)
            chunks = chunk_markdown(raw)
            conn.execute("DELETE FROM rag_chunks WHERE rel_path = ?", (rel,))
            for ch in chunks:
                conn.execute(
                    "INSERT INTO rag_chunks (rel_path, vault, title, content) VALUES (?, ?, ?, ?)",
                    (rel, v_name, title, ch),
                )
            conn.execute(
                """
                INSERT INTO rag_docs (rel_path, vault, title, mtime_ns, chunk_count)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(rel_path) DO UPDATE SET
                    vault = excluded.vault,
                    title = excluded.title,
                    mtime_ns = excluded.mtime_ns,
                    chunk_count = excluded.chunk_count
                """,
                (rel, v_name, title, mtime_ns, len(chunks)),
            )
            updated += 1

        total_docs = int(conn.execute("SELECT COUNT(*) FROM rag_docs").fetchone()[0])
        total_chunks = int(conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0])
        conn.commit()

    return {
        "status": "ok",
        "obsidian_root": str(root),
        "files_scanned": len(md_files),
        "indexed_updated": updated,
        "deleted": deleted,
        "total_docs": total_docs,
        "total_chunks": total_chunks,
    }


def _build_safe_fts_query(raw_query: str) -> str:
    tokens = [
        t
        for t in re.findall(r"[a-zA-Z0-9_@.-]+", raw_query or "")
        if len(t.strip(".-")) >= 2
    ]
    cleaned = [t.replace('"', "") for t in tokens if t.replace('"', "")]
    if not cleaned:
        return ""
    return " OR ".join(f'"{t}"' for t in cleaned[:12])


def search_obsidian_rag(
    query: str,
    vault: str | None = None,
    limit: int = 6,
    db_path: str | Path | None = None,
    obsidian_root: str | Path | None = None,
    auto_index: bool = True,
) -> dict[str, Any]:
    db = _resolve_db_path(db_path)
    init_rag_tables(db)

    if auto_index:
        with _connect(db) as conn:
            doc_count = int(conn.execute("SELECT COUNT(*) FROM rag_docs").fetchone()[0])
        if doc_count == 0:
            reindex_obsidian(obsidian_root=obsidian_root, db_path=db, vault=vault)

    fts_query = _build_safe_fts_query(query)
    if not fts_query:
        return {"status": "ok", "query": query, "hits": []}

    limit = max(1, min(int(limit), 20))
    sql = """
        SELECT rel_path, vault, title, content, bm25(rag_chunks) AS rank
        FROM rag_chunks
        WHERE rag_chunks MATCH ?
    """
    params: list[Any] = [fts_query]
    if vault:
        sql += " AND vault = ?"
        params.append(Path(vault).name)
    sql += " ORDER BY rank ASC LIMIT ?"
    params.append(limit)

    hits: list[dict[str, Any]] = []
    with _connect(db) as conn:
        for row in conn.execute(sql, params).fetchall():
            content = str(row["content"])
            hits.append(
                {
                    "rel_path": row["rel_path"],
                    "vault": row["vault"],
                    "title": row["title"],
                    "snippet": content[:480],
                    "score": round(-float(row["rank"]), 4),
                }
            )
    return {"status": "ok", "query": query, "hits": hits}


async def ask_obsidian_rag(
    question: str,
    vault: str | None = None,
    limit: int = 5,
    db_path: str | Path | None = None,
    obsidian_root: str | Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    res = search_obsidian_rag(
        query=question,
        vault=vault,
        limit=limit,
        db_path=db_path,
        obsidian_root=obsidian_root,
        auto_index=True,
    )
    hits = res.get("hits", [])
    if not hits:
        return {
            "status": "no_match",
            "mode": "none",
            "question": question,
            "answer": "Obsidian knowledge base me is query ke liye koi matching note nahi mila.",
            "sources": [],
        }

    context_blocks = "\n\n".join(
        f"[Source: {h['rel_path']} | Title: {h['title']}]\n{h['snippet']}"
        for h in hits
    )
    sys_prompt = (
        "You are Cyber Space Infocom's grounded knowledge assistant. "
        "Answer ONLY from the provided Obsidian excerpts. Be concise, accurate, and cite source paths."
    )
    user_prompt = f"Question: {question}\n\nObsidian Context:\n{context_blocks}"

    llm_answer: str | None = None
    try:
        out = await call_hybrid_llm(
            sys_prompt,
            user_prompt,
            expect_json=False,
            transport=transport,
        )
        if isinstance(out, str) and out.strip():
            llm_answer = out.strip()
    except Exception:
        llm_answer = None

    sources = [
        {"rel_path": h["rel_path"], "vault": h["vault"], "title": h["title"], "score": h["score"]}
        for h in hits
    ]
    if llm_answer:
        return {
            "status": "ok",
            "mode": "hybrid_llm",
            "question": question,
            "answer": llm_answer,
            "sources": sources,
        }

    # Deterministic fallback when all LLMs are offline/unavailable
    bullet_lines = [f"- **{h['title']}** (`{h['rel_path']}`): {h['snippet'][:220]}" for h in hits[:3]]
    return {
        "status": "ok",
        "mode": "extractive_deterministic",
        "question": question,
        "answer": "Matched Obsidian knowledge passages:\n" + "\n".join(bullet_lines),
        "sources": sources,
    }
