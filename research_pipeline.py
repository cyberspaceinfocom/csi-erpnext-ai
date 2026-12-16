"""
Headless Deep Web Scraper -> Isolated Obsidian Knowledge Globe -> Multi-sheet Excel Exporter.
Zero UI, strict validation, SSRF-safe, idempotent file writes.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import re
import socket
from collections import deque
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from pydantic import BaseModel, Field, field_validator

OBSIDIAN_ROOT = Path(os.getenv("CSI_OBSIDIAN_ROOT", "/app/obsidian_root"))
EXPORTS_ROOT = Path(os.getenv("CSI_EXPORTS_ROOT", "/app/exports"))

EMAIL_RE = re.compile(r"\b[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,24}\b")
PHONE_RE = re.compile(r"(?:\+?\d[\d\s\-()]{7,18}\d)")
IGNORED_EMAIL_EXTS = (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".css", ".js", ".woff", ".woff2")
SOCIAL_HOSTS = {
    "linkedin.com": "LinkedIn",
    "twitter.com": "Twitter",
    "x.com": "X",
    "facebook.com": "Facebook",
    "instagram.com": "Instagram",
    "youtube.com": "YouTube",
    "github.com": "GitHub",
}


class ScrapeRequest(BaseModel):
    url: str
    project: str | None = None
    max_pages: int = Field(default=20, ge=1, le=100)
    max_depth: int = Field(default=2, ge=0, le=4)
    export_excel: bool = True

    @field_validator("url")
    @classmethod
    def validate_url(cls, v: str) -> str:
        v = (v or "").strip()
        if not (v.startswith("http://") or v.startswith("https://")):
            raise ValueError("URL must start with http:// or https://")
        return v


class ExportExcelRequest(BaseModel):
    project: str


def slugify(text: str, max_len: int = 60) -> str:
    s = re.sub(r"[^a-zA-Z0-9._-]+", "-", (text or "").strip()).strip("-._")
    return (s[:max_len] or "item").lower()


def _is_public_host(hostname: str) -> bool:
    if not hostname or hostname in ("localhost", "127.0.0.1", "::1"):
        return False
    try:
        infos = socket.getaddrinfo(hostname, None)
    except socket.gaierror:
        return False
    if not infos:
        return False
    for _, _, _, _, sockaddr in infos:
        ip_str = sockaddr[0].split("%")[0]
        try:
            ip = ipaddress.ip_address(ip_str)
            if (
                ip.is_private
                or ip.is_loopback
                or ip.is_link_local
                or ip.is_multicast
                or ip.is_reserved
                or ip.is_unspecified
            ):
                return False
        except ValueError:
            return False
    return True


class _PageParser(HTMLParser):
    def __init__(self, base_url: str) -> None:
        super().__init__(convert_charrefs=True)
        self.base_url = base_url
        self._skip_depth = 0
        self._in_title = False
        self._in_heading: str | None = None
        self._heading_buf: list[str] = []
        self.title_parts: list[str] = []
        self.meta_desc: str = ""
        self.headings: list[str] = []
        self.text_parts: list[str] = []
        self.links: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        if tag in ("script", "style", "noscript", "svg"):
            self._skip_depth += 1
            return
        if tag == "title":
            self._in_title = True
        elif tag in ("h1", "h2", "h3"):
            self._in_heading = tag
            self._heading_buf = []
        elif tag == "meta":
            name = attr_map.get("name", "").lower()
            prop = attr_map.get("property", "").lower()
            if name == "description" or prop == "og:description":
                if not self.meta_desc and attr_map.get("content"):
                    self.meta_desc = re.sub(r"\s+", " ", attr_map["content"]).strip()
        elif tag == "a":
            href = attr_map.get("href", "").strip()
            if href and not href.startswith(("javascript:", "mailto:", "tel:", "#")):
                abs_url = urljoin(self.base_url, href).split("#")[0]
                if abs_url.startswith(("http://", "https://")):
                    self.links.append(abs_url)
            elif href.startswith("mailto:"):
                self.text_parts.append(" " + href[7:].split("?")[0] + " ")
            elif href.startswith("tel:"):
                self.text_parts.append(" " + href[4:] + " ")

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in ("script", "style", "noscript", "svg") and self._skip_depth > 0:
            self._skip_depth -= 1
            return
        if tag == "title":
            self._in_title = False
        elif tag in ("h1", "h2", "h3") and self._in_heading == tag:
            h = re.sub(r"\s+", " ", "".join(self._heading_buf)).strip()
            if h:
                self.headings.append(f"{tag.upper()}: {h[:160]}")
            self._in_heading = None
            self._heading_buf = []

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0:
            return
        if self._in_title:
            self.title_parts.append(data)
        if self._in_heading:
            self._heading_buf.append(data)
        clean = re.sub(r"\s+", " ", data).strip()
        if clean:
            self.text_parts.append(clean)


def _decode_cfemails(raw_html: str) -> list[str]:
    decoded: list[str] = []
    for hx in re.findall(r'data-cfemail=["\']([0-9a-fA-F]{4,})["\']', raw_html or ""):
        try:
            key = int(hx[:2], 16)
            val = "".join(chr(int(hx[i:i+2], 16) ^ key) for i in range(2, len(hx), 2))
            if "@" in val:
                decoded.append(val.strip())
        except Exception:
            continue
    return decoded


def extract_page_data(url: str, html: str) -> dict[str, Any]:
    parser = _PageParser(url)
    parser.feed(html)
    parser.close()

    full_text = re.sub(r"\s+", " ", " ".join(parser.text_parts)).strip()
    title = re.sub(r"\s+", " ", "".join(parser.title_parts)).strip()[:240]

    raw_emails = set(EMAIL_RE.findall(full_text)) | set(_decode_cfemails(html))
    emails = sorted(
        {
            e.lower()
            for e in raw_emails
            if not e.lower().endswith(IGNORED_EMAIL_EXTS)
            and "example.com" not in e.lower()
        }
    )

    phones = []
    seen_digits: set[str] = set()
    for match in PHONE_RE.findall(full_text):
        digits = re.sub(r"\D", "", match)
        if 8 <= len(digits) <= 15 and digits not in seen_digits:
            seen_digits.add(digits)
            phones.append(re.sub(r"\s+", " ", match).strip())

    return {
        "url": url,
        "title": title or url,
        "meta_description": parser.meta_desc[:400],
        "headings": parser.headings[:20],
        "emails": emails[:30],
        "phones": phones[:20],
        "links": list(dict.fromkeys(parser.links)),
        "summary": full_text[:1800],
    }


async def crawl_website(
    start_url: str,
    max_pages: int = 20,
    max_depth: int = 2,
    transport: httpx.AsyncBaseTransport | None = None,
    allow_private_for_test: bool = False,
) -> dict[str, Any]:
    parsed_start = urlparse(start_url)
    root_host = (parsed_start.hostname or "").lower()
    if not allow_private_for_test and not _is_public_host(root_host):
        raise ValueError(f"Blocked non-public or unresolvable host: {root_host}")

    visited: set[str] = set()
    queue: deque[tuple[str, int]] = deque([(start_url.split("#")[0], 0)])
    pages: list[dict[str, Any]] = []
    external_links: dict[str, set[str]] = {}
    errors: list[dict[str, str]] = []

    headers = {"User-Agent": "Mozilla/5.0 CSI-Backend-Researcher/2.0"}
    client_kwargs: dict[str, Any] = {
        "timeout": 15.0,
        "follow_redirects": True,
        "headers": headers,
    }
    if transport is not None:
        client_kwargs["transport"] = transport

    async with httpx.AsyncClient(**client_kwargs) as client:
        while queue and len(pages) < max_pages:
            cur_url, depth = queue.popleft()
            norm_url = cur_url.rstrip("/") if cur_url.count("/") > 2 else cur_url
            if norm_url in visited:
                continue
            visited.add(norm_url)

            cur_host = (urlparse(cur_url).hostname or "").lower()
            if not allow_private_for_test and not _is_public_host(cur_host):
                continue

            resp = None
            last_err = ""
            for attempt in range(2):
                try:
                    resp = await client.get(cur_url)
                    if resp.status_code < 400:
                        break
                    last_err = f"HTTP {resp.status_code}"
                    if 400 <= resp.status_code < 500:
                        break
                except Exception as exc:
                    last_err = str(exc)
                await asyncio.sleep(0.3 * (attempt + 1))

            if resp is None or resp.status_code >= 400:
                errors.append({"url": cur_url, "error": last_err or "request failed"})
                continue

            ctype = resp.headers.get("content-type", "").lower()
            if "text/html" not in ctype and "application/xhtml" not in ctype:
                continue

            final_host = (urlparse(str(resp.url)).hostname or "").lower()
            if not allow_private_for_test and not _is_public_host(final_host):
                continue

            pdata = extract_page_data(str(resp.url), resp.text[:1_500_000])
            pdata["depth"] = depth
            pages.append(pdata)

            for link in pdata["links"]:
                lhost = (urlparse(link).hostname or "").lower()
                if lhost == root_host or lhost.endswith("." + root_host):
                    if depth < max_depth:
                        lnorm = link.rstrip("/") if link.count("/") > 2 else link
                        if lnorm not in visited:
                            queue.append((link, depth + 1))
                elif lhost:
                    external_links.setdefault(lhost, set()).add(link)

    all_emails: dict[str, list[str]] = {}
    all_phones: dict[str, list[str]] = {}
    social_links: dict[str, list[str]] = {}

    for p in pages:
        for em in p["emails"]:
            all_emails.setdefault(em, []).append(p["url"])
        for ph in p["phones"]:
            all_phones.setdefault(ph, []).append(p["url"])

    for dom, urls in external_links.items():
        for shost, label in SOCIAL_HOSTS.items():
            if dom == shost or dom.endswith("." + shost):
                social_links.setdefault(label, []).extend(sorted(urls)[:5])

    return {
        "root_url": start_url,
        "root_host": root_host,
        "crawled_at": datetime.now(timezone.utc).isoformat(),
        "pages_crawled": len(pages),
        "errors": errors,
        "pages": pages,
        "emails": all_emails,
        "phones": all_phones,
        "external_domains": {k: sorted(v)[:10] for k, v in sorted(external_links.items())},
        "social_links": social_links,
    }


def _safe_note_name(raw: str, max_len: int = 70) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|#^\[\]]+', "-", (raw or "").strip()).strip("-. ")
    return cleaned[:max_len] or "note"


def build_obsidian_vault(
    dataset: dict[str, Any],
    project_name: str,
    obsidian_root: Path | None = None,
) -> dict[str, Any]:
    root = obsidian_root or OBSIDIAN_ROOT
    proj_slug = slugify(project_name)
    vault_dir = root / f"Research_{proj_slug}"

    pages_dir = vault_dir / "Pages"
    emails_dir = vault_dir / "Entities" / "Emails"
    phones_dir = vault_dir / "Entities" / "Phones"
    domains_dir = vault_dir / "Entities" / "Domains"
    dot_obs = vault_dir / ".obsidian"
    for d in (pages_dir, emails_dir, phones_dir, domains_dir, dot_obs):
        d.mkdir(parents=True, exist_ok=True)

    # Pre-configure Obsidian Graph View colors for clear Knowledge Globe visualization
    graph_cfg = {
        "collapse-filter": False,
        "search": "",
        "showTags": True,
        "showAttachments": False,
        "hideUnresolved": False,
        "showOrphans": False,
        "colorGroups": [
            {"query": "file:00_Knowledge_Hub", "color": {"a": 1, "rgb": 16750848}},
            {"query": "path:Pages", "color": {"a": 1, "rgb": 3899135}},
            {"query": "path:Entities/Emails", "color": {"a": 1, "rgb": 5025616}},
            {"query": "path:Entities/Phones", "color": {"a": 1, "rgb": 15905331}},
            {"query": "path:Entities/Domains", "color": {"a": 1, "rgb": 11626751}},
        ],
    }
    (dot_obs / "graph.json").write_text(json.dumps(graph_cfg, indent=2), encoding="utf-8")

    # Save structured JSON dataset inside vault for repeatable Excel exports
    (vault_dir / "dataset.json").write_text(json.dumps(dataset, indent=2), encoding="utf-8")

    page_wikis: list[str] = []
    for idx, p in enumerate(dataset.get("pages", []), start=1):
        p_note = _safe_note_name(f"{idx:02d}_{slugify(p['title'], 45)}")
        page_wikis.append(f"[[Pages/{p_note}|{p['title']}]]")

        em_links = [f"[[Entities/Emails/{_safe_note_name(em)}|{em}]]" for em in p.get("emails", [])]
        ph_links = [f"[[Entities/Phones/{_safe_note_name(ph)}|{ph}]]" for ph in p.get("phones", [])]
        headings_md = "\n".join(f"- {h}" for h in p.get("headings", [])) or "- None"

        md = (
            f"---\n"
            f"project: \"{proj_slug}\"\n"
            f"url: \"{p['url']}\"\n"
            f"depth: {p.get('depth', 0)}\n"
            f"crawled_at: \"{dataset['crawled_at']}\"\n"
            f"tags: [research, {proj_slug}, page]\n"
            f"---\n\n"
            f"# {p['title']}\n\n"
            f"- **Hub:** [[00_Knowledge_Hub]]\n"
            f"- **URL:** {p['url']}\n"
            f"- **Meta:** {p.get('meta_description') or 'N/A'}\n\n"
            f"## Extracted Contacts\n"
            f"- **Emails:** {', '.join(em_links) if em_links else 'None'}\n"
            f"- **Phones:** {', '.join(ph_links) if ph_links else 'None'}\n\n"
            f"## Headings\n{headings_md}\n\n"
            f"## Content Summary\n{p.get('summary') or 'N/A'}\n"
        )
        (pages_dir / f"{p_note}.md").write_text(md, encoding="utf-8")

    email_wikis: list[str] = []
    for em, src_urls in sorted(dataset.get("emails", {}).items()):
        ename = _safe_note_name(em)
        email_wikis.append(f"[[Entities/Emails/{ename}|{em}]]")
        src_md = "\n".join(f"- {u}" for u in dict.fromkeys(src_urls))
        (emails_dir / f"{ename}.md").write_text(
            f"---\ntype: email\nvalue: \"{em}\"\nproject: \"{proj_slug}\"\ntags: [entity, email, {proj_slug}]\n---\n\n"
            f"# {em}\n\n- **Hub:** [[00_Knowledge_Hub]]\n\n## Found On Pages\n{src_md}\n",
            encoding="utf-8",
        )

    phone_wikis: list[str] = []
    for ph, src_urls in sorted(dataset.get("phones", {}).items()):
        pname = _safe_note_name(ph)
        phone_wikis.append(f"[[Entities/Phones/{pname}|{ph}]]")
        src_md = "\n".join(f"- {u}" for u in dict.fromkeys(src_urls))
        (phones_dir / f"{pname}.md").write_text(
            f"---\ntype: phone\nvalue: \"{ph}\"\nproject: \"{proj_slug}\"\ntags: [entity, phone, {proj_slug}]\n---\n\n"
            f"# {ph}\n\n- **Hub:** [[00_Knowledge_Hub]]\n\n## Found On Pages\n{src_md}\n",
            encoding="utf-8",
        )

    domain_wikis: list[str] = []
    for dom, urls in sorted(dataset.get("external_domains", {}).items()):
        dname = _safe_note_name(dom)
        domain_wikis.append(f"[[Entities/Domains/{dname}|{dom}]]")
        url_md = "\n".join(f"- {u}" for u in urls)
        (domains_dir / f"{dname}.md").write_text(
            f"---\ntype: external_domain\ndomain: \"{dom}\"\nproject: \"{proj_slug}\"\ntags: [entity, domain, {proj_slug}]\n---\n\n"
            f"# {dom}\n\n- **Hub:** [[00_Knowledge_Hub]]\n\n## Referenced Links\n{url_md}\n",
            encoding="utf-8",
        )

    hub_md = (
        f"---\n"
        f"project: \"{proj_slug}\"\n"
        f"root_url: \"{dataset['root_url']}\"\n"
        f"crawled_at: \"{dataset['crawled_at']}\"\n"
        f"pages_crawled: {dataset['pages_crawled']}\n"
        f"tags: [hub, knowledge-globe, {proj_slug}]\n"
        f"---\n\n"
        f"# Knowledge Hub — {dataset['root_host']}\n\n"
        f"- **Source URL:** {dataset['root_url']}\n"
        f"- **Pages Crawled:** {dataset['pages_crawled']}\n"
        f"- **Unique Emails:** {len(email_wikis)}\n"
        f"- **Unique Phones:** {len(phone_wikis)}\n"
        f"- **External Domains:** {len(domain_wikis)}\n\n"
        f"## Crawled Pages\n" + ("\n".join(f"- {w}" for w in page_wikis) or "- None") + "\n\n"
        f"## Emails\n" + ("\n".join(f"- {w}" for w in email_wikis) or "- None") + "\n\n"
        f"## Phones\n" + ("\n".join(f"- {w}" for w in phone_wikis) or "- None") + "\n\n"
        f"## External Domains\n" + ("\n".join(f"- {w}" for w in domain_wikis) or "- None") + "\n"
    )
    (vault_dir / "00_Knowledge_Hub.md").write_text(hub_md, encoding="utf-8")

    return {
        "project": proj_slug,
        "vault_dir": str(vault_dir),
        "hub_note": str(vault_dir / "00_Knowledge_Hub.md"),
        "notes_created": len(page_wikis) + len(email_wikis) + len(phone_wikis) + len(domain_wikis) + 1,
    }


def _style_sheet(ws: Any, headers: list[str], rows: list[list[Any]]) -> None:
    header_fill = PatternFill(start_color="1F4E78", end_color="1F4E78", fill_type="solid")
    header_font = Font(bold=True, color="FFFFFF")
    ws.append(headers)
    for col_idx in range(1, len(headers) + 1):
        cell = ws.cell(row=1, column=col_idx)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="left", vertical="center")
    for row in rows:
        ws.append(row)
    ws.freeze_panes = "A2"
    for col_idx in range(1, len(headers) + 1):
        max_len = max(
            [len(str(ws.cell(row=r, column=col_idx).value or "")) for r in range(1, ws.max_row + 1)],
            default=10,
        )
        ws.column_dimensions[get_column_letter(col_idx)].width = min(max(max_len + 3, 12), 60)


def export_project_to_excel(
    project_name: str,
    obsidian_root: Path | None = None,
    exports_root: Path | None = None,
) -> dict[str, Any]:
    obs_root = obsidian_root or OBSIDIAN_ROOT
    exp_root = exports_root or EXPORTS_ROOT
    proj_slug = slugify(project_name)
    dataset_path = obs_root / f"Research_{proj_slug}" / "dataset.json"
    if not dataset_path.exists():
        raise FileNotFoundError(f"Research dataset not found for project '{proj_slug}' at {dataset_path}")

    dataset = json.loads(dataset_path.read_text(encoding="utf-8"))
    exp_root.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")[:19]
    xlsx_path = exp_root / f"{proj_slug}_{ts}.xlsx"

    wb = Workbook()

    # 1. Summary sheet
    ws_sum = wb.active
    ws_sum.title = "Summary"
    _style_sheet(
        ws_sum,
        ["Metric", "Value"],
        [
            ["Project", proj_slug],
            ["Root URL", dataset.get("root_url", "")],
            ["Root Host", dataset.get("root_host", "")],
            ["Crawled At (UTC)", dataset.get("crawled_at", "")],
            ["Pages Crawled", dataset.get("pages_crawled", 0)],
            ["Unique Emails", len(dataset.get("emails", {}))],
            ["Unique Phones", len(dataset.get("phones", {}))],
            ["External Domains", len(dataset.get("external_domains", {}))],
            ["Crawl Errors", len(dataset.get("errors", []))],
        ],
    )

    # 2. Pages sheet
    ws_pages = wb.create_sheet("Pages")
    page_rows = [
        [
            p.get("url", ""),
            p.get("depth", 0),
            p.get("title", ""),
            p.get("meta_description", ""),
            " | ".join(p.get("headings", [])[:8]),
            ", ".join(p.get("emails", [])),
            ", ".join(p.get("phones", [])),
            p.get("summary", "")[:1000],
        ]
        for p in dataset.get("pages", [])
    ]
    _style_sheet(
        ws_pages,
        ["URL", "Depth", "Title", "Meta Description", "Headings", "Emails", "Phones", "Summary"],
        page_rows,
    )

    # 3. Contacts sheet
    ws_contacts = wb.create_sheet("Contacts")
    contact_rows: list[list[Any]] = []
    for em, urls in sorted(dataset.get("emails", {}).items()):
        contact_rows.append(["Email", em, len(urls), ", ".join(dict.fromkeys(urls))])
    for ph, urls in sorted(dataset.get("phones", {}).items()):
        contact_rows.append(["Phone", ph, len(urls), ", ".join(dict.fromkeys(urls))])
    _style_sheet(ws_contacts, ["Type", "Value", "Occurrences", "Found On Pages"], contact_rows)

    # 4. External_Links sheet
    ws_ext = wb.create_sheet("External_Links")
    ext_rows = [
        [dom, u]
        for dom, urls in sorted(dataset.get("external_domains", {}).items())
        for u in urls
    ]
    _style_sheet(ws_ext, ["Domain", "URL"], ext_rows)

    wb.save(xlsx_path)
    return {
        "status": "exported",
        "project": proj_slug,
        "excel_path": str(xlsx_path),
        "size_bytes": xlsx_path.stat().st_size,
        "sheets": ["Summary", "Pages", "Contacts", "External_Links"],
    }


async def run_research_pipeline(
    req: ScrapeRequest,
    obsidian_root: Path | None = None,
    exports_root: Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    allow_private_for_test: bool = False,
) -> dict[str, Any]:
    parsed = urlparse(req.url)
    proj_name = req.project or (parsed.hostname or "site").replace("www.", "")
    dataset = await crawl_website(
        req.url,
        max_pages=req.max_pages,
        max_depth=req.max_depth,
        transport=transport,
        allow_private_for_test=allow_private_for_test,
    )
    vault_info = build_obsidian_vault(dataset, proj_name, obsidian_root=obsidian_root)
    export_info = (
        export_project_to_excel(proj_name, obsidian_root=obsidian_root, exports_root=exports_root)
        if req.export_excel
        else None
    )
    return {
        "status": "completed",
        "project": vault_info["project"],
        "pages_crawled": dataset["pages_crawled"],
        "unique_emails": len(dataset["emails"]),
        "unique_phones": len(dataset["phones"]),
        "external_domains": len(dataset["external_domains"]),
        "errors_count": len(dataset["errors"]),
        "obsidian": vault_info,
        "excel": export_info,
    }


def list_research_projects(
    obsidian_root: Path | None = None,
    exports_root: Path | None = None,
) -> dict[str, Any]:
    obs_root = obsidian_root or OBSIDIAN_ROOT
    exp_root = exports_root or EXPORTS_ROOT
    projects = []
    if obs_root.exists():
        for d in sorted(obs_root.iterdir()):
            if d.is_dir() and d.name.startswith("Research_"):
                ds_file = d / "dataset.json"
                meta: dict[str, Any] = {"project": d.name.removeprefix("Research_"), "vault_dir": str(d)}
                if ds_file.exists():
                    try:
                        ds = json.loads(ds_file.read_text(encoding="utf-8"))
                        meta.update(
                            {
                                "root_url": ds.get("root_url"),
                                "crawled_at": ds.get("crawled_at"),
                                "pages_crawled": ds.get("pages_crawled"),
                                "unique_emails": len(ds.get("emails", {})),
                                "unique_phones": len(ds.get("phones", {})),
                            }
                        )
                    except Exception:
                        pass
                projects.append(meta)
    exports = []
    if exp_root.exists():
        for f in sorted(exp_root.glob("*.xlsx"), key=lambda p: p.stat().st_mtime, reverse=True):
            exports.append({"file": f.name, "path": str(f), "size_bytes": f.stat().st_size})
    return {"projects": projects, "exports": exports}
