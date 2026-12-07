"""JobRadar powerhouse local job scraper, discovery engine, AI matcher, and SQLite store."""

from __future__ import annotations

import asyncio
from html.parser import HTMLParser
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse
import xml.etree.ElementTree as ET

import httpx

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("jobradar")

ROOT = Path(__file__).parent
PROFILE_PATH = ROOT / "profile.json"
COMPANIES_PATH = ROOT / "companies.json"
DB_PATH = ROOT / "jobradar.db"

STATUSES = ("New", "Applied", "Interview", "Offer", "Rejected", "Skipped", "Withdrawn")
ADAPTERS = ("greenhouse", "lever", "ashby", "smartrecruiters", "workday", "web")

EXTRA_SKILLS = (
    "AWS", "Azure", "GCP", "PostgreSQL", "Redis", "Kubernetes", "React",
    "Java", "JavaScript", "TypeScript", "Spark", "Hadoop", "Tableau", "DAX",
    "TensorFlow", "PyTorch", "Snowflake", "Databricks", "C++", "Go", "C#",
    "SIEM", "Splunk", "ETL",
)

CASE_SENSITIVE_SKILLS = {"Go", "C", "R"}

SENIORITY_RE = re.compile(
    r"\b(?:senior|sr\.?|principal|staff|lead|manager|director|architect|vp|head\s+of|chief|iii|iv)\b",
    re.I,
)
INDIA_LOC_RE = re.compile(
    r"\b(?:india|bengaluru|bangalore|hyderabad|pune|mumbai|chennai|delhi|ncr|"
    r"noida|gurugram|gurgaon|kolkata|ahmedabad|kochi|coimbatore|mysore|mysuru|"
    r"trivandrum|thiruvananthapuram|jaipur|indore)\b",
    re.I,
)
EXP_RANGE_RE = re.compile(
    r"(?:experience|exp\.?|minimum|min\.?|at\s+least|require[sd]?|with)?\s*"
    r"(\d{1,2})\s*(?:[-–to]+\s*(\d{1,2})|\+)?\s*\+?\s*years?"
    r"(?:\s+of\s+(?:relevant\s+|work\s+|industry\s+|software\s+)?experience)?",
    re.I,
)
COMPANY_AGE_RE = re.compile(r"\b\d+\s+years?\s+(?:in\s+business|of\s+history|old|strong|legacy)\b", re.I)

CLIENT = httpx.Client(
    timeout=25.0,
    follow_redirects=True,
    headers={"User-Agent": "JobRadarLocal/3.0"},
)


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._parts: list[str] = []

    def handle_data(self, data: str) -> None:
        if data:
            self._parts.append(data)

    def text(self) -> str:
        return " ".join(" ".join(self._parts).split())


class _LinkExtractor(HTMLParser):
    """Extract (href, text) pairs from anchor tags."""

    def __init__(self) -> None:
        super().__init__()
        self.links: list[tuple[str, str]] = []
        self._href: str | None = None
        self._buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "a":
            self._href = dict(attrs).get("href")
            self._buf = []

    def handle_data(self, data: str) -> None:
        if self._href is not None and data:
            self._buf.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "a" and self._href is not None:
            text = " ".join("".join(self._buf).split())
            self.links.append((self._href, text))
            self._href = None
            self._buf = []


def strip_html(raw: str) -> str:
    """Extract plain text from HTML without external dependencies."""
    if not raw or "<" not in raw:
        return " ".join((raw or "").split())
    parser = _TextExtractor()
    parser.feed(raw)
    parser.close()
    return parser.text()


def now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def load_profile(path: Path = PROFILE_PATH) -> dict[str, Any]:
    """Load profile configuration from JSON."""
    return json.loads(path.read_text(encoding="utf-8"))


def safe_url(url: str) -> bool:
    """Allow only HTTPS URLs with a valid hostname."""
    if not isinstance(url, str):
        return False
    parsed = urlparse(url.strip())
    return parsed.scheme == "https" and bool(parsed.hostname)


def has(text: str, term: str) -> bool:
    """Match a skill or role term with safe token boundaries (handles C++, C#, Go)."""
    if not text or not term:
        return False
    flags = 0 if term in CASE_SENSITIVE_SKILLS else re.I
    end_boundary = r"(?![A-Za-z0-9_])" if term[-1].isalnum() or term[-1] == "_" else r"(?![A-Za-z_])"
    pattern = r"(?<![A-Za-z0-9_])" + re.escape(term) + end_boundary
    return bool(re.search(pattern, text, flags))


def extract_min_years(desc: str) -> tuple[int | None, list[int]]:
    """Extract stated minimum required years of experience, ignoring company-age phrases."""
    cleaned = COMPANY_AGE_RE.sub(" ", desc)
    mins: list[int] = []
    for m in EXP_RANGE_RE.finditer(cleaned):
        val = int(m.group(1))
        if val <= 20:
            mins.append(val)
    if not mins:
        return None, []
    return min(mins), mins


def make_job_id(adapter: str, board: str, source: str) -> str:
    """Create a deterministic, case-normalized job ID."""
    raw = f"{adapter.strip().lower()}:{board.strip().lower()}:{source.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def init_db(db_path: Path = DB_PATH) -> sqlite3.Connection:
    """Initialize SQLite database and migrate new columns cleanly."""
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.executescript(
        f"""
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            company TEXT NOT NULL,
            title TEXT NOT NULL,
            url TEXT NOT NULL,
            location TEXT DEFAULT '',
            posted TEXT DEFAULT '',
            experience TEXT DEFAULT '',
            skills TEXT DEFAULT '',
            missing TEXT DEFAULT '',
            score INTEGER NOT NULL DEFAULT 0,
            eligibility TEXT DEFAULT '',
            description TEXT DEFAULT '',
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL,
            notified INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'New'
                CHECK (status IN {STATUSES}),
            employment TEXT DEFAULT '',
            salary TEXT DEFAULT '',
            source_type TEXT DEFAULT 'ATS',
            ai_reason TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS companies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            adapter TEXT NOT NULL DEFAULT '',
            board TEXT NOT NULL DEFAULT '',
            enabled INTEGER NOT NULL DEFAULT 0,
            last_result TEXT DEFAULT '',
            updated_at TEXT DEFAULT '',
            etag TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_at TEXT NOT NULL,
            company TEXT NOT NULL,
            result TEXT NOT NULL
        );
        """
    )
    # Safe migrations for existing DBs created by v2
    job_cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    if "source_type" not in job_cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN source_type TEXT DEFAULT 'ATS'")
    if "ai_reason" not in job_cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN ai_reason TEXT DEFAULT ''")
    comp_cols = {r[1] for r in conn.execute("PRAGMA table_info(companies)").fetchall()}
    if "etag" not in comp_cols:
        conn.execute("ALTER TABLE companies ADD COLUMN etag TEXT DEFAULT ''")
    conn.commit()
    return conn


def seed_companies(conn: sqlite3.Connection, path: Path = COMPANIES_PATH) -> None:
    """Seed companies table once from companies.json."""
    existing_count = conn.execute("SELECT COUNT(*) FROM companies").fetchone()[0]
    if existing_count > 0 or not path.exists():
        return
    raw = json.loads(path.read_text(encoding="utf-8"))
    rows = []
    for item in raw:
        if isinstance(item, str) and item.strip():
            rows.append((item.strip(), "", "", 0, "Needs configuration", now_iso()))
        elif isinstance(item, dict) and item.get("name"):
            rows.append((
                str(item["name"]).strip(),
                str(item.get("adapter", "")).strip().lower(),
                str(item.get("board", "")).strip(),
                1 if item.get("enabled") else 0,
                "Seeded",
                now_iso(),
            ))
    if rows:
        conn.executemany(
            "INSERT OR IGNORE INTO companies (name, adapter, board, enabled, last_result, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.commit()


def _extract_jsonld_jobs(html: str, base_url: str) -> list[dict[str, str]]:
    """Extract Schema.org JobPosting objects from JSON-LD script tags."""
    out: list[dict[str, str]] = []
    for raw in re.findall(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', html, re.I | re.S):
        try:
            data = json.loads(raw.strip())
        except Exception:
            continue
        items = data if isinstance(data, list) else data.get("@graph", [data]) if isinstance(data, dict) else []
        for item in items:
            if not isinstance(item, dict):
                continue
            types = item.get("@type", "")
            if types != "JobPosting" and "JobPosting" not in (types if isinstance(types, list) else []):
                continue
            loc_obj = item.get("jobLocation") or {}
            if isinstance(loc_obj, list):
                loc_obj = loc_obj[0] if loc_obj else {}
            addr = (loc_obj.get("address") or {}) if isinstance(loc_obj, dict) else {}
            loc = ", ".join(str(p) for p in (addr.get("addressLocality"), addr.get("addressRegion"), addr.get("addressCountry")) if p)
            url = urljoin(base_url, str(item.get("url") or base_url))
            ident = item.get("identifier")
            src = ident.get("value") if isinstance(ident, dict) else (ident or url)
            out.append(
                {
                    "source": str(src),
                    "title": str(item.get("title") or "").strip(),
                    "url": url,
                    "location": loc,
                    "description": str(item.get("description") or ""),
                    "posted": str(item.get("datePosted") or "").strip(),
                }
            )
    return out


def _extract_sitemap_urls(xml_text: str) -> list[str]:
    """Extract job-like URLs from a sitemap.xml document."""
    urls: list[str] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return urls
    for elem in root.iter():
        if elem.tag.endswith("loc") and elem.text:
            u = elem.text.strip()
            if safe_url(u) and re.search(r"/(?:job|jobs|career|careers|position|opening|role)s?/", u, re.I):
                urls.append(u)
    return urls[:50]


def request_with_retry(method: str, url: str, client: httpx.Client = CLIENT, **kw: Any) -> httpx.Response:
    """Synchronous HTTP request with bounded retries on 429/5xx."""
    for attempt in range(3):
        try:
            resp = client.request(method, url, **kw)
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = resp.headers.get("Retry-After")
                delay = int(retry_after) if (retry_after and retry_after.isdigit()) else 2 ** attempt
                time.sleep(min(30, delay))
                continue
            if resp.status_code != 304:
                resp.raise_for_status()
            return resp
        except httpx.TransportError:
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
    raise RuntimeError("Remote service unavailable")


async def async_request(
    client: httpx.AsyncClient, method: str, url: str, **kw: Any
) -> httpx.Response:
    """Async HTTP request with bounded retries on 429/5xx."""
    for attempt in range(3):
        try:
            resp = await client.request(method, url, **kw)
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = resp.headers.get("Retry-After")
                delay = int(retry_after) if (retry_after and retry_after.isdigit()) else 2 ** attempt
                await asyncio.sleep(min(20, delay))
                continue
            if resp.status_code != 304:
                resp.raise_for_status()
            return resp
        except httpx.TransportError:
            if attempt == 2:
                raise
            await asyncio.sleep(2 ** attempt)
    raise RuntimeError("Remote service unavailable")


def scrape(adapter: str, board: str, client: httpx.Client = CLIENT) -> list[dict[str, str]]:
    """Synchronous scrape entrypoint (preserved for tests and single-board calls)."""
    adapter = adapter.strip().lower()
    board = board.strip()
    if adapter not in ("workday", "web") and not re.fullmatch(r"[A-Za-z0-9_-]+", board):
        raise ValueError("Invalid board identifier")

    if adapter == "greenhouse":
        data = request_with_retry(
            "GET", f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs",
            client=client, params={"content": "true"},
        ).json()
        return [
            {
                "source": str(j.get("id") or ""),
                "title": (j.get("title") or "").strip(),
                "url": (j.get("absolute_url") or "").strip(),
                "location": ((j.get("location") or {}).get("name") or "").strip(),
                "description": j.get("content") or "",
                "posted": (j.get("updated_at") or j.get("first_published") or "").strip(),
            }
            for j in (data.get("jobs") or [])
        ]

    if adapter == "lever":
        out: list[dict[str, str]] = []
        for skip in range(0, 10000, 100):
            rows = request_with_retry(
                "GET", f"https://api.lever.co/v0/postings/{board}",
                client=client, params={"mode": "json", "limit": 100, "skip": skip},
            ).json()
            if not isinstance(rows, list):
                break
            for j in rows:
                lists_text = " ".join((x.get("content") or "") for x in (j.get("lists") or []) if isinstance(x, dict))
                created = j.get("createdAt")
                posted = (
                    datetime.fromtimestamp(created / 1000, tz=timezone.utc).date().isoformat()
                    if isinstance(created, (int, float))
                    else ""
                )
                out.append(
                    {
                        "source": str(j.get("id") or ""),
                        "title": (j.get("text") or "").strip(),
                        "url": (j.get("hostedUrl") or "").strip(),
                        "location": ((j.get("categories") or {}).get("location") or "").strip(),
                        "description": f"{j.get('descriptionPlain') or ''} {lists_text}".strip(),
                        "posted": posted,
                    }
                )
            if len(rows) < 100:
                return out
        return out

    if adapter == "ashby":
        data = request_with_retry(
            "GET", f"https://api.ashbyhq.com/posting-api/job-board/{board}", client=client,
        ).json()
        return [
            {
                "source": str(j.get("id") or j.get("jobUrl") or ""),
                "title": (j.get("title") or "").strip(),
                "url": (j.get("jobUrl") or "").strip(),
                "location": (j.get("location") or "").strip(),
                "description": j.get("descriptionPlain") or "",
                "posted": (j.get("publishedAt") or "").strip(),
            }
            for j in (data.get("jobs") or [])
        ]

    if adapter == "web":
        if not safe_url(board):
            raise ValueError("Generic web adapter requires a valid https:// URL")
        html = request_with_retry("GET", board, client=client).text
        jsonld = _extract_jsonld_jobs(html, board)
        if jsonld:
            return jsonld
        return _parse_web_links(html, board, client=client)

    raise ValueError(f"Use async_scrape for adapter: {adapter}" if adapter in ("smartrecruiters", "workday") else f"Unsupported adapter: {adapter}")


def _parse_web_links(html: str, base_url: str, client: httpx.Client = CLIENT) -> list[dict[str, str]]:
    """Extract job links from HTML page and fetch detail text."""
    parser = _LinkExtractor()
    parser.feed(html)
    parser.close()
    seen: set[str] = set()
    out: list[dict[str, str]] = []
    for href, text in parser.links:
        full_url = urljoin(base_url, href)
        if not safe_url(full_url) or full_url in seen or len(text) < 4:
            continue
        if not re.search(r"/(?:job|jobs|career|careers|position|opening|role)s?/", full_url, re.I):
            continue
        seen.add(full_url)
        desc = ""
        if not SENIORITY_RE.search(text):
            try:
                desc = request_with_retry("GET", full_url, client=client).text[:50000]
            except Exception:
                desc = ""
        out.append(
            {
                "source": full_url,
                "title": text[:300],
                "url": full_url,
                "location": "India" if INDIA_LOC_RE.search(text + " " + desc[:2000]) else "",
                "description": desc,
                "posted": "",
            }
        )
        if len(out) >= 40:
            break
    return out


async def async_scrape(
    adapter: str, board: str, client: httpx.AsyncClient, etag: str = ""
) -> tuple[list[dict[str, str]] | None, str]:
    """Async scrape supporting ETag 304 caching across all 6 adapters."""
    adapter = adapter.strip().lower()
    board = board.strip()
    if adapter not in ("workday", "web") and not re.fullmatch(r"[A-Za-z0-9_-]+", board):
        raise ValueError("Invalid board identifier")

    headers = {"If-None-Match": etag} if etag else {}

    if adapter == "greenhouse":
        resp = await async_request(
            client, "GET", f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs",
            params={"content": "true"}, headers=headers,
        )
        if resp.status_code == 304:
            return None, etag
        new_etag = resp.headers.get("ETag", "")
        rows = (resp.json().get("jobs") or [])
        return [
            {
                "source": str(j.get("id") or ""),
                "title": (j.get("title") or "").strip(),
                "url": (j.get("absolute_url") or "").strip(),
                "location": ((j.get("location") or {}).get("name") or "").strip(),
                "description": j.get("content") or "",
                "posted": (j.get("updated_at") or j.get("first_published") or "").strip(),
            }
            for j in rows
        ], new_etag

    if adapter == "lever":
        out: list[dict[str, str]] = []
        new_etag = ""
        for skip in range(0, 10000, 100):
            resp = await async_request(
                client, "GET", f"https://api.lever.co/v0/postings/{board}",
                params={"mode": "json", "limit": 100, "skip": skip},
                headers=headers if skip == 0 else {},
            )
            if skip == 0 and resp.status_code == 304:
                return None, etag
            if skip == 0:
                new_etag = resp.headers.get("ETag", "")
            rows = resp.json()
            if not isinstance(rows, list):
                break
            for j in rows:
                lists_text = " ".join((x.get("content") or "") for x in (j.get("lists") or []) if isinstance(x, dict))
                created = j.get("createdAt")
                posted = (
                    datetime.fromtimestamp(created / 1000, tz=timezone.utc).date().isoformat()
                    if isinstance(created, (int, float))
                    else ""
                )
                out.append(
                    {
                        "source": str(j.get("id") or ""),
                        "title": (j.get("text") or "").strip(),
                        "url": (j.get("hostedUrl") or "").strip(),
                        "location": ((j.get("categories") or {}).get("location") or "").strip(),
                        "description": f"{j.get('descriptionPlain') or ''} {lists_text}".strip(),
                        "posted": posted,
                    }
                )
            if len(rows) < 100:
                return out, new_etag
        return out, new_etag

    if adapter == "ashby":
        resp = await async_request(
            client, "GET", f"https://api.ashbyhq.com/posting-api/job-board/{board}", headers=headers,
        )
        if resp.status_code == 304:
            return None, etag
        new_etag = resp.headers.get("ETag", "")
        rows = (resp.json().get("jobs") or [])
        return [
            {
                "source": str(j.get("id") or j.get("jobUrl") or ""),
                "title": (j.get("title") or "").strip(),
                "url": (j.get("jobUrl") or "").strip(),
                "location": (j.get("location") or "").strip(),
                "description": j.get("descriptionPlain") or "",
                "posted": (j.get("publishedAt") or "").strip(),
            }
            for j in rows
        ], new_etag

    if adapter == "smartrecruiters":
        out = []
        for offset in range(0, 1000, 100):
            resp = await async_request(
                client, "GET", f"https://api.smartrecruiters.com/v1/companies/{board}/postings",
                params={"limit": 100, "offset": offset},
            )
            rows = (resp.json().get("content") or [])
            for j in rows:
                pid = str(j.get("id") or "")
                loc_obj = j.get("location") or {}
                loc = ", ".join(p for p in (loc_obj.get("city"), loc_obj.get("region"), loc_obj.get("country")) if p)
                title = (j.get("name") or "").strip()
                desc = ""
                if pid and INDIA_LOC_RE.search(loc) and not SENIORITY_RE.search(title):
                    try:
                        detail = (await async_request(
                            client, "GET", f"https://api.smartrecruiters.com/v1/companies/{board}/postings/{pid}",
                        )).json()
                        sections = ((detail.get("jobAd") or {}).get("sections") or {}).values()
                        desc = " ".join((s.get("text") or "") for s in sections if isinstance(s, dict))
                    except Exception:
                        desc = ""
                out.append(
                    {
                        "source": pid,
                        "title": title,
                        "url": f"https://jobs.smartrecruiters.com/{board}/{pid}" if pid else "",
                        "location": loc,
                        "description": desc,
                        "posted": (j.get("releasedDate") or "").strip(),
                    }
                )
            if len(rows) < 100:
                return out, ""
        return out, ""

    if adapter == "workday":
        parts = board.split("/")
        if len(parts) != 3 or not all(re.fullmatch(r"[A-Za-z0-9_-]+", p) for p in parts):
            raise ValueError("Workday board must be 'tenant/wdX/site'")
        tenant, wd, site = parts
        base = f"https://{tenant}.{wd}.myworkdayjobs.com"
        api_url = f"{base}/wday/cxs/{tenant}/{site}/jobs"
        out = []
        for offset in range(0, 200, 20):
            resp = await async_request(
                client, "POST", api_url,
                json={"appliedFacets": {}, "limit": 20, "offset": offset, "searchText": "India"},
                headers={"Accept": "application/json", "Content-Type": "application/json"},
            )
            rows = (resp.json().get("jobPostings") or [])
            for j in rows:
                ext = (j.get("externalPath") or "").strip()
                title = (j.get("title") or "").strip()
                loc = (j.get("locationsText") or "").strip()
                desc = ""
                if ext and INDIA_LOC_RE.search(loc) and not SENIORITY_RE.search(title):
                    try:
                        detail = (await async_request(
                            client, "GET", f"{base}/wday/cxs/{tenant}/{site}{ext}",
                            headers={"Accept": "application/json"},
                        )).json()
                        desc = ((detail.get("jobPostingInfo") or {}).get("jobDescription") or "")
                    except Exception:
                        desc = ""
                out.append(
                    {
                        "source": ext or title,
                        "title": title,
                        "url": f"{base}/en-US/{site}{ext}" if ext else "",
                        "location": loc,
                        "description": desc,
                        "posted": (j.get("postedOn") or "").strip(),
                    }
                )
            if len(rows) < 20:
                return out, ""
        return out, ""

    if adapter == "web":
        if not safe_url(board):
            raise ValueError("Generic web adapter requires a valid https:// URL")
        resp = await async_request(client, "GET", board, headers=headers)
        if resp.status_code == 304:
            return None, etag
        html = resp.text
        jsonld = _extract_jsonld_jobs(html, board)
        if jsonld:
            return jsonld, resp.headers.get("ETag", "")
        # Try sitemap.xml if HTML has no JSON-LD
        parsed = urlparse(board)
        sitemap_url = f"{parsed.scheme}://{parsed.netloc}/sitemap.xml"
        try:
            sm = await async_request(client, "GET", sitemap_url)
            sm_urls = _extract_sitemap_urls(sm.text)
            if sm_urls:
                out = []
                for u in sm_urls[:25]:
                    try:
                        page_html = (await async_request(client, "GET", u)).text
                        ld = _extract_jsonld_jobs(page_html, u)
                        if ld:
                            out.extend(ld)
                        else:
                            m = re.search(r"<title[^>]*>(.*?)</title>", page_html, re.I | re.S)
                            title = strip_html(m.group(1))[:200] if m else u.rsplit("/", 1)[-1]
                            out.append({
                                "source": u, "title": title, "url": u,
                                "location": "India" if INDIA_LOC_RE.search(page_html[:5000]) else "",
                                "description": page_html[:40000], "posted": "",
                            })
                    except Exception:
                        continue
                if out:
                    return out, resp.headers.get("ETag", "")
        except Exception:
            pass
        # Fall back to HTML anchor extraction
        parser = _LinkExtractor()
        parser.feed(html)
        parser.close()
        seen: set[str] = set()
        out = []
        for href, text in parser.links:
            full_url = urljoin(board, href)
            if not safe_url(full_url) or full_url in seen or len(text) < 4:
                continue
            if not re.search(r"/(?:job|jobs|career|careers|position|opening|role)s?/", full_url, re.I):
                continue
            seen.add(full_url)
            desc = ""
            if not SENIORITY_RE.search(text):
                try:
                    desc = (await async_request(client, "GET", full_url)).text[:50000]
                except Exception:
                    desc = ""
            out.append(
                {
                    "source": full_url,
                    "title": text[:300],
                    "url": full_url,
                    "location": "India" if INDIA_LOC_RE.search(text + " " + desc[:2000]) else "",
                    "description": desc,
                    "posted": "",
                }
            )
            if len(out) >= 30:
                break
        return out, resp.headers.get("ETag", "")

    raise ValueError(f"Unsupported adapter: {adapter}")


def evaluate(job: dict[str, str], profile: dict[str, Any]) -> dict[str, Any] | None:
    """Filter and score a job against the user's profile."""
    title = (job.get("title") or "")[:300]
    loc = (job.get("location") or "")[:200]
    raw_desc = job.get("description") or ""
    desc = strip_html(raw_desc)

    roles = profile.get("roles") or []
    if not any(has(title, r) for r in roles) or SENIORITY_RE.search(title):
        return None
    if not INDIA_LOC_RE.search(loc):
        return None

    min_years, _ = extract_min_years(desc)
    max_allowed = int(profile.get("max_years", 3))
    if min_years is not None and min_years > max_allowed:
        return None

    user_skills = [s.strip() for s in (profile.get("skills") or []) if s and s.strip()]
    catalog = sorted(set(user_skills) | set(EXTRA_SKILLS))
    required = sorted({s for s in catalog if has(desc, s)})
    user_lower = {s.casefold() for s in user_skills}
    matched = [s for s in required if s.casefold() in user_lower]
    missing = [s for s in required if s.casefold() not in user_lower]
    score = round(100 * len(matched) / len(required)) if required else 0

    is_intern = has(title, "intern") or has(title, "internship")
    return {
        "location": loc,
        "description": desc[:30000],
        "experience": f"{min_years}+ years (verify)" if min_years is not None else "Not disclosed",
        "skills": ", ".join(required),
        "missing": ", ".join(missing),
        "score": score,
        "eligibility": "Review experience and degree",
        "employment": "Internship" if is_intern else "Full-time / Not disclosed",
        "salary": "Not disclosed",
    }


def scrape_jobspy(profile: dict[str, Any], limit_per_role: int = 8) -> list[dict[str, Any]]:
    """Query LinkedIn, Indeed, and Naukri via python-jobspy for top profile roles."""
    try:
        from jobspy import scrape_jobs  # type: ignore
    except ImportError:
        return []

    queries = ["Python Developer", "Data Analyst", "AI Engineer", "Backend Engineer"]
    out: list[dict[str, Any]] = []
    for q in queries:
        try:
            df = scrape_jobs(
                site_name=["indeed", "linkedin", "naukri"],
                search_term=q,
                location="India",
                results_wanted=limit_per_role,
                hours_old=72,
                country_indeed="India",
                verbose=0,
            )
            if df is None or df.empty:
                continue
            for _, row in df.iterrows():
                url = str(row.get("job_url") or "").strip()
                title = str(row.get("title") or "").strip()
                company = str(row.get("company") or "").strip()
                loc = str(row.get("location") or "India").strip()
                desc = str(row.get("description") or "")
                site = str(row.get("site") or "jobspy").lower()
                if not safe_url(url) or not title or not company:
                    continue
                info = evaluate({"title": title, "location": loc, "description": desc}, profile)
                if info is None:
                    continue
                ts = now_iso()
                out.append(
                    {
                        "id": make_job_id("jobspy", site, url),
                        "company": company[:120],
                        "title": title[:300],
                        "url": url[:1000],
                        "posted": str(row.get("date_posted") or "")[:64],
                        "first_seen": ts,
                        "last_seen": ts,
                        "source_type": f"JobSpy:{site}",
                        "ai_reason": "",
                        **info,
                    }
                )
        except Exception as exc:
            log.warning("JobSpy query '%s' failed: %s", q, type(exc).__name__)
    return out


async def discover_board(target: str) -> tuple[str, str, str] | None:
    """Auto-discover (name, adapter, board) from a company name or career URL."""
    target = target.strip()
    if not target:
        return None
    async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
        if safe_url(target):
            try:
                resp = await client.get(target)
                html = resp.text
                final_url = str(resp.url)
                patterns = [
                    ("greenhouse", r"boards(?:-api)?\.greenhouse\.io/(?:v1/boards/)?([A-Za-z0-9_-]+)"),
                    ("lever", r"jobs\.lever\.co/([A-Za-z0-9_-]+)"),
                    ("ashby", r"jobs\.ashbyhq\.com/([A-Za-z0-9_-]+)"),
                    ("smartrecruiters", r"jobs\.smartrecruiters\.com/([A-Za-z0-9_-]+)"),
                    ("workday", r"https?://([A-Za-z0-9_-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[^/]+/)?([A-Za-z0-9_-]+)"),
                ]
                for adapter, pat in patterns:
                    m = re.search(pat, final_url + "\n" + html, re.I)
                    if m:
                        board = "/".join(m.groups()) if adapter == "workday" else m.group(1)
                        name = urlparse(target).hostname or board
                        return (name.replace("www.", "").split(".")[0].title(), adapter, board)
                name = (urlparse(target).hostname or "Custom").replace("www.", "").split(".")[0].title()
                return (name, "web", target)
            except Exception:
                return None

        slugs = list(dict.fromkeys([
            re.sub(r"[^a-z0-9]+", "", target.lower()),
            re.sub(r"[^a-z0-9]+", "-", target.lower()).strip("-"),
        ]))
        for slug in slugs:
            if len(slug) < 2:
                continue
            checks = [
                ("greenhouse", f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"),
                ("lever", f"https://api.lever.co/v0/postings/{slug}?mode=json&limit=1"),
                ("ashby", f"https://api.ashbyhq.com/posting-api/job-board/{slug}"),
                ("smartrecruiters", f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?limit=1"),
            ]
            for adapter, url in checks:
                try:
                    r = await client.get(url)
                    if r.status_code == 200:
                        data = r.json()
                        ok = (isinstance(data, dict) and bool(data.get("jobs") or data.get("content"))) or (isinstance(data, list) and len(data) > 0)
                        if ok:
                            return (target.strip(), adapter, slug)
                except Exception:
                    continue
    return None


def ai_enrich_jobs(jobs: list[dict[str, Any]], profile: dict[str, Any]) -> None:
    """Optionally enrich top jobs with Gemini (GEMINI_API_KEY) or Ollama (OLLAMA_MODEL)."""
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    ollama_model = os.environ.get("OLLAMA_MODEL", "").strip()
    if not jobs or (not api_key and not ollama_model):
        return

    skills = ", ".join(profile.get("skills") or [])
    for job in jobs[:10]:
        prompt = (
            f"Candidate skills: {skills}. Max years: {profile.get('max_years', 3)}.\n"
            f"Job: {job['title']} at {job['company']} ({job['location']}).\n"
            f"Description excerpt: {job.get('description', '')[:1200]}\n"
            "In 1 concise sentence (max 25 words), state passability and the top skill/topic to prepare."
        )
        try:
            if api_key:
                from google import genai  # type: ignore
                client = genai.Client(api_key=api_key)
                resp = client.models.generate_content(model="gemini-2.5-flash", contents=prompt)
                job["ai_reason"] = (resp.text or "").strip()[:240]
            elif ollama_model:
                r = CLIENT.post(
                    "http://127.0.0.1:11434/api/generate",
                    json={"model": ollama_model, "prompt": prompt, "stream": False},
                    timeout=15.0,
                )
                job["ai_reason"] = (r.json().get("response") or "").strip()[:240]
        except Exception as exc:
            log.warning("AI enrichment skipped: %s", type(exc).__name__)
            break


def upsert_jobs(conn: sqlite3.Connection, records: list[dict[str, Any]]) -> None:
    """Batch upsert scraped jobs while preserving first_seen, status, and notified."""
    if not records:
        return
    for r in records:
        r.setdefault("source_type", "ATS")
        r.setdefault("ai_reason", "")
    conn.executemany(
        """
        INSERT INTO jobs (
            id, company, title, url, location, posted, experience,
            skills, missing, score, eligibility, description,
            first_seen, last_seen, notified, status, employment, salary,
            source_type, ai_reason
        ) VALUES (
            :id, :company, :title, :url, :location, :posted, :experience,
            :skills, :missing, :score, :eligibility, :description,
            :first_seen, :last_seen, 0, 'New', :employment, :salary,
            :source_type, :ai_reason
        )
        ON CONFLICT(id) DO UPDATE SET
            company = excluded.company,
            title = excluded.title,
            url = excluded.url,
            location = excluded.location,
            posted = CASE WHEN excluded.posted != '' THEN excluded.posted ELSE jobs.posted END,
            experience = excluded.experience,
            skills = excluded.skills,
            missing = excluded.missing,
            score = excluded.score,
            eligibility = excluded.eligibility,
            description = excluded.description,
            last_seen = excluded.last_seen,
            employment = excluded.employment,
            salary = excluded.salary,
            source_type = excluded.source_type,
            ai_reason = CASE WHEN excluded.ai_reason != '' THEN excluded.ai_reason ELSE jobs.ai_reason END
        """,
        records,
    )
    conn.commit()


def notify_alerts(jobs: list[dict[str, Any]], profile: dict[str, Any]) -> None:
    """Send optional push alerts via ntfy.sh or Telegram Bot."""
    if not jobs:
        return
    lines = [f"{j['company']} — {j['title']} ({j['score']}%)\n{j['url']}" for j in jobs[:12]]
    body = "\n\n".join(lines)

    ntfy_topic = os.environ.get("NTFY_TOPIC") or profile.get("ntfy_topic", "")
    if ntfy_topic:
        request_with_retry(
            "POST", f"https://ntfy.sh/{ntfy_topic.strip()}",
            headers={"Title": f"JobRadar: {len(jobs)} new matching jobs"},
            content=body.encode("utf-8"),
        )

    tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if tg_token and tg_chat:
        request_with_retry(
            "POST", f"https://api.telegram.org/bot{tg_token}/sendMessage",
            json={"chat_id": tg_chat, "text": f"JobRadar: {len(jobs)} new jobs\n\n{body[:3500]}"},
        )


async def _scan_all_boards_async(
    enabled: list[sqlite3.Row], profile: dict[str, Any], force: bool = False
) -> tuple[list[dict[str, Any]], list[tuple[str, str, str]], list[tuple[str, str, str, int]]]:
    """Scan all enabled ATS boards concurrently."""
    sem = asyncio.Semaphore(15)
    limits = httpx.Limits(max_connections=25, max_keepalive_connections=10)
    all_records: list[dict[str, Any]] = []
    run_logs: list[tuple[str, str, str]] = []
    comp_updates: list[tuple[str, str, str, int]] = []

    async with httpx.AsyncClient(
        timeout=25.0, follow_redirects=True, limits=limits, headers={"User-Agent": "JobRadarLocal/3.0"}
    ) as client:
        async def worker(comp: sqlite3.Row) -> None:
            cid, cname, adapter, board = comp["id"], comp["name"], comp["adapter"], comp["board"]
            old_etag = "" if force else (comp["etag"] or "")
            ts = now_iso()
            async with sem:
                try:
                    raw_jobs, new_etag = await async_scrape(adapter, board, client, etag=old_etag)
                    if raw_jobs is None:
                        msg = "OK: 304 Not Modified (cached)"
                        run_logs.append((ts, cname, msg))
                        comp_updates.append((msg, ts, old_etag, cid))
                        return
                    matched = 0
                    for j in raw_jobs:
                        if not safe_url(j["url"]) or not j["source"]:
                            continue
                        info = evaluate(j, profile)
                        if info is None:
                            continue
                        matched += 1
                        all_records.append(
                            {
                                "id": make_job_id(adapter, board, j["source"]),
                                "company": cname,
                                "title": j["title"][:300],
                                "url": j["url"][:1000],
                                "posted": j["posted"][:64],
                                "first_seen": ts,
                                "last_seen": ts,
                                "source_type": f"ATS:{adapter}",
                                "ai_reason": "",
                                **info,
                            }
                        )
                    msg = f"OK: {matched} relevant of {len(raw_jobs)}"
                    run_logs.append((ts, cname, msg))
                    comp_updates.append((msg, ts, new_etag or "", cid))
                except Exception as exc:
                    msg = f"FAILED: {type(exc).__name__}"
                    log.warning("Company %s failed: %s", cname, type(exc).__name__)
                    run_logs.append((ts, cname, msg))
                    comp_updates.append((msg, ts, old_etag, cid))

        await asyncio.gather(*(worker(c) for c in enabled))
    return all_records, run_logs, comp_updates


def run_scan(
    db_path: Path = DB_PATH,
    profile_path: Path = PROFILE_PATH,
    include_jobspy: bool = True,
    force: bool = False,
) -> dict[str, Any]:
    """Run one complete async ATS + JobSpy + AI-enriched scan."""
    conn = init_db(db_path)
    seed_companies(conn)
    profile = load_profile(profile_path)
    enabled = conn.execute(
        "SELECT id, name, adapter, board, etag FROM companies WHERE enabled = 1 ORDER BY name"
    ).fetchall()

    records, run_logs, comp_updates = asyncio.run(_scan_all_boards_async(enabled, profile, force=force))

    jobspy_count = 0
    if include_jobspy:
        js_records = scrape_jobspy(profile)
        jobspy_count = len(js_records)
        records.extend(js_records)
        run_logs.append((now_iso(), "JobSpy (LinkedIn/Indeed/Naukri)", f"OK: {jobspy_count} relevant"))

    # Deduplicate by ID within the batch and enrich top candidates with AI if configured
    deduped = list({r["id"]: r for r in records}.values())
    deduped.sort(key=lambda r: r["score"], reverse=True)
    ai_enrich_jobs(deduped, profile)

    upsert_jobs(conn, deduped)
    if comp_updates:
        conn.executemany(
            "UPDATE companies SET last_result = ?, updated_at = ?, etag = ? WHERE id = ?",
            comp_updates,
        )
    if run_logs:
        conn.executemany("INSERT INTO runs (run_at, company, result) VALUES (?, ?, ?)", run_logs)
    conn.commit()

    min_score = int(profile.get("min_score", 60))
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
    pending = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM jobs WHERE notified = 0 AND status = 'New' AND score >= ? AND first_seen >= ?",
            (min_score, cutoff),
        ).fetchall()
    ]
    if pending:
        try:
            notify_alerts(pending, profile)
            conn.executemany("UPDATE jobs SET notified = 1 WHERE id = ?", [(p["id"],) for p in pending])
            conn.commit()
        except Exception as exc:
            log.warning("Notification failed: %s", type(exc).__name__)

    summary = {
        "companies_scanned": len(enabled),
        "ats_matched": len(deduped) - jobspy_count,
        "jobspy_matched": jobspy_count,
        "jobs_matched": len(deduped),
        "new_alerts": len(pending),
        "timestamp": now_iso(),
    }
    conn.close()
    return summary


if __name__ == "__main__":
    print(json.dumps(run_scan(), indent=2))
