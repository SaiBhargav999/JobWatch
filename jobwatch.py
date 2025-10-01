# jobwatch.py
from __future__ import annotations

import argparse
import asyncio
import hashlib
import os
import signal
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import urljoin, urlparse

import httpx
import yaml
from dotenv import load_dotenv
from lxml import html as lxml_html
from playwright.async_api import async_playwright

# ============================
# Setup & configuration
# ============================
load_dotenv()

BYPASS_SCRAPER_CACHE = os.getenv("SCRAPER_BYPASS_CACHE", "0").lower() in ("1", "true", "yes")
API_POLL_INTERVAL = int(os.getenv("API_POLL_INTERVAL", "90"))
SCRAPER_POLL_INTERVAL = int(os.getenv("SCRAPER_POLL_INTERVAL", "240"))
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
DB_PATH = os.getenv("DB_PATH", "jobwatch.db")
SUPPRESS_FIRST_RUN = os.getenv("SUPPRESS_FIRST_RUN_NOTIFICATIONS", "1").lower() in ("1", "true", "yes")


# ============================
# Database
# ============================
@contextmanager
def db_conn():
    conn = sqlite3.connect(DB_PATH)
    try:
        yield conn
    finally:
        conn.close()


SQL_INIT = """
CREATE TABLE IF NOT EXISTS jobs_seen (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  company TEXT NOT NULL,
  external_id TEXT,
  content_hash TEXT NOT NULL,
  title TEXT NOT NULL,
  location TEXT,
  dept TEXT,
  apply_url TEXT NOT NULL,
  posted_at TEXT,
  source TEXT NOT NULL,
  first_seen_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_company_external ON jobs_seen(company, external_id);
CREATE UNIQUE INDEX IF NOT EXISTS ux_company_hash ON jobs_seen(company, content_hash);

CREATE TABLE IF NOT EXISTS site_state (
  company TEXT PRIMARY KEY,
  url TEXT NOT NULL,
  html_hash TEXT,
  last_checked_at TEXT
);
"""


def init_db():
    with db_conn() as conn:
        conn.executescript(SQL_INIT)
        conn.commit()


def sha256_text(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


# ============================
# Connectors (API-first)
# ============================
import uuid


async def fetch_dummy(c: Dict[str, Any], client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    """
    Returns a synthetic job posting so you can test notifications & dedupe.
    By default, generates a NEW external_id each poll -> you'll get a message each time.
    Set dummy_always_new: false in YAML to test dedupe (stable id).
    """
    title = c.get("dummy_title", "Software Engineer (Test)")
    location = c.get("dummy_location", "Remote")
    dept = c.get("dummy_dept", "Engineering")
    always_new = c.get("dummy_always_new", True)

    now = datetime.now(timezone.utc).isoformat()
    ext_id = uuid.uuid4().hex[:8] if always_new else c.get("dummy_external_id", "dummy-1")
    apply_url = f"https://example.com/jobs/{ext_id}"

    return [{
        "external_id": ext_id,
        "title": title,
        "location": location,
        "dept": dept,
        "remote": True,
        "apply_url": apply_url,
        "posted_at": now,
        "updated_at": now,
        "source": "dummy",
        "raw": {"dummy": True, "ext_id": ext_id}
    }]


async def fetch_greenhouse(token: str, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    url = f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs"
    r = await client.get(url, timeout=30)
    r.raise_for_status()
    data = r.json()
    out: List[Dict[str, Any]] = []
    for j in data.get("jobs", []):
        ext_id = str(j.get("id")) if j.get("id") is not None else None
        title = j.get("title")
        apply_url = j.get("absolute_url")
        location = (j.get("location") or {}).get("name") if isinstance(j.get("location"), dict) else None
        dept = None
        posted_at = j.get("updated_at") or j.get("created_at")
        out.append({
            "external_id": ext_id,
            "title": title,
            "location": location,
            "dept": dept,
            "remote": None,
            "apply_url": apply_url,
            "posted_at": posted_at,
            "updated_at": j.get("updated_at"),
            "source": "greenhouse",
            "raw": j,
        })
    return out


async def fetch_lever(company: str, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    url = f"https://api.lever.co/v0/postings/{company}?mode=json"
    r = await client.get(url, timeout=30)
    r.raise_for_status()
    data = r.json()
    out: List[Dict[str, Any]] = []
    for j in data:
        ext_id = j.get("id")
        title = j.get("text")
        apply_url = j.get("hostedUrl") or j.get("applyUrl")
        location = None
        if isinstance(j.get("categories"), dict):
            location = j["categories"].get("location")
        dept = j.get("department") or (j.get("categories") or {}).get("team")
        posted_at = None
        if j.get("createdAt"):
            try:
                ms = int(j["createdAt"]) / 1000.0
                posted_at = datetime.fromtimestamp(ms, tz=timezone.utc).isoformat()
            except Exception:
                posted_at = None
        out.append({
            "external_id": ext_id,
            "title": title,
            "location": location,
            "dept": dept,
            "remote": None,
            "apply_url": apply_url,
            "posted_at": posted_at,
            "updated_at": None,
            "source": "lever",
            "raw": j,
        })
    return out


async def fetch_ashby(org_slug: str, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    """
    Robust Ashby fetcher:
    - Supports jobBoard.sections[*].postings, jobBoard.postings, top-level jobs/postings.
    """
    url = f"https://api.ashbyhq.com/posting-api/job-board/{org_slug}"
    r = await client.get(url, timeout=30)
    r.raise_for_status()
    data = r.json() or {}

    postings: List[Dict[str, Any]] = []
    jb = data.get("jobBoard") or {}

    # Common variant: sections[*].postings
    for section in jb.get("sections") or []:
        postings.extend(section.get("postings") or [])

    # Some boards: jobBoard.postings directly
    if not postings:
        postings = jb.get("postings") or []

    # Ramp-like variant: top-level "jobs" or "postings"
    if not postings:
        postings = data.get("jobs") or data.get("postings") or []

    out: List[Dict[str, Any]] = []
    for p in postings:
        ext_id = p.get("id") or p.get("jobId") or p.get("slug")
        title = p.get("title") or p.get("name")
        apply_url = p.get("jobUrl") or p.get("url") or p.get("applyUrl")

        # location can be list/dict/string
        location: Optional[str] = None
        locs = p.get("locations") or p.get("location")
        if isinstance(locs, list):
            names = [x.get("name") for x in locs if isinstance(x, dict) and x.get("name")]
            location = ", ".join(names) if names else None
        elif isinstance(locs, dict):
            location = locs.get("name")
        elif isinstance(locs, str):
            location = locs

        dept = p.get("department") or p.get("team") or p.get("departmentName")
        posted_at = p.get("createdAt") or p.get("publishedAt") or p.get("updatedAt")

        out.append({
            "external_id": str(ext_id) if ext_id is not None else None,
            "title": title,
            "location": location,
            "dept": dept,
            "remote": None,
            "apply_url": apply_url,
            "posted_at": posted_at,
            "updated_at": p.get("updatedAt"),
            "source": "ashby",
            "raw": p,
        })

    if not out:
        print("[debug] Ashby returned no postings. Top-level keys:", list(data.keys()))
        print("[debug] jobBoard keys:", list(jb.keys()))
    return out


async def fetch_smartrecruiters(company: str, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    url = f"https://api.smartrecruiters.com/v1/companies/{company}/postings?limit=200"
    r = await client.get(url, timeout=30)
    r.raise_for_status()
    data = r.json()
    out: List[Dict[str, Any]] = []
    for j in data.get("content", []):
        ext_id = j.get("id")
        title = (j.get("name") or "").strip()
        apply_url = j.get("ref", {}).get("jobAd", {}).get("uri") or j.get("ref", {}).get("applyUrl")
        location = None
        if isinstance(j.get("location"), dict):
            loc = j["location"]
            parts = [loc.get("city"), loc.get("region"), loc.get("country")]
            location = ", ".join([p for p in parts if p])
        dept = (j.get("department") or {}).get("label")
        posted_at = j.get("releasedDate")
        out.append({
            "external_id": ext_id,
            "title": title,
            "location": location,
            "dept": dept,
            "remote": None,
            "apply_url": apply_url,
            "posted_at": posted_at,
            "updated_at": j.get("lastActivityDate"),
            "source": "smartrecruiters",
            "raw": j,
        })
    return out


# ============================
# Notifications
# ============================
async def notify_slack(company: str, job: Dict[str, Any], client: httpx.AsyncClient):
    if not SLACK_WEBHOOK_URL:
        return
    text = (
        f"*{company}* — {job.get('title')}\n"
        f"{job.get('location') or ''}\n"
        f"{job.get('apply_url')}\n"
        f"source: {job.get('source')} | posted: {job.get('posted_at') or 'n/a'}"
    )
    payload = {"text": text}
    try:
        r = await client.post(SLACK_WEBHOOK_URL, json=payload, timeout=15)
        r.raise_for_status()
    except Exception as e:
        print(f"[warn] Slack notify failed: {e}")


async def notify_telegram(company: str, job: Dict[str, Any], client: httpx.AsyncClient):
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return
    text = (
        f"{company} — {job.get('title')}\n"
        f"{job.get('location') or ''}\n"
        f"{job.get('apply_url')}\n"
        f"source: {job.get('source')} | posted: {job.get('posted_at') or 'n/a'}"
    )
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text, "disable_web_page_preview": False}
    try:
        r = await client.post(url, json=payload, timeout=15)
        r.raise_for_status()
    except Exception as e:
        print(f"[warn] Telegram notify failed: {e}")


# ============================
# Persistence (SQLite)
# ============================
def is_new_and_record(company: str, job: Dict[str, Any]) -> bool:
    """Returns True if job is new, and records it."""
    ext_id = job.get("external_id")
    content_hash = sha256_text("|".join([
        job.get("title") or "",
        job.get("location") or "",
        job.get("dept") or "",
        job.get("apply_url") or "",
    ]))
    now_iso = datetime.now(tz=timezone.utc).isoformat()

    with db_conn() as conn:
        cur = conn.cursor()
        if ext_id:
            cur.execute(
                "SELECT 1 FROM jobs_seen WHERE company=? AND external_id=?",
                (company, ext_id),
            )
            if cur.fetchone():
                return False
        cur.execute(
            "SELECT 1 FROM jobs_seen WHERE company=? AND content_hash=?",
            (company, content_hash),
        )
        if cur.fetchone():
            return False
        cur.execute(
            """
            INSERT INTO jobs_seen(company, external_id, content_hash, title, location, dept, apply_url, posted_at, source, first_seen_at)
            VALUES(?,?,?,?,?,?,?,?,?,?)
            """,
            (
                company,
                ext_id,
                content_hash,
                job.get("title"),
                job.get("location"),
                job.get("dept"),
                job.get("apply_url"),
                job.get("posted_at"),
                job.get("source"),
                now_iso,
            ),
        )
        conn.commit()
        return True


def get_site_state(company: str) -> Optional[str]:
    with db_conn() as conn:
        cur = conn.cursor()
        cur.execute("SELECT html_hash FROM site_state WHERE company=?", (company,))
        row = cur.fetchone()
        return row[0] if row else None


def set_site_state(company: str, url: str, html_hash: str):
    now = datetime.now(tz=timezone.utc).isoformat()
    with db_conn() as conn:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO site_state(company, url, html_hash, last_checked_at)
            VALUES(?,?,?,?)
            ON CONFLICT(company) DO UPDATE SET
              url=excluded.url,
              html_hash=excluded.html_hash,
              last_checked_at=excluded.last_checked_at
            """,
            (company, url, html_hash, now),
        )
        conn.commit()


# ============================
# Scraper (generic Playwright)
# ============================
async def fetch_scraper(c: Dict[str, Any], client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    """
    Generic Playwright-based scraper.
    Configure selectors in companies.yaml -> selectors: {container, title, link?, location?, posted?, link_attr?, wait_for?}
    Optional scrolling/pagination:
      - infinite_scroll: <int> (times to scroll to bottom)
      - selectors.next: <css> (next-page button)
      - max_pages: <int> (how many pages max)
    Returns normalized postings with title + apply_url (required), location/posted optional.
    """
    careers_url = c.get("careers_url")
    sels = (c.get("selectors") or {})
    container_sel = sels.get("container", "li")
    title_sel = sels.get("title", "a")
    link_sel = sels.get("link")               # optional explicit link element
    link_attr = sels.get("link_attr", "href")
    location_sel = sels.get("location")
    posted_sel = sels.get("posted")
    wait_for = sels.get("wait_for") or container_sel

    infinite_scroll = int(c.get("infinite_scroll", 0))
    next_sel = sels.get("next")               # CSS for "next" button if paginated
    max_pages = int(c.get("max_pages", 1))

    # Headless vs headful (set PLAYWRIGHT_HEADFUL=1 in .env to debug visually)
    headless = os.getenv("PLAYWRIGHT_HEADFUL", "0").lower() not in ("1", "true", "yes")

    html_pages: List[str] = []

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=headless)
        context = await browser.new_context(user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) Jobwatch/1.0")

        # Block heavy resources to be polite and faster
        async def _route(route):
            if route.request.resource_type in ("image", "media", "font"):
                return await route.abort()
            return await route.continue_()

        await context.route("**/*", _route)
        page = await context.new_page()
        await page.goto(careers_url, wait_until="domcontentloaded", timeout=45000)

        # Try to accept common cookie banners
        for sel in [
            "#onetrust-accept-btn-handler",
            'button[aria-label="Accept all"]',
            'button:has-text("Accept")',
            'button:has-text("Allow all")',
        ]:
            try:
                await page.locator(sel).first.click(timeout=2000)
            except Exception:
                pass

        # Let network quiet down
        try:
            await page.wait_for_load_state("networkidle", timeout=15000)
        except Exception:
            pass

        # Wait for results (poll + gentle scroll)
        target = wait_for or container_sel
        tries = 0
        while tries < 20:
            if await page.locator(target).count() > 0:
                break
            await page.mouse.wheel(0, 2000)
            await page.wait_for_timeout(600)
            tries += 1

        # Infinite scroll
        for _ in range(infinite_scroll):
            before = await page.locator(target).count()
            await page.mouse.wheel(0, 4000)
            try:
                await page.wait_for_load_state("networkidle", timeout=6000)
            except Exception:
                pass
            await page.wait_for_timeout(600)
            after = await page.locator(target).count()
            if after <= before:
                break

        # First page html
        html_pages.append(await page.content())

        # Pagination (if configured)
        if next_sel and max_pages > 1:
            for _ in range(max_pages - 1):
                if await page.locator(next_sel).count() == 0:
                    break
                try:
                    await page.click(next_sel, timeout=5000)
                    await page.wait_for_load_state("networkidle", timeout=8000)
                    await page.wait_for_timeout(800)
                    html_pages.append(await page.content())
                except Exception:
                    break

        base_url = page.url
        await browser.close()

    # Cache check
    combined = "||PAGE||".join(html_pages)
    html_hash = sha256_text(combined)
    prev_hash = get_site_state(c["name"])
    set_site_state(c["name"], careers_url, html_hash)
    bypass = BYPASS_SCRAPER_CACHE or bool(c.get("bypass_cache"))
    print(f"[debug] {c['name']}: cache prev_exists={bool(prev_hash)} same={prev_hash == html_hash if prev_hash else None} bypass={bypass}")
    if prev_hash and prev_hash == html_hash and not bypass:
        return []

    # Parse pages
    postings: List[Dict[str, Any]] = []
    for html in html_pages:
        doc = lxml_html.fromstring(html)
        for node in doc.cssselect(container_sel):
            # title + link
            title_el = (node.cssselect(title_sel) or [None])[0]
            link_el = None
            if link_sel:
                tmp = node.cssselect(link_sel)
                link_el = tmp[0] if tmp else None
            if link_el is None:
                tmp = node.cssselect(f"{title_sel} a") or node.cssselect("a")
                link_el = tmp[0] if tmp else None

            title = (title_el.text_content() if title_el is not None else (link_el.text_content() if link_el else "")).strip()
            apply_url = ""
            if link_el is not None:
                href = link_el.get(link_attr) or ""
                apply_url = urljoin(base_url, href)

            if not (title and apply_url):
                continue

            # location
            location = None
            if location_sel:
                loc_els = node.cssselect(location_sel)
                if loc_els:
                    location = (loc_els[0].text_content() or "").strip()

            # posted date (optional)
            posted = None
            if posted_sel:
                p_els = node.cssselect(posted_sel)
                if p_els:
                    posted = (p_els[0].text_content() or "").strip()

            postings.append({
                "external_id": None,
                "title": title,
                "location": location,
                "dept": None,
                "remote": None,
                "apply_url": apply_url,
                "posted_at": posted,
                "updated_at": None,
                "source": "scraper",
                "raw": {},
            })

    print(f"[debug] {c['name']}: parsed {len(postings)} postings")
    return postings


# ============================
# Filtering
# ============================
import re as _re


def _any_substring(hay: str, needles) -> bool:
    return any(n in hay for n in needles)


def _any_regex(hay: str, patterns) -> bool:
    return any(_re.search(p, hay, flags=_re.IGNORECASE) for p in patterns)


def passes_filters(cfg: dict, job: dict) -> bool:
    """
    Title/location filters.
    - include_titles / exclude_titles: substring match (case-insensitive)
    - include_regex / exclude_regex: regex strings
    - include_locations: substring match against location
    Filters only gate notifications (storage happens regardless).
    """
    title = job.get("title") or ""
    loc = job.get("location") or ""

    inc_titles = [t.lower() for t in cfg.get("include_titles", [])]
    exc_titles = [t.lower() for t in cfg.get("exclude_titles", [])]
    inc_locs = [l.lower() for l in cfg.get("include_locations", [])]

    inc_re = cfg.get("include_regex", [])
    exc_re = cfg.get("exclude_regex", [])

    title_l = title.lower()
    loc_l = loc.lower()

    # includes: if provided, at least one must match (substring OR regex)
    if inc_titles or inc_re:
        ok = _any_substring(title_l, inc_titles) or _any_regex(title, inc_re)
        if not ok:
            return False

    # excludes: if any matches, drop (substring OR regex)
    if exc_titles and _any_substring(title_l, exc_titles):
        return False
    if exc_re and _any_regex(title, exc_re):
        return False

    # location includes (optional)
    if inc_locs and not _any_substring(loc_l, inc_locs):
        return False

    return True


# ============================
# Orchestration
# ============================
async def fetch_for_company(c: Dict[str, Any], client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    ats_type = c.get("ats_type")
    try:
        if ats_type == "greenhouse":
            return await fetch_greenhouse(c["token"], client)
        if ats_type == "lever":
            return await fetch_lever(c["company"], client)
        if ats_type == "ashby":
            return await fetch_ashby(c["org_slug"], client)
        if ats_type == "smartrecruiters":
            return await fetch_smartrecruiters(c["company"], client)
        if ats_type == "dummy":
            return await fetch_dummy(c, client)
        if ats_type == "scraper":
            return await fetch_scraper(c, client)
        if ats_type == "workday":
            # Workday kept separate for now. Use scraper fallback explicitly in YAML if needed.
            print(f"[warn] {c['name']}: ats_type=workday is currently disabled (separate module).")
            return []
        print(f"[warn] {c.get('name','?')}: unknown ats_type '{ats_type}'")
        return []
    except httpx.HTTPError as e:
        code = getattr(getattr(e, "response", None), "status_code", "?")
        print(f"[error] {c['name']}: HTTP {code} -> {e}")
        return []
    except Exception as e:
        print(f"[error] {c['name']}: fetch failed -> {e}")
        return []


def company_has_seen_any(company: str) -> bool:
    with db_conn() as conn:
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM jobs_seen WHERE company=? LIMIT 1", (company,))
        return cur.fetchone() is not None


async def process_company(c: Dict[str, Any], client: httpx.AsyncClient):
    name = c["name"]
    postings = await fetch_for_company(c, client)

    suppress = SUPPRESS_FIRST_RUN and not company_has_seen_any(name)
    new_count = 0
    notified = 0

    for p in postings:
        try:
            # Store first, filter only gates notifications
            if is_new_and_record(name, p):
                new_count += 1
                if not suppress and passes_filters(c, p):
                    await notify_slack(name, p, client)
                    await notify_telegram(name, p, client)
                    notified += 1
        except Exception as e:
            print(f"[warn] failed to handle job for {name}: {e}")

    msg = f"[info] {name}: {len(postings)} fetched, {new_count} new"
    if suppress:
        msg += " (seeded, notifications suppressed)"
    if notified:
        msg += f" — notified {notified}"
    print(msg)


async def scheduled_job(c: Dict[str, Any]):
    interval = int(c.get("poll_interval", API_POLL_INTERVAL))
    async with httpx.AsyncClient(headers={"User-Agent": "jobwatch/1.0"}) as client:
        while True:
            await process_company(c, client)
            await asyncio.sleep(interval)


async def run_scheduler(companies: List[Dict[str, Any]]):
    tasks = [asyncio.create_task(scheduled_job(c)) for c in companies]

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()

    def _handle_sig(*_):
        stop.set()

    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(s, _handle_sig)
        except NotImplementedError:
            pass  # Windows may not support it the same way

    await stop.wait()
    for t in tasks:
        t.cancel()


# ============================
# CLI helpers
# ============================
async def _once(samples: int = 3):
    """Fetch once per company and print a few normalized jobs (no DB, no Slack)."""
    async with httpx.AsyncClient(headers={"User-Agent": "jobwatch/1.0"}) as cl:
        for c in load_companies(os.getenv("COMPANIES_FILE", "companies.yaml")):
            posts = await fetch_for_company(c, cl)
            print(f"\n=== {c['name']} ===  fetched: {len(posts)}")
            take = posts[:samples]
            for i, p in enumerate(take, 1):
                # Check filters if present (filters only gate notifications)
                passes = True
                try:
                    passes = passes_filters(c, p)
                except Exception:
                    passes = True
                print(f"{i}. {p.get('title')}  |  {p.get('location') or '—'}")
                print(f"   {p.get('apply_url')}")
                print(f"   source={p.get('source')}  posted={p.get('posted_at') or '—'}  PASS={passes}")


async def _slacktest():
    """Send one Slack message using the first job of the first company (no DB writes)."""
    if not SLACK_WEBHOOK_URL:
        print("Slack not configured (SLACK_WEBHOOK_URL empty).")
        return
    async with httpx.AsyncClient(headers={"User-Agent": "jobwatch/1.0"}) as cl:
        companies = load_companies(os.getenv("COMPANIES_FILE", "companies.yaml"))
        if not companies:
            print("No companies in config.")
            return
        c = companies[0]
        posts = await fetch_for_company(c, cl)
        if not posts:
            print(f"{c['name']}: fetched 0 — nothing to send")
            return
        p = posts[0]
        await notify_slack(c["name"], p, cl)
        print(f"Sent one Slack test from {c['name']}: {p.get('title')}")


async def _seed_db():
    """Insert current postings into DB without sending any notifications."""
    async with httpx.AsyncClient(headers={"User-Agent": "jobwatch/1.0"}) as cl:
        for c in load_companies(os.getenv("COMPANIES_FILE", "companies.yaml")):
            posts = await fetch_for_company(c, cl)
            added = 0
            for p in posts:
                try:
                    if is_new_and_record(c["name"], p):
                        added += 1
                except Exception as e:
                    print(f"[warn] seed fail for {c['name']}: {e}")
            print(f"[seed] {c['name']}: {len(posts)} fetched, {added} inserted")


# ============================
# Entry point
# ============================
def load_companies(path: str) -> List[Dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    companies = data.get("companies", [])
    for c in companies:
        if "name" not in c or "ats_type" not in c:
            raise ValueError("Each company needs 'name' and 'ats_type'")
    return companies


def main():
    parser = argparse.ArgumentParser(prog="jobwatch")
    parser.add_argument("--once", action="store_true", help="Fetch once per company; print a few jobs; no DB; no Slack.")
    parser.add_argument("--samples", type=int, default=3, help="How many jobs to print per company with --once.")
    parser.add_argument("--slacktest", action="store_true", help="Send one Slack message from the first company/job.")
    parser.add_argument("--seed", action="store_true", help="Seed DB with current jobs (no notifications) and exit.")
    args = parser.parse_args()

    init_db()
    cfg_path = os.getenv("COMPANIES_FILE", "companies.yaml")
    if not os.path.exists(cfg_path):
        raise SystemExit(f"Missing {cfg_path}. Create it and try again.")

    if args.once:
        asyncio.run(_once(samples=args.samples))
        return
    if args.slacktest:
        asyncio.run(_slacktest())
        return
    if args.seed:
        asyncio.run(_seed_db())
        return

    companies = load_companies(cfg_path)
    print(f"Loaded {len(companies)} companies. Starting watchers… (Ctrl+C to stop)")
    asyncio.run(run_scheduler(companies))


if __name__ == "__main__":
    main()
