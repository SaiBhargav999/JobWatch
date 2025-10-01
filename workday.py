# workday.py
from __future__ import annotations

from typing import Any, Dict, List, Tuple, Optional
from urllib.parse import urlparse, urljoin
import re

import httpx


# ---------------------------
# Helpers
# ---------------------------
async def _resolve_workday_site(careers_url: str, client: httpx.AsyncClient) -> Tuple[str, str, str]:
    """
    Return (host, tenant, site) for any myworkdayjobs.com URL.
    Tries to read the site slug from HTML; falls back to last non-locale path segment.
    """
    u = urlparse(careers_url)
    host = u.netloc                          # e.g. nvidia.wd5.myworkdayjobs.com
    tenant = host.split(".")[0]              # e.g. nvidia

    try:
        r = await client.get(careers_url, headers={"User-Agent": "jobwatch/1.0"},
                             timeout=20, follow_redirects=True)
        html = r.text
        m = re.search(r'/wday/cxs/([^/]+)/([^/]+)/jobs', html)
        if m:
            return host, m.group(1), m.group(2)
        m = re.search(r'"siteName"\s*:\s*"([^"]+)"', html)
        if m:
            return host, tenant, m.group(1)
    except Exception:
        pass

    parts = [p for p in u.path.split("/") if p]
    if parts and re.fullmatch(r"[a-z]{2}[-_][A-Z]{2}", parts[0]):  # e.g. en-US
        parts = parts[1:]
    site = parts[-1] if parts else tenant
    return host, tenant, site


def _normalize_workday(host: str, careers_url: str, data: Dict[str, Any]) -> List[Dict[str, Any]]:
    postings = data.get("jobPostings") or []
    out: List[Dict[str, Any]] = []
    for p in postings:
        ext_path = p.get("externalPath") or ""
        apply_url = urljoin(f"https://{host}", ext_path) if ext_path else careers_url
        m = re.search(r"(JR\d+)", ext_path)
        ext_id = m.group(1) if m else None

        loc = p.get("locationsText")
        if not loc and isinstance(p.get("locations"), list):
            names = [x.get("displayName") for x in p["locations"]
                     if isinstance(x, dict) and x.get("displayName")]
            loc = ", ".join([n for n in names if n]) if names else None

        out.append({
            "external_id": ext_id,
            "title": p.get("title"),
            "location": loc,
            "dept": p.get("subTitle") or p.get("category"),
            "remote": None,
            "apply_url": apply_url,
            "posted_at": p.get("postedOn") or p.get("startDate"),
            "updated_at": None,
            "source": "workday",
            "raw": p,
        })
    print(f"[debug] Workday parsed: {len(out)}")
    return out


def _http2_args() -> dict:
    """Enable HTTP/2 if available; otherwise fall back to HTTP/1.1."""
    try:
        import h2  # noqa: F401
        return {"http2": True, "timeout": 30}
    except Exception:
        return {"timeout": 30}


def _hdr_base(ua: str) -> Dict[str, str]:
    return {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": ua,
        "Accept-Language": "en-US,en;q=0.9",
    }


def _hdr_with(host: str, referer: str, *, with_origin: bool = True, browsery: bool = False, ua: str) -> Dict[str, str]:
    h = _hdr_base(ua)
    h["Referer"] = referer
    if with_origin:
        h["Origin"] = f"https://{host}"
    if browsery:
        # A few tenants check these browser-ish headers
        h.update({
            "X-Requested-With": "XMLHttpRequest",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Dest": "empty",
            "sec-ch-ua": '"Chromium";v="124", "Not=A?Brand";v="8"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
        })
    return h


# ---------------------------
# Public API
# ---------------------------
async def fetch_workday_api(c: Dict[str, Any], client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    """
    Try multiple safe header/cookie strategies to POST Workday search.
    Returns [] on failure (no exceptions).
    Expected company config fields:
      - careers_url (required)
      - workday_tenant, workday_site (optional overrides)
      - workday_limit (optional, default 200)
      - search_text (optional)
    """
    careers_url: str = c["careers_url"]
    limit = int(c.get("workday_limit", 200))
    search_text = c.get("search_text", "")

    # host/tenant/site
    if c.get("workday_tenant") and c.get("workday_site"):
        u = urlparse(careers_url)
        host = u.netloc
        tenant = c["workday_tenant"]
        site = c["workday_site"]
    else:
        host, tenant, site = await _resolve_workday_site(careers_url, client)

    api = f"https://{host}/wday/cxs/{tenant}/{site}/jobs"
    ua = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
    payload = {"appliedFacets": {}, "limit": limit, "offset": 0, "searchText": search_text}
    guessed_ref = f"https://{host}/en-US/{site}"

    print(f"[debug] Workday: host={host} tenant={tenant} site={site}")
    print(f"[debug] Workday: api={api}")

    # Strategy A: no cookies, guessed /en-US referer
    async with httpx.AsyncClient(**_http2_args()) as cl:
        try:
            r = await cl.post(api, json=payload, headers=_hdr_with(host, guessed_ref, ua=ua))
            if r.status_code == 200:
                print("[debug] Workday A OK")
                return _normalize_workday(host, careers_url, r.json())
            print(f"[debug] Workday A -> {r.status_code}: {r.text[:200]}")
        except Exception as e:
            print(f"[debug] Workday A exception: {e}")

    # Strategy B: no cookies, prime GET guessed ref -> final referer, then POST
    async with httpx.AsyncClient(**_http2_args()) as cl:
        try:
            r0 = await cl.get(guessed_ref, headers={"User-Agent": ua}, follow_redirects=True)
            final_ref = str(r0.url)
            r = await cl.post(api, json=payload, headers=_hdr_with(host, final_ref, ua=ua))
            if r.status_code == 200:
                print("[debug] Workday B OK")
                return _normalize_workday(host, careers_url, r.json())
            print(f"[debug] Workday B -> {r.status_code}: {r.text[:200]}")
        except Exception as e:
            print(f"[debug] Workday B exception: {e}")

    # Strategy C: shared client (cookies), prime actual careers URL, then POST
    try:
        r0 = await client.get(careers_url, headers={"User-Agent": ua}, follow_redirects=True, timeout=30)
        final_ref = str(r0.url)
        r = await client.post(api, json=payload, headers=_hdr_with(host, final_ref, ua=ua), timeout=30)
        if r.status_code == 200:
            print("[debug] Workday C OK")
            return _normalize_workday(host, careers_url, r.json())
        print(f"[debug] Workday C -> {r.status_code}: {r.text[:200]}")
    except Exception as e:
        print(f"[debug] Workday C exception: {e}")

    # Strategy D: shared client, no Origin
    try:
        r = await client.post(api, json=payload, headers=_hdr_with(host, final_ref, with_origin=False, ua=ua), timeout=30)
        if r.status_code == 200:
            print("[debug] Workday D OK (no Origin)")
            return _normalize_workday(host, careers_url, r.json())
        print(f"[debug] Workday D -> {r.status_code}: {r.text[:200]}")
    except Exception as e:
        print(f"[debug] Workday D exception: {e}")

    # Strategy E: no cookies, "browsery" headers + primed referer
    async with httpx.AsyncClient(**_http2_args()) as cl:
        try:
            r0 = await cl.get(guessed_ref, headers={"User-Agent": ua}, follow_redirects=True)
            final_ref = str(r0.url)
            r = await cl.post(api, json=payload,
                              headers=_hdr_with(host, final_ref, with_origin=True, browsery=True, ua=ua))
            if r.status_code == 200:
                print("[debug] Workday E OK (browsery)")
                return _normalize_workday(host, careers_url, r.json())
            print(f"[debug] Workday E -> {r.status_code}: {r.text[:200]}")
        except Exception as e:
            print(f"[debug] Workday E exception: {e}")

    print(f"[warn] Workday POST failed for {tenant}/{site} — returning 0 postings")
    return []
