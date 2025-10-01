# discover.py — detect ATS + slug from a careers URL and print YAML
import re, sys, json
from urllib.parse import urlparse
import httpx

HELP = "Usage: py discover.py <careers_url> [company_name_for_yaml]"

def guess_ats_and_slug(url: str, html: str):
    host = urlparse(url).netloc.lower()
    path = urlparse(url).path.strip("/")

    # Direct domain patterns
    if "boards.greenhouse.io" in host:
        token = path.split("/")[0]
        return ("greenhouse", token)
    if "jobs.lever.co" in host:
        company = path.split("/")[0]
        return ("lever", company)
    if "jobs.ashbyhq.com" in host:
        org = path.split("/")[0]
        return ("ashby", org)
    if "smartrecruiters.com" in host:
        # careers.smartrecruiters.com/<company>
        segs = path.split("/")
        if segs:
            return ("smartrecruiters", segs[0])

    # Heuristics from HTML
    # Greenhouse embedded
    m = re.search(r"boards[-]?api\.greenhouse\.io/v1/boards/([a-z0-9\-]+)/jobs", html, re.I)
    if m: return ("greenhouse", m.group(1))

    # Lever embedded
    m = re.search(r"api\.lever\.co/v0/postings/([a-z0-9\-]+)\?mode=json", html, re.I)
    if m: return ("lever", m.group(1))
    m = re.search(r"jobs\.lever\.co/([a-z0-9\-]+)/?", html, re.I)
    if m: return ("lever", m.group(1))

    # Ashby embedded
    m = re.search(r"api\.ashbyhq\.com/posting-api/job-board/([a-z0-9\-]+)", html, re.I)
    if m: return ("ashby", m.group(1))
    m = re.search(r'orgSlug"\s*:\s*"([a-z0-9\-]+)"', html, re.I)
    if m: return ("ashby", m.group(1))

    # SmartRecruiters embedded
    m = re.search(r"api\.smartrecruiters\.com/v1/companies/([a-z0-9\-]+)/postings", html, re.I)
    if m: return ("smartrecruiters", m.group(1))
    m = re.search(r"careers\.smartrecruiters\.com/([a-z0-9\-]+)", html, re.I)
    if m: return ("smartrecruiters", m.group(1))

    # Workday/SuccessFactors/Taleo/iCIMS catch-all
    if any(x in host for x in ["workday", "myworkdayjobs", "workdayjobs", "successfactors", "taleo", "icims"]):
        return ("scraper", None)

    return ("unknown", None)

def test_feed(ats, slug_or_url):
    try:
        with httpx.Client(timeout=20, headers={"User-Agent": "jobwatch/1.0"}) as cl:
            if ats == "greenhouse":
                r = cl.get(f"https://boards-api.greenhouse.io/v1/boards/{slug_or_url}/jobs")
                return (r.status_code, len(r.json().get("jobs", [])))
            if ats == "lever":
                r = cl.get(f"https://api.lever.co/v0/postings/{slug_or_url}?mode=json")
                return (r.status_code, len(r.json()))
            if ats == "ashby":
                r = cl.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug_or_url}")
                data = r.json()
                count = 0
                if "jobBoard" in data:
                    jb = data["jobBoard"]
                    if "sections" in jb:
                        for s in jb["sections"]:
                            count += len(s.get("postings", []))
                    count = count or len(jb.get("postings", []))
                count = count or len(data.get("jobs", [])) or len(data.get("postings", []))
                return (r.status_code, count)
            if ats == "smartrecruiters":
                r = cl.get(f"https://api.smartrecruiters.com/v1/companies/{slug_or_url}/postings?limit=200")
                return (r.status_code, len(r.json().get("content", [])))
            # scraper/unknown: no test
            return (0, 0)
    except Exception as e:
        return (-1, 0)

def make_yaml(company_name, ats, slug, url):
    if ats in ("greenhouse", "lever", "ashby", "smartrecruiters"):
        key = {"greenhouse": "token", "lever": "company", "ashby": "org_slug", "smartrecruiters": "company"}[ats]
        return f"""- name: {company_name}
  ats_type: {ats}
  {key}: {slug}
  poll_interval: 90
  include_titles: ["engineer", "backend", "sde"]
  exclude_titles: ["manager", "lead", "staff", "principal", "director", "intern"]
"""
    # scraper template
    return f"""- name: {company_name}
  ats_type: scraper
  careers_url: {url}
  poll_interval: 300
  selectors:
    container: "li"   # TODO: inspect site and refine
    title: "a"
    location: ".location"
  include_titles: ["engineer", "backend", "sde"]
  exclude_titles: ["manager", "lead", "staff", "principal", "director", "intern"]
"""

def main():
    if len(sys.argv) < 2:
        print(HELP); return
    url = sys.argv[1]
    company_name = sys.argv[2] if len(sys.argv) >= 3 else urlparse(url).netloc.split(".")[0].title()

    with httpx.Client(timeout=20, headers={"User-Agent": "jobwatch/1.0"}) as cl:
        r = cl.get(url)
        html = r.text

    ats, slug = guess_ats_and_slug(url, html)
    print(f"[detect] ats={ats} slug={slug}")

    if ats in ("greenhouse", "lever", "ashby", "smartrecruiters") and slug:
        status, count = test_feed(ats, slug)
        print(f"[probe] HTTP {status}, postings ~{count}")

    print("\n# --- YAML ---")
    print(make_yaml(company_name, ats, slug, url))

if __name__ == "__main__":
    main()
