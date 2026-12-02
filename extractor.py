#!/usr/bin/env python3
"""
Flicks.co.uk -> Cineworld HTML extractor.

Flow per location (north-yorkshire, london, east-yorkshire, west-yorkshire, south-yorkshire):
  1. GET  https://www.flicks.co.uk/movie/times/king/{location}/
  2. GET  https://www.flicks.co.uk/movie/sessions/king/2026-12-24/{location}/
  3. Parse HTML -> find first cineworld URL
  4. GET  that cineworld URL (same session/cookies)
  5. Save body -> html/{location}.html
"""

import html as ihtml
import re
import sys
import time
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------------- CONFIG ----------------
BASE       = "https://www.flicks.co.uk"
MOVIE      = "king"
DATE       = "2026-12-24"
LOCATIONS  = [
    "north-yorkshire",
    "london",
    "east-yorkshire",
    "west-yorkshire",
    "south-yorkshire",
]
OUT_DIR    = Path("html")
TIMEOUT    = 30
SLEEP      = 2.0          # polite delay between requests
# ----------------------------------------

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "en-GB,en;q=0.9,en;q=0.8",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-User": "?1",
}

# Matches web.cineworld.co.uk booking URLs found inside flicks HTML
CINEWORLD_RE = re.compile(r"https?://(?:web\.)?cineworld\.co\.uk/[^\"'\s<>]+")


def log(loc: str, msg: str) -> None:
    print(f"[{loc:<16}] {msg}", flush=True)


def make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://",  HTTPAdapter(max_retries=retry))
    s.headers.update(HEADERS)
    return s


def status_line(r: requests.Response) -> str:
    code = r.status_code
    if code == 200:
        tag = "success"
    elif code == 403:
        tag = "forbidden"
    elif code == 404:
        tag = "not found"
    elif code == 429:
        tag = "rate-limited"
    elif 300 <= code < 400:
        tag = "redirect"
    elif 500 <= code < 600:
        tag = "server error"
    else:
        tag = "other"
    return f"{code} {r.reason or ''} ({tag})".strip()


def find_cineworld_url(html: str) -> str | None:
    html = ihtml.unescape(html)
    seen = []
    for m in CINEWORLD_RE.finditer(html):
        url = m.group(0).rstrip("\\/,.;")
        if url not in seen:
            seen.append(url)
    return seen[0] if seen else None


def run_location(session: requests.Session, loc: str) -> bool:
    url_times    = f"{BASE}/movie/times/{MOVIE}/{loc}/"
    url_sessions = f"{BASE}/movie/sessions/{MOVIE}/{DATE}/{loc}/"

    # ---- HIT 1: movie/times ----
    try:
        r1 = session.get(url_times, timeout=TIMEOUT)
        log(loc, f"hit 1 (times)    {url_times} -> {status_line(r1)}")
    except Exception as e:
        log(loc, f"hit 1 (times)    ERROR: {e}")
        return False
    time.sleep(SLEEP)

    # ---- HIT 2: movie/sessions ----
    try:
        r2 = session.get(url_sessions, timeout=TIMEOUT)
        log(loc, f"hit 2 (sessions) {url_sessions} -> {status_line(r2)}")
    except Exception as e:
        log(loc, f"hit 2 (sessions) ERROR: {e}")
        return False

    if r2.status_code != 200:
        log(loc, "sessions page failed – skipping cineworld step")
        return False

    # ---- Parse cineworld URL ----
    cw_url = find_cineworld_url(r2.text)
    if not cw_url:
        log(loc, "no cineworld URL found in flicks HTML")
        return False
    log(loc, f"cineworld url: {cw_url}")

    time.sleep(SLEEP)

    # ---- HIT 3: cineworld ----
    try:
        r3 = session.get(cw_url, timeout=TIMEOUT,
                         headers={"Referer": url_sessions})
        log(loc, f"hit 3 (cineworld) -> {status_line(r3)}")
    except Exception as e:
        log(loc, f"hit 3 (cineworld) ERROR: {e}")
        return False

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out_file = OUT_DIR / f"{loc}.html"
    try:
        out_file.write_text(r3.text, encoding="utf-8", errors="replace")
        log(loc, f"saved -> {out_file} ({len(r3.text):,} bytes)")
        return r3.status_code == 200
    except Exception as e:
        log(loc, f"save ERROR: {e}")
        return False


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    session = make_session()
    results = {}
    for loc in LOCATIONS:
        print("─" * 70, flush=True)
        try:
            results[loc] = run_location(session, loc)
        except Exception as e:
            log(loc, f"unexpected ERROR: {e}")
            results[loc] = False
        time.sleep(SLEEP)

    print("─" * 70, flush=True)
    ok = sum(1 for v in results.values() if v)
    print(f"DONE: {ok}/{len(LOCATIONS)} locations successful", flush=True)
    for loc, v in results.items():
        print(f"  {'✅' if v else '❌'}  {loc}.html", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
