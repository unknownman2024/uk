#!/usr/bin/env python3
"""
Exact method: Flicks.co.uk -> Cineworld UK showtimes + booking-page HTML.

Per region:
  step 1  GET /movie/times/<slug>/<region>/                    (dates)
  step 2  GET /movie/sessions/<slug>/<date>/region/            (showtimes)
  step 3  GET <cineworld booking url>                          (save HTML)

Outputs:
  output/<region>.json            per-region showtimes
  output/all_showtimes.json       combined
  output/html/<region>.html       cineworld booking page HTML
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote

import requests

# ------------- CONFIG -------------
BASE          = "https://www.flicks.co.uk"
SLUG          = "king"
DEFAULT_DATE  = "2026-12-24"
LOCATIONS     = [
    "north-yorkshire",
    "london",
    "east-yorkshire",
    "west-yorkshire",
    "south-yorkshire",
]
OUT_DIR       = Path("output")
OUT_DIR_HTML  = OUT_DIR / "html"
TIMEOUT       = 30
WORKERS       = 6
# ----------------------------------

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-GB,en;q=0.9",
    "Referer": f"{BASE}/movie/{SLUG}/",
}

POSTCODE_RE = re.compile(r"\b([A-Z]{1,2}\d[A-Z\d]?\s*\d[A-Z]{2})\b", re.I)


# ---------------- utils ----------------
def log(loc: str, msg: str) -> None:
    print(f"[{loc:<16}] {msg}", flush=True)


def status_line(r: requests.Response) -> str:
    code = r.status_code
    tag = (
        "success"      if code == 200 else
        "forbidden"    if code == 403 else
        "not found"    if code == 404 else
        "rate-limited" if code == 429 else
        "redirect"     if 300 <= code < 400 else
        "server error" if 500 <= code < 600 else
        "other"
    )
    return f"{code} {r.reason or ''} ({tag})".strip()


def geo_cookie(region: str) -> str:
    payload = json.dumps(
        {"gps": None, "region": region, "choice": "region"},
        separators=(",", ":"),
    )
    return "geo=" + quote(payload, safe="")


def to_24h(display: str, fallback: str) -> str:
    if fallback:
        return fallback
    m = re.match(r"(\d{1,2}):(\d{2})\s*(am|pm)", display.strip(), re.I)
    if not m:
        return display.strip()
    h, mi, ap = int(m.group(1)), int(m.group(2)), m.group(3).lower()
    if ap == "pm" and h != 12: h += 12
    if ap == "am" and h == 12: h = 0
    return f"{h:02d}:{mi:02d}"


def find_postcode(addr: str) -> str:
    m = POSTCODE_RE.search(addr)
    return m.group(1).upper().replace(" ", "") if m else ""


# ---------------- HTML parser ----------------
class SessionsParser(HTMLParser):
    """Parses /movie/sessions/<slug>/<date>/region/ HTML."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.cinemas: List[Dict] = []
        self._in_article = False
        self._depth = 0
        self._cur: Optional[Dict] = None
        self._cur_sess: Optional[Dict] = None
        self._mode: Optional[str] = None
        self._buf: List[str] = []

    def handle_starttag(self, tag, attrs):
        a = {k: (v or "") for k, v in attrs}
        cls = a.get("class", "")

        if tag == "article" and "timetable__article" in cls:
            self._in_article = True
            self._depth = 1
            self._cur = {"name": "", "slug": "", "flicks_url": "",
                         "address": "", "sessions": []}
            return

        if not self._in_article or self._cur is None:
            return

        if tag == "article":
            self._depth += 1

        if tag == "a" and not self._cur["flicks_url"]:
            href = a.get("href", "")
            if href.startswith("/cinema/"):
                self._cur["flicks_url"] = BASE + href
                self._cur["slug"] = href.strip("/").split("/")[-1]

        if tag == "h4":
            self._mode, self._buf = "name", []
        elif tag == "small" and "cinema-address" in cls:
            self._mode, self._buf = "address", []
        elif tag == "a" and "times-calendar-times__button" in cls:
            opt = a.get("data-optlabel", "")
            m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)$", opt)
            self._cur_sess = {
                "booking_url": a.get("href", ""),
                "time_display": "",
                "time_24h": m.group(1)[:5] if m else "",
                "formats": [],
            }
            self._mode = "session"
        elif self._mode == "session" and tag == "span":
            if "times-calendar-times__el__time" in cls:
                self._mode, self._buf = "session_time", []
            elif "times-calendar-times__el__label" in cls:
                self._mode = "session_label"
            elif self._mode == "session_label":
                self._mode, self._buf = "session_label_inner", []

    def handle_endtag(self, tag):
        if not self._in_article or self._cur is None:
            return

        if tag == "h4" and self._mode == "name":
            self._cur["name"] = "".join(self._buf).strip()
            self._mode = None
        elif tag == "small" and self._mode == "address":
            self._cur["address"] = "".join(self._buf).strip()
            self._mode = None
        elif tag == "span" and self._mode == "session_time":
            if self._cur_sess is not None:
                self._cur_sess["time_display"] = "".join(self._buf).strip()
            self._mode = "session"
        elif tag == "span" and self._mode == "session_label_inner":
            v = "".join(self._buf).strip()
            if v and self._cur_sess is not None:
                self._cur_sess["formats"].append(v)
            self._mode = "session_label"
        elif tag == "span" and self._mode == "session_label":
            self._mode = "session"
        elif tag == "a" and self._cur_sess is not None:
            self._cur["sessions"].append(self._cur_sess)
            self._cur_sess = None
            self._mode = None
        elif tag == "article":
            self._depth -= 1
            if self._depth <= 0:
                self.cinemas.append(self._cur)
                self._cur = None
                self._in_article = False
                self._mode = None

    def handle_data(self, data):
        if self._mode in ("name", "address", "session_time", "session_label_inner"):
            self._buf.append(data)


# ---------------- exact method ----------------
def session_headers(region: str) -> Dict[str, str]:
    h = dict(HEADERS)
    h["is-ajax-call"] = "yes"
    h["Cookie"] = geo_cookie(region)
    return h


def fetch_dates(sess: requests.Session, region: str) -> List[str]:
    url = f"{BASE}/movie/times/{SLUG}/{region}/"
    r = sess.get(url, headers=session_headers(region), timeout=TIMEOUT)
    log(region, f"step 1 GET {url} -> {status_line(r)}")
    if r.status_code != 200:
        return []
    return list(dict.fromkeys(
        re.findall(r'data-date="(\d{4}-\d{2}-\d{2})"', r.text)
    ))


def fetch_region_date(sess: requests.Session, region: str, date: str) -> List[Dict]:
    url = f"{BASE}/movie/sessions/{SLUG}/{date}/region/"
    r = sess.get(url, headers=session_headers(region), timeout=TIMEOUT)
    log(region, f"step 2 GET {url} -> {status_line(r)}")
    if r.status_code != 200:
        return []
    p = SessionsParser()
    p.feed(r.text)
    return p.cinemas


def is_cineworld(c: Dict) -> bool:
    if "cineworld" in c["name"].lower() or c["slug"].startswith("cineworld"):
        return True
    return any("cineworld.co.uk" in s["booking_url"].lower()
               for s in c["sessions"])


# -------- NEW: step 3 --------
def hit_booking_and_save(region: str, booking_urls: List[str]) -> Optional[Path]:
    """Hit booking URLs one by one; save first successful HTML to output/html/<region>.html."""
    if not booking_urls:
        log(region, "step 3 SKIP (no booking urls)")
        return None

    OUT_DIR_HTML.mkdir(parents=True, exist_ok=True)
    out_path = OUT_DIR_HTML / f"{region}.html"

    sess = requests.Session()
    sess.headers.update(HEADERS)
    sess.headers["Referer"] = f"{BASE}/movie/{SLUG}/"

    seen = set()
    for url in booking_urls:
        if url in seen:
            continue
        seen.add(url)

        log(region, f"step 3 GET {url}")
        try:
            r = sess.get(url, timeout=TIMEOUT, allow_redirects=True)
            body_len = len(r.content or b"")
            log(region, f"step 3 -> {status_line(r)} ({body_len:,} bytes)")

            if r.status_code == 200 and body_len > 500:
                out_path.write_text(r.text, encoding="utf-8", errors="replace")
                log(region, f"step 3 saved -> {out_path}")
                return out_path
        except requests.exceptions.RequestException as e:
            log(region, f"step 3 ERROR: {type(e).__name__}: {e}")

        time.sleep(1.0)

    log(region, "step 3 all booking urls failed")
    return None
# ----------------------------


def process_region(
    region: str,
    date_override: Optional[str],
    movie_title: str,
) -> Tuple[str, List[Dict], Optional[Path]]:
    sess = requests.Session()
    sess.headers.update(HEADERS)

    dates = [date_override] if date_override else fetch_dates(sess, region)
    if not dates:
        log(region, "no dates available")
        return region, [], None

    all_shows: List[Dict] = []
    booking_urls: List[str] = []
    seen = set()

    for date in dates:
        time.sleep(1.0)
        cinemas = fetch_region_date(sess, region, date)
        cine = [c for c in cinemas if is_cineworld(c)]
        log(region, f"date {date} -> {len(cine)} cineworld venue(s)")

        for c in cine:
            pc = find_postcode(c["address"])
            for s in c["sessions"]:
                t24 = to_24h(s["time_display"], s["time_24h"])
                key = (c["slug"] or c["name"], date, t24, s["booking_url"])
                if key in seen:
                    continue
                seen.add(key)

                booking_url = s["booking_url"]
                if booking_url and booking_url not in booking_urls:
                    booking_urls.append(booking_url)

                all_shows.append({
                    "cinema": c["name"],
                    "cinema_slug": c["slug"],
                    "address": c["address"],
                    "postcode": pc,
                    "date": date,
                    "time_display": s["time_display"],
                    "time": t24,
                    "formats": s["formats"],
                    "booking_url": booking_url,
                    "flicks_cinema_url": c["flicks_url"],
                })

    # ---- step 3: hit a booking url and save HTML ----
    time.sleep(0.5)
    saved = hit_booking_and_save(region, booking_urls)

    return region, all_shows, saved


# ---------------- CLI ----------------
def main() -> int:
    ap = argparse.ArgumentParser(description="Exact Flicks->Cineworld showtimes + booking HTML")
    ap.add_argument("--regions", nargs="+", default=LOCATIONS)
    ap.add_argument("--date", default=None,
                    help=f"Force date YYYY-MM-DD (default: discover; fallback {DEFAULT_DATE})")
    ap.add_argument("--movie-slug", default=SLUG)
    ap.add_argument("--movie-title", default="King")
    ap.add_argument("--workers", type=int, default=WORKERS)
    args = ap.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    OUT_DIR_HTML.mkdir(parents=True, exist_ok=True)
    date_override = args.date or DEFAULT_DATE
    print(f"Movie: {args.movie_title}  Date: {date_override}  Regions: {len(args.regions)}",
          flush=True)

    t0 = time.time()
    combined: List[Dict] = []
    results: Dict[str, int] = {}
    html_results: Dict[str, str] = {}

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {
            pool.submit(process_region, r, date_override, args.movie_title): r
            for r in args.regions
        }
        for fut in as_completed(futures):
            region = futures[fut]
            try:
                _, shows, saved = fut.result()
            except Exception as e:
                log(region, f"FATAL ERROR: {e}")
                results[region] = -1
                html_results[region] = f"error: {e}"
                continue
            results[region] = len(shows)
            html_results[region] = str(saved) if saved else "none"
            payload = {
                "region": region,
                "movie": args.movie_title,
                "movie_slug": args.movie_slug,
                "date": date_override,
                "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
                "total_showtimes": len(shows),
                "showtimes": shows,
            }
            (OUT_DIR / f"{region}.json").write_text(
                json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            combined.extend(shows)

    (OUT_DIR / "all_showtimes.json").write_text(
        json.dumps({
            "movie": args.movie_title,
            "date": date_override,
            "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_showtimes": len(combined),
            "showtimes": combined,
        }, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    print("─" * 70)
    print(f"DONE in {time.time()-t0:.1f}s  ->  {len(combined)} showtimes total")
    for r, n in results.items():
        html_status = html_results.get(r, "none")
        ok = "✅" if n > 0 else "❌"
        html_ok = "✅" if html_status != "none" and not html_status.startswith("error") else "❌"
        print(f"  {ok}  {r:<20} {n if n >= 0 else 'err':>4} showtimes   "
              f"{html_ok}  {html_status}")
    return 0 if combined else 1


if __name__ == "__main__":
    sys.exit(main())
