#!/usr/bin/env python3
"""
Merged Cineworld + Vue UK — All Indian movies on 2026-12-07

Pipeline:
  1. FlareSolverr bootstrap Flicks (1 call) → explicit-Cookie approach.
  2. Genre page → all Indian movie slugs.
  3. For each movie: scan Flicks regional sessions (cached-first).
     Extract BOTH Cineworld showtime IDs + Vue session URLs from the SAME HTML.
  4. Enrich Cineworld via OCAPI (metadata + seat stats).
  5. Enrich Vue via API (session prices + seat stats).
  6. Per movie: Vue ATP from real prices; Cineworld ATP = Vue ATP × 1.20.
  7. Write data/advance/{ddmmyyyy}.json + index.json.

Requires:
  pip install curl_cffi requests beautifulsoup4
  Running FlareSolverr on http://localhost:8191/v1
"""

import json
import os
import re
import sys
import time
import urllib.parse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
TARGET_DATE = "2026-12-07"
OUTPUT_DIR = "data/advance"
FLICKS_BASE = "https://www.flicks.co.uk"
FLICKS_GENRE = f"{FLICKS_BASE}/genre/bollywood-indian-cinema/"
VUE_API = "https://www.myvue.com/api/microservice"
CINEWORLD_WEB_BASE = "https://web.cineworld.co.uk"
CINEWORLD_API_BASE = "https://digital-api.cineworld.co.uk"
FLARESOLVERR = "http://localhost:8191/v1"

MAX_WORKERS = 8
FLICKS_MAX_PAGES = 3
FLICKS_DELAY = 0.8

DATE_ATTR_PAT = re.compile(r'data-date=["\'](\d{4}-\d{2}-\d{2})["\']')
VUE_SESSION_PAT = re.compile(r"/book-tickets/summary/(\d+)/(HO\d+)/(\d+)")
CINEWORLD_SESSION_PAT = re.compile(r"/order/showtimes/(\d+-\d+)/")

NON_MOVIE_SLUGS = {"coming-soon", "in-cinemas", "now-showing",
                   "streaming", "popular", "top-rated"}

REGIONS_TO_TRY = [
    "london-central", "london-south-east", "london-west", "london-north",
    "london-south-west", "london-east", "london-north-west",
    "outer-london-south", "outer-london-north", "outer-london-west",
    "outer-london-north-east",
    "manchester", "birmingham", "leeds", "glasgow", "cardiff",
    "liverpool", "merseyside", "sheffield", "edinburgh-and-lothians",
    "newcastle", "tyne-and-wear", "bristol", "nottingham", "leicester",
    "coventry", "bradford",
    "west-yorkshire", "south-yorkshire", "north-yorkshire", "east-yorkshire",
    "lancashire", "cheshire", "cumbria", "county-durham", "northumberland",
    "kent", "surrey", "essex", "hertfordshire", "berkshire",
    "hampshire", "oxfordshire", "buckinghamshire",
    "west-sussex", "east-sussex", "isle-of-wight",
    "devon", "somerset", "gloucestershire", "wiltshire",
    "staffordshire", "warwickshire", "shropshire", "worcestershire",
    "derbyshire", "nottinghamshire", "leicestershire", "northamptonshire",
    "norfolk", "suffolk", "cambridgeshire", "bedfordshire",
    "central-scotland", "tayside", "aberdeenshire",
    "gwent", "clwyd", "gwynedd", "belfast",
    "guernsey", "jersey", "isle-of-man",
]

VUE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-GB,en;q=0.9",
    "Origin": "https://www.myvue.com",
    "Referer": "https://www.myvue.com/",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}

CINEWORLD_HEADERS = {
    "Accept": "application/json",
    "Connect-Region-Code": "GB",
    "Origin": CINEWORLD_WEB_BASE,
    "Referer": f"{CINEWORLD_WEB_BASE}/",
}

# ─── global state ──────────────────────────────────────────────────────────
FLICKS_COOKIES: Dict[str, str] = {}
FLICKS_UA: str = ""
VUE_SESSION = None
CW_GUEST_TOKEN = ""
_REGIONS_WITH_TARGET_DATE: Set[str] = set()


# ─── helpers ───────────────────────────────────────────────────────────────
def safe_price(raw: Any) -> float:
    if raw is None or isinstance(raw, bool):
        return 0.0
    if isinstance(raw, (int, float)):
        return float(raw)
    if not isinstance(raw, str):
        return 0.0
    cleaned = re.sub(r"[^0-9.]", "", raw)
    if not cleaned or cleaned == ".":
        return 0.0
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def date_to_filename(date: str) -> str:
    yyyy, mm, dd = date.split("-")
    return f"{dd}{mm}{yyyy}.json"


# ─── FlareSolverr ─────────────────────────────────────────────────────────
def fs_solve(url: str, max_timeout_ms: int = 120000) -> Dict[str, Any]:
    payload = {"cmd": "request.get", "url": url,
               "maxTimeout": max_timeout_ms, "returnOnlyCookies": False}
    print(f"  ▸ FlareSolverr: {url[:80]}")
    r = requests.post(FLARESOLVERR, json=payload,
                      timeout=max_timeout_ms / 1000 + 30)
    r.raise_for_status()
    data = r.json()
    if data.get("status") != "ok":
        raise RuntimeError(f"FlareSolverr failed: {data.get('message')}")
    return data["solution"]


def bootstrap_flicks() -> None:
    global FLICKS_COOKIES, FLICKS_UA
    print("▸ bootstrapping Flicks via FlareSolverr …")
    sol = fs_solve(FLICKS_GENRE)
    FLICKS_COOKIES = {c["name"]: c["value"] for c in sol.get("cookies", [])}
    FLICKS_UA = sol.get("userAgent") or (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    print(f"  ✓ {len(FLICKS_COOKIES)} cookies")


def bootstrap_vue() -> None:
    global VUE_SESSION
    print("\n▸ bootstrapping Vue via FlareSolverr …")
    sol = fs_solve("https://www.myvue.com/")
    VUE_SESSION = cffi_requests.Session(impersonate="chrome131")
    for c in sol.get("cookies", []):
        VUE_SESSION.cookies.set(c["name"], c["value"],
                                domain=c.get("domain", ".myvue.com"),
                                path=c.get("path", "/"))
    ua = sol.get("userAgent")
    if ua:
        VUE_SESSION.headers["User-Agent"] = ua
    print(f"  ✓ {len(sol.get('cookies', []))} cookies")


# ─── Flicks HTTP (explicit Cookie header like Cineworld script) ─────────
def flicks_get(url: str, is_ajax: bool = False,
               geo_region: Optional[str] = None,
               referer: Optional[str] = None) -> str:
    headers = {
        "User-Agent": FLICKS_UA,
        "Accept": "*/*",
        "Referer": referer or f"{FLICKS_BASE}/",
    }
    if is_ajax:
        headers["is-ajax-call"] = "yes"
        headers["X-Requested-With"] = "XMLHttpRequest"

    cookies = dict(FLICKS_COOKIES)
    if geo_region:
        geo_json = json.dumps(
            {"gps": None, "region": geo_region, "choice": "region"},
            separators=(",", ":"),
        )
        cookies["geo"] = urllib.parse.quote(geo_json)
    headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())

    r = requests.get(url, headers=headers, timeout=20)
    r.raise_for_status()
    return r.text


# ─── Flicks sessions parser (from Cineworld script) ────────────────────
class SessionsHTMLParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.cinemas: List[Dict[str, Any]] = []
        self._in_article = False
        self._depth = 0
        self._cur: Optional[Dict[str, Any]] = None
        self._in_h4 = self._in_addr = False
        self._in_link = self._in_time = self._in_lbl = self._in_lbl_in = False
        self._cur_sess: Optional[Dict[str, Any]] = None
        self._buf: List[str] = []

    def handle_starttag(self, tag, attrs):
        a = {k: (v or "") for k, v in attrs}
        cls = a.get("class", "")
        if tag == "article" and "timetable__article" in cls:
            self._in_article = True; self._depth = 1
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
                self._cur["flicks_url"] = FLICKS_BASE + href
                self._cur["slug"] = href.strip("/").split("/")[-1]
        if tag == "h4":
            self._in_h4 = True; self._buf = []
        elif tag == "small" and "cinema-address" in cls:
            self._in_addr = True; self._buf = []
        elif tag == "a" and "times-calendar-times__button" in cls:
            self._in_link = True
            t24 = ""
            m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)$", a.get("data-optlabel", ""))
            if m: t24 = m.group(1)[:5]
            self._cur_sess = {"booking_url": a.get("href", ""),
                              "time_display": "", "time_24h": t24, "formats": []}
        elif self._in_link and tag == "span":
            if "times-calendar-times__el__time" in cls:
                self._in_time = True; self._buf = []
            elif "times-calendar-times__el__label" in cls:
                self._in_lbl = True
            elif self._in_lbl:
                self._in_lbl_in = True; self._buf = []

    def handle_endtag(self, tag):
        if not self._in_article or self._cur is None:
            return
        if tag == "h4" and self._in_h4:
            self._cur["name"] = "".join(self._buf).strip(); self._in_h4 = False
        elif tag == "small" and self._in_addr:
            self._cur["address"] = "".join(self._buf).strip(); self._in_addr = False
        elif tag == "span" and self._in_time:
            if self._cur_sess is not None:
                self._cur_sess["time_display"] = "".join(self._buf).strip()
            self._in_time = False
        elif tag == "span" and self._in_lbl_in:
            v = "".join(self._buf).strip()
            if v and self._cur_sess is not None:
                self._cur_sess["formats"].append(v)
            self._in_lbl_in = False
        elif tag == "span" and self._in_lbl:
            self._in_lbl = False
        elif tag == "a" and self._in_link:
            if self._cur_sess is not None:
                self._cur["sessions"].append(self._cur_sess)
            self._cur_sess = None; self._in_link = False
        elif tag == "article":
            self._depth -= 1
            if self._depth <= 0:
                self.cinemas.append(self._cur)
                self._cur = None; self._in_article = False

    def handle_data(self, data):
        if self._in_h4 or self._in_addr or self._in_time or self._in_lbl_in:
            self._buf.append(data)


# ─── Flicks discovery ────────────────────────────────────────────────────
def discover_indian_movies() -> List[Dict[str, str]]:
    queue = [FLICKS_GENRE]
    visited: Set[str] = set()
    movies: Dict[str, Dict[str, str]] = {}
    while queue and len(visited) < FLICKS_MAX_PAGES:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre {len(visited)}/{FLICKS_MAX_PAGES}")
        try:
            html = flicks_get(url)
        except Exception as exc:
            print(f"  ✗ {exc}")
            continue
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.select("a[href]"):
            href = urljoin(FLICKS_BASE, a["href"].strip())
            m = re.match(r"^https?://(?:www\.)?flicks\.co\.uk/movie/([a-z0-9-]+)/?$", href)
            if not m:
                continue
            slug = m.group(1)
            if slug in NON_MOVIE_SLUGS:
                continue
            title = " ".join(a.get_text(" ", strip=True).split()) or slug.replace("-", " ").title()
            movies.setdefault(slug, {"slug": slug, "title": title[:120]})
        for a in soup.select('a[href*="page="]'):
            nxt = urljoin(FLICKS_BASE, a["href"])
            if nxt not in visited and nxt not in queue:
                queue.append(nxt)
        time.sleep(FLICKS_DELAY)
    print(f"  ✓ {len(movies)} Indian movie(s)")
    return list(movies.values())


# ─── Flicks scan: extract BOTH chains in ONE pass ───────────────────────
def scan_movie(movie_slug: str, movie_title: str) -> Dict[str, Any]:
    result = {
        "slug": movie_slug, "title": movie_title,
        "cineworld_sessions": {},
        "vue_sessions": {},
    }
    regions_ordered = (
        [r for r in REGIONS_TO_TRY if r in _REGIONS_WITH_TARGET_DATE]
        + [r for r in REGIONS_TO_TRY if r not in _REGIONS_WITH_TARGET_DATE]
    )
    for region in regions_ordered[:8]:
        try:
            date_html = flicks_get(
                f"{FLICKS_BASE}/movie/times/{movie_slug}/{region}/",
                is_ajax=True, referer=f"{FLICKS_BASE}/movie/{movie_slug}/",
            )
            dates = list(dict.fromkeys(DATE_ATTR_PAT.findall(date_html)))
        except Exception:
            continue
        if TARGET_DATE not in dates:
            continue
        _REGIONS_WITH_TARGET_DATE.add(region)

        try:
            session_html = flicks_get(
                f"{FLICKS_BASE}/movie/sessions/{movie_slug}/{TARGET_DATE}/region/",
                is_ajax=True, geo_region=region,
                referer=f"{FLICKS_BASE}/movie/{movie_slug}/",
            )
        except Exception:
            continue

        parser = SessionsHTMLParser()
        parser.feed(session_html)
        for cinema in parser.cinemas:
            for sess in cinema["sessions"]:
                url = sess.get("booking_url", "")
                cw = CINEWORLD_SESSION_PAT.search(url)
                if cw:
                    result["cineworld_sessions"][cw.group(1)] = {
                        "cinema": cinema["name"],
                        "time_24h": sess.get("time_24h") or "",
                        "time_display": sess.get("time_display") or "",
                        "formats": sess.get("formats", []),
                    }
                    continue
                vue = VUE_SESSION_PAT.search(url)
                if vue:
                    cid, fid, sid = vue.groups()
                    result["vue_sessions"][sid] = {
                        "cinema_id": cid,
                        "cinema": cinema["name"],
                        "film_id": fid,
                        "time_24h": sess.get("time_24h") or "",
                        "time_display": sess.get("time_display") or "",
                        "formats": sess.get("formats", []),
                    }
        if result["cineworld_sessions"] and result["vue_sessions"]:
            break
    return result


# ─── Cineworld OCAPI ────────────────────────────────────────────────────
def fetch_cineworld_guest_token() -> str:
    print("  ▸ Cineworld guest token …")
    page = f"{CINEWORLD_WEB_BASE}/order/showtimes/103-123223/seats"
    r = requests.get(page, headers={
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "User-Agent": FLICKS_UA or "Mozilla/5.0 Chrome/131.0",
        "Accept-Language": "en-GB,en;q=0.9",
    }, timeout=20)
    r.raise_for_status()
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', r.text, re.S)
    if not m:
        raise RuntimeError("No __NEXT_DATA__ on Cineworld seat page")
    data = json.loads(m.group(1))
    token = (data.get("props", {}).get("pageProps", {})
             .get("environment", {}).get("gasToken", ""))
    if not token:
        raise RuntimeError("No gasToken in Cineworld __NEXT_DATA__")
    print("  ✓ Cineworld token obtained")
    return token


def cineworld_ocapi_get(path: str, token: str) -> Dict[str, Any]:
    r = requests.get(f"{CINEWORLD_API_BASE}{path}", headers={
        **CINEWORLD_HEADERS,
        "Authorization": f"Bearer {token}",
    }, timeout=25)
    r.raise_for_status()
    return r.json()


def fetch_cineworld_showtimes_metadata(token: str) -> Tuple[Dict[str, Any], Dict[str, str], Dict[str, Any]]:
    """Return (showtimes_map, attrs_map, sites_map) for TARGET_DATE across all sites."""
    print("  ▸ Cineworld sites + showtimes …")
    sites_resp = cineworld_ocapi_get("/ocapi/v1/sites", token)
    sites_map = {s["id"]: s for s in sites_resp.get("sites", [])}
    all_sites = list(sites_map.keys())
    print(f"  · {len(all_sites)} Cineworld sites")

    showtimes_map: Dict[str, Any] = {}
    attrs_map: Dict[str, str] = {}
    batch_size = 10
    batches = [all_sites[i:i+batch_size] for i in range(0, len(all_sites), batch_size)]

    def fetch_batch(batch):
        qs = "&".join(f"siteIds={urllib.parse.quote(x)}" for x in batch)
        return cineworld_ocapi_get(f"/ocapi/v1/showtimes/by-business-date/{TARGET_DATE}?{qs}", token)

    with ThreadPoolExecutor(max_workers=6) as pool:
        for resp in pool.map(fetch_batch, batches):
            for a in resp.get("relatedData", {}).get("attributes", []):
                lbl = a.get("shortName", {}).get("text") or a.get("name", {}).get("text") or ""
                if a.get("id") and lbl:
                    attrs_map[a["id"]] = lbl
            for st in resp.get("showtimes", []):
                showtimes_map[st["id"]] = st
    print(f"  ✓ {len(showtimes_map)} Cineworld showtimes on {TARGET_DATE}")
    return showtimes_map, attrs_map, sites_map


def cineworld_seat_stats(showtime_id: str, token: str) -> Dict[str, int]:
    data = cineworld_ocapi_get(
        f"/ocapi/v1/showtimes/{showtime_id}/seat-availability", token
    )
    summary = data.get("summary") or {}
    seats = data.get("seatAvailabilities") or []
    sold = sum(1 for s in seats if (s.get("status") or "").lower() == "sold")
    total = int(summary.get("totalCount") or len(seats))
    return {"sold": sold, "total": total}


def enrich_cineworld(movie_info: Dict[str, Any], showtimes_map: Dict[str, Any],
                     attrs_map: Dict[str, str], sites_map: Dict[str, Any]) -> None:
    for sid, info in movie_info["cineworld_sessions"].items():
        if sid not in showtimes_map:
            continue
        try:
            stats = cineworld_seat_stats(sid, CW_GUEST_TOKEN)
            info["seats"] = stats
            st = showtimes_map[sid]
            site_id = st.get("siteId", "")
            site = sites_map.get(site_id, {})
            site_name = site.get("name", {}).get("text", site_id)
            starts_at = st.get("schedule", {}).get("startsAt", "")
            tm = re.search(r"T(\d{2}:\d{2})", starts_at)
            info["cinema_ocapi"] = site_name
            info["time_ocapi"] = tm.group(1) if tm else info.get("time_24h", "")
            fmt = [attrs_map.get(a, "") for a in st.get("attributeIds", [])]
            info["formats_ocapi"] = [f for f in fmt if f and f != "2D"]
        except Exception as exc:
            print(f"  ✗ CW {sid}: {exc}")


# ─── Vue enrichment ─────────────────────────────────────────────────────
def vue_api_get(path: str) -> Dict[str, Any]:
    r = VUE_SESSION.get(f"{VUE_API}{path}", headers=VUE_HEADERS, timeout=20)
    r.raise_for_status()
    return r.json()


def parse_seat_totals(seats: Dict[str, Any]) -> Tuple[int, int]:
    total = sold = 0
    for row in seats.get("seatRows", []) or []:
        for col in row.get("columns", []) or []:
            if not col or not isinstance(col.get("seatStatus"), int):
                continue
            if col["seatStatus"] == 3:
                continue
            total += 1
            if col["seatStatus"] == 1:
                sold += 1
    return total, sold


def vue_fetch_prices(movie_info: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """Return {session_id: formattedPrice} for this movie's (cinema, film) pairs."""
    pairs = {(info["cinema_id"], info["film_id"])
             for info in movie_info["vue_sessions"].values()}
    price_map: Dict[str, Optional[str]] = {}
    for cid, fid in pairs:
        try:
            data = vue_api_get(
                f"/showings/cinemas/{cid}/films?filmId={fid}&includesSession=true"
            )
            for film in data.get("result", []):
                for group in film.get("showingGroups", []):
                    if (group.get("date") or "")[:10] != TARGET_DATE:
                        continue
                    for s in group.get("sessions", []):
                        price_map[str(s["sessionId"])] = s.get("formattedPrice")
        except Exception:
            pass
    return price_map


def enrich_vue(movie_info: Dict[str, Any], price_map: Dict[str, Optional[str]]) -> None:
    for sid, info in movie_info["vue_sessions"].items():
        cid = info["cinema_id"]
        try:
            data = vue_api_get(f"/booking/Session/{cid}/{sid}/seats")
            seats = data.get("result", {})
            total, sold = parse_seat_totals(seats)
            info["seats"] = {"sold": sold, "total": total}
            info["price"] = safe_price(price_map.get(sid))
        except Exception as exc:
            print(f"  ✗ Vue {sid}: {exc}")


# ─── Merge ──────────────────────────────────────────────────────────────
def compute_summary(movie_info: Dict[str, Any]) -> Dict[str, Any]:
    # ── Vue side ──
    vue_shows = vue_tickets = vue_capacity = 0
    vue_gross = 0.0
    vue_showtimes = []
    for sid, info in sorted(movie_info["vue_sessions"].items(),
                            key=lambda x: (x[1].get("cinema", ""), x[1].get("time_24h", ""))):
        seat = info.get("seats")
        if not seat or seat["total"] == 0:
            continue
        price = info.get("price") or 7.0
        vue_shows += 1
        vue_tickets += seat["sold"]
        vue_capacity += seat["total"]
        vue_gross += seat["sold"] * price
        vue_showtimes.append({
            "cinema": info.get("cinema", ""),
            "cinema_id": info["cinema_id"],
            "time": info.get("time_24h", ""),
            "formats": info.get("formats", []),
            "session_id": sid,
            "seats": seat,
            "price": round(price, 2),
        })
    vue_atp = (vue_gross / vue_tickets) if vue_tickets else 0.0

    # ── Cineworld side (ATP = Vue ATP × 1.20) ──
    cw_atp = (vue_atp * 1.20) if vue_atp > 0 else 8.0
    cw_shows = cw_tickets = cw_capacity = 0
    cw_gross = 0.0
    cw_showtimes = []
    for sid, info in sorted(movie_info["cineworld_sessions"].items(),
                            key=lambda x: (x[1].get("cinema", ""), x[1].get("time_24h", ""))):
        seat = info.get("seats")
        if not seat or seat["total"] == 0:
            continue
        cw_shows += 1
        cw_tickets += seat["sold"]
        cw_capacity += seat["total"]
        cw_gross += seat["sold"] * cw_atp
        cw_showtimes.append({
            "cinema": info.get("cinema_ocapi") or info.get("cinema", ""),
            "time": info.get("time_ocapi") or info.get("time_24h", ""),
            "formats": info.get("formats_ocapi") or info.get("formats", []),
            "showtime_id": sid,
            "seats": seat,
            "estimated_price": round(cw_atp, 2),
        })

    return {
        "slug": movie_info["slug"],
        "title": movie_info["title"],
        "vue": {
            "shows": vue_shows, "tickets": vue_tickets,
            "capacity": vue_capacity, "atp": round(vue_atp, 2),
            "gross": round(vue_gross, 2),
            "showtimes": vue_showtimes,
        },
        "cineworld": {
            "shows": cw_shows, "tickets": cw_tickets,
            "capacity": cw_capacity, "atp": round(cw_atp, 2),
            "gross": round(cw_gross, 2),
            "showtimes": cw_showtimes,
        },
        "combined": {
            "shows": vue_shows + cw_shows,
            "tickets": vue_tickets + cw_tickets,
            "capacity": vue_capacity + cw_capacity,
            "gross": round(vue_gross + cw_gross, 2),
            "atp": round((vue_gross + cw_gross) / (vue_tickets + cw_tickets), 2)
                   if (vue_tickets + cw_tickets) > 0 else 0.0,
        },
    }


# ─── Main ───────────────────────────────────────────────────────────────
def main() -> int:
    global CW_GUEST_TOKEN

    print(f"▸ Merged Cineworld+Vue — Indian movies — {TARGET_DATE}")
    t_start = time.time()

    bootstrap_flicks()
    movies = discover_indian_movies()
    if not movies:
        print("✗ no Indian movies discovered")
        return 1

    print(f"\n▸ Scanning Flicks sessions (both chains) across regions …")
    movies_data: List[Dict[str, Any]] = []
    for movie in movies:
        info = scan_movie(movie["slug"], movie["title"])
        cw_count = len(info["cineworld_sessions"])
        vue_count = len(info["vue_sessions"])
        if cw_count or vue_count:
            movies_data.append(info)
            print(f"  ✓ {movie['title'][:36]:<36s}  CW={cw_count:>2d}  VUE={vue_count:>2d}")
        else:
            print(f"  · {movie['title'][:36]:<36s}  (no target-date sessions)")

    if not movies_data:
        print("No movies with sessions — done")
        return 0

    # Cineworld enrichment
    print(f"\n▸ Enriching Cineworld …")
    CW_GUEST_TOKEN = fetch_cineworld_guest_token()
    cw_showtimes_map, cw_attrs_map, cw_sites_map = fetch_cineworld_showtimes_metadata(CW_GUEST_TOKEN)
    for info in movies_data:
        if info["cineworld_sessions"]:
            enrich_cineworld(info, cw_showtimes_map, cw_attrs_map, cw_sites_map)

    # Vue enrichment
    bootstrap_vue()
    print(f"\n▸ Enriching Vue …")
    for info in movies_data:
        if info["vue_sessions"]:
            price_map = vue_fetch_prices(info)
            enrich_vue(info, price_map)

    # Summarize + print
    summaries = [compute_summary(info) for info in movies_data]

    print("\n" + "═" * 112)
    print(f"  MERGED CINEWORLD + VUE — INDIAN MOVIES — {TARGET_DATE}")
    print("═" * 112)
    print(f"  {'Movie':<32s} | {'CW Sh':>5s} {'CW Tix':>6s} {'CW ATP':>7s} | "
          f"{'VUE Sh':>6s} {'VUE Tix':>7s} {'VUE ATP':>7s} | "
          f"{'Tot Tix':>7s} {'Gross':>11s}")
    print("  " + "─" * 108)
    for s in sorted(summaries, key=lambda x: -x["combined"]["tickets"]):
        cw, vue, cb = s["cineworld"], s["vue"], s["combined"]
        print(f"  {s['title'][:32]:<32s} | {cw['shows']:>5d} {cw['tickets']:>6d} "
              f"£{cw['atp']:>6.2f} | {vue['shows']:>6d} {vue['tickets']:>7d} "
              f"£{vue['atp']:>6.2f} | {cb['tickets']:>7d} £{cb['gross']:>10,.0f}")
    print("═" * 112)

    # Write output
    out_dir = Path(OUTPUT_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    fname = date_to_filename(TARGET_DATE)  # 07122026
    out_path = out_dir / fname

    payload = {
        "date": TARGET_DATE,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cinema_chains": ["Cineworld", "Vue"],
        "movies": {s["title"]: s for s in summaries},
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"\n  → {out_path} written")

    # Update index.json
    index_path = out_dir / "index.json"
    dates = {}
    if index_path.exists():
        try:
            dates = {d["date"]: d for d in json.loads(index_path.read_text()).get("dates", [])
                     if isinstance(d, dict) and "date" in d}
        except Exception:
            dates = {}
    dates[TARGET_DATE] = {"date": TARGET_DATE, "file": fname}
    idx = {
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cinema_chains": ["Cineworld", "Vue"],
        "dates": sorted(dates.values(), key=lambda d: d["date"]),
    }
    index_path.write_text(json.dumps(idx, indent=2))
    print(f"  → {index_path} updated")

    print(f"\n  Total time: {time.time() - t_start:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
