#!/usr/bin/env python3
"""
Merged Cineworld + Vue + Showcase UK scraper.

Modes:
  --mode full      : end-to-end single-process run (discover → scan → enrich → output)
  --mode discover  : find top-N movie list, write movies.json, exit
  --mode shard     : process ONE movie (index from --shard), write partial shard file
  --mode combine   : merge N shard JSONs (+ optional --merge-from dirs) into final output

Target date:
  • Default: UK "tomorrow" (Europe/London clock +1 day)
  • Override with TARGET_DATE=YYYY-MM-DD env var (used by boxoffice / custom workflows)

Chain enrichment:
  • Cineworld  → OCAPI seat-availability   (needs gasToken, 3-phase throttling)
  • Vue        → myvue.com microservice    (needs FlareSolverr bootstrap)
  • Showcase   → Peach seatpreview API     (no auth, per-UUID, retry on 429/5xx)

Showcase is discovered strictly from the Flicks session scan — any booking
URL that points at *.showcasecinemas.co.uk (direct or redirect-wrapped) and
carries a UUID is registered and then enriched via the Peach endpoint.
"""

import argparse
import glob
import json
import os
import random
import re
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
_UK_NOW = datetime.now(ZoneInfo("Europe/London"))
TARGET_DATE = os.environ.get("TARGET_DATE") or (
    _UK_NOW + timedelta(days=1)
).strftime("%Y-%m-%d")

OUTPUT_DIR = "data/advance"
TOP_N_MOVIES = 10

FLICKS_BASE = "https://www.flicks.co.uk"
FLICKS_GENRE = f"{FLICKS_BASE}/genre/bollywood-indian-cinema/"
VUE_API = "https://www.myvue.com/api/microservice"
CINEWORLD_WEB_BASE = "https://web.cineworld.co.uk"
CINEWORLD_API_BASE = "https://digital-api.cineworld.co.uk"

# ══ SHOWCASE ───────────────────────────────────────────────────────────────
# Real live-booking API is Showcase's Peach/Vista seatpreview endpoint. It is
# not Cloudflare-gated, needs no cookies, and returns the full auditorium
# row/seat grid for a given ticketing UUID.
SHOWCASE_TICKETS_BASE = "https://tickets.showcasecinemas.co.uk"
SHOWCASE_BOXOFFICE_CIRCUIT_ID = 100577   # Showcase UK
SHOWCASE_VISTA_CIRCUIT_ID = 202
SHOWCASE_ENRICH_WORKERS = 4
SHOWCASE_MAX_RETRIES = 3
SHOWCASE_COOLDOWN_SECONDS = 20.0
SHOWCASE_HOST_RE = re.compile(r"showcasecinemas\.co\.uk", re.I)
SHOWCASE_UUID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I
)

FLARESOLVERR = os.environ.get("FLARESOLVERR_URL", "http://localhost:8191/v1")

FLICKS_WORKERS = 15
FLICKS_MAX_PAGES = 3
FLICKS_DELAY = 0.3
FLICKS_MAX_PROXY_ATTEMPTS = 4
FLICKS_PROXY_TIMEOUT = 12
FLICKS_DIRECT_TIMEOUT = 15
FLICKS_DIRECT_RETRIES = 2
FLICKS_LAST_RESORT_BACKOFF = 30.0

CW_ENRICH_WORKERS = 6
CW_COOLDOWN_SECONDS = 20.0
CW_SLOW_GAP_SECONDS = 3.0
CW_SLOW_MAX_ATTEMPTS = 2
CW_MAX_BACKOFF = 30.0
CW_LONG_COOLDOWN = 60.0
CW_429_STREAK_LIMIT = 5

VUE_ENRICH_WORKERS = 8

VUE_SESSION_PAT = re.compile(r"/book-tickets/summary/(\d+)/(HO\d+)/(\d+)")
CINEWORLD_SESSION_PAT = re.compile(r"/order/showtimes/(\d+-\d+)/")

NON_MOVIE_SLUGS = {"coming-soon", "in-cinemas", "now-showing",
                   "streaming", "popular", "top-rated"}

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

UK_PROXY_SOURCES = [
    "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/by-country/gb/http.txt",
    "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/by-country/gb/socks4.txt",
    "https://raw.githubusercontent.com/stormsia/proxy-list/main/data/proxies.json",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies.json",
    "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/countries/GB/http/data.txt",
    "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/countries/GB/socks5/data.txt",
    "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/GB/data.txt",
]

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

FLICKS_COOKIES: Dict[str, str] = {}
FLICKS_UA: str = USER_AGENT
VUE_SESSION = None
CW_GUEST_TOKEN = ""

# ─── Watchdog ───────────────────────────────────────────────────────────
_WATCHDOG_STOP = threading.Event()
_WATCHDOG_STATE = {"label": "", "done": 0, "total": 0, "t0": 0.0}


def _start_watchdog():
    def loop():
        last_done, last_t = 0, time.time()
        while not _WATCHDOG_STOP.wait(15):
            now = time.time()
            label = _WATCHDOG_STATE["label"]
            done = _WATCHDOG_STATE["done"]
            total = _WATCHDOG_STATE["total"]
            rate = (done - last_done) / max(1e-9, now - last_t)
            elapsed = now - _WATCHDOG_STATE["t0"]
            eta = (total - done) / rate if rate > 0 else -1
            print(f"  ⏱ [{label}] {done}/{total} "
                  f"({rate:.1f}/s, elapsed={elapsed:.0f}s, "
                  f"ETA={eta:.0f}s) pool={_PROXY_POOL.summary()}", flush=True)
            last_done, last_t = done, now
    threading.Thread(target=loop, daemon=True).start()


def _update_watchdog(label=None, done=None, total=None):
    if label is not None:
        _WATCHDOG_STATE["label"] = label
        _WATCHDOG_STATE["t0"] = time.time()
    if done is not None:
        _WATCHDOG_STATE["done"] = done
    if total is not None:
        _WATCHDOG_STATE["total"] = total


# ─── Proxy pool ─────────────────────────────────────────────────────────
@dataclass
class ProxyEntry:
    host: str
    port: int
    protocol: str
    attempts: int = 0
    failures: int = 0
    successes: int = 0

    def url(self) -> str:
        if self.protocol == "socks":
            return f"socks4://{self.host}:{self.port}"
        return f"http://{self.host}:{self.port}"


class UKProxyPool:
    FAILURE_THRESHOLD = 8

    def __init__(self):
        self._proxies: List[ProxyEntry] = []
        self._loaded = False
        self._cursor = 0
        self._lock = threading.Lock()
        self._resets = 0

    def _parse_ip_port(self, line):
        line = line.strip()
        if not line or line.startswith("#"):
            return None
        line = re.sub(r"^[a-z0-9]+://", "", line, flags=re.I)
        parts = re.split(r"[:,]", line)
        if len(parts) < 2:
            return None
        host, port_s = parts[0].strip(), parts[1].strip()
        if not re.match(r"^\d{1,3}(\.\d{1,3}){3}$", host):
            return None
        try:
            port = int(port_s)
            if 1 <= port <= 65535:
                return host, port
        except ValueError:
            pass
        return None

    def _fetch_text(self, url):
        req = requests.Request("GET", url, headers={"User-Agent": USER_AGENT})
        with requests.Session().send(req.prepare(), timeout=15) as r:
            return r.text

    def _load(self):
        if self._loaded:
            return
        self._loaded = True
        seen: Set[Tuple[str, int]] = set()
        entries: List[ProxyEntry] = []

        def add(host, port, proto):
            key = (host, port)
            if key in seen:
                return
            seen.add(key)
            entries.append(ProxyEntry(host=host, port=port, protocol=proto))

        for url in UK_PROXY_SOURCES:
            try:
                text = self._fetch_text(url)
            except Exception as exc:
                print(f"  ⚠ proxy src {url.split('/')[-1]}: {exc}")
                continue
            if url.endswith(".json"):
                try:
                    data = json.loads(text)
                except Exception:
                    continue
                items = data if isinstance(data, list) else data.get("proxies", [])
                for item in items:
                    geo = item.get("geolocation", {}) or {}
                    country = (geo.get("country", {}) or {}).get("iso_code", "")
                    if country.upper() != "GB":
                        continue
                    host = item.get("ip") or item.get("host") or ""
                    port = item.get("port")
                    proto = (item.get("protocol") or "http").lower()
                    if host and port:
                        add(str(host), int(port), "socks" if "socks" in proto else "http")
            else:
                proto = "socks" if "socks" in url else "http"
                for line in text.splitlines():
                    parsed = self._parse_ip_port(line)
                    if parsed:
                        add(parsed[0], parsed[1], proto)

        random.shuffle(entries)
        self._proxies = entries
        print(f"  ✓ Proxy pool: {len(entries)} candidate(s)")

    def _is_alive(self, e):
        if e.successes > 0:
            return e.failures < self.FAILURE_THRESHOLD
        return e.failures < 1

    def next(self):
        self._load()
        with self._lock:
            n = len(self._proxies)
            for _ in range(n * 2):
                if not self._proxies:
                    break
                self._cursor %= len(self._proxies)
                e = self._proxies[self._cursor]
                self._cursor += 1
                if self._is_alive(e):
                    return e
        with self._lock:
            self._resets += 1
            self._loaded = False
            self._proxies = []
            self._cursor = 0
        self._load()
        with self._lock:
            if self._proxies:
                return self._proxies[0]
        return None

    def mark_success(self, e):
        with self._lock:
            e.successes += 1
            e.attempts += 1

    def mark_failure(self, e):
        with self._lock:
            e.failures += 1
            e.attempts += 1

    def summary(self):
        self._load()
        total = len(self._proxies)
        alive = sum(1 for p in self._proxies if self._is_alive(p))
        return f"{alive}/{total} alive (resets={self._resets})"


_PROXY_POOL = UKProxyPool()


# ─── Flicks HTTP ────────────────────────────────────────────────────────
def _do_get(url, headers, proxy=None, timeout=15):
    session = cffi_requests.Session(impersonate="chrome124")
    try:
        kw = {"headers": headers, "timeout": timeout, "allow_redirects": True}
        if proxy is not None:
            kw["proxies"] = {"http": proxy.url(), "https": proxy.url()}
        return session.get(url, **kw)
    finally:
        try:
            session.close()
        except Exception:
            pass


def flicks_get(url, is_ajax=False, geo_region=None, referer=None,
               flaresolverr_fallback=False):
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
        geo_json = json.dumps({"gps": None, "region": geo_region, "choice": "region"},
                              separators=(",", ":"))
        cookies["geo"] = urllib.parse.quote(geo_json)
    headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())

    for attempt in range(FLICKS_DIRECT_RETRIES):
        try:
            r = _do_get(url, headers, None, timeout=FLICKS_DIRECT_TIMEOUT)
            if r.status_code in (403, 429):
                break
            if r.status_code >= 500:
                if attempt < FLICKS_DIRECT_RETRIES - 1:
                    time.sleep(1.2 * (2 ** attempt))
                    continue
                break
            r.raise_for_status()
            return r.text
        except Exception:
            if attempt < FLICKS_DIRECT_RETRIES - 1:
                time.sleep(1.2 * (2 ** attempt))
                continue
            break

    tried: Set[Tuple[str, int]] = set()
    for _ in range(FLICKS_MAX_PROXY_ATTEMPTS):
        proxy = _PROXY_POOL.next()
        if proxy is None:
            break
        key = (proxy.host, proxy.port)
        if key in tried:
            continue
        tried.add(key)
        try:
            r = _do_get(url, headers, proxy, timeout=FLICKS_PROXY_TIMEOUT)
            if r.status_code in (403, 429) or r.status_code >= 500:
                _PROXY_POOL.mark_failure(proxy)
                continue
            r.raise_for_status()
            _PROXY_POOL.mark_success(proxy)
            return r.text
        except Exception:
            _PROXY_POOL.mark_failure(proxy)
            continue

    if flaresolverr_fallback:
        try:
            sol = fs_solve(url, max_timeout_ms=60000)
            html = sol.get("response", "")
            if html:
                return html
        except Exception:
            pass

    for attempt in range(2):
        try:
            r = _do_get(url, headers, None, timeout=20)
            if r.status_code in (403, 429):
                time.sleep(FLICKS_LAST_RESORT_BACKOFF * (attempt + 1))
                continue
            r.raise_for_status()
            return r.text
        except Exception:
            if attempt < 1:
                time.sleep(5)
                continue
            break
    return None


def safe_price(raw):
    if raw is None or isinstance(raw, bool):
        return 0.0
    if isinstance(raw, (int, float)):
        return float(raw)
    if not isinstance(raw, str):
        return 0.0
    c = re.sub(r"[^0-9.]", "", raw)
    if not c or c == ".":
        return 0.0
    try:
        return float(c)
    except ValueError:
        return 0.0


def date_to_filename(date):
    yyyy, mm, dd = date.split("-")
    return f"{dd}{mm}{yyyy}.json"


def filter_movies_by_match(movies: List[Dict[str, str]], match: str) -> List[Dict[str, str]]:
    m = (match or "").strip().lower()
    if not m:
        return movies
    return [x for x in movies
            if m in x["slug"].lower() or m in x["title"].lower()]


# ─── FlareSolverr ───────────────────────────────────────────────────────
def fs_solve(url, max_timeout_ms=120000):
    payload = {"cmd": "request.get", "url": url,
               "maxTimeout": max_timeout_ms, "returnOnlyCookies": False}
    r = requests.post(FLARESOLVERR, json=payload,
                      timeout=max_timeout_ms / 1000 + 30)
    r.raise_for_status()
    data = r.json()
    if data.get("status") != "ok":
        raise RuntimeError(f"FlareSolverr failed: {data.get('message')}")
    return data["solution"]


def bootstrap_flicks():
    global FLICKS_COOKIES, FLICKS_UA
    print("▸ bootstrapping Flicks via FlareSolverr …")
    sol = fs_solve(FLICKS_GENRE)
    FLICKS_COOKIES = {c["name"]: c["value"] for c in sol.get("cookies", [])}
    FLICKS_UA = sol.get("userAgent") or USER_AGENT
    print(f"  ✓ {len(FLICKS_COOKIES)} cookies")


def bootstrap_vue():
    global VUE_SESSION
    print("\n▸ bootstrapping Vue via FlareSolverr …")
    sol = fs_solve("https://www.myvue.com/")
    VUE_SESSION = cffi_requests.Session(impersonate="chrome124")
    for c in sol.get("cookies", []):
        VUE_SESSION.cookies.set(c["name"], c["value"],
                                domain=c.get("domain", ".myvue.com"),
                                path=c.get("path", "/"))
    ua = sol.get("userAgent")
    if ua:
        VUE_SESSION.headers["User-Agent"] = ua
    print(f"  ✓ {len(sol.get('cookies', []))} cookies")


# ─── Sessions HTML parser ───────────────────────────────────────────────
class SessionsHTMLParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.cinemas = []
        self._in_article = False
        self._depth = 0
        self._cur = None
        self._in_h4 = self._in_addr = False
        self._in_link = self._in_time = self._in_lbl = self._in_lbl_in = False
        self._cur_sess = None
        self._buf = []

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
                self._cur["flicks_url"] = FLICKS_BASE + href
                self._cur["slug"] = href.strip("/").split("/")[-1]
        if tag == "h4":
            self._in_h4 = True
            self._buf = []
        elif tag == "small" and "cinema-address" in cls:
            self._in_addr = True
            self._buf = []
        elif tag == "a" and "times-calendar-times__button" in cls:
            self._in_link = True
            t24 = ""
            m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)$", a.get("data-optlabel", ""))
            if m:
                t24 = m.group(1)[:5]
            self._cur_sess = {"booking_url": a.get("href", ""),
                              "time_display": "", "time_24h": t24, "formats": []}
        elif self._in_link and tag == "span":
            if "times-calendar-times__el__time" in cls:
                self._in_time = True
                self._buf = []
            elif "times-calendar-times__el__label" in cls:
                self._in_lbl = True
            elif self._in_lbl:
                self._in_lbl_in = True
                self._buf = []

    def handle_endtag(self, tag):
        if not self._in_article or self._cur is None:
            return
        if tag == "h4" and self._in_h4:
            self._cur["name"] = "".join(self._buf).strip()
            self._in_h4 = False
        elif tag == "small" and self._in_addr:
            self._cur["address"] = "".join(self._buf).strip()
            self._in_addr = False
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
            self._cur_sess = None
            self._in_link = False
        elif tag == "article":
            self._depth -= 1
            if self._depth <= 0:
                self.cinemas.append(self._cur)
                self._cur = None
                self._in_article = False

    def handle_data(self, data):
        if self._in_h4 or self._in_addr or self._in_time or self._in_lbl_in:
            self._buf.append(data)


# ─── Genre discovery ───────────────────────────────────────────────────
def discover_top_movies(max_movies: Optional[int] = None,
                        max_pages: Optional[int] = None):
    limit = max_movies if max_movies is not None else TOP_N_MOVIES
    pages_limit = max_pages if max_pages is not None else FLICKS_MAX_PAGES

    queue = [FLICKS_GENRE]
    visited: Set[str] = set()
    movies_ordered: List[Dict[str, str]] = []
    seen: Set[str] = set()

    while queue and len(visited) < pages_limit:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre {len(visited)}/{pages_limit}")
        html = flicks_get(url, flaresolverr_fallback=True)
        if not html:
            continue
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.select("a[href]"):
            if len(movies_ordered) >= limit:
                break
            href = urljoin(FLICKS_BASE, a["href"].strip())
            m = re.match(r"^https?://(?:www\.)?flicks\.co\.uk/movie/([a-z0-9-]+)/?$", href)
            if not m:
                continue
            slug = m.group(1)
            if slug in NON_MOVIE_SLUGS or slug in seen:
                continue
            seen.add(slug)
            title = " ".join(a.get_text(" ", strip=True).split()) or slug.replace("-", " ").title()
            movies_ordered.append({"slug": slug, "title": title[:120]})
            if len(movies_ordered) >= limit:
                break
        if len(movies_ordered) >= limit:
            break
        for a in soup.select('a[href*="page="]'):
            nxt = urljoin(FLICKS_BASE, a["href"])
            if nxt not in visited and nxt not in queue:
                queue.append(nxt)
                break
        time.sleep(FLICKS_DELAY)

    print(f"\n▸ Discovered {len(movies_ordered)} Indian movie(s):")
    for i, m in enumerate(movies_ordered, 1):
        print(f"  {i:>2}. {m['title'][:50]:<50s}  ({m['slug']})")
    return movies_ordered


# ─── Showcase URL helpers ──────────────────────────────────────────────
def extract_showcase_uuid(url: str) -> Optional[str]:
    """Return the first UUID on any *.showcasecinemas.co.uk URL.

    Handles both direct ticketing URLs
      https://tickets.showcasecinemas.co.uk/launch/ticketing/<uuid>
    and Flicks redirect-wrapped ones:
      https://www.flicks.co.uk/redirect/?url=https%3A%2F%2F…%2F<uuid>
    by URL-unquoting first, then scanning for the UUID pattern.
    """
    if not url:
        return None
    raw = urllib.parse.unquote(url)
    if not SHOWCASE_HOST_RE.search(raw):
        return None
    m = SHOWCASE_UUID_RE.search(raw)
    return m.group(0).lower() if m else None


# ─── Session scan ──────────────────────────────────────────────────────
def fetch_region_sessions(movie_slug, region):
    html = flicks_get(
        f"{FLICKS_BASE}/movie/sessions/{movie_slug}/{TARGET_DATE}/region/",
        is_ajax=True, geo_region=region,
        referer=f"{FLICKS_BASE}/movie/{movie_slug}/",
        flaresolverr_fallback=True,
    )
    if not html:
        return []
    parser = SessionsHTMLParser()
    parser.feed(html)
    return parser.cinemas


def scan_all_movies(movies):
    total_tasks = len(movies) * len(REGIONS_TO_TRY)
    print(f"\n▸ Session scan: {len(movies)} movies × {len(REGIONS_TO_TRY)} regions = "
          f"{total_tasks} requests")
    print(f"  Proxy pool: {_PROXY_POOL.summary()}")

    movie_data = {
        m["slug"]: {"slug": m["slug"], "title": m["title"],
                    "cineworld_sessions": {}, "vue_sessions": {},
                    "showcase_sessions": {},
                    "regions_found": set()}
        for m in movies
    }
    tasks = [(m, r) for m in movies for r in REGIONS_TO_TRY]
    done = empty = 0
    _update_watchdog(label="scan", done=0, total=total_tasks)

    with ThreadPoolExecutor(max_workers=FLICKS_WORKERS) as pool:
        futures = {pool.submit(fetch_region_sessions, m["slug"], r): (m, r)
                   for m, r in tasks}
        for fut in as_completed(futures):
            movie, region = futures[fut]
            done += 1
            _update_watchdog(done=done)
            try:
                cinemas = fut.result()
            except Exception:
                cinemas = []
            if not cinemas:
                empty += 1
            else:
                movie_data[movie["slug"]]["regions_found"].add(region)
                for cinema in cinemas:
                    for sess in cinema.get("sessions", []):
                        url = sess.get("booking_url", "")

                        cw = CINEWORLD_SESSION_PAT.search(url)
                        if cw:
                            movie_data[movie["slug"]]["cineworld_sessions"][cw.group(1)] = {
                                "cinema": cinema.get("name", ""),
                                "time_24h": sess.get("time_24h") or "",
                                "time_display": sess.get("time_display") or "",
                                "formats": sess.get("formats", []),
                                "region": region,
                            }
                            continue

                        vue = VUE_SESSION_PAT.search(url)
                        if vue:
                            cid, fid, sid = vue.groups()
                            movie_data[movie["slug"]]["vue_sessions"][sid] = {
                                "cinema_id": cid, "cinema": cinema.get("name", ""),
                                "film_id": fid,
                                "time_24h": sess.get("time_24h") or "",
                                "time_display": sess.get("time_display") or "",
                                "formats": sess.get("formats", []),
                                "region": region,
                            }
                            continue

                        # ══ SHOWCASE ═════════════════════════════════════
                        sc_uuid = extract_showcase_uuid(url)
                        if sc_uuid:
                            movie_data[movie["slug"]]["showcase_sessions"][sc_uuid] = {
                                "cinema": cinema.get("name", ""),
                                "time_24h": sess.get("time_24h") or "",
                                "time_display": sess.get("time_display") or "",
                                "formats": sess.get("formats", []),
                                "region": region,
                                "booking_url": url,
                            }
                            continue

            if done % 50 == 0:
                print(f"  … {done}/{total_tasks} "
                      f"(empty={empty}, {_PROXY_POOL.summary()})")

    print(f"\n▸ Scan results:")
    result = []
    for movie in movies:
        data = movie_data[movie["slug"]]
        cw_count = len(data["cineworld_sessions"])
        vue_count = len(data["vue_sessions"])
        sh_count = len(data["showcase_sessions"])
        regions = len(data["regions_found"])
        if cw_count or vue_count or sh_count:
            result.append(data)
            print(f"  ✓ {movie['title'][:40]:<40s}  CW={cw_count:>3d}  VUE={vue_count:>3d}  "
                  f"SH={sh_count:>3d}  ({regions} region(s))")
        else:
            print(f"  · {movie['title'][:40]:<40s}  (no sessions on {TARGET_DATE})")
    return result


# ─── Cineworld OCAPI ────────────────────────────────────────────────────
def fetch_cineworld_guest_token():
    print("  ▸ Cineworld guest token …")
    page = f"{CINEWORLD_WEB_BASE}/order/showtimes/103-123223/seats"
    r = requests.get(page, headers={
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "User-Agent": USER_AGENT,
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


def cineworld_ocapi_get(path, token):
    r = requests.get(f"{CINEWORLD_API_BASE}{path}",
                     headers={**CINEWORLD_HEADERS,
                              "Authorization": f"Bearer {token}"},
                     timeout=25)
    r.raise_for_status()
    return r.json()


def fetch_cineworld_seat_stats_direct(sid, token):
    data = cineworld_ocapi_get(f"/ocapi/v1/showtimes/{sid}/seat-availability", token)
    summary = data.get("summary") or {}
    seats = data.get("seatAvailabilities") or []
    sold = sum(1 for s in seats if (s.get("status") or "").lower() == "sold")
    total = int(summary.get("totalCount") or len(seats))
    return {"sold": sold, "total": total}


def _retry_after_seconds(exc) -> Optional[float]:
    if not isinstance(exc, requests.exceptions.HTTPError) or exc.response is None:
        return None
    ra = exc.response.headers.get("Retry-After")
    if not ra:
        return None
    try:
        return float(ra)
    except ValueError:
        return None


def enrich_cineworld_three_phase(movies_data):
    global CW_GUEST_TOKEN

    tasks: List[Tuple[Dict[str, Any], str]] = []
    seen_sids: Set[str] = set()
    for info in movies_data:
        for sid in info["cineworld_sessions"]:
            if sid in seen_sids:
                continue
            seen_sids.add(sid)
            tasks.append((info, sid))
    if not tasks:
        print("  · no Cineworld sessions to enrich")
        return
    print(f"  ▸ Cineworld enrichment: {len(tasks)} session(s)")

    def apply_result(info, sid, stats):
        entry = info["cineworld_sessions"][sid]
        entry["seats"] = stats
        entry["cinema_ocapi"] = entry.get("cinema", "")
        entry["time_ocapi"] = entry.get("time_24h", "")
        entry["formats_ocapi"] = entry.get("formats", [])

    def is_429(exc):
        return (isinstance(exc, requests.exceptions.HTTPError)
                and exc.response is not None
                and exc.response.status_code == 429)

    def status_code(exc):
        if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
            return exc.response.status_code
        return None

    phase1_failed: List[Tuple[Dict[str, Any], str]] = []
    phase2_failed: List[Tuple[Dict[str, Any], str]] = []
    phase3_failed: List[Tuple[Dict[str, Any], str]] = []
    loaded = 0

    # ── PHASE 1 ────────────────────────────────────────────────────
    workers_p1 = min(CW_ENRICH_WORKERS, 6)
    _update_watchdog(label="cw-phase1", done=0, total=len(tasks))
    hit_429_p1 = False

    with ThreadPoolExecutor(max_workers=workers_p1) as pool:
        futures = {pool.submit(fetch_cineworld_seat_stats_direct, sid, CW_GUEST_TOKEN): (info, sid)
                   for info, sid in tasks}
        done = 0
        for fut in as_completed(futures):
            info, sid = futures[fut]
            done += 1
            _update_watchdog(done=done)
            try:
                stats = fut.result()
                apply_result(info, sid, stats)
                loaded += 1
            except requests.exceptions.HTTPError as exc:
                if is_429(exc):
                    hit_429_p1 = True
                phase1_failed.append((info, sid))
            except Exception:
                phase1_failed.append((info, sid))

    print(f"  [phase 1] {loaded}/{len(tasks)} OK · {len(phase1_failed)} failed")
    if not phase1_failed:
        print(f"  ✓ All {loaded} sessions enriched")
        return

    if hit_429_p1:
        wait = max(5.0, CW_COOLDOWN_SECONDS)
        print(f"  ⏸ 429 in phase 1 — cooling {wait:.0f}s before slow retry")
        time.sleep(wait)

    # ── PHASE 2 ────────────────────────────────────────────────────
    print(f"  [phase 2] slow retry: {len(phase1_failed)} show(s), "
          f"circuit-breaker after {CW_429_STREAK_LIMIT} consecutive 429s")
    _update_watchdog(label="cw-phase2", done=0, total=len(phase1_failed))

    consecutive_429 = 0
    for idx, (info, sid) in enumerate(phase1_failed):
        _update_watchdog(done=idx + 1)
        success = False

        for attempt in range(1, CW_SLOW_MAX_ATTEMPTS + 1):
            try:
                stats = fetch_cineworld_seat_stats_direct(sid, CW_GUEST_TOKEN)
                apply_result(info, sid, stats)
                loaded += 1
                success = True
                consecutive_429 = 0
                break
            except requests.exceptions.HTTPError as exc:
                code = status_code(exc)
                if code == 429:
                    consecutive_429 += 1
                    if consecutive_429 >= CW_429_STREAK_LIMIT:
                        print(f"  ⏸ {consecutive_429} consecutive 429s → "
                              f"long cooldown {CW_LONG_COOLDOWN:.0f}s")
                        time.sleep(CW_LONG_COOLDOWN)
                        consecutive_429 = 0
                        try:
                            stats = fetch_cineworld_seat_stats_direct(sid, CW_GUEST_TOKEN)
                            apply_result(info, sid, stats)
                            loaded += 1
                            success = True
                            break
                        except Exception:
                            break
                    wait = _retry_after_seconds(exc) or min(
                        CW_MAX_BACKOFF, 2.0 * (2 ** (attempt - 1))
                    )
                    if wait > 0.1:
                        time.sleep(wait)
                    continue
                if code in (500, 502, 503, 504) and attempt < CW_SLOW_MAX_ATTEMPTS:
                    time.sleep(2.0)
                    continue
                break
            except Exception:
                if attempt < CW_SLOW_MAX_ATTEMPTS:
                    time.sleep(2.0)
                    continue
                break

        if not success:
            phase2_failed.append((info, sid))
        if idx < len(phase1_failed) - 1:
            time.sleep(CW_SLOW_GAP_SECONDS)

    recovered_p2 = len(phase1_failed) - len(phase2_failed)
    print(f"  [phase 2] {recovered_p2} recovered · {len(phase2_failed)} still failing")
    if not phase2_failed:
        print(f"  ✓ Enrichment complete: {loaded}/{len(tasks)} sessions")
        return

    # ── PHASE 3 ────────────────────────────────────────────────────
    print(f"  [phase 3] final retry: {len(phase2_failed)} show(s)")
    _update_watchdog(label="cw-phase3", done=0, total=len(phase2_failed))
    for idx, (info, sid) in enumerate(phase2_failed):
        _update_watchdog(done=idx + 1)
        try:
            stats = fetch_cineworld_seat_stats_direct(sid, CW_GUEST_TOKEN)
            apply_result(info, sid, stats)
            loaded += 1
        except requests.exceptions.HTTPError as exc:
            if status_code(exc) == 429:
                wait = _retry_after_seconds(exc) or CW_LONG_COOLDOWN
                print(f"  ⏸ {sid} 429 in final retry — cooling {wait:.0f}s")
                time.sleep(wait)
                try:
                    stats = fetch_cineworld_seat_stats_direct(sid, CW_GUEST_TOKEN)
                    apply_result(info, sid, stats)
                    loaded += 1
                except Exception:
                    phase3_failed.append((info, sid))
            else:
                phase3_failed.append((info, sid))
        except Exception:
            phase3_failed.append((info, sid))

        if idx < len(phase2_failed) - 1:
            time.sleep(CW_SLOW_GAP_SECONDS)

    recovered_p3 = len(phase2_failed) - len(phase3_failed)
    print(f"  [phase 3] {recovered_p3} recovered · "
          f"{len(phase3_failed)} permanently failed")
    if phase3_failed:
        ids = [sid for _, sid in phase3_failed[:8]]
        suffix = " …" if len(phase3_failed) > 8 else ""
        print(f"  Failed IDs: {', '.join(ids)}{suffix}")
    print(f"  ✓ Final: {loaded}/{len(tasks)} sessions enriched")


# ─── Vue enrichment ────────────────────────────────────────────────────
def vue_api_get(path):
    r = VUE_SESSION.get(f"{VUE_API}{path}", headers=VUE_HEADERS, timeout=20)
    r.raise_for_status()
    return r.json()


def parse_seat_totals(seats):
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


def enrich_vue_parallel(movies_data):
    print(f"  ▸ Fetching Vue prices per (cinema, film) pair …")
    price_map_global: Dict[str, Any] = {}
    pairs: Set[Tuple[str, str]] = set()
    for info in movies_data:
        for v in info["vue_sessions"].values():
            pairs.add((v["cinema_id"], v["film_id"]))

    def fetch_prices(pair):
        cid, fid = pair
        try:
            data = vue_api_get(
                f"/showings/cinemas/{cid}/films?filmId={fid}&includesSession=true"
            )
            for film in data.get("result", []):
                for group in film.get("showingGroups", []):
                    if (group.get("date") or "")[:10] != TARGET_DATE:
                        continue
                    for s in group.get("sessions", []):
                        price_map_global[str(s["sessionId"])] = s.get("formattedPrice")
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=VUE_ENRICH_WORKERS) as pool:
        list(pool.map(fetch_prices, pairs))

    tasks = [(info, sid) for info in movies_data for sid in info["vue_sessions"]]
    print(f"  ▸ Enriching {len(tasks)} Vue session(s) …")
    done = failed = 0
    _update_watchdog(label="vue-enrich", done=0, total=len(tasks))

    def do_one(info, sid):
        v = info["vue_sessions"][sid]
        data = vue_api_get(f"/booking/Session/{v['cinema_id']}/{sid}/seats")
        total, sold = parse_seat_totals(data.get("result", {}))
        v["seats"] = {"sold": sold, "total": total}
        v["price"] = safe_price(price_map_global.get(sid))

    with ThreadPoolExecutor(max_workers=VUE_ENRICH_WORKERS) as pool:
        futures = {pool.submit(do_one, info, sid): (info, sid)
                   for info, sid in tasks}
        for fut in as_completed(futures):
            done += 1
            _update_watchdog(done=done)
            try:
                fut.result()
            except Exception as exc:
                failed += 1
                if failed <= 5:
                    print(f"  ✗ Vue {futures[fut][1]}: {exc}")


# ══ SHOWCASE enrichment (Peach seatpreview) ═════════════════════════════
def _showcase_post(path: str, uuid: str) -> requests.Response:
    """Single POST to tickets.showcasecinemas.co.uk. No auth, no cookies."""
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-GB,en;q=0.9",
        "Content-Type": "application/json",
        "Origin": SHOWCASE_TICKETS_BASE,
        "Referer": f"{SHOWCASE_TICKETS_BASE}/launch/ticketing/{uuid}",
        "User-Agent": USER_AGENT,
    }
    return requests.post(
        f"{SHOWCASE_TICKETS_BASE}{path}",
        json={
            "circuitId": SHOWCASE_VISTA_CIRCUIT_ID,
            "boxofficeCircuitId": SHOWCASE_BOXOFFICE_CIRCUIT_ID,
            "selectedLanguageCulture": "en-GB",
        },
        headers=headers,
        timeout=18,
    )


def parse_showcase_seat_totals(data: Dict[str, Any]) -> Dict[str, int]:
    """Parse a Peach seatpreview payload into {sold, total, available, ...}.

    Showcase's Peach backend collapses Sold + permanent house/broken seats
    under `isUnavailable=True`/`status=1`. We follow the same code mapping
    used by the standalone extractor so counts stay consistent.
    """
    rows = (
        (data.get("selectSeatsModel") or {})
        .get("seatsLayoutModel", {})
        .get("rows")
        or []
    )
    total = available = sold = house = broken = reserved = 0
    for raw_row in rows:
        for s in raw_row.get("seats") or []:
            if not s or not s.get("isASeat"):
                continue
            code = int(s.get("status") or 0)
            is_unavail = bool(s.get("isUnavailable"))
            total += 1
            if code == 0 and not is_unavail:
                available += 1
            elif code == 2:
                house += 1
            elif code == 4:
                broken += 1
            elif code in (3, 5):
                reserved += 1
            else:
                sold += 1
    return {
        "sold": sold,
        "total": total,
        "available": available,
        "house": house,
        "broken": broken,
        "reserved": reserved,
    }


def fetch_showcase_seat_stats(uuid: str) -> Dict[str, int]:
    """Fetch a single Showcase session's live seat availability."""
    r = _showcase_post(f"/api/launch/seatpreview/{uuid}", uuid)
    r.raise_for_status()
    data = r.json() if r.text.lstrip().startswith("{") else {}
    return parse_showcase_seat_totals(data)


def _fetch_showcase_with_retry(uuid: str) -> Dict[str, int]:
    for attempt in range(SHOWCASE_MAX_RETRIES + 1):
        try:
            return fetch_showcase_seat_stats(uuid)
        except requests.exceptions.HTTPError as exc:
            code = exc.response.status_code if exc.response is not None else None
            if code in (429, 500, 502, 503, 504) and attempt < SHOWCASE_MAX_RETRIES:
                wait = (SHOWCASE_COOLDOWN_SECONDS if code == 429
                        else min(SHOWCASE_COOLDOWN_SECONDS, 3.0 * (attempt + 1)))
                print(f"  [showcase retry] HTTP {code} {uuid[:8]}… cooling {wait:.0f}s")
                time.sleep(wait)
                continue
            raise
    raise RuntimeError(f"Showcase max retries for {uuid}")


def enrich_showcase_parallel(movies_data):
    tasks: List[Tuple[Dict[str, Any], str]] = []
    seen: Set[str] = set()
    for info in movies_data:
        for sid in info.get("showcase_sessions", {}):
            if sid in seen:
                continue
            seen.add(sid)
            tasks.append((info, sid))
    if not tasks:
        print("  · no Showcase sessions to enrich")
        return

    print(f"  ▸ Showcase enrichment: {len(tasks)} session(s)")
    done = failed = 0
    _update_watchdog(label="showcase-enrich", done=0, total=len(tasks))

    def do_one(info, sid):
        stats = _fetch_showcase_with_retry(sid)
        entry = info["showcase_sessions"][sid]
        entry["seats"] = stats
        entry["cinema_sc"] = entry.get("cinema", "")
        entry["time_sc"] = entry.get("time_24h", "")
        entry["formats_sc"] = entry.get("formats", [])

    with ThreadPoolExecutor(max_workers=SHOWCASE_ENRICH_WORKERS) as pool:
        futures = {pool.submit(do_one, info, sid): (info, sid)
                   for info, sid in tasks}
        for fut in as_completed(futures):
            done += 1
            _update_watchdog(done=done)
            try:
                fut.result()
            except Exception as exc:
                failed += 1
                if failed <= 5:
                    print(f"  ✗ Showcase {futures[fut][1][:8]}…: {exc}")

    print(f"  ✓ Showcase: {done - failed}/{done} session(s) enriched")


# ─── Summary + merge helpers ────────────────────────────────────────────
def _recompute_chain(showtimes: List[Dict[str, Any]]) -> Dict[str, Any]:
    tickets = sum((s.get("seats") or {}).get("sold", 0) for s in showtimes)
    capacity = sum((s.get("seats") or {}).get("total", 0) for s in showtimes)
    gross = 0.0
    for s in showtimes:
        sold = (s.get("seats") or {}).get("sold", 0)
        price = s.get("price") or s.get("estimated_price") or 0
        gross += sold * price
    atp = gross / tickets if tickets > 0 else 0.0
    fresh = sum(1 for s in showtimes if s.get("source") == "fresh")
    adv_only = sum(1 for s in showtimes if s.get("source") == "advance")
    return {
        "shows": len(showtimes),
        "tickets": tickets,
        "capacity": capacity,
        "atp": round(atp, 2),
        "gross": round(gross, 2),
        "source_breakdown": {"fresh": fresh, "advance_only": adv_only},
        "showtimes": showtimes,
    }


def _combine_chain_totals(*chains: Dict[str, Any]) -> Dict[str, Any]:
    """Variadic — works with 2 or 3 (or more) chain dicts."""
    shows = sum(c.get("shows", 0) for c in chains)
    tickets = sum(c.get("tickets", 0) for c in chains)
    capacity = sum(c.get("capacity", 0) for c in chains)
    gross = sum(c.get("gross", 0.0) for c in chains)
    atp = gross / tickets if tickets > 0 else 0.0
    fresh = sum((c.get("source_breakdown") or {}).get("fresh", 0) for c in chains)
    adv = sum((c.get("source_breakdown") or {}).get("advance_only", 0) for c in chains)
    return {
        "shows": shows,
        "tickets": tickets,
        "capacity": capacity,
        "gross": round(gross, 2),
        "atp": round(atp, 2),
        "source_breakdown": {"fresh": fresh, "advance_only": adv},
    }


def _show_key(s: Dict[str, Any]) -> str:
    return str(s.get("session_id") or s.get("showtime_id") or "")


def _merge_chain(adv: Dict[str, Any], fresh: Dict[str, Any]) -> Dict[str, Any]:
    adv_shows = {_show_key(s): s for s in (adv.get("showtimes") or []) if _show_key(s)}
    fresh_shows = {_show_key(s): s for s in (fresh.get("showtimes") or []) if _show_key(s)}

    merged: List[Dict[str, Any]] = []
    for sid in set(adv_shows) | set(fresh_shows):
        a = adv_shows.get(sid)
        f = fresh_shows.get(sid)
        if f is None:
            e = dict(a)
            e["source"] = "advance"
            merged.append(e)
        elif a is None:
            e = dict(f)
            e["source"] = "fresh"
            merged.append(e)
        else:
            a_sold = (a.get("seats") or {}).get("sold", 0)
            f_sold = (f.get("seats") or {}).get("sold", 0)
            base = f if f_sold >= a_sold else a
            e = dict(base)
            e["source"] = "fresh" if f_sold >= a_sold else "advance"
            e["merged_from_both"] = True
            merged.append(e)

    merged.sort(key=lambda s: (s.get("cinema", ""), s.get("time", "")))
    return _recompute_chain(merged)


def merge_movie_dicts(adv_movies: Dict[str, Any],
                      fresh_movies: Dict[str, Any]) -> Dict[str, Any]:
    merged: Dict[str, Any] = {}
    for title in set(adv_movies) | set(fresh_movies):
        adv = adv_movies.get(title)
        fresh = fresh_movies.get(title)
        if adv is None:
            merged[title] = fresh
            continue
        if fresh is None:
            merged[title] = adv
            continue
        v = _merge_chain(adv.get("vue", {}), fresh.get("vue", {}))
        c = _merge_chain(adv.get("cineworld", {}), fresh.get("cineworld", {}))
        s = _merge_chain(adv.get("showcase", {}), fresh.get("showcase", {}))
        merged[title] = {
            "slug": fresh.get("slug") or adv.get("slug"),
            "title": fresh.get("title") or adv.get("title"),
            "vue": v,
            "cineworld": c,
            "showcase": s,
            "combined": _combine_chain_totals(v, c, s),
        }
    return merged


def compute_summary(movie_info):
    # ── Vue ────────────────────────────────────────────────────────────
    vue_showtimes = []
    for sid, info in sorted(movie_info["vue_sessions"].items(),
                            key=lambda x: (x[1].get("cinema", ""),
                                           x[1].get("time_24h", ""))):
        seat = info.get("seats")
        if not seat or seat["total"] == 0:
            continue
        price = info.get("price") or 7.0
        vue_showtimes.append({
            "cinema": info.get("cinema", ""),
            "cinema_id": info["cinema_id"],
            "time": info.get("time_24h", ""),
            "formats": info.get("formats", []),
            "session_id": sid,
            "seats": seat,
            "price": round(price, 2),
            "source": "fresh",
        })
    vue = _recompute_chain(vue_showtimes)

    # Estimated ATPs for chains without live pricing
    vue_atp = vue["atp"]
    cw_atp = (vue_atp * 1.20) if vue_atp > 0 else 8.0
    sh_atp = (vue_atp * 1.10) if vue_atp > 0 else 7.50

    # ── Cineworld ──────────────────────────────────────────────────────
    cw_showtimes = []
    for sid, info in sorted(movie_info["cineworld_sessions"].items(),
                            key=lambda x: (x[1].get("cinema", ""),
                                           x[1].get("time_24h", ""))):
        seat = info.get("seats")
        if not seat or seat["total"] == 0:
            continue
        cw_showtimes.append({
            "cinema": info.get("cinema_ocapi") or info.get("cinema", ""),
            "time": info.get("time_ocapi") or info.get("time_24h", ""),
            "formats": info.get("formats_ocapi") or info.get("formats", []),
            "showtime_id": sid,
            "seats": seat,
            "estimated_price": round(cw_atp, 2),
            "source": "fresh",
        })
    cw = _recompute_chain(cw_showtimes)

    # ── Showcase ───────────────────────────────────────────────────────
    sh_showtimes = []
    for sid, info in sorted(movie_info.get("showcase_sessions", {}).items(),
                            key=lambda x: (x[1].get("cinema", ""),
                                           x[1].get("time_24h", ""))):
        seat = info.get("seats")
        if not seat or seat["total"] == 0:
            continue
        sh_showtimes.append({
            "cinema": info.get("cinema_sc") or info.get("cinema", ""),
            "time": info.get("time_sc") or info.get("time_24h", ""),
            "formats": info.get("formats_sc") or info.get("formats", []),
            "session_id": sid,
            "seats": seat,
            "estimated_price": round(sh_atp, 2),
            "source": "fresh",
        })
    showcase = _recompute_chain(sh_showtimes)

    combined = _combine_chain_totals(vue, cw, showcase)

    return {
        "slug": movie_info["slug"],
        "title": movie_info["title"],
        "vue": vue,
        "cineworld": cw,
        "showcase": showcase,
        "combined": combined,
    }


# ─── Pipeline pieces ───────────────────────────────────────────────────
def run_discovery_only(args):
    _start_watchdog()
    bootstrap_flicks()

    discover_max = args.discover_max if args.discover_max is not None else (
        100 if args.match else TOP_N_MOVIES
    )
    max_pages = args.max_pages if args.max_pages is not None else (
        8 if args.match else FLICKS_MAX_PAGES
    )
    movies = discover_top_movies(max_movies=discover_max, max_pages=max_pages)

    if args.match:
        movies = filter_movies_by_match(movies, args.match)
        if not movies:
            print(f"✗ No movies matched '{args.match}'")
            _WATCHDOG_STOP.set()
            return 1
        print(f"▸ Filtered to {len(movies)} movie(s) matching '{args.match}'")

    payload = {
        "schema_version": 3,
        "target_date": TARGET_DATE,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "match": args.match,
        "movies": movies,
    }
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(json.dumps(payload, indent=2))
        print(f"\n  → movie list written to {args.output}")
    print(f"\nMOVIES_JSON={json.dumps(payload)}")
    _WATCHDOG_STOP.set()
    return 0


def run_shard(args):
    _start_watchdog()

    movies: Optional[List[Dict[str, str]]] = None
    if args.movies_file:
        raw = json.loads(Path(args.movies_file).read_text())
        movies = raw.get("movies", []) if isinstance(raw, dict) else raw
    elif args.movies_json:
        movies = json.loads(args.movies_json)
        if isinstance(movies, dict):
            movies = movies.get("movies", [])
    elif os.environ.get("MOVIES_JSON"):
        movies = json.loads(os.environ["MOVIES_JSON"])
        if isinstance(movies, dict):
            movies = movies.get("movies", [])
    if movies is None:
        bootstrap_flicks()
        movies = discover_top_movies()

    out_path = args.shard_output or f"shard-{args.shard}.json"
    Path(out_path).parent.mkdir(parents=True, exist_ok=True)

    if args.shard >= len(movies):
        print(f"▸ Shard {args.shard}/{args.total_shards}: no movie assigned "
              f"(only {len(movies)} discovered)")
        Path(out_path).write_text(json.dumps({
            "schema_version": 3,
            "target_date": TARGET_DATE,
            "shard": args.shard,
            "total_shards": args.total_shards,
            "movies": {},
        }, indent=2))
        print(f"  → {out_path} (empty)")
        _WATCHDOG_STOP.set()
        return 0

    movie = movies[args.shard]
    print(f"▸ Shard {args.shard}/{args.total_shards}: "
          f"{movie['title']} ({movie['slug']})")

    bootstrap_flicks()
    movies_data = scan_all_movies([movie])

    summaries = []
    if movies_data:
        try:
            global CW_GUEST_TOKEN
            CW_GUEST_TOKEN = fetch_cineworld_guest_token()
            enrich_cineworld_three_phase(movies_data)
        except Exception as exc:
            print(f"  ⚠ Cineworld enrichment failed: {exc}")
        try:
            bootstrap_vue()
            enrich_vue_parallel(movies_data)
        except Exception as exc:
            print(f"  ⚠ Vue enrichment failed: {exc}")
        try:
            enrich_showcase_parallel(movies_data)
        except Exception as exc:
            print(f"  ⚠ Showcase enrichment failed: {exc}")
        summaries = [compute_summary(info) for info in movies_data]

    payload = {
        "schema_version": 3,
        "target_date": TARGET_DATE,
        "shard": args.shard,
        "total_shards": args.total_shards,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "movies": {s["title"]: s for s in summaries},
    }
    Path(out_path).write_text(json.dumps(payload, indent=2, ensure_ascii=False))
    print(f"  → {out_path}  ({len(summaries)} movie(s))")

    _WATCHDOG_STOP.set()
    return 0


def run_combine(args):
    paths = sorted(glob.glob(args.shards_glob))
    print(f"▸ Combining {len(paths)} shard file(s)")

    fresh_movies: Dict[str, Any] = {}
    for p in paths:
        try:
            data = json.loads(Path(p).read_text())
        except Exception as exc:
            print(f"  ⚠ {p}: {exc}")
            continue
        for title, m in data.get("movies", {}).items():
            fresh_movies[title] = m
    print(f"  Fresh shards contributed: {len(fresh_movies)} movie(s)")

    merge_dirs = [d.strip() for d in (args.merge_from or "").split(",") if d.strip()]
    merge_stats: Dict[str, int] = {}
    all_movies: Dict[str, Any] = fresh_movies

    for mdir in merge_dirs:
        mp = Path(mdir) / date_to_filename(TARGET_DATE)
        if not mp.exists():
            print(f"  · no existing {mp} (skip)")
            continue
        try:
            old = json.loads(mp.read_text()).get("movies", {})
        except Exception as exc:
            print(f"  ⚠ {mp}: {exc}")
            continue
        before = len(all_movies)
        all_movies = merge_movie_dicts(old, all_movies)
        merge_stats[mdir] = len(old)
        print(f"  ✓ merged {len(old)} movie(s) from {mp} "
              f"({before} fresh → {len(all_movies)} total)")

    if args.output_filter_match:
        m = args.output_filter_match.strip().lower()
        all_movies = {t: d for t, d in all_movies.items()
                      if m in t.lower() or m in (d.get("slug") or "").lower()}
        print(f"▸ Filtered output → {len(all_movies)} movie(s) "
              f"matching '{args.output_filter_match}'")

    if not all_movies:
        print("  ⚠ No data to combine (no shards, no prior data) — skipping write")
        return 0

    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)
    fname = date_to_filename(TARGET_DATE)
    out_path = out_dir / fname

    payload = {
        "schema_version": 3,
        "target_date": TARGET_DATE,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": args.mode_label,
        "cinema_chains": ["Cineworld", "Vue", "Showcase"],
        "top_n_movies": TOP_N_MOVIES,
        "data_sources": {
            "fresh_shards": len(paths),
            "merged_from": merge_stats,
            "movie_count": len(all_movies),
        },
        "movies": all_movies,
    }
    out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False))
    print(f"  → {out_path}  ({len(all_movies)} movie(s))")

    index_path = out_dir / "index.json"
    dates: Dict[str, Dict[str, str]] = {}
    if index_path.exists():
        try:
            dates = {d["date"]: d for d in json.loads(index_path.read_text()).get("dates", [])
                     if isinstance(d, dict) and "date" in d}
        except Exception:
            dates = {}
    dates[TARGET_DATE] = {"date": TARGET_DATE, "file": fname, "mode": args.mode_label}
    index_path.write_text(json.dumps({
        "schema_version": 3,
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cinema_chains": ["Cineworld", "Vue", "Showcase"],
        "dates": sorted(dates.values(), key=lambda d: d["date"]),
    }, indent=2))
    print(f"  → {index_path} updated")

    if all_movies:
        print("\n" + "═" * 118)
        print(f"  {args.mode_label.upper()} — {TARGET_DATE}")
        print("═" * 118)
        print(f"  {'Movie':<28s} | {'CW':>3s} {'Tix':>5s} | "
              f"{'VUE':>3s} {'Tix':>6s} | {'SH':>3s} {'Tix':>5s} | "
              f"{'Tot':>5s} {'Gross':>11s}")
        print("  " + "─" * 114)
        for title in sorted(all_movies,
                            key=lambda t: -all_movies[t]["combined"]["tickets"]):
            s = all_movies[title]
            cw, vue = s["cineworld"], s["vue"]
            sh = s.get("showcase") or {"shows": 0, "tickets": 0}
            cb = s["combined"]
            print(f"  {title[:28]:<28s} | {cw['shows']:>3d} {cw['tickets']:>5d} | "
                  f"{vue['shows']:>3d} {vue['tickets']:>6d} | "
                  f"{sh['shows']:>3d} {sh['tickets']:>5d} | "
                  f"{cb['tickets']:>5d} £{cb['gross']:>10,.0f}")
        print("═" * 118)
    return 0


def run_full(args):
    global CW_GUEST_TOKEN
    print(f"▸ Merged Cineworld+Vue+Showcase — {TARGET_DATE}")
    t_start = time.time()
    _start_watchdog()

    bootstrap_flicks()
    movies = discover_top_movies(max_movies=args.discover_max,
                                 max_pages=args.max_pages)
    if args.match:
        movies = filter_movies_by_match(movies, args.match)
    if not movies:
        print("✗ no Indian movies discovered")
        _WATCHDOG_STOP.set()
        return 1

    movies_data = scan_all_movies(movies)
    if not movies_data:
        print("No movies with sessions — done")
        _WATCHDOG_STOP.set()
        return 0

    print(f"\n▸ Cineworld enrichment …")
    CW_GUEST_TOKEN = fetch_cineworld_guest_token()
    enrich_cineworld_three_phase(movies_data)

    bootstrap_vue()
    print(f"\n▸ Vue enrichment …")
    enrich_vue_parallel(movies_data)

    print(f"\n▸ Showcase enrichment …")
    enrich_showcase_parallel(movies_data)

    summaries = [compute_summary(info) for info in movies_data]

    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / date_to_filename(TARGET_DATE)
    payload = {
        "schema_version": 3,
        "target_date": TARGET_DATE,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": "full",
        "cinema_chains": ["Cineworld", "Vue", "Showcase"],
        "top_n_movies": TOP_N_MOVIES,
        "movies": {s["title"]: s for s in summaries},
    }
    out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False))
    print(f"\n  → {out_path} written")
    _WATCHDOG_STOP.set()
    print(f"\n  Total time: {time.time() - t_start:.1f}s")
    return 0


# ─── Entry ─────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Cineworld+Vue+Showcase sharded scraper")
    parser.add_argument("--mode", choices=["full", "discover", "shard", "combine"],
                        default="full")
    parser.add_argument("--shard", type=int, default=0)
    parser.add_argument("--total-shards", type=int, default=TOP_N_MOVIES)
    parser.add_argument("--movies-json", default=None,
                        help="Inline JSON with movie list (legacy)")
    parser.add_argument("--movies-file", default=None,
                        help="Path to movies.json produced by --mode discover")
    parser.add_argument("--output", default=OUTPUT_DIR,
                        help="For discover: file path. For full/combine: directory")
    parser.add_argument("--shard-output", default=None)
    parser.add_argument("--shards-glob", default="shard-*.json")
    parser.add_argument("--match", default=None,
                        help="Filter discovery by case-insensitive substring "
                             "on title or slug (e.g. 'king')")
    parser.add_argument("--discover-max", type=int, default=None,
                        help="Max movies to collect during discovery "
                             "(default: TOP_N, or 100 when --match is set)")
    parser.add_argument("--max-pages", type=int, default=None,
                        help="Max Flicks genre pages to scan "
                             "(default: FLICKS_MAX_PAGES, or 8 when --match is set)")
    parser.add_argument("--merge-from", default=None,
                        help="Comma-separated dirs to merge prior data from "
                             "(e.g. 'data/advance,data/boxoffice')")
    parser.add_argument("--output-filter-match", default=None,
                        help="Filter final combined output to this substring "
                             "on title or slug")
    parser.add_argument("--mode-label", default="advance",
                        choices=["advance", "boxoffice", "custom", "full"])
    args = parser.parse_args()

    if args.mode == "discover":
        return run_discovery_only(args)
    if args.mode == "shard":
        return run_shard(args)
    if args.mode == "combine":
        return run_combine(args)
    return run_full(args)


if __name__ == "__main__":
    sys.exit(main())
