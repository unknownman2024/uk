#!/usr/bin/env python3
"""
Merged Cineworld + Vue UK — Top 5 Indian movies for 2026-12-08

Fixes the 158/365 stall:
  • flicks_get now has max_total_seconds — a HARD wall-clock budget per request.
  • skip_direct=True for session scans (direct always 429s anyway).
  • Session scans use max_total_seconds=24, no FlareSolverr fallback, no Phase D.
  • Genre/movie pages keep full budget + FlareSolverr fallback (critical pages only).
  • Phase D (30-60s backoff) removed entirely — same IP, same 429, dead weight.
  • Watchdog t0 initialised properly (no more 1796706689s elapsed).
  • Pool timeout 12s → 8s, direct timeout 15s → 10s → faster fail-fast.
"""

import json
import os
import random
import re
import sys
import threading
import time
import urllib.parse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
TARGET_DATE = "2026-12-08"
OUTPUT_DIR = "data/advance"
TOP_N_MOVIES = 5

FLICKS_BASE = "https://www.flicks.co.uk"
FLICKS_GENRE = f"{FLICKS_BASE}/genre/bollywood-indian-cinema/"
VUE_API = "https://www.myvue.com/api/microservice"
CINEWORLD_WEB_BASE = "https://web.cineworld.co.uk"
CINEWORLD_API_BASE = "https://digital-api.cineworld.co.uk"
FLARESOLVERR = "http://localhost:8191/v1"

# Flicks — tighter timeouts
FLICKS_WORKERS = 15
FLICKS_MAX_PAGES = 3
FLICKS_DELAY = 0.3
FLICKS_MAX_PROXY_ATTEMPTS = 4
FLICKS_PROXY_TIMEOUT = 8      # was 12 — faster fail-fast
FLICKS_DIRECT_TIMEOUT = 10    # was 15
FLICKS_DIRECT_RETRIES = 2

# Batch scan (session scan) budgets
FLICKS_SCAN_MAX_TOTAL = 24    # hard total seconds per session-scan request
FLICKS_PAGE_MAX_TOTAL = 180   # genre + movie pages get generous budget

# Cineworld
CW_ENRICH_WORKERS = 6
CW_COOLDOWN_SECONDS = 20.0
CW_SLOW_GAP_SECONDS = 3.0

# Vue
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
_WATCHDOG_STATE = {"label": "", "done": 0, "total": 0, "t0": time.time()}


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

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    return t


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
    protocol: str       # "http" or "socks"
    attempts: int = 0
    failures: int = 0
    successes: int = 0

    def url(self) -> str:
        if self.protocol == "socks":
            return f"socks4://{self.host}:{self.port}"
        return f"http://{self.host}:{self.port}"


class UKProxyPool:
    FAILURE_THRESHOLD = 3   # was 8 — faster dead-proxy rejection
    REFETCH_THRESHOLD = 0.4 # refetch if alive < 40% of peak

    def __init__(self):
        self._proxies: List[ProxyEntry] = []
        self._loaded = False
        self._cursor = 0
        self._lock = threading.Lock()
        self._resets = 0
        self._peak = 0
        self._refetching = False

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
            except Exception:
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
        self._peak = max(self._peak, len(entries))
        print(f"  ✓ Pool ready: {len(entries)} candidate(s)")

    def _is_alive(self, e):
        if e.successes > 0:
            return e.failures < self.FAILURE_THRESHOLD
        return e.failures < 1

    def _maybe_refetch(self):
        """Background refetch when pool is degraded — keeps hot path fast."""
        with self._lock:
            if self._refetching:
                return
            alive = sum(1 for p in self._proxies if self._is_alive(p))
            if alive >= self._peak * self.REFETCH_THRESHOLD:
                return
            self._refetching = True

        def refetch():
            try:
                print(f"  ⟳ Pool at {alive}/{self._peak} — background refetch")
                with self._lock:
                    self._loaded = False
                self._load()
            finally:
                with self._lock:
                    self._refetching = False

        threading.Thread(target=refetch, daemon=True).start()

    def next(self):
        self._load()
        self._maybe_refetch()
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
        total = len(self._proxies)
        alive = sum(1 for p in self._proxies if self._is_alive(p))
        return f"{alive}/{total} alive (peak={self._peak})"


_PROXY_POOL = UKProxyPool()


# ─── Flicks HTTP with hard wall-clock budget ───────────────────────────
def _do_get(url, headers, proxy=None, timeout=10):
    session = cffi_requests.Session(impersonate="chrome131")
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
               flaresolverr_fallback=False, max_total_seconds=30,
               skip_direct=False):
    """
    Hard wall-clock budget. Regardless of which phase we're in, if
    `max_total_seconds` elapses we return None — the caller moves on.

    skip_direct=True → skip Phase A entirely (used by session scans where
    we know direct always 429s).
    """
    deadline = time.time() + max_total_seconds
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

    # ── Phase A: direct (skippable) ──
    if not skip_direct:
        for attempt in range(FLICKS_DIRECT_RETRIES):
            remaining = deadline - time.time()
            if remaining < 2:
                return None
            to = min(FLICKS_DIRECT_TIMEOUT, remaining)
            try:
                r = _do_get(url, headers, None, timeout=to)
                if r.status_code in (403, 429):
                    break
                if r.status_code >= 500:
                    if attempt < FLICKS_DIRECT_RETRIES - 1:
                        time.sleep(min(1.2 * (2 ** attempt), deadline - time.time() - 2))
                        continue
                    break
                r.raise_for_status()
                return r.text
            except Exception:
                if attempt < FLICKS_DIRECT_RETRIES - 1:
                    time.sleep(min(1.2 * (2 ** attempt), max(0, deadline - time.time() - 2)))
                    continue
                break

    # ── Phase B: proxy rotation (respects deadline) ──
    tried: Set[Tuple[str, int]] = set()
    for _ in range(FLICKS_MAX_PROXY_ATTEMPTS):
        remaining = deadline - time.time()
        if remaining < 2:
            return None
        proxy = _PROXY_POOL.next()
        if proxy is None:
            break
        key = (proxy.host, proxy.port)
        if key in tried:
            continue
        tried.add(key)
        to = min(FLICKS_PROXY_TIMEOUT, remaining)
        try:
            r = _do_get(url, headers, proxy, timeout=to)
            if r.status_code in (403, 429) or r.status_code >= 500:
                _PROXY_POOL.mark_failure(proxy)
                continue
            r.raise_for_status()
            _PROXY_POOL.mark_success(proxy)
            return r.text
        except Exception:
            _PROXY_POOL.mark_failure(proxy)
            continue

    # ── Phase C: FlareSolverr (only for critical pages, only if budget left) ──
    if flaresolverr_fallback:
        remaining = deadline - time.time()
        if remaining > 30:
            try:
                sol = fs_solve(url, max_timeout_ms=int((remaining - 10) * 1000))
                html = sol.get("response", "")
                if html:
                    return html
            except Exception:
                pass

    # Phase D REMOVED — same IP, same 429, just wasted time.
    return None


# ─── helpers ────────────────────────────────────────────────────────────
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
    VUE_SESSION = cffi_requests.Session(impersonate="chrome131")
    for c in sol.get("cookies", []):
        VUE_SESSION.cookies.set(c["name"], c["value"],
                                domain=c.get("domain", ".myvue.com"),
                                path=c.get("path", "/"))
    ua = sol.get("userAgent")
    if ua:
        VUE_SESSION.headers["User-Agent"] = ua
    print(f"  ✓ {len(sol.get('cookies', []))} cookies")


# ─── Flicks sessions parser ────────────────────────────────────────────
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


# ─── Genre discovery ───────────────────────────────────────────────────
def discover_top_movies():
    queue = [FLICKS_GENRE]
    visited: Set[str] = set()
    movies_ordered: List[Dict[str, str]] = []
    seen: Set[str] = set()

    while queue and len(visited) < FLICKS_MAX_PAGES:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre {len(visited)}/{FLICKS_MAX_PAGES}")
        html = flicks_get(url, flaresolverr_fallback=True,
                          max_total_seconds=FLICKS_PAGE_MAX_TOTAL)
        if not html:
            continue
        soup = BeautifulSoup(html, "html.parser")

        for a in soup.select("a[href]"):
            if len(movies_ordered) >= TOP_N_MOVIES:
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
            if len(movies_ordered) >= TOP_N_MOVIES:
                break

        if len(movies_ordered) >= TOP_N_MOVIES:
            break

        for a in soup.select('a[href*="page="]'):
            nxt = urljoin(FLICKS_BASE, a["href"])
            if nxt not in visited and nxt not in queue:
                queue.append(nxt)
                break
        time.sleep(FLICKS_DELAY)

    print(f"\n▸ Top {len(movies_ordered)} Indian movie(s):")
    for i, m in enumerate(movies_ordered, 1):
        print(f"  {i}. {m['title'][:50]:<50s}  ({m['slug']})")
    return movies_ordered


# ─── Session scan — no FS fallback, skip direct, 24s budget ───────────
def fetch_region_sessions(movie_slug, region):
    html = flicks_get(
        f"{FLICKS_BASE}/movie/sessions/{movie_slug}/{TARGET_DATE}/region/",
        is_ajax=True, geo_region=region,
        referer=f"{FLICKS_BASE}/movie/{movie_slug}/",
        flaresolverr_fallback=False,      # ← CRITICAL: prevents FS pile-up
        max_total_seconds=FLICKS_SCAN_MAX_TOTAL,
        skip_direct=True,                 # ← direct always 429s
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
    print(f"  Per-request budget: {FLICKS_SCAN_MAX_TOTAL}s hard cap, "
          f"{FLICKS_PROXY_TIMEOUT}s per proxy attempt, no direct, no FlareSolverr")

    movie_data = {
        m["slug"]: {
            "slug": m["slug"], "title": m["title"],
            "cineworld_sessions": {}, "vue_sessions": {},
            "regions_found": set(),
        }
        for m in movies
    }

    tasks = [(m, r) for m in movies for r in REGIONS_TO_TRY]
    done = 0
    empty = 0

    _update_watchdog(label="scan", done=0, total=total_tasks)

    with ThreadPoolExecutor(max_workers=FLICKS_WORKERS) as pool:
        futures = {
            pool.submit(fetch_region_sessions, m["slug"], r): (m, r)
            for m, r in tasks
        }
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
                                "cinema_id": cid,
                                "cinema": cinema.get("name", ""),
                                "film_id": fid,
                                "time_24h": sess.get("time_24h") or "",
                                "time_display": sess.get("time_display") or "",
                                "formats": sess.get("formats", []),
                                "region": region,
                            }
            if done % 50 == 0:
                print(f"  … {done}/{total_tasks} "
                      f"(empty={empty}, {_PROXY_POOL.summary()})")

    print(f"\n▸ Scan results:")
    result = []
    for movie in movies:
        data = movie_data[movie["slug"]]
        cw_count = len(data["cineworld_sessions"])
        vue_count = len(data["vue_sessions"])
        regions = len(data["regions_found"])
        if cw_count or vue_count:
            result.append(data)
            print(f"  ✓ {movie['title'][:40]:<40s}  CW={cw_count:>3d}  VUE={vue_count:>3d}  "
                  f"({regions} region(s))")
        else:
            print(f"  · {movie['title'][:40]:<40s}  (no sessions on {TARGET_DATE})")
    print(f"  Pool final: {_PROXY_POOL.summary()}")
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
    r = requests.get(f"{CINEWORLD_API_BASE}{path}", headers={
        **CINEWORLD_HEADERS,
        "Authorization": f"Bearer {token}",
    }, timeout=25)
    r.raise_for_status()
    return r.json()


def fetch_cineworld_seat_stats_direct(sid, token):
    data = cineworld_ocapi_get(
        f"/ocapi/v1/showtimes/{sid}/seat-availability", token
    )
    summary = data.get("summary") or {}
    seats = data.get("seatAvailabilities") or []
    sold = sum(1 for s in seats if (s.get("status") or "").lower() == "sold")
    total = int(summary.get("totalCount") or len(seats))
    return {"sold": sold, "total": total}


def enrich_cineworld_three_phase(movies_data):
    """3-phase cooldown/retry — unchanged from previous version."""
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

    print(f"  ▸ Cineworld enrichment: {len(tasks)} session(s) "
          f"(3-phase, cooldown={CW_COOLDOWN_SECONDS:.0f}s, gap={CW_SLOW_GAP_SECONDS:.1f}s)")

    phase1_failed: List[Tuple[Dict[str, Any], str]] = []
    phase2_failed: List[Tuple[Dict[str, Any], str]] = []
    phase3_failed: List[Tuple[Dict[str, Any], str]] = []
    loaded = 0

    def apply_result(info, sid, stats):
        entry = info["cineworld_sessions"][sid]
        entry["seats"] = stats
        entry["cinema_ocapi"] = entry.get("cinema", "")
        entry["time_ocapi"] = entry.get("time_24h", "")
        entry["formats_ocapi"] = entry.get("formats", [])

    def refresh_token():
        global CW_GUEST_TOKEN
        try:
            CW_GUEST_TOKEN = fetch_cineworld_guest_token()
            print(f"  ⟳ Cineworld token refreshed")
        except Exception as exc:
            print(f"  ⚠ token refresh failed: {exc}")

    def is_429(exc):
        return (isinstance(exc, requests.exceptions.HTTPError)
                and exc.response is not None
                and exc.response.status_code == 429)

    def status_code(exc):
        if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
            return exc.response.status_code
        return None

    workers_p1 = min(CW_ENRICH_WORKERS, 6)
    print(f"  [phase 1] parallel: {len(tasks)} show(s), {workers_p1} workers")
    hit_429_p1 = False
    _update_watchdog(label="cw-phase1", done=0, total=len(tasks))

    with ThreadPoolExecutor(max_workers=workers_p1) as pool:
        futures = {
            pool.submit(fetch_cineworld_seat_stats_direct, sid, CW_GUEST_TOKEN): (info, sid)
            for info, sid in tasks
        }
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

    print(f"  [phase 1] done: {loaded}/{len(tasks)} OK · {len(phase1_failed)} failed")
    if not phase1_failed:
        print(f"  ✓ All {loaded} sessions enriched")
        return

    if hit_429_p1:
        wait_s = max(1.0, CW_COOLDOWN_SECONDS)
        print(f"  ⏸ 429 seen in phase 1 — cooling {wait_s:.0f}s before slow mode")
        time.sleep(wait_s)
        refresh_token()

    print(f"  [phase 2] slow: {len(phase1_failed)} show(s), "
          f"2 attempts each, gap {CW_SLOW_GAP_SECONDS:.1f}s")
    _update_watchdog(label="cw-phase2", done=0, total=len(phase1_failed))

    for idx, (info, sid) in enumerate(phase1_failed):
        _update_watchdog(done=idx + 1)
        success = False
        for attempt in range(1, 3):
            try:
                stats = fetch_cineworld_seat_stats_direct(sid, CW_GUEST_TOKEN)
                apply_result(info, sid, stats)
                loaded += 1
                success = True
                break
            except requests.exceptions.HTTPError as exc:
                code = status_code(exc)
                if code == 429:
                    wait_s = max(1.0, CW_COOLDOWN_SECONDS)
                    print(f"  ⏸ {sid} 429 — cooling {wait_s:.0f}s (attempt {attempt}/2)")
                    time.sleep(wait_s)
                    refresh_token()
                    continue
                if code in (500, 502, 503, 504) and attempt < 2:
                    time.sleep(2.0)
                    continue
                break
            except Exception:
                if attempt < 2:
                    time.sleep(2.0)
                    continue
                break
        if not success:
            phase2_failed.append((info, sid))
        if idx < len(phase1_failed) - 1:
            time.sleep(CW_SLOW_GAP_SECONDS)

    recovered_p2 = len(phase1_failed) - len(phase2_failed)
    print(f"  [phase 2] done: {recovered_p2} recovered · {len(phase2_failed)} still failing")
    if not phase2_failed:
        print(f"  ✓ Enrichment complete: {loaded}/{len(tasks)} sessions")
        return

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
                wait_s = max(1.0, CW_COOLDOWN_SECONDS)
                print(f"  ⏸ {sid} 429 in final retry — cooling {wait_s:.0f}s")
                time.sleep(wait_s)
                refresh_token()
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
    print(f"  [phase 3] done: {recovered_p3} recovered · "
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
    price_map_global = {}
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

    tasks = []
    for info in movies_data:
        for sid in info["vue_sessions"]:
            tasks.append((info, sid))

    print(f"  ▸ Enriching {len(tasks)} Vue session(s) ({VUE_ENRICH_WORKERS} workers) …")
    done = failed = 0
    _update_watchdog(label="vue-enrich", done=0, total=len(tasks))

    def do_one(info, sid):
        v = info["vue_sessions"][sid]
        data = vue_api_get(f"/booking/Session/{v['cinema_id']}/{sid}/seats")
        seats = data.get("result", {})
        total, sold = parse_seat_totals(seats)
        v["seats"] = {"sold": sold, "total": total}
        v["price"] = safe_price(price_map_global.get(sid))

    with ThreadPoolExecutor(max_workers=VUE_ENRICH_WORKERS) as pool:
        futures = {pool.submit(do_one, info, sid): (info, sid) for info, sid in tasks}
        for fut in as_completed(futures):
            done += 1
            _update_watchdog(done=done)
            try:
                fut.result()
            except Exception as exc:
                failed += 1
                if failed <= 5:
                    print(f"  ✗ Vue {futures[fut][1]}: {exc}")


# ─── Summary ────────────────────────────────────────────────────────────
def compute_summary(movie_info):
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
        "slug": movie_info["slug"], "title": movie_info["title"],
        "vue": {"shows": vue_shows, "tickets": vue_tickets,
                "capacity": vue_capacity, "atp": round(vue_atp, 2),
                "gross": round(vue_gross, 2), "showtimes": vue_showtimes},
        "cineworld": {"shows": cw_shows, "tickets": cw_tickets,
                      "capacity": cw_capacity, "atp": round(cw_atp, 2),
                      "gross": round(cw_gross, 2), "showtimes": cw_showtimes},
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
def main():
    global CW_GUEST_TOKEN

    print(f"▸ Merged Cineworld+Vue — top {TOP_N_MOVIES} Indian movies — {TARGET_DATE}")
    t_start = time.time()

    _start_watchdog()

    bootstrap_flicks()
    movies = discover_top_movies()
    if not movies:
        print("✗ no Indian movies discovered")
        return 1

    movies_data = scan_all_movies(movies)
    if not movies_data:
        print("No movies with sessions — done")
        return 0

    print(f"\n▸ Cineworld enrichment …")
    CW_GUEST_TOKEN = fetch_cineworld_guest_token()
    enrich_cineworld_three_phase(movies_data)

    bootstrap_vue()
    print(f"\n▸ Vue enrichment …")
    enrich_vue_parallel(movies_data)

    summaries = [compute_summary(info) for info in movies_data]

    print("\n" + "═" * 112)
    print(f"  MERGED CINEWORLD + VUE — TOP {TOP_N_MOVIES} INDIAN MOVIES — {TARGET_DATE}")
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

    out_dir = Path(OUTPUT_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    fname = date_to_filename(TARGET_DATE)
    out_path = out_dir / fname

    payload = {
        "date": TARGET_DATE,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cinema_chains": ["Cineworld", "Vue"],
        "top_n_movies": TOP_N_MOVIES,
        "movies": {s["title"]: s for s in summaries},
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"\n  → {out_path} written")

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

    _WATCHDOG_STOP.set()
    print(f"\n  Total time: {time.time() - t_start:.1f}s")
    print(f"  Proxy pool: {_PROXY_POOL.summary()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
