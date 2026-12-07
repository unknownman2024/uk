#!/usr/bin/env python3
"""
Merged Cineworld + Vue UK — All Indian movies on 2026-12-07

Fixes vs. previous:
  • PRECHECK phase: fetch each movie page, require
      - status contains "in cinemas" / "now showing"
      - Country of origin == India
    Reduces 68 movies → ~10-15 → 4964 requests → ~900.
  • Proxy pool: failure threshold 2 → 8, auto-reset when empty,
    +3 additional GitHub sources.
  • FlareSolverr fallback per session-fetch when direct + all proxies fail.
  • Direct-with-backoff as ultimate last resort (slow but guarantees data).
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
TARGET_DATE = "2026-12-07"
OUTPUT_DIR = "data/advance"
FLICKS_BASE = "https://www.flicks.co.uk"
FLICKS_GENRE = f"{FLICKS_BASE}/genre/bollywood-indian-cinema/"
VUE_API = "https://www.myvue.com/api/microservice"
CINEWORLD_WEB_BASE = "https://web.cineworld.co.uk"
CINEWORLD_API_BASE = "https://digital-api.cineworld.co.uk"
FLARESOLVERR = "http://localhost:8191/v1"

# Precheck — FlareSolverr is reliable, 68 calls × ~4s = ~2 min
PRECHECK_WORKERS = 2
PRECHECK_TIMEOUT_MS = 60000

# Session scan — proxies primary, FlareSolverr fallback
FLICKS_WORKERS = 15
FLICKS_MAX_PAGES = 3
FLICKS_DELAY = 0.3
FLICKS_MAX_PROXY_ATTEMPTS = 10
FLICKS_DIRECT_RETRIES = 3
FLICKS_DIRECT_LAST_RESORT_BACKOFF = 30.0  # seconds, if everything fails

CW_ENRICH_WORKERS = 6
VUE_ENRICH_WORKERS = 8

DATE_ATTR_PAT = re.compile(r'data-date=["\'](\d{4}-\d{2}-\d{2})["\']')
VUE_SESSION_PAT = re.compile(r"/book-tickets/summary/(\d+)/(HO\d+)/(\d+)")
CINEWORLD_SESSION_PAT = re.compile(r"/order/showtimes/(\d+-\d+)/")

NON_MOVIE_SLUGS = {"coming-soon", "in-cinemas", "now-showing",
                   "streaming", "popular", "top-rated"}

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# ── more proxy sources ──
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
        return f"http://{self.host}:{self.port}"


class UKProxyPool:
    FAILURE_THRESHOLD = 8  # was 2 — much more lenient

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
                        add(str(host), int(port), proto)
                print(f"  ✓ {url.split('/')[-1]}: {len(entries)} total")
            else:
                proto = "socks" if "socks" in url else "http"
                before = len(entries)
                for line in text.splitlines():
                    parsed = self._parse_ip_port(line)
                    if parsed:
                        add(parsed[0], parsed[1], proto)
                print(f"  ✓ {url.split('/')[-1]}: +{len(entries) - before} ({len(entries)})")

        random.shuffle(entries)
        self._proxies = entries
        print(f"  ✓ Pool ready: {len(entries)} candidate(s)")

    def _is_alive(self, e):
        return e.successes > 0 or e.failures < self.FAILURE_THRESHOLD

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
        # All proxies dead — reset
        with self._lock:
            self._resets += 1
            print(f"  ⟳ Proxy pool exhausted — refetch #{self._resets}")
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
def _do_get(url, headers, proxy):
    kw = {"headers": headers, "timeout": 20}
    if proxy is not None:
        kw["proxies"] = {"http": proxy.url(), "https": proxy.url()}
    return requests.get(url, **kw)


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
        geo_json = json.dumps(
            {"gps": None, "region": geo_region, "choice": "region"},
            separators=(",", ":"),
        )
        cookies["geo"] = urllib.parse.quote(geo_json)
    headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())

    last_exc = None

    # Phase A: direct
    for attempt in range(FLICKS_DIRECT_RETRIES):
        try:
            r = _do_get(url, headers, None)
            if r.status_code in (403, 429):
                last_exc = Exception(f"direct HTTP {r.status_code}")
                break
            if r.status_code >= 500:
                if attempt < FLICKS_DIRECT_RETRIES - 1:
                    time.sleep(1.2 * (2 ** attempt))
                    continue
                last_exc = Exception(f"direct HTTP {r.status_code}")
                break
            r.raise_for_status()
            return r.text
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_exc = exc
            if attempt < FLICKS_DIRECT_RETRIES - 1:
                time.sleep(1.2 * (2 ** attempt))
                continue
            break
        except Exception as exc:
            last_exc = exc
            break

    # Phase B: proxy rotation
    tried: Set[Tuple[str, int]] = set()
    for _ in range(FLICKS_MAX_PROXY_ATTEMPTS):
        proxy = _PROXY_POOL.next()
        if proxy is None:
            break
        key = (proxy.host, proxy.port)
        if key in tried:
            break
        tried.add(key)
        try:
            r = _do_get(url, headers, proxy)
            if r.status_code in (403, 429) or r.status_code >= 500:
                _PROXY_POOL.mark_failure(proxy)
                last_exc = Exception(f"proxy HTTP {r.status_code}")
                continue
            r.raise_for_status()
            _PROXY_POOL.mark_success(proxy)
            return r.text
        except Exception as exc:
            _PROXY_POOL.mark_failure(proxy)
            last_exc = exc
            continue

    # Phase C: FlareSolverr fallback (only if explicitly asked)
    if flaresolverr_fallback:
        try:
            sol = fs_solve(url, max_timeout_ms=60000)
            html = sol.get("response", "")
            if html:
                return html
        except Exception as exc:
            last_exc = exc

    # Phase D: direct with long backoff (last resort)
    for attempt in range(2):
        try:
            r = _do_get(url, headers, None)
            if r.status_code in (403, 429):
                wait = FLICKS_DIRECT_LAST_RESORT_BACKOFF * (attempt + 1)
                print(f"  ⏸ last-resort 429, waiting {wait:.0f}s")
                time.sleep(wait)
                continue
            r.raise_for_status()
            return r.text
        except Exception as exc:
            last_exc = exc
            if attempt < 1:
                time.sleep(5 * (attempt + 1))
                continue
            break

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
def discover_indian_movies():
    queue = [FLICKS_GENRE]
    visited: Set[str] = set()
    movies: Dict[str, Dict[str, str]] = {}
    while queue and len(visited) < FLICKS_MAX_PAGES:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre {len(visited)}/{FLICKS_MAX_PAGES}")
        html = flicks_get(url, flaresolverr_fallback=True)
        if not html:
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


# ─── PRECHECK ──────────────────────────────────────────────────────────
def precheck_movie(movie):
    """FlareSolverr-based precheck. Reliable, no proxy dependency."""
    url = f"{FLICKS_BASE}/movie/{movie['slug']}/"
    try:
        sol = fs_solve(url, max_timeout_ms=PRECHECK_TIMEOUT_MS)
        html = sol.get("response", "")
    except Exception as exc:
        return {**movie, "ok": False, "reason": f"fs_fail:{exc}"}

    if not html:
        return {**movie, "ok": False, "reason": "no_html"}

    soup = BeautifulSoup(html, "html.parser")

    # 1. Status: "In Cinemas now" / "Now Showing" / "Now Playing"
    status_el = soup.select_one("span.movie-status-button__upper")
    status_text = (status_el.get_text(strip=True) if status_el else "").lower()
    in_cinemas = any(k in status_text for k in
                     ("in cinemas", "now showing", "now playing", "in cinema"))

    # 2. Country of origin: must be India
    country = ""
    for dt in soup.select("dt"):
        label = dt.get_text(strip=True).lower()
        if "country" in label:
            dd = dt.find_next_sibling("dd")
            if dd:
                country = dd.get_text(strip=True)
            break
    is_indian = country.strip().lower() == "india"

    ok = in_cinemas and is_indian
    return {
        **movie,
        "ok": ok,
        "in_cinemas": in_cinemas,
        "country": country,
        "is_indian": is_indian,
        "status_text": status_text,
        "reason": "" if ok else
                  ("not_indian" if not is_indian else "not_in_cinemas"),
    }


def precheck_all_movies(movies):
    print(f"\n▸ PRECHECK: {len(movies)} movie page(s) via FlareSolverr "
          f"({PRECHECK_WORKERS} workers) …")
    results = []
    done = 0
    with ThreadPoolExecutor(max_workers=PRECHECK_WORKERS) as pool:
        futures = {pool.submit(precheck_movie, m): m for m in movies}
        for fut in as_completed(futures):
            done += 1
            try:
                results.append(fut.result())
            except Exception as exc:
                m = futures[fut]
                results.append({**m, "ok": False, "reason": str(exc)})
            if done % 10 == 0:
                print(f"  … {done}/{len(movies)} prechecked")

    ok = [r for r in results if r["ok"]]
    print(f"\n  ✓ {len(ok)}/{len(movies)} pass precheck (In Cinemas + India):")
    for r in ok:
        print(f"    ✓ {r['title'][:50]:<50s}  ({r['country']}, {r['status_text'][:25]})")

    skipped = [r for r in results if not r["ok"]]
    if skipped:
        print(f"\n  · Skipping {len(skipped)}:")
        for r in skipped[:15]:
            print(f"    · {r['title'][:50]:<50s}  ({r['reason']})")
        if len(skipped) > 15:
            print(f"    … and {len(skipped) - 15} more")

    return [{"slug": r["slug"], "title": r["title"]} for r in ok]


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

    with ThreadPoolExecutor(max_workers=FLICKS_WORKERS) as pool:
        futures = {
            pool.submit(fetch_region_sessions, m["slug"], r): (m, r)
            for m, r in tasks
        }
        for fut in as_completed(futures):
            movie, region = futures[fut]
            done += 1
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


def fetch_cineworld_metadata(token):
    print("  ▸ Cineworld sites + showtimes …")
    sites_resp = cineworld_ocapi_get("/ocapi/v1/sites", token)
    sites_map = {s["id"]: s for s in sites_resp.get("sites", [])}
    all_sites = list(sites_map.keys())
    print(f"  · {len(all_sites)} sites")

    showtimes_map, attrs_map = {}, {}
    batches = [all_sites[i:i+10] for i in range(0, len(all_sites), 10)]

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
    print(f"  ✓ {len(showtimes_map)} showtimes on {TARGET_DATE}")
    return showtimes_map, attrs_map, sites_map


def enrich_cineworld_parallel(movies_data, showtimes_map, attrs_map, sites_map):
    tasks = []
    for info in movies_data:
        for sid in info["cineworld_sessions"]:
            if sid in showtimes_map:
                tasks.append((info, sid))

    print(f"  ▸ Enriching {len(tasks)} Cineworld session(s) ({CW_ENRICH_WORKERS} workers) …")
    done = failed = 0

    def do_one(info, sid):
        data = cineworld_ocapi_get(
            f"/ocapi/v1/showtimes/{sid}/seat-availability", CW_GUEST_TOKEN
        )
        summary = data.get("summary") or {}
        seats = data.get("seatAvailabilities") or []
        sold = sum(1 for s in seats if (s.get("status") or "").lower() == "sold")
        total = int(summary.get("totalCount") or len(seats))
        entry = info["cineworld_sessions"][sid]
        entry["seats"] = {"sold": sold, "total": total}
        st = showtimes_map[sid]
        site = sites_map.get(st.get("siteId", ""), {})
        site_name = site.get("name", {}).get("text", st.get("siteId", ""))
        starts_at = st.get("schedule", {}).get("startsAt", "")
        tm = re.search(r"T(\d{2}:\d{2})", starts_at)
        entry["cinema_ocapi"] = site_name
        entry["time_ocapi"] = tm.group(1) if tm else entry.get("time_24h", "")
        fmt = [attrs_map.get(a, "") for a in st.get("attributeIds", [])]
        entry["formats_ocapi"] = [f for f in fmt if f and f != "2D"]

    with ThreadPoolExecutor(max_workers=CW_ENRICH_WORKERS) as pool:
        futures = {pool.submit(do_one, info, sid): (info, sid) for info, sid in tasks}
        for fut in as_completed(futures):
            done += 1
            try:
                fut.result()
            except Exception as exc:
                failed += 1
                if failed <= 5:
                    print(f"  ✗ CW {futures[fut][1]}: {exc}")
            if done % 20 == 0:
                print(f"    … {done}/{len(tasks)} ({failed} failed)")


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
            try:
                fut.result()
            except Exception as exc:
                failed += 1
                if failed <= 5:
                    print(f"  ✗ Vue {futures[fut][1]}: {exc}")
            if done % 20 == 0:
                print(f"    … {done}/{len(tasks)} ({failed} failed)")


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

    print(f"▸ Merged Cineworld+Vue — Indian movies — {TARGET_DATE}")
    t_start = time.time()

    bootstrap_flicks()
    movies = discover_indian_movies()
    if not movies:
        print("✗ no Indian movies discovered")
        return 1

    # ── PRECHECK: In Cinemas + India ──
    movies = precheck_all_movies(movies)
    if not movies:
        print(f"✗ no movies pass precheck (In Cinemas + India)")
        return 1

    # ── Session scan ──
    movies_data = scan_all_movies(movies)
    if not movies_data:
        print("No movies with sessions — done")
        return 0

    # ── Cineworld enrichment ──
    print(f"\n▸ Cineworld enrichment …")
    CW_GUEST_TOKEN = fetch_cineworld_guest_token()
    cw_showtimes_map, cw_attrs_map, cw_sites_map = fetch_cineworld_metadata(CW_GUEST_TOKEN)
    enrich_cineworld_parallel(movies_data, cw_showtimes_map, cw_attrs_map, cw_sites_map)

    # ── Vue enrichment ──
    bootstrap_vue()
    print(f"\n▸ Vue enrichment …")
    enrich_vue_parallel(movies_data)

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

    # ── Write ──
    out_dir = Path(OUTPUT_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    fname = date_to_filename(TARGET_DATE)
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
    print(f"  Proxy pool: {_PROXY_POOL.summary()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
