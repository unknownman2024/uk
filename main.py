#!/usr/bin/env python3
"""
Merged Cineworld + Vue UK — All Indian movies on 2026-12-07

429 fix: UK proxy rotation (ported from Cineworld scraper).
  • Direct request first (3 retries for transient errors).
  • On 403/429/timeout → rotate through UK proxies from 4 GitHub sources.
  • Each proxy gets 1 shot. Two failures → dropped from pool.
  • No pause unless direct + all proxies fail.
  • All Flicks calls go through this path (genre, pre-filter, sessions).
"""

import json
import os
import random
import re
import socket
import sys
import time
import urllib.error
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

# With proxies, we can run more workers safely
FLICKS_WORKERS = 10
FLICKS_MOVIE_PAGE_WORKERS = 5
FLICKS_MAX_PAGES = 3
FLICKS_DELAY = 0.3
FLICKS_MAX_PROXY_ATTEMPTS = 8
FLICKS_DIRECT_RETRIES = 3

CW_ENRICH_WORKERS = 6
VUE_ENRICH_WORKERS = 8

DATE_ATTR_PAT = re.compile(r'data-date=["\'](\d{4}-\d{2}-\d{2})["\']')
VUE_SESSION_PAT = re.compile(r"/book-tickets/summary/(\d+)/(HO\d+)/(\d+)")
CINEWORLD_SESSION_PAT = re.compile(r"/order/showtimes/(\d+-\d+)/")

NON_MOVIE_SLUGS = {"coming-soon", "in-cinemas", "now-showing",
                   "streaming", "popular", "top-rated"}

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# GitHub-hosted UK proxy sources (same as working Cineworld script)
UK_PROXY_SOURCES = [
    "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/by-country/gb/http.txt",
    "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/by-country/gb/socks4.txt",
    "https://raw.githubusercontent.com/stormsia/proxy-list/main/data/proxies.json",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies.json",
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

# ─── global state ──────────────────────────────────────────────────────────
FLICKS_COOKIES: Dict[str, str] = {}
FLICKS_UA: str = USER_AGENT
VUE_SESSION = None
CW_GUEST_TOKEN = ""


# ─── Proxy pool (ported from Cineworld) ─────────────────────────────────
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

    def alive(self) -> bool:
        return self.successes > 0 or self.failures < 2


class UKProxyPool:
    def __init__(self):
        self._proxies: List[ProxyEntry] = []
        self._loaded = False
        self._cursor = 0
        self._lock = __import__("threading").Lock()

    def _parse_ip_port(self, line: str) -> Optional[Tuple[str, int]]:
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

    def _fetch_text(self, url: str) -> str:
        req = requests.Request("GET", url, headers={"User-Agent": USER_AGENT})
        with requests.Session().send(req.prepare(), timeout=15, stream=False) as resp:
            return resp.text

    def _load(self) -> None:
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
                print(f"  ⚠ proxy source {url.split('/')[-1]}: {exc}")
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
                print(f"  ✓ {url.split('/')[-1]}: GB entries loaded ({len(entries)} total)")
            else:
                proto = "socks" if "socks" in url else "http"
                before = len(entries)
                for line in text.splitlines():
                    parsed = self._parse_ip_port(line)
                    if parsed:
                        add(parsed[0], parsed[1], proto)
                print(f"  ✓ {url.split('/')[-1]}: +{len(entries) - before} ({len(entries)} total)")

        random.shuffle(entries)
        self._proxies = entries
        print(f"  ✓ UK proxy pool ready: {len(entries)} candidate(s)")

    def next(self) -> Optional[ProxyEntry]:
        self._load()
        with self._lock:
            tries = len(self._proxies) + 1
            while tries > 0 and self._proxies:
                tries -= 1
                self._cursor %= len(self._proxies)
                entry = self._proxies[self._cursor]
                self._cursor += 1
                if entry.alive():
                    return entry
                self._proxies = [p for p in self._proxies if p.alive()]
        return None

    def mark_success(self, e: ProxyEntry) -> None:
        with self._lock:
            e.successes += 1; e.attempts += 1

    def mark_failure(self, e: ProxyEntry) -> None:
        with self._lock:
            e.failures += 1; e.attempts += 1

    def summary(self) -> str:
        self._load()
        total = len(self._proxies)
        alive = sum(1 for p in self._proxies if p.alive())
        return f"{alive}/{total} alive"


_PROXY_POOL = UKProxyPool()


# ─── Flicks HTTP with proxy rotation ────────────────────────────────────
def _do_get(url: str, headers: Dict[str, str],
            proxy: Optional[ProxyEntry]) -> requests.Response:
    kw: Dict[str, Any] = {"headers": headers, "timeout": 20}
    if proxy is not None:
        kw["proxies"] = {"http": proxy.url(), "https": proxy.url()}
    return requests.get(url, **kw)


def flicks_get(url: str, is_ajax: bool = False,
               geo_region: Optional[str] = None,
               referer: Optional[str] = None) -> Optional[str]:
    """
    Direct first (3 retries for transient errors) → proxy rotation.
    On 403/429/timeout: mark proxy dead, try next. No pauses.
    Returns None if all attempts fail.
    """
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

    path = urllib.parse.urlparse(url).path or url
    last_exc: Optional[BaseException] = None

    # ── Phase A: direct with retries ──
    for attempt in range(FLICKS_DIRECT_RETRIES):
        try:
            r = _do_get(url, headers, None)
            if r.status_code in (403, 429):
                last_exc = Exception(f"direct HTTP {r.status_code}")
                break  # skip to proxies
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
        except requests.HTTPError as exc:
            last_exc = exc
            break
        except Exception as exc:
            last_exc = exc
            break

    # ── Phase B: proxy rotation ──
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
            if r.status_code == 429 or r.status_code == 403:
                _PROXY_POOL.mark_failure(proxy)
                last_exc = Exception(f"proxy {proxy.url()} HTTP {r.status_code}")
                continue
            if r.status_code >= 500:
                _PROXY_POOL.mark_failure(proxy)
                last_exc = Exception(f"proxy {proxy.url()} HTTP {r.status_code}")
                continue
            r.raise_for_status()
            _PROXY_POOL.mark_success(proxy)
            return r.text
        except Exception as exc:
            _PROXY_POOL.mark_failure(proxy)
            last_exc = exc
            continue

    # Failed everywhere
    if last_exc:
        # Don't raise — return None so caller can decide (skip region etc.)
        pass
    return None


# ─── helpers ────────────────────────────────────────────────────────────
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


# ─── FlareSolverr ───────────────────────────────────────────────────────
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
    FLICKS_UA = sol.get("userAgent") or USER_AGENT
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


# ─── Flicks sessions parser ────────────────────────────────────────────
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


# ─── Flicks discovery (genre pages) ────────────────────────────────────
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
        html = flicks_get(url)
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


# ─── Movie pre-filter ──────────────────────────────────────────────────
def movie_page_has_target_date(movie: Dict[str, str]) -> Dict[str, Any]:
    html = flicks_get(
        f"{FLICKS_BASE}/movie/{movie['slug']}/",
        referer=f"{FLICKS_BASE}/",
    )
    if not html:
        return {**movie, "has_target": False, "dates": []}
    dates = list(dict.fromkeys(DATE_ATTR_PAT.findall(html)))
    return {**movie, "has_target": TARGET_DATE in dates, "dates": dates}


def prefilter_movies(movies: List[Dict[str, str]]) -> List[Dict[str, str]]:
    print(f"\n▸ Pre-filter: checking {len(movies)} movie page(s) …")
    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=FLICKS_MOVIE_PAGE_WORKERS) as pool:
        futures = {pool.submit(movie_page_has_target_date, m): m for m in movies}
        done = 0
        for fut in as_completed(futures):
            done += 1
            try:
                results.append(fut.result())
            except Exception:
                results.append({**futures[fut], "has_target": False, "dates": []})
            if done % 10 == 0:
                print(f"  … {done}/{len(movies)} movie pages")

    with_target = [r for r in results if r["has_target"]]
    print(f"  ✓ {len(with_target)}/{len(movies)} movie(s) schedule {TARGET_DATE}")
    for r in with_target:
        print(f"    ✓ {r['title'][:50]:<50s}  ({len(r['dates'])} dates)")
    skipped = len(results) - len(with_target)
    if skipped:
        print(f"  · Skipping {skipped} movie(s) with no {TARGET_DATE} sessions")
    return [{"slug": r["slug"], "title": r["title"]} for r in with_target]


# ─── Session scan (all regions per movie) ─────────────────────────────
def fetch_region_sessions(movie_slug: str, region: str) -> List[Dict[str, Any]]:
    html = flicks_get(
        f"{FLICKS_BASE}/movie/sessions/{movie_slug}/{TARGET_DATE}/region/",
        is_ajax=True, geo_region=region,
        referer=f"{FLICKS_BASE}/movie/{movie_slug}/",
    )
    if not html:
        return []
    parser = SessionsHTMLParser()
    parser.feed(html)
    return parser.cinemas


def scan_all_movies(movies: List[Dict[str, str]]) -> List[Dict[str, Any]]:
    total_tasks = len(movies) * len(REGIONS_TO_TRY)
    print(f"\n▸ Session scan: {len(movies)} movies × {len(REGIONS_TO_TRY)} regions = "
          f"{total_tasks} requests")
    print(f"  Proxy pool: {_PROXY_POOL.summary()}")

    movie_data: Dict[str, Dict[str, Any]] = {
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
    failed = 0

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
                failed += 1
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
            if done % 100 == 0:
                print(f"  … {done}/{total_tasks} "
                      f"(empty={empty}, failed={failed}, proxy={_PROXY_POOL.summary()})")

    print(f"\n▸ Scan results:")
    result = []
    for movie in movies:
        data = movie_data[movie["slug"]]
        cw_count = len(data["cineworld_sessions"])
        vue_count = len(data["vue_sessions"])
        regions = len(data["regions_found"])
        if cw_count or vue_count:
            result.append(data)
            print(f"  ✓ {movie['title'][:36]:<36s}  CW={cw_count:>3d}  VUE={vue_count:>3d}  "
                  f"({regions} region(s))")
        else:
            print(f"  · {movie['title'][:36]:<36s}  (no sessions on {TARGET_DATE})")
    print(f"  Proxy pool final: {_PROXY_POOL.summary()}")
    return result


# ─── Cineworld OCAPI ────────────────────────────────────────────────────
def fetch_cineworld_guest_token() -> str:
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


def cineworld_ocapi_get(path: str, token: str) -> Dict[str, Any]:
    r = requests.get(f"{CINEWORLD_API_BASE}{path}", headers={
        **CINEWORLD_HEADERS,
        "Authorization": f"Bearer {token}",
    }, timeout=25)
    r.raise_for_status()
    return r.json()


def fetch_cineworld_metadata(token: str):
    print("  ▸ Cineworld sites + showtimes metadata …")
    sites_resp = cineworld_ocapi_get("/ocapi/v1/sites", token)
    sites_map = {s["id"]: s for s in sites_resp.get("sites", [])}
    all_sites = list(sites_map.keys())
    print(f"  · {len(all_sites)} sites")

    showtimes_map: Dict[str, Any] = {}
    attrs_map: Dict[str, str] = {}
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


def enrich_cineworld_parallel(movies_data, showtimes_map, attrs_map, sites_map) -> None:
    tasks: List[Tuple[Dict[str, Any], str]] = []
    for info in movies_data:
        for sid in info["cineworld_sessions"]:
            if sid in showtimes_map:
                tasks.append((info, sid))

    print(f"  ▸ Enriching {len(tasks)} Cineworld session(s) ({CW_ENRICH_WORKERS} workers) …")
    done = 0
    failed = 0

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


def enrich_vue_parallel(movies_data: List[Dict[str, Any]]) -> None:
    print(f"  ▸ Fetching Vue prices per (cinema, film) pair …")
    price_map_global: Dict[str, Optional[str]] = {}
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

    tasks: List[Tuple[Dict[str, Any], str]] = []
    for info in movies_data:
        for sid in info["vue_sessions"]:
            tasks.append((info, sid))

    print(f"  ▸ Enriching {len(tasks)} Vue session(s) ({VUE_ENRICH_WORKERS} workers) …")
    done = 0
    failed = 0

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
def compute_summary(movie_info: Dict[str, Any]) -> Dict[str, Any]:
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
    print(f"  Flicks: direct + {FLICKS_MAX_PROXY_ATTEMPTS} proxy rotation, "
          f"{FLICKS_WORKERS} workers")
    t_start = time.time()

    bootstrap_flicks()
    movies = discover_indian_movies()
    if not movies:
        print("✗ no Indian movies discovered")
        return 1

    movies = prefilter_movies(movies)
    if not movies:
        print(f"✗ no movies have sessions on {TARGET_DATE}")
        return 1

    movies_data = scan_all_movies(movies)
    if not movies_data:
        print("No movies with sessions — done")
        return 0

    # Cineworld enrichment
    print(f"\n▸ Cineworld enrichment …")
    CW_GUEST_TOKEN = fetch_cineworld_guest_token()
    cw_showtimes_map, cw_attrs_map, cw_sites_map = fetch_cineworld_metadata(CW_GUEST_TOKEN)
    enrich_cineworld_parallel(movies_data, cw_showtimes_map, cw_attrs_map, cw_sites_map)

    # Vue enrichment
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
    dates: Dict[str, Dict[str, str]] = {}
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
