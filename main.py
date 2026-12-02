#!/usr/bin/env python3
"""
Cineworld UK Showtimes Tracker — shardable, always-fresh, verbose live logs.

Modes:
  (default)            single-process: discover + fetch seats + write per-date files
  --discover-only      only discovery; writes data/_discovery.json + seat-less date files
  --shard-date D       loads _discovery.json, fetches seats for date D only
  --finalize           rebuilds index.json + CSV, prunes stale files

Flicks bypass chain (discovery only):
  1. Direct request
  2. Rotate through UK proxies from GitHub-hosted lists (databay, stormsia, monosans)
  3. Cineworld Guest OCAPI (no Flicks dependency)

Seat fetching (per shard), 3-phase:
  Phase 1 — parallel fast fetch for all shows in the shard's date
  If any 429 → sleep --cooldown (20s) + refresh guest token
  Phase 2 — slow mode: sequential, --slow-gap (3s) between requests,
            up to 2 attempts per show, --cooldown (20s) per 429
  Phase 3 — final retry: one more sequential pass for still-failed shows

Prints a per-movie summary table at the end of each shard and writes it to
$GITHUB_STEP_SUMMARY when available.

Usage:
  python3 main.py --all                                   # single-process
  python3 main.py --all --discover-only                   # discovery stage
  python3 main.py --all --shard-date 2026-12-03           # one shard
  python3 main.py --finalize                              # finalize stage
  python3 main.py --list-regions
"""

from __future__ import annotations

import argparse
import csv
import html as html_lib
import json
import os
import random
import re
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

try:
    sys.stdout.reconfigure(line_buffering=True)   # type: ignore[attr-defined]
    sys.stderr.reconfigure(line_buffering=True)   # type: ignore[attr-defined]
except Exception:
    pass


def log(msg: str, *, level: str = "INFO", err: bool = False) -> None:
    line = f"[{time.strftime('%H:%M:%S')}] [{level:<5s}] {msg}"
    print(line, file=sys.stderr if err else sys.stdout, flush=True)


# ─── constants ──────────────────────────────────────────────────────────────

FLICKS_BASE_URL = "https://www.flicks.co.uk"
CINEWORLD_WEB_BASE = "https://web.cineworld.co.uk"
CINEWORLD_API_BASE = "https://digital-api.cineworld.co.uk"
DEFAULT_MOVIE_SLUG = "king"
DEFAULT_TARGET_DATE = "2026-12-24"
DEFAULT_KING_FILM_ID = "HO00015635"
DEFAULT_COOLDOWN_SECONDS = 20.0
DEFAULT_SLOW_GAP_SECONDS = 3.0
DEFAULT_HTTP_TIMEOUT = 20
DEFAULT_PROXY_TIMEOUT = 12
DEFAULT_JSON_PATH = "showtimes.json"
DEFAULT_CSV_PATH = "data/showtimes.csv"
DEFAULT_OUTPUT_DIR = "data"
DISCOVERY_FILENAME = "_discovery.json"

# GitHub-hosted UK proxy sources (raw endpoints; no auth, no API key)
UK_PROXY_SOURCES = [
    # databay-labs — UK HTTP proxies (CONNECT for HTTPS, strict SSL)
    "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/by-country/gb/http.txt",
    # databay-labs — UK SOCKS4 (best-effort; urllib ignores SOCKS)
    "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/by-country/gb/socks4.txt",
    # stormsia — full JSON; filtered to GB below
    "https://raw.githubusercontent.com/stormsia/proxy-list/main/data/proxies.json",
    # monosans — full JSON; filtered to GB below
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies.json",
]

DEFAULT_TRACKED_MOVIES: List[Dict[str, Any]] = [
    {"title": "King", "flicks_slug": "king",
     "flicks_url": f"{FLICKS_BASE_URL}/movie/king/",
     "cineworld_film_id": "HO00015635",
     "target_dates": ["2026-12-24"]},
    {"title": "Maatrubhumi May War Rest In Peace",
     "flicks_slug": "maatrubhumi-may-war-rest-in-peace",
     "flicks_url": f"{FLICKS_BASE_URL}/movie/maatrubhumi-may-war-rest-in-peace/",
     "cineworld_film_id": "HO00015910",
     "target_dates": ["2026-12-04"]},
    {"title": "Eetha", "flicks_slug": "eetha",
     "flicks_url": f"{FLICKS_BASE_URL}/movie/eetha/",
     "cineworld_film_id": "HO00015906",
     "target_dates": ["2026-12-04"]},
    {"title": "Vrushakarma", "flicks_slug": "vrushakarma",
     "flicks_url": f"{FLICKS_BASE_URL}/movie/vrushakarma/",
     "cineworld_film_id": "HO00015889",
     "target_dates": ["2026-12-03", "2026-12-04"]},
    {"title": "Alias Rukmini", "flicks_slug": "alias-rukmini",
     "flicks_url": f"{FLICKS_BASE_URL}/movie/alias-rukmini/",
     "cineworld_film_id": "HO00015888",
     "target_dates": ["2026-12-03", "2026-12-04"]},
]

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

POSTCODE_RE = re.compile(r"\b([A-Z]{1,2}\d[A-Z\d]?\s*\d[A-Z]{2})\b", re.IGNORECASE)
SHOWTIME_ID_RE = re.compile(r"/order/showtimes/(\d+-\d+)/")
DATE_FILE_RE = re.compile(r"^\d{8}\.json$")

# Global flags
_FLICKS_DOWN: bool = False          # set after direct + proxy attempts fail
_PROXY_DISABLED: bool = False       # set via --no-proxy


# ─── data classes ───────────────────────────────────────────────────────────

@dataclass
class Region:
    group: str
    slug: str
    name: str


@dataclass
class TrackedMovieTarget:
    title: str
    flicks_slug: str
    flicks_url: str
    cineworld_film_id: str = ""
    target_dates: Optional[List[str]] = None


@dataclass
class SeatStats:
    showtime_id: str
    total_seats: int = 0
    sold_seats: int = 0
    available_seats: int = 0
    reserved_seats: int = 0
    house_seats: int = 0
    broken_seats: int = 0
    blocked_seats: int = 0
    status_counts: Dict[str, int] = field(default_factory=dict)
    occupancy_pct: float = 0.0
    is_sold_out: bool = False
    screen_id: str = ""
    seat_layout: Optional[Dict[str, Any]] = None


@dataclass
class Showtime:
    movie_title: str
    movie_slug: str = ""
    cineworld_film_id: str = ""
    region_group: str = ""
    region_name: str = ""
    region_slug: str = ""
    matched_regions: List[str] = field(default_factory=list)
    cinema_name: str = ""
    cinema_slug: str = ""
    address: str = ""
    postcode: str = ""
    date: str = ""
    time_display: str = ""
    time_24h: str = ""
    formats: List[str] = field(default_factory=list)
    booking_url: str = ""
    showtime_id: str = ""
    flicks_cinema_url: str = ""
    seat_stats: Optional[SeatStats] = None


@dataclass
class ProxyEntry:
    host: str
    port: int
    protocol: str  # "http" (CONNECT-capable) or "socks"
    attempts: int = 0
    failures: int = 0
    successes: int = 0

    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def alive(self) -> bool:
        # Keep a proxy while it has more wins than losses, or hasn't been tried yet
        return self.successes > 0 or self.failures < 2


# ─── region tables ──────────────────────────────────────────────────────────

FALLBACK_REGIONS: List[Tuple[str, str, str]] = [
    ("Channel Islands", "guernsey", "Guernsey"), ("Channel Islands", "jersey", "Jersey"),
    ("East Midlands", "derbyshire", "Derbyshire"), ("East Midlands", "leicestershire", "Leicestershire"),
    ("East Midlands", "lincolnshire", "Lincolnshire"), ("East Midlands", "northamptonshire", "Northamptonshire"),
    ("East Midlands", "nottinghamshire", "Nottinghamshire"),
    ("East of England", "bedfordshire", "Bedfordshire"), ("East of England", "cambridgeshire", "Cambridgeshire"),
    ("East of England", "essex", "Essex"), ("East of England", "hertfordshire", "Hertfordshire"),
    ("East of England", "norfolk", "Norfolk"), ("East of England", "suffolk", "Suffolk"),
    ("Isle of Man", "isle-of-man", "Isle of Man"),
    ("London", "london-central", "London"), ("London", "london-east", "London East"),
    ("London", "london-north", "London North"), ("London", "london-north-west", "London North West"),
    ("London", "london-south-east", "London South East"), ("London", "london-south-west", "London South West"),
    ("London", "london-west", "London West"), ("London", "outer-london-north", "Outer London - North"),
    ("London", "outer-london-north-east", "Outer London - North East"),
    ("London", "outer-london-south", "Outer London - South"),
    ("London", "outer-london-west", "Outer London - West"),
    ("North East", "county-durham", "County Durham"), ("North East", "northumberland", "Northumberland"),
    ("North East", "tyne-and-wear", "Tyne and Wear"),
    ("North West", "cheshire", "Cheshire"), ("North West", "cumbria", "Cumbria"),
    ("North West", "lancashire", "Lancashire"), ("North West", "manchester", "Manchester"),
    ("North West", "merseyside", "Merseyside"),
    ("Northern Ireland", "belfast", "Belfast"),
    ("Scotland", "aberdeenshire", "Aberdeenshire"), ("Scotland", "central-scotland", "Central Scotland"),
    ("Scotland", "edinburgh-and-lothians", "Edinburgh & Lothians"), ("Scotland", "glasgow", "Glasgow"),
    ("Scotland", "tayside", "Tayside"),
    ("South East", "berkshire", "Berkshire"), ("South East", "buckinghamshire", "Buckinghamshire"),
    ("South East", "east-sussex", "East Sussex"), ("South East", "hampshire", "Hampshire"),
    ("South East", "isle-of-wight", "Isle of Wight"), ("South East", "kent", "Kent"),
    ("South East", "oxfordshire", "Oxfordshire"), ("South East", "surrey", "Surrey"),
    ("South East", "west-sussex", "West Sussex"),
    ("South West", "bristol", "Bristol"), ("South West", "devon", "Devon"),
    ("South West", "gloucestershire", "Gloucestershire"), ("South West", "somerset", "Somerset"),
    ("South West", "wiltshire", "Wiltshire"),
    ("Wales", "cardiff", "Cardiff"), ("Wales", "clwyd", "Clwyd"),
    ("Wales", "gwent", "Gwent"), ("Wales", "gwynedd", "Gwynedd"),
    ("West Midlands", "birmingham", "Birmingham"), ("West Midlands", "shropshire", "Shropshire"),
    ("West Midlands", "staffordshire", "Staffordshire"), ("West Midlands", "warwickshire", "Warwickshire"),
    ("Yorkshire and the Humber", "east-yorkshire", "East Yorkshire"),
    ("Yorkshire and the Humber", "north-yorkshire", "North Yorkshire"),
    ("Yorkshire and the Humber", "south-yorkshire", "South Yorkshire"),
    ("Yorkshire and the Humber", "west-yorkshire", "West Yorkshire"),
]

SITE_ID_TO_REGION_SLUG: Dict[str, str] = {
    "012": "wiltshire", "013": "essex", "014": "east-sussex", "019": "hertfordshire",
    "020": "kent", "021": "west-yorkshire", "022": "aberdeenshire", "023": "outer-london-west",
    "024": "tyne-and-wear", "025": "birmingham", "026": "gwent", "027": "outer-london-south",
    "028": "suffolk", "029": "derbyshire", "030": "bedfordshire", "031": "south-yorkshire",
    "032": "manchester", "033": "shropshire", "034": "west-sussex", "035": "kent",
    "036": "tayside", "037": "edinburgh-and-lothians", "040": "east-yorkshire",
    "041": "london-east", "042": "buckinghamshire", "043": "cambridgeshire",
    "044": "birmingham", "045": "isle-of-wight", "046": "london-north", "047": "staffordshire",
    "048": "outer-london-north", "049": "warwickshire", "050": "merseyside",
    "051": "manchester", "052": "central-scotland", "053": "gwynedd", "055": "cardiff",
    "056": "birmingham", "058": "west-yorkshire", "059": "somerset",
    "060": "outer-london-north-east", "061": "essex", "062": "jersey", "063": "west-sussex",
    "066": "london-south-west", "068": "manchester", "069": "gloucestershire",
    "070": "suffolk", "071": "oxfordshire", "073": "buckinghamshire", "074": "aberdeenshire",
    "075": "oxfordshire", "076": "suffolk", "077": "london-south-east", "080": "hampshire",
    "082": "london-north-west", "083": "gloucestershire", "084": "cambridgeshire",
    "085": "shropshire", "088": "glasgow", "089": "clwyd", "090": "birmingham",
    "091": "hampshire", "092": "leicestershire", "093": "staffordshire",
    "096": "county-durham", "097": "cambridgeshire", "098": "essex", "099": "kent",
    "100": "essex", "102": "hertfordshire", "103": "london-central", "105": "tyne-and-wear",
    "106": "outer-london-west", "107": "berkshire", "108": "west-yorkshire",
    "109": "somerset", "110": "merseyside", "111": "hertfordshire", "112": "northamptonshire",
    "113": "east-sussex", "114": "devon", "115": "cheshire", "116": "north-yorkshire",
    "117": "belfast", "118": "outer-london-west", "119": "south-yorkshire",
}


# ─── Flicks HTML parser ─────────────────────────────────────────────────────

class SessionsHTMLParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.cinemas: List[Dict[str, Any]] = []
        self._in_article = False
        self._article_depth = 0
        self._current_cinema: Optional[Dict[str, Any]] = None
        self._in_h4 = False
        self._in_address = False
        self._in_session_link = False
        self._in_time_span = False
        self._in_label_span = False
        self._in_label_inner_span = False
        self._current_session: Optional[Dict[str, Any]] = None
        self._text_buf: List[str] = []

    def handle_starttag(self, tag, attrs):
        attr_map = {k: (v or "") for k, v in attrs}
        cls = attr_map.get("class", "")
        if tag == "article" and "timetable__article" in cls:
            self._in_article = True
            self._article_depth = 1
            self._current_cinema = {"name": "", "slug": "", "flicks_url": "", "address": "", "sessions": []}
            return
        if not self._in_article or self._current_cinema is None:
            return
        if tag == "article":
            self._article_depth += 1
        if tag == "a" and not self._current_cinema["flicks_url"]:
            href = attr_map.get("href", "")
            if href.startswith("/cinema/"):
                self._current_cinema["flicks_url"] = FLICKS_BASE_URL + href
                self._current_cinema["slug"] = href.strip("/").split("/")[-1]
        if tag == "h4":
            self._in_h4 = True; self._text_buf = []
        elif tag == "small" and "cinema-address" in cls:
            self._in_address = True; self._text_buf = []
        elif tag == "a" and "times-calendar-times__button" in cls:
            self._in_session_link = True
            optlabel = attr_map.get("data-optlabel", "")
            time_24h = ""
            m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)$", optlabel)
            if m: time_24h = m.group(1)[:5]
            self._current_session = {"booking_url": attr_map.get("href", ""), "time_display": "",
                                     "time_24h": time_24h, "formats": []}
        elif self._in_session_link and tag == "span":
            if "times-calendar-times__el__time" in cls:
                self._in_time_span = True; self._text_buf = []
            elif "times-calendar-times__el__label" in cls:
                self._in_label_span = True
            elif self._in_label_span:
                self._in_label_inner_span = True; self._text_buf = []

    def handle_endtag(self, tag):
        if not self._in_article or self._current_cinema is None:
            return
        if tag == "h4" and self._in_h4:
            self._current_cinema["name"] = "".join(self._text_buf).strip(); self._in_h4 = False
        elif tag == "small" and self._in_address:
            self._current_cinema["address"] = "".join(self._text_buf).strip(); self._in_address = False
        elif tag == "span" and self._in_time_span:
            if self._current_session is not None:
                self._current_session["time_display"] = "".join(self._text_buf).strip()
            self._in_time_span = False
        elif tag == "span" and self._in_label_inner_span:
            val = "".join(self._text_buf).strip()
            if val and self._current_session is not None:
                self._current_session["formats"].append(val)
            self._in_label_inner_span = False
        elif tag == "span" and self._in_label_span:
            self._in_label_span = False
        elif tag == "a" and self._in_session_link:
            if self._current_session is not None:
                self._current_cinema["sessions"].append(self._current_session)
            self._current_session = None; self._in_session_link = False
        elif tag == "article":
            self._article_depth -= 1
            if self._article_depth <= 0:
                self.cinemas.append(self._current_cinema)
                self._current_cinema = None; self._in_article = False

    def handle_data(self, data):
        if (self._in_h4 or self._in_address or self._in_time_span or self._in_label_inner_span):
            self._text_buf.append(data)


# ─── UK proxy pool (GitHub-hosted lists) ───────────────────────────────────

class UKProxyPool:
    """Lazily fetches UK proxies from GitHub raw endpoints, filters to GB,
    and rotates through them on Flicks failures."""

    def __init__(self, timeout: float = DEFAULT_PROXY_TIMEOUT):
        self.timeout = timeout
        self._proxies: List[ProxyEntry] = []
        self._loaded = False
        self._cursor = 0

    def _parse_ip_port(self, line: str) -> Optional[Tuple[str, int]]:
        line = line.strip()
        if not line or line.startswith("#"):
            return None
        # Accept "ip:port", "protocol://ip:port", "ip,port"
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
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.read().decode("utf-8", errors="ignore")

    def _load(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        if _PROXY_DISABLED:
            log("[proxy] disabled via --no-proxy", level="WARN")
            return

        seen: Set[Tuple[str, int]] = set()
        entries: List[ProxyEntry] = []

        def add(host: str, port: int, proto: str) -> None:
            key = (host, port)
            if key in seen:
                return
            seen.add(key)
            entries.append(ProxyEntry(host=host, port=port, protocol=proto))

        for url in UK_PROXY_SOURCES:
            try:
                text = self._fetch_text(url)
            except Exception as exc:
                log(f"[proxy] source unreachable {url.split('/')[-1]}: {exc}",
                    level="WARN", err=True)
                continue

            if url.endswith(".json"):
                # JSON sources (stormsia / monosans) — filter by GB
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
                log(f"[proxy] {url.split('/')[-1]}: GB entries added", level="INFO")
            else:
                # Plain text sources
                proto = "socks" if "socks" in url else "http"
                for line in text.splitlines():
                    parsed = self._parse_ip_port(line)
                    if parsed:
                        add(parsed[0], parsed[1], proto)
                log(f"[proxy] {url.split('/')[-1]}: {len(entries)} candidate(s) so far")

        # Shuffle once so different runs use different proxies first
        random.shuffle(entries)
        self._proxies = entries
        if entries:
            log(f"[proxy] pool ready: {len(entries)} UK proxy candidate(s)")
        else:
            log("[proxy] no UK proxies available — direct + OCAPI only", level="WARN")

    def next(self) -> Optional[ProxyEntry]:
        self._load()
        while self._proxies:
            if not self._proxies:
                return None
            self._cursor %= len(self._proxies)
            entry = self._proxies[self._cursor]
            self._cursor += 1
            if entry.alive():
                return entry
            # Drop dead entries lazily
            self._proxies = [p for p in self._proxies if p.alive()]
        return None

    def mark_success(self, entry: ProxyEntry) -> None:
        entry.successes += 1
        entry.attempts += 1

    def mark_failure(self, entry: ProxyEntry) -> None:
        entry.failures += 1
        entry.attempts += 1

    def summary(self) -> str:
        self._load()
        total = len(self._proxies)
        alive = sum(1 for p in self._proxies if p.alive())
        return f"{alive}/{total} alive"


_PROXY_POOL = UKProxyPool()


# ─── HTTP helpers ───────────────────────────────────────────────────────────

def _urlopen_with_proxy(url: str, headers: Dict[str, str], timeout: float,
                        proxy: Optional[ProxyEntry] = None) -> str:
    """One urlopen attempt, optionally through a proxy."""
    handlers: List[urllib.request.BaseHandler] = []
    if proxy is not None:
        proxy_url = proxy.url()
        handlers.append(urllib.request.ProxyHandler({
            "http": proxy_url,
            "https": proxy_url,
        }))
    opener = urllib.request.build_opener(*handlers)
    req = urllib.request.Request(url, headers=headers)
    with opener.open(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="ignore")


def _is_flicks_url(url: str) -> bool:
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    return host.endswith("flicks.co.uk")


def http_get(url, headers=None, timeout=DEFAULT_HTTP_TIMEOUT, retries=3,
             skip_long_429=True, cooldown_429=DEFAULT_COOLDOWN_SECONDS,
             allow_proxy: bool = True) -> str:
    """Robust HTTP GET.

    For Flicks URLs only: direct first, then rotate through UK proxies on
    403 / 429 / timeout / connection errors. Non-Flicks URLs (OCAPI,
    Cineworld web) always go direct.
    """
    req_headers = {"User-Agent": USER_AGENT}
    if headers:
        req_headers.update(headers)
    path = urllib.parse.urlparse(url).path or url
    last_exc: Optional[BaseException] = None

    use_proxy_for_this_url = allow_proxy and _is_flicks_url(url) and not _PROXY_DISABLED

    # ── attempt loop: direct first, then proxies ──
    attempt_plan: List[Optional[ProxyEntry]] = [None]  # None = direct
    if use_proxy_for_this_url:
        # Reserve up to N proxy attempts after the direct retries exhaust
        max_proxy_attempts = 8
        seen_proxies: Set[Tuple[str, int]] = set()
        for _ in range(max_proxy_attempts):
            p = _PROXY_POOL.next()
            if p is None:
                break
            key = (p.host, p.port)
            if key in seen_proxies:
                break
            seen_proxies.add(key)
            attempt_plan.append(p)

    for idx, proxy in enumerate(attempt_plan):
        is_direct = proxy is None
        # For direct, allow `retries` attempts (backoff).
        # For proxies, one attempt each (they're cheap to skip).
        inner_retries = retries if is_direct else 0

        for attempt in range(inner_retries + 1):
            try:
                result = _urlopen_with_proxy(url, req_headers, timeout, proxy)
                if proxy is not None:
                    _PROXY_POOL.mark_success(proxy)
                return result

            except urllib.error.HTTPError as exc:
                last_exc = exc
                if proxy is not None:
                    _PROXY_POOL.mark_failure(proxy)
                    # 403/429 via proxy: try the next one immediately
                    break

                # Direct path: existing backoff logic
                if exc.code == 429:
                    ra = exc.headers.get("Retry-After")
                    if skip_long_429 and ra and ra.isdigit() and int(ra) > 15:
                        raise
                if exc.code in (429, 502, 503, 504) and attempt < inner_retries:
                    ra = exc.headers.get("Retry-After")
                    if exc.code == 429:
                        wait_s = max(cooldown_429, float(ra)) if (ra and ra.isdigit()) else cooldown_429
                        log(f"HTTP 429 on {path}; waiting {wait_s:.0f}s "
                            f"({attempt + 1}/{inner_retries})", level="WARN", err=True)
                    else:
                        wait_s = 1.2 * (2 ** attempt)
                        log(f"HTTP {exc.code} on {path}; retrying in {wait_s:.1f}s "
                            f"({attempt + 1}/{inner_retries})", level="WARN", err=True)
                    time.sleep(wait_s); continue

                # Direct 403 on Flicks → break to try proxies
                if exc.code == 403 and use_proxy_for_this_url:
                    log(f"[proxy] direct 403 on {path} — trying UK proxies",
                        level="WARN", err=True)
                    break
                raise

            except (TimeoutError, socket.timeout) as exc:
                last_exc = exc
                if proxy is not None:
                    _PROXY_POOL.mark_failure(proxy)
                    break
                if attempt < inner_retries:
                    wait_s = 1.5 * (2 ** attempt)
                    log(f"read timeout on {path}; retrying in {wait_s:.1f}s "
                        f"({attempt + 1}/{inner_retries})", level="WARN", err=True)
                    time.sleep(wait_s); continue
                if use_proxy_for_this_url:
                    log(f"[proxy] direct timeout on {path} — trying UK proxies",
                        level="WARN", err=True)
                    break
                raise

            except urllib.error.URLError as exc:
                last_exc = exc
                reason = getattr(exc, "reason", exc)
                if proxy is not None:
                    _PROXY_POOL.mark_failure(proxy)
                    break
                if attempt < inner_retries:
                    wait_s = 1.5 * (2 ** attempt)
                    log(f"URLError on {path}: {reason}; retrying in {wait_s:.1f}s "
                        f"({attempt + 1}/{inner_retries})", level="WARN", err=True)
                    time.sleep(wait_s); continue
                if use_proxy_for_this_url:
                    log(f"[proxy] direct URLError on {path} ({reason}) — trying UK proxies",
                        level="WARN", err=True)
                    break
                raise

            except (ConnectionError, OSError) as exc:
                last_exc = exc
                if proxy is not None:
                    _PROXY_POOL.mark_failure(proxy)
                    break
                if attempt < inner_retries:
                    wait_s = 1.5 * (2 ** attempt)
                    log(f"connection error on {path}: {exc}; retrying in {wait_s:.1f}s "
                        f"({attempt + 1}/{inner_retries})", level="WARN", err=True)
                    time.sleep(wait_s); continue
                if use_proxy_for_this_url:
                    log(f"[proxy] direct connection error on {path} — trying UK proxies",
                        level="WARN", err=True)
                    break
                raise

    if last_exc is not None:
        raise last_exc
    raise RuntimeError(f"Exhausted retries for {url}")


def fetch_movie_and_regions(movie_slug):
    global _FLICKS_DOWN
    page_url = f"{FLICKS_BASE_URL}/movie/{movie_slug}/"

    if _FLICKS_DOWN:
        log(f"[flicks] known down this run — fallback region catalog "
            f"for '{movie_slug}'", level="WARN")
        return _fallback_movie_meta(movie_slug, page_url), _fallback_regions()

    log(f"fetching movie page {page_url}")
    try:
        page_html = http_get(page_url)
    except urllib.error.HTTPError as exc:
        if 400 <= exc.code < 500:
            _FLICKS_DOWN = True
            log(f"movie page HTTP {exc.code} (direct + proxies exhausted) — "
                f"using fallback region catalog", level="WARN", err=True)
            return _fallback_movie_meta(movie_slug, page_url), _fallback_regions()
        raise
    except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError) as exc:
        _FLICKS_DOWN = True
        log(f"movie page unreachable ({exc}) — using fallback region catalog",
            level="WARN", err=True)
        return _fallback_movie_meta(movie_slug, page_url), _fallback_regions()

    title_match = re.search(r'<meta[^>]+property="og:title"[^>]+content="([^"|]+)', page_html)
    movie_title = html_lib.unescape(title_match.group(1)).strip() if title_match else movie_slug.title()
    release_match = re.search(r'class="movie-status-button__lower">([^<]+)<', page_html)
    release_date = html_lib.unescape(release_match.group(1)).strip() if release_match else ""
    idx = page_html.find("js-regions-list")
    end_idx = page_html.find("</div>", idx) if idx != -1 else -1
    region_chunk = page_html[idx:end_idx] if idx != -1 and end_idx != -1 else page_html
    groups = re.findall(r'js--stateTrigger">([^<]+)<.*?<ul[^>]*>(.*?)</ul>', region_chunk, re.S)
    seen_slugs = set(); regions = []
    for group_raw, ul_html in groups:
        group_name = html_lib.unescape(group_raw).strip()
        for slug, name_raw in re.findall(r'data-geoRegion=["\']([^"\']+)["\'][^>]*>([^<]+)<', ul_html):
            slug = slug.strip()
            if slug in seen_slugs: continue
            seen_slugs.add(slug)
            regions.append(Region(group=group_name, slug=slug, name=html_lib.unescape(name_raw).strip()))
    if not regions:
        regions = _fallback_regions()
    log(f"movie '{movie_title}' ({release_date}); discovered {len(regions)} regions")
    return {"title": movie_title, "release_date": release_date, "url": page_url}, regions


def _fallback_movie_meta(movie_slug, page_url):
    return {"title": movie_slug.title(), "release_date": "",
            "url": page_url, "flicks_unavailable": True}


def _fallback_regions() -> List[Region]:
    return [Region(group=g, slug=s, name=n) for g, s, n in FALLBACK_REGIONS]


def fetch_region_dates(movie_slug, region_slug):
    url = f"{FLICKS_BASE_URL}/movie/times/{movie_slug}/{region_slug}/"
    frag = http_get(url, headers={"is-ajax-call": "yes",
                                  "Referer": f"{FLICKS_BASE_URL}/movie/{movie_slug}/"})
    dates = re.findall(r'data-date=["\'](\d{4}-\d{2}-\d{2})["\']', frag)
    return list(dict.fromkeys(dates))


def fetch_region_date_sessions(movie_slug, region, date_str):
    geo_cookie = urllib.parse.quote(
        json.dumps({"gps": None, "region": region.slug, "choice": "region"}, separators=(",", ":")))
    url = f"{FLICKS_BASE_URL}/movie/sessions/{movie_slug}/{date_str}/region/"
    frag = http_get(url, headers={"is-ajax-call": "yes", "Cookie": f"geo={geo_cookie}",
                                  "Referer": f"{FLICKS_BASE_URL}/movie/{movie_slug}/"})
    parser = SessionsHTMLParser(); parser.feed(frag); return parser.cinemas


def is_cineworld_booking_url(booking_url):
    if not booking_url: return False
    try:
        parsed = urllib.parse.urlparse(booking_url.strip())
        host = (parsed.hostname or "").lower()
        return parsed.scheme in ("http", "https") and (host == "cineworld.co.uk" or host.endswith(".cineworld.co.uk"))
    except Exception:
        return False


def is_cineworld_venue(cinema):
    name = cinema.get("name", "").lower()
    slug = cinema.get("slug", "").lower()
    if any(is_cineworld_booking_url(s.get("booking_url", "")) for s in cinema.get("sessions", [])):
        return True
    return "cineworld" in name or slug.startswith("cineworld")


def parse_movie_input(raw):
    val = raw.strip()
    if val.startswith("http://") or val.startswith("https://"):
        parsed = urllib.parse.urlparse(val)
        host = (parsed.hostname or "").lower()
        if host not in ("www.flicks.co.uk", "flicks.co.uk"):
            raise ValueError(f"Only flicks.co.uk/movie/<slug>/ URLs allowed: {raw}")
        m = re.match(r"^/movie/([a-z0-9-]+)/?$", parsed.path.lower())
        if not m:
            raise ValueError(f"Expected flicks.co.uk/movie/<slug>/ URL: {raw}")
        slug = m.group(1); return slug, f"{FLICKS_BASE_URL}/movie/{slug}/"
    slug = val.lower().strip("/")
    if not re.match(r"^[a-z0-9-]+$", slug):
        raise ValueError(f"Invalid Flicks movie slug: {raw}")
    return slug, f"{FLICKS_BASE_URL}/movie/{slug}/"


def slug_to_title(slug): return " ".join(w.capitalize() for w in slug.split("-") if w)


def extract_postcode(address):
    m = POSTCODE_RE.search(address); return m.group(1).upper() if m else ""


def extract_showtime_id(booking_url):
    m = SHOWTIME_ID_RE.search(booking_url); return m.group(1) if m else ""


def to_24h(time_display, fallback_24h):
    if fallback_24h: return fallback_24h
    m = re.match(r"(\d{1,2}):(\d{2})\s*(am|pm)", time_display.strip(), re.I)
    if not m: return time_display.strip()
    hour = int(m.group(1)); minute = int(m.group(2)); ampm = m.group(3).lower()
    if ampm == "pm" and hour != 12: hour += 12
    elif ampm == "am" and hour == 12: hour = 0
    return f"{hour:02d}:{minute:02d}"


def format_time_12h(time_24h):
    m = re.match(r"^(\d{2}):(\d{2})$", time_24h)
    if not m: return time_24h
    hour = int(m.group(1)); minute = m.group(2)
    ampm = "pm" if hour >= 12 else "am"
    if hour == 0: hour = 12
    elif hour > 12: hour -= 12
    return f"{hour}:{minute} {ampm}"


def date_to_filename(date: str) -> str:
    yyyy, mm, dd = date.split("-")
    return f"{dd}{mm}{yyyy}.json"


# ─── Cineworld OCAPI ────────────────────────────────────────────────────────

def fetch_cineworld_guest_token(sample_showtime_id="103-123223"):
    log(f"fetching Cineworld guest token via {CINEWORLD_WEB_BASE}/order/showtimes/{sample_showtime_id}/seats")
    seat_page = f"{CINEWORLD_WEB_BASE}/order/showtimes/{sample_showtime_id}/seats"
    page_html = http_get(seat_page, headers={
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-GB,en;q=0.9"}, allow_proxy=False)
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', page_html, re.S)
    if not m: raise RuntimeError("Could not locate __NEXT_DATA__ on Cineworld guest seat page")
    next_data = json.loads(m.group(1))
    token = (next_data.get("props", {}).get("pageProps", {})
             .get("environment", {}).get("gasToken", ""))
    if not token: raise RuntimeError("gasToken missing from Cineworld guest __NEXT_DATA__")
    log("Cineworld guest token obtained")
    return token


def cineworld_ocapi_get(path, guest_token, retries=3, cooldown_429=DEFAULT_COOLDOWN_SECONDS):
    raw = http_get(f"{CINEWORLD_API_BASE}{path}", headers={
        "Accept": "application/json",
        "Authorization": f"Bearer {guest_token}",
        "Connect-Region-Code": "GB",
        "Origin": CINEWORLD_WEB_BASE,
        "Referer": f"{CINEWORLD_WEB_BASE}/",
    }, retries=retries, skip_long_429=False, cooldown_429=cooldown_429,
        allow_proxy=False)
    return json.loads(raw)


def resolve_ocapi_film(target, films):
    if target.cineworld_film_id:
        for f in films:
            if f.get("id", "").lower() == target.cineworld_film_id.lower():
                return f
    norm_slug = target.flicks_slug.replace("-", " ").lower()
    norm_title = re.sub(r"[^a-z0-9]+", " ", target.title.lower()).strip()
    first_word = norm_slug.split(" ")[0] if norm_slug else ""
    for f in films:
        t = re.sub(r"[^a-z0-9]+", " ", f.get("title", {}).get("text", "").lower()).strip()
        if (t == norm_title or t == norm_slug
                or (norm_title and t.startswith(norm_title + " "))
                or (norm_slug and t.startswith(norm_slug + " "))):
            return f
    for f in films:
        t = f.get("title", {}).get("text", "").lower()
        if len(first_word) >= 4 and first_word in t:
            return f
    return None


def extract_via_cineworld_ocapi(movie_plans, target_regions, guest_token, workers=6):
    region_by_slug = {r.slug: r for r in target_regions}
    all_regions_by_slug = {s: Region(group=g, slug=s, name=n) for g, s, n in FALLBACK_REGIONS}
    log("[discovery] fetching Cineworld OCAPI /sites + /films")
    sites_resp = cineworld_ocapi_get("/ocapi/v1/sites", guest_token)
    films_resp = cineworld_ocapi_get("/ocapi/v1/films", guest_token)
    films = films_resp.get("films", [])
    log(f"[discovery] {len(films)} OCAPI films available; resolving target plans")
    film_id_to_plan = {}
    for plan in movie_plans:
        matched = resolve_ocapi_film(plan, films)
        fid = (matched or {}).get("id") or plan.cineworld_film_id
        if not fid and plan.flicks_slug == DEFAULT_MOVIE_SLUG:
            fid = DEFAULT_KING_FILM_ID
        if not fid:
            log(f"[discovery] no OCAPI match for '{plan.title}'", level="WARN", err=True); continue
        ocapi_title = (matched or {}).get("title", {}).get("text") or ""
        log(f"[discovery] matched '{plan.title}' -> OCAPI film {fid}" + (f" ('{ocapi_title}')" if ocapi_title else ""))
        film_id_to_plan[fid] = TrackedMovieTarget(
            title=plan.title or ocapi_title or slug_to_title(plan.flicks_slug),
            flicks_slug=plan.flicks_slug, flicks_url=plan.flicks_url,
            cineworld_film_id=fid, target_dates=plan.target_dates)
    if not film_id_to_plan: return []
    site_meta = {}; filtered_site_ids = []
    for s in sites_resp.get("sites", []):
        sid = s["id"]
        addr_v2 = s.get("contactDetails", {}).get("addressV2", {})
        parts = [addr_v2.get(k, {}).get("text") for k in ("line1","line2","line3","line4")
                 if addr_v2.get(k) and addr_v2.get(k, {}).get("text")]
        addr = ", ".join(parts)
        reg_slug = SITE_ID_TO_REGION_SLUG.get(sid, "london-central")
        if reg_slug not in region_by_slug: continue
        reg_obj = region_by_slug.get(reg_slug) or all_regions_by_slug.get(reg_slug)
        if not reg_obj: continue
        site_meta[sid] = (s, reg_obj, addr, extract_postcode(addr))
        filtered_site_ids.append(sid)
    log(f"[discovery] {len(filtered_site_ids)} Cineworld sites in selected regions")
    batches = [filtered_site_ids[i:i+5] for i in range(0, len(filtered_site_ids), 5)]
    log(f"[discovery] fetching film-screening-dates in {len(batches)} batch(es)")
    date_to_sites = {}
    def fetch_batch_dates(batch):
        qs = "&".join(f"siteIds={urllib.parse.quote(x)}" for x in batch)
        return cineworld_ocapi_get(f"/ocapi/v1/film-screening-dates?{qs}", guest_token)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fsd in pool.map(fetch_batch_dates, batches):
            for day in fsd.get("filmScreeningDates", []):
                dt = day.get("businessDate", "")
                for fs in day.get("filmScreenings", []):
                    plan_entry = film_id_to_plan.get(fs.get("filmId", ""))
                    if not plan_entry: continue
                    if plan_entry.target_dates is not None and dt not in plan_entry.target_dates: continue
                    for st_site in fs.get("sites", []):
                        st_id = st_site.get("siteId")
                        if st_id in site_meta:
                            date_to_sites.setdefault(dt, []).append(st_id)
    log(f"[discovery] {len(date_to_sites)} business date(s) with matching screenings")
    session_tasks = []
    for dt, sids in date_to_sites.items():
        unique_sids = list(dict.fromkeys(sids))
        for i in range(0, len(unique_sids), 5):
            session_tasks.append((dt, unique_sids[i:i+5]))
    log(f"[discovery] fetching showtimes for {len(session_tasks)} date×site batch(es)")
    dedup = {}
    def fetch_batch_shows(task):
        dt, batch = task
        qs = "&".join(f"siteIds={urllib.parse.quote(x)}" for x in batch)
        return dt, cineworld_ocapi_get(f"/ocapi/v1/showtimes/by-business-date/{dt}?{qs}", guest_token)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for dt, resp in pool.map(fetch_batch_shows, session_tasks):
            attr_map = {}
            for a in resp.get("relatedData", {}).get("attributes", []):
                lbl = a.get("shortName", {}).get("text") or a.get("name", {}).get("text") or ""
                if a.get("id") and lbl: attr_map[a["id"]] = lbl
            for st in resp.get("showtimes", []):
                fid = st.get("filmId", "")
                plan_entry = film_id_to_plan.get(fid)
                if not plan_entry: continue
                if plan_entry.target_dates is not None and dt not in plan_entry.target_dates: continue
                sid = st.get("siteId", "")
                if sid not in site_meta: continue
                site_obj, reg_obj, addr, postcode = site_meta[sid]
                starts_at = st.get("schedule", {}).get("startsAt", "")
                tm = re.search(r"T(\d{2}:\d{2})", starts_at)
                time_24h = tm.group(1) if tm else "00:00"
                time_display = format_time_12h(time_24h)
                base_name = site_obj.get("name", {}).get("text", "Cineworld").strip()
                cinema_name = base_name if "cineworld" in base_name.lower() else f"Cineworld {base_name}"
                cinema_slug = "cineworld-" + re.sub(r"[^a-z0-9]+", "-", base_name.lower()).strip("-")
                formats = []
                for aid in st.get("attributeIds", []):
                    lbl = attr_map.get(aid, "")
                    if lbl and lbl != "2D" and lbl not in formats: formats.append(lbl)
                booking_url = f"{CINEWORLD_WEB_BASE}/order/showtimes/{st['id']}/seats"
                key = (plan_entry.flicks_slug, cinema_slug, dt, time_24h, booking_url)
                if key not in dedup:
                    dedup[key] = Showtime(
                        movie_title=plan_entry.title, movie_slug=plan_entry.flicks_slug,
                        cineworld_film_id=fid, region_group=reg_obj.group, region_name=reg_obj.name,
                        region_slug=reg_obj.slug, matched_regions=[reg_obj.name],
                        cinema_name=cinema_name, cinema_slug=cinema_slug,
                        address=addr, postcode=postcode, date=dt,
                        time_display=time_display, time_24h=time_24h, formats=formats,
                        booking_url=booking_url, showtime_id=st["id"],
                        flicks_cinema_url=f"{FLICKS_BASE_URL}/cinema/{cinema_slug}/")
    log(f"[discovery] OCAPI discovery complete: {len(dedup)} unique showtime(s)")
    return sorted(dedup.values(),
                  key=lambda s: (s.date, s.movie_title, s.region_group, s.region_name, s.cinema_name, s.time_24h))


def fetch_showtime_seat_stats(showtime_id, guest_token, include_layout=False, retries=0):
    avail = cineworld_ocapi_get(f"/ocapi/v1/showtimes/{showtime_id}/seat-availability",
                                guest_token, retries=retries)
    summary = avail.get("summary") or {}
    seat_list = avail.get("seatAvailabilities") or []
    sold_seats = reserved_seats = house_seats = broken_seats = available_from_list = 0
    status_counts = {}
    for item in seat_list:
        raw_status = (item.get("status") or "Unknown").strip() or "Unknown"
        status_counts[raw_status] = status_counts.get(raw_status, 0) + 1
        status = raw_status.lower()
        if status == "sold": sold_seats += 1
        elif status == "available": available_from_list += 1
        elif status == "house": house_seats += 1
        elif status == "broken": broken_seats += 1
        else: reserved_seats += 1
    total_seats = int(summary.get("totalCount") or len(seat_list))
    available_seats = int(summary.get("availableCount") if summary.get("availableCount") is not None else available_from_list)
    blocked_seats = house_seats + broken_seats + reserved_seats
    occupancy_pct = round((sold_seats / total_seats) * 100, 1) if total_seats > 0 else 0.0
    screen_id = ""; layout_data = None
    if include_layout:
        layout_json = cineworld_ocapi_get(f"/ocapi/v1/showtimes/{showtime_id}/seat-layout", guest_token).get("seatLayout") or {}
        screen_id = layout_json.get("screenId", "")
        status_by_id = {s.get("seatId"): s.get("status", "Available") for s in seat_list}
        for area in layout_json.get("areas", []):
            for row in area.get("rows", []):
                for seat in row.get("seats", []):
                    seat["status"] = status_by_id.get(seat.get("id"), "Available")
        layout_data = layout_json
    return SeatStats(
        showtime_id=showtime_id, total_seats=total_seats, sold_seats=sold_seats,
        available_seats=available_seats, reserved_seats=reserved_seats,
        house_seats=house_seats, broken_seats=broken_seats, blocked_seats=blocked_seats,
        status_counts=status_counts, occupancy_pct=occupancy_pct,
        is_sold_out=bool(avail.get("isSoldOut", False)),
        screen_id=screen_id, seat_layout=layout_data)


# ─── store helpers ──────────────────────────────────────────────────────────

def showtime_storage_key(s: Showtime) -> str:
    return f"{s.movie_slug}|{s.cinema_slug}|{s.date}|{s.time_24h}|{s.booking_url}"


def sorted_store_showtimes(store_by_key):
    return sorted(store_by_key.values(),
                  key=lambda s: (s.date, s.movie_title, s.region_group, s.region_name, s.cinema_name, s.time_24h))


# ─── per-date file writer ───────────────────────────────────────────────────

def write_per_date_files(output_dir, showtimes, target_dates, prune=True):
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    by_date: Dict[str, List[Showtime]] = defaultdict(list)
    for s in showtimes:
        if s.date and s.date in target_dates:
            by_date[s.date].append(s)

    generated = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    written: List[str] = []

    for dt in sorted(by_date.keys()):
        shows = by_date[dt]
        by_movie: Dict[str, List[Showtime]] = defaultdict(list)
        for s in shows: by_movie[s.movie_title].append(s)

        movies_out: Dict[str, Any] = {}
        seats_done = 0
        for movie_title, movie_shows in by_movie.items():
            slug = movie_shows[0].movie_slug
            entries = []
            for s in sorted(movie_shows, key=lambda x: (x.cinema_name, x.time_24h)):
                entry: Dict[str, Any] = {
                    "cinema": s.cinema_name,
                    "cinema_slug": s.cinema_slug,
                    "region": s.region_name,
                    "region_group": s.region_group,
                    "address": s.address,
                    "postcode": s.postcode,
                    "time": s.time_24h,
                    "time_display": s.time_display,
                }
                if s.formats: entry["formats"] = s.formats
                if s.showtime_id: entry["showtime_id"] = s.showtime_id
                if s.booking_url: entry["booking_url"] = s.booking_url
                if s.seat_stats:
                    st = s.seat_stats
                    entry["seats"] = {
                        "sold": st.sold_seats, "available": st.available_seats,
                        "total": st.total_seats, "house": st.house_seats,
                        "broken": st.broken_seats, "reserved": st.reserved_seats,
                        "occupancy_pct": st.occupancy_pct, "sold_out": st.is_sold_out,
                    }
                    seats_done += 1
                entries.append(entry)
            movies_out[movie_title] = {"slug": slug, "showtimes": entries}

        payload = {"date": dt, "generated_at": generated,
                   "cinema_chain": "Cineworld", "movies": movies_out}
        fname = date_to_filename(dt)
        fpath = out / fname
        tmp = out / (fname + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)
        os.replace(tmp, fpath)
        written.append(fname)
        log(f"[write] {fname:<16s} {len(shows):>5d} shows · {seats_done:>5d} with seats · {fpath.stat().st_size:>6d} B")

    if prune:
        keep = set(written)
        for p in sorted(out.iterdir()):
            if not DATE_FILE_RE.match(p.name): continue
            if p.name not in keep:
                try:
                    p.unlink(); log(f"[prune] removed {p.name}")
                except OSError as exc:
                    log(f"could not prune {p.name}: {exc}", level="WARN", err=True)

    return written


# ─── summary table ──────────────────────────────────────────────────────────

def _movie_stats_table(shows: List[Showtime]) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Any]]:
    by_movie: Dict[str, Dict[str, Any]] = defaultdict(lambda: {
        "shows": 0, "seats_ok": 0, "failed": 0,
        "sold": 0, "free": 0, "total": 0, "blocked": 0, "soldout": 0})
    for s in shows:
        m = by_movie[s.movie_title]
        m["shows"] += 1
        if s.seat_stats:
            st = s.seat_stats
            m["seats_ok"] += 1
            m["sold"] += st.sold_seats
            m["free"] += st.available_seats
            m["total"] += st.total_seats
            m["blocked"] += st.blocked_seats
            if st.is_sold_out: m["soldout"] += 1
        else:
            m["failed"] += 1
    totals = {"shows": 0, "seats_ok": 0, "failed": 0,
              "sold": 0, "free": 0, "total": 0, "blocked": 0, "soldout": 0}
    for m in by_movie.values():
        for k in totals: totals[k] += m[k]
    return by_movie, totals


def print_shard_summary(date: str, shows: List[Showtime],
                        retry_stats: Dict[str, List[str]],
                        elapsed_s: float) -> None:
    by_movie, totals = _movie_stats_table(shows)
    p1_failed = len(retry_stats.get("phase1_failed", []))
    p2_failed = len(retry_stats.get("phase2_failed", []))
    p3_failed = len(retry_stats.get("phase3_failed", []))

    sep = "─" * 90
    bar = "═" * 90
    occ_total = (totals["sold"] / totals["total"] * 100) if totals["total"] else 0.0

    lines = ["", bar, f"  SHARD SUMMARY — {date}   ({elapsed_s:.1f}s)", bar,
             f"  {'Movie':<34s} {'Shows':>6s} {'OK':>5s} {'Fail':>5s} "
             f"{'Sold':>7s} {'Free':>7s} {'Blk':>6s} {'Occup':>7s} {'Out':>4s}",
             sep]
    for movie, m in sorted(by_movie.items(),
                           key=lambda x: (-x[1]["shows"], x[0])):
        occ = (m["sold"] / m["total"] * 100) if m["total"] else 0.0
        lines.append(
            f"  {movie[:34]:<34s} {m['shows']:>6d} {m['seats_ok']:>5d} {m['failed']:>5d} "
            f"{m['sold']:>7d} {m['free']:>7d} {m['blocked']:>6d} {occ:>6.1f}% {m['soldout']:>4d}")
    lines.append(sep)
    lines.append(
        f"  {'TOTAL':<34s} {totals['shows']:>6d} {totals['seats_ok']:>5d} {totals['failed']:>5d} "
        f"{totals['sold']:>7d} {totals['free']:>7d} {totals['blocked']:>6d} {occ_total:>6.1f}% {totals['soldout']:>4d}")
    lines.append(bar)
    lines.append(f"  Retries   : phase1-failed={p1_failed}  phase2-recovered={p1_failed - p2_failed}  "
                 f"phase3-recovered={p2_failed - p3_failed}  permanently-failed={p3_failed}")
    if totals["soldout"]:
        sold_out = [s for s in shows if s.seat_stats and s.seat_stats.is_sold_out]
        preview = ", ".join(f"{s.movie_title}@{s.cinema_name}" for s in sold_out[:3])
        lines.append(f"  Sold out  : {totals['soldout']} show(s) — {preview}"
                     + (" …" if len(sold_out) > 3 else ""))
    if p3_failed:
        failed = retry_stats.get("phase3_failed", [])
        lines.append(f"  Failed IDs: {', '.join(failed[:8])}"
                     + (" …" if len(failed) > 8 else ""))
    lines.append(bar)

    text = "\n".join(lines)
    print(text, flush=True)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        try:
            with open(summary_path, "a", encoding="utf-8") as f:
                f.write(f"\n## Shard: `{date}`\n\n")
                f.write(f"**{totals['shows']}** show(s) · "
                        f"**{totals['seats_ok']}** with seats · "
                        f"**{totals['failed']}** failed · "
                        f"**{totals['soldout']}** sold out · "
                        f"**{occ_total:.1f}%** avg occupancy\n\n")
                f.write("| Movie | Shows | OK | Fail | Sold | Free | Blocked | Occupancy | Sold Out |\n")
                f.write("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
                for movie, m in sorted(by_movie.items()):
                    occ = (m["sold"] / m["total"] * 100) if m["total"] else 0.0
                    f.write(f"| {movie} | {m['shows']} | {m['seats_ok']} | {m['failed']} "
                            f"| {m['sold']} | {m['free']} | {m['blocked']} | {occ:.1f}% | {m['soldout']} |\n")
                f.write(f"| **TOTAL** | **{totals['shows']}** | **{totals['seats_ok']}** "
                        f"| **{totals['failed']}** | **{totals['sold']}** | **{totals['free']}** "
                        f"| **{totals['blocked']}** | **{occ_total:.1f}%** | **{totals['soldout']}** |\n\n")
                f.write(f"_Retries: phase1-failed={p1_failed}, "
                        f"phase2-recovered={p1_failed - p2_failed}, "
                        f"phase3-recovered={p2_failed - p3_failed}, "
                        f"permanently-failed={p3_failed}_\n")
        except Exception as exc:
            log(f"could not write step summary: {exc}", level="WARN", err=True)


# ─── seat fetching: 3-phase (parallel → slow → final retry) ────────────────

def _fetch_one_seat(showtime_id, guest_token, include_layout):
    time.sleep(0.08)
    return fetch_showtime_seat_stats(showtime_id, guest_token,
                                     include_layout=include_layout, retries=0)


def _log_seat_ok(sid: str, st: Optional[Showtime], stats: SeatStats) -> None:
    if st:
        log(f"[seat]  ✓ {sid}  {st.movie_title[:26]:<26s} {st.date} {st.time_24h}  "
            f"{st.cinema_name[:30]:<30s}  {stats.sold_seats}/{stats.total_seats} "
            f"({stats.occupancy_pct}%)" + ("  [SOLD OUT]" if stats.is_sold_out else ""))
    else:
        log(f"[seat]  ✓ {sid}  {stats.sold_seats}/{stats.total_seats} ({stats.occupancy_pct}%)")


def fetch_seats_three_phase(store_by_key, target_showtimes, workers, include_layouts,
                            cooldown_seconds, slow_gap_seconds, checkpoint_fn):
    pending_ids: List[str] = []
    seen: Set[str] = set()
    id_to_showtime: Dict[str, Showtime] = {}
    for s in target_showtimes:
        sid = s.showtime_id
        if not sid or sid in seen: continue
        seen.add(sid); id_to_showtime[sid] = s
        pending_ids.append(sid)

    total = len(pending_ids)
    result = {"phase1_failed": [], "phase2_failed": [], "phase3_failed": []}
    log(f"[seats] {total} showtime(s) queued")
    if not pending_ids:
        return result

    guest_token = fetch_cineworld_guest_token(pending_ids[0])
    loaded = 0

    def apply_stats(sid, stats):
        for show in store_by_key.values():
            if show.showtime_id == sid:
                show.seat_stats = stats

    def checkpoint():
        if checkpoint_fn:
            try: checkpoint_fn()
            except Exception as e: log(f"checkpoint failed: {e}", level="WARN", err=True)

    def refresh_token(hint):
        nonlocal guest_token
        try: guest_token = fetch_cineworld_guest_token(hint)
        except Exception as e: log(f"token refresh failed: {e}", level="WARN", err=True)

    # ── Phase 1: parallel fast ──
    log(f"[seats] phase 1 (parallel): {total} show(s), {min(workers, 6)} worker(s)")
    hit_429_p1 = False
    with ThreadPoolExecutor(max_workers=min(workers, 6)) as pool:
        fut_map = {pool.submit(_fetch_one_seat, sid, guest_token, include_layouts): sid
                   for sid in pending_ids}
        for fut in as_completed(fut_map):
            sid = fut_map[fut]
            try:
                stats = fut.result()
                apply_stats(sid, stats); loaded += 1
                _log_seat_ok(sid, id_to_showtime.get(sid), stats)
            except urllib.error.HTTPError as exc:
                if exc.code == 429: hit_429_p1 = True
                log(f"[seat]  ✗ {sid}  HTTP {exc.code} (phase 1)", level="WARN", err=True)
                result["phase1_failed"].append(sid)
            except Exception as exc:
                log(f"[seat]  ✗ {sid}  {exc} (phase 1)", level="WARN", err=True)
                result["phase1_failed"].append(sid)

    log(f"[seats] phase 1: {loaded}/{total} OK · {len(result['phase1_failed'])} failed")
    checkpoint()

    if not result["phase1_failed"]:
        return result

    if hit_429_p1:
        wait_s = max(1.0, cooldown_seconds)
        log(f"[cooldown] 429 in phase 1 — sleeping {wait_s:.0f}s before slow mode",
            level="WARN", err=True)
        time.sleep(wait_s)
        refresh_token(result["phase1_failed"][0])

    # ── Phase 2: slow mode ──
    log(f"[seats] phase 2 (slow mode): {len(result['phase1_failed'])} show(s), "
        f"gap {slow_gap_seconds:.1f}s, up to 2 attempts each")
    for idx, sid in enumerate(result["phase1_failed"]):
        success = False
        for attempt in range(1, 3):
            try:
                stats = _fetch_one_seat(sid, guest_token, include_layouts)
                apply_stats(sid, stats); loaded += 1
                _log_seat_ok(sid, id_to_showtime.get(sid), stats)
                success = True
                break
            except urllib.error.HTTPError as exc:
                if exc.code == 429:
                    wait_s = max(1.0, cooldown_seconds)
                    log(f"[cooldown] {sid} 429 — cooling {wait_s:.0f}s "
                        f"(attempt {attempt}/2)", level="WARN", err=True)
                    time.sleep(wait_s)
                    refresh_token(sid)
                    continue
                if exc.code in (500, 502, 503, 504) and attempt < 2:
                    time.sleep(2.0); continue
                log(f"[seat]  ✗ {sid}  HTTP {exc.code} (phase 2)", level="WARN", err=True)
                break
            except Exception as exc:
                if attempt < 2:
                    time.sleep(2.0); continue
                log(f"[seat]  ✗ {sid}  {exc} (phase 2)", level="WARN", err=True)
                break
        if not success:
            result["phase2_failed"].append(sid)
        if idx < len(result["phase1_failed"]) - 1:
            time.sleep(slow_gap_seconds)
        if (idx + 1) % 5 == 0:
            checkpoint()
            log(f"[seats] phase 2 progress: {idx + 1}/{len(result['phase1_failed'])} · total {loaded}/{total}")

    checkpoint()
    log(f"[seats] phase 2: {len(result['phase1_failed']) - len(result['phase2_failed'])} "
        f"recovered · {len(result['phase2_failed'])} still failing")

    if not result["phase2_failed"]:
        return result

    # ── Phase 3: final retry ──
    log(f"[seats] phase 3 (final retry): {len(result['phase2_failed'])} show(s)")
    for idx, sid in enumerate(result["phase2_failed"]):
        ok = False
        try:
            stats = _fetch_one_seat(sid, guest_token, include_layouts)
            apply_stats(sid, stats); loaded += 1
            _log_seat_ok(sid, id_to_showtime.get(sid), stats)
            ok = True
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                wait_s = max(1.0, cooldown_seconds)
                log(f"[cooldown] {sid} 429 in final retry — cooling {wait_s:.0f}s",
                    level="WARN", err=True)
                time.sleep(wait_s)
                refresh_token(sid)
                try:
                    stats = _fetch_one_seat(sid, guest_token, include_layouts)
                    apply_stats(sid, stats); loaded += 1
                    _log_seat_ok(sid, id_to_showtime.get(sid), stats)
                    ok = True
                except Exception as exc2:
                    log(f"[seat]  ✗ {sid}  {exc2} (phase 3 final)", level="WARN", err=True)
            else:
                log(f"[seat]  ✗ {sid}  HTTP {exc.code} (phase 3)", level="WARN", err=True)
        except Exception as exc:
            log(f"[seat]  ✗ {sid}  {exc} (phase 3)", level="WARN", err=True)

        if not ok:
            result["phase3_failed"].append(sid)
        if idx < len(result["phase2_failed"]) - 1:
            time.sleep(slow_gap_seconds)

    checkpoint()
    log(f"[seats] phase 3: {len(result['phase2_failed']) - len(result['phase3_failed'])} "
        f"recovered · {len(result['phase3_failed'])} permanently failed")
    return result


# ─── discovery ──────────────────────────────────────────────────────────────

def extract_cineworld_showtimes(movie_plans, target_regions, workers=6, source="auto",
                                cooldown_seconds=DEFAULT_COOLDOWN_SECONDS):
    first_slug = movie_plans[0].flicks_slug if movie_plans else DEFAULT_MOVIE_SLUG
    movie_meta, _ = fetch_movie_and_regions(first_slug)
    if len(movie_plans) > 1: movie_meta["title"] = f"{len(movie_plans)} Tracked Movies"
    elif movie_plans and movie_plans[0].title: movie_meta["title"] = movie_plans[0].title
    results: List[Showtime] = []
    use_cineworld_fallback = source == "cineworld"

    if not use_cineworld_fallback and movie_plans and target_regions:
        if _FLICKS_DOWN:
            log("[flicks] known down — going straight to Cineworld Guest OCAPI",
                level="WARN", err=True)
            use_cineworld_fallback = True
        else:
            try:
                _ = fetch_region_dates(first_slug, target_regions[0].slug)
            except urllib.error.HTTPError as exc:
                if exc.code in (403, 429):
                    log(f"Flicks pre-flight HTTP {exc.code} — switching to "
                        f"Cineworld Guest OCAPI", level="WARN", err=True)
                    use_cineworld_fallback = True
                else:
                    raise
            except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError) as exc:
                log(f"Flicks pre-flight network error ({exc}) — switching to "
                    f"Cineworld Guest OCAPI", level="WARN", err=True)
                use_cineworld_fallback = True

    if not use_cineworld_fallback:
        log(f"[flicks] resolving dates per movie×region "
            f"({len(movie_plans)} movies × {len(target_regions)} regions)")
        tasks = []
        with ThreadPoolExecutor(max_workers=workers) as pool:
            future_map = {pool.submit(fetch_region_dates, plan.flicks_slug, reg.slug): (plan, reg)
                          for plan in movie_plans for reg in target_regions}
            for fut in as_completed(future_map):
                plan, reg = future_map[fut]
                try:
                    dates = fut.result()
                    if plan.target_dates is not None: dates = [d for d in dates if d in plan.target_dates]
                    for dt in dates: tasks.append((plan, reg, dt))
                except urllib.error.HTTPError as exc:
                    if exc.code in (403, 429): use_cineworld_fallback = True
                except Exception as exc:
                    log(f"dates failed {plan.flicks_slug}/{reg.slug}: {exc}", level="WARN", err=True)
        log(f"[flicks] {len(tasks)} movie×region×date task(s) to fetch")

        if not use_cineworld_fallback:
            dedup = {}
            with ThreadPoolExecutor(max_workers=workers) as pool:
                future_map = {pool.submit(fetch_region_date_sessions, plan.flicks_slug, reg, dt): (plan, reg, dt)
                              for plan, reg, dt in tasks}
                for fut in as_completed(future_map):
                    plan, reg, dt = future_map[fut]
                    try: cinemas = fut.result()
                    except urllib.error.HTTPError as exc:
                        if exc.code in (403, 429): use_cineworld_fallback = True
                        continue
                    except Exception as exc:
                        log(f"sessions failed {plan.flicks_slug}/{reg.slug} {dt}: {exc}", level="WARN", err=True)
                        continue
                    for cinema in cinemas:
                        if not is_cineworld_venue(cinema): continue
                        postcode = extract_postcode(cinema["address"])
                        for sess in cinema["sessions"]:
                            if not is_cineworld_booking_url(sess.get("booking_url", "")): continue
                            t24 = to_24h(sess["time_display"], sess["time_24h"])
                            showtime_id = extract_showtime_id(sess["booking_url"])
                            key = (plan.flicks_slug, cinema["slug"] or cinema["name"], dt, t24, sess["booking_url"])
                            if key in dedup:
                                if reg.name not in dedup[key].matched_regions:
                                    dedup[key].matched_regions.append(reg.name)
                                continue
                            dedup[key] = Showtime(
                                movie_title=plan.title or movie_meta["title"], movie_slug=plan.flicks_slug,
                                cineworld_film_id=plan.cineworld_film_id,
                                region_group=reg.group, region_name=reg.name, region_slug=reg.slug,
                                matched_regions=[reg.name], cinema_name=cinema["name"],
                                cinema_slug=cinema["slug"], address=cinema["address"], postcode=postcode,
                                date=dt, time_display=sess["time_display"], time_24h=t24,
                                formats=sess["formats"], booking_url=sess["booking_url"],
                                showtime_id=showtime_id, flicks_cinema_url=cinema["flicks_url"])
            if not use_cineworld_fallback:
                results = sorted(dedup.values(),
                                 key=lambda s: (s.date, s.movie_title, s.region_group, s.region_name, s.cinema_name, s.time_24h))
                log(f"[flicks] discovery complete: {len(results)} unique showtime(s)")

    if use_cineworld_fallback or not results:
        guest_token = fetch_cineworld_guest_token()
        results = extract_via_cineworld_ocapi(
            movie_plans=movie_plans, target_regions=target_regions,
            guest_token=guest_token, workers=workers)
    return movie_meta, results


# ─── per-shard / discover / finalize runners ───────────────────────────────

def _showtime_from_dict(d: Dict[str, Any]) -> Showtime:
    st_dict = d.get("seat_stats")
    d = {k: v for k, v in d.items() if k in Showtime.__dataclass_fields__}
    d["seat_stats"] = None
    s = Showtime(**d)
    if st_dict:
        s.seat_stats = SeatStats(**{k: v for k, v in st_dict.items()
                                    if k in SeatStats.__dataclass_fields__})
    return s


def _showtime_from_date_file(movie_title: str, movie_slug: str, date: str,
                             entry: Dict[str, Any]) -> Showtime:
    s = Showtime(
        movie_title=movie_title, movie_slug=movie_slug,
        region_name=entry.get("region", ""),
        region_group=entry.get("region_group", ""),
        cinema_name=entry.get("cinema", ""),
        cinema_slug=entry.get("cinema_slug", ""),
        address=entry.get("address", ""),
        postcode=entry.get("postcode", ""),
        date=date,
        time_display=entry.get("time_display", ""),
        time_24h=entry.get("time", ""),
        formats=entry.get("formats", []) or [],
        booking_url=entry.get("booking_url", ""),
        showtime_id=entry.get("showtime_id", ""),
        flicks_cinema_url=f"{FLICKS_BASE_URL}/cinema/{entry.get('cinema_slug', '')}/",
    )
    if "seats" in entry:
        sd = entry["seats"]
        s.seat_stats = SeatStats(
            showtime_id=s.showtime_id,
            sold_seats=sd.get("sold", 0),
            available_seats=sd.get("available", 0),
            total_seats=sd.get("total", 0),
            house_seats=sd.get("house", 0),
            broken_seats=sd.get("broken", 0),
            reserved_seats=sd.get("reserved", 0),
            blocked_seats=sd.get("house", 0) + sd.get("broken", 0) + sd.get("reserved", 0),
            occupancy_pct=sd.get("occupancy_pct", 0.0),
            is_sold_out=sd.get("sold_out", False),
        )
    return s


def run_discover_only(args, movie_plans, selected_regions) -> int:
    log("[discover] running discovery-only stage")
    movie_meta, discovered = extract_cineworld_showtimes(
        movie_plans=movie_plans, target_regions=selected_regions,
        workers=args.workers, source=args.source, cooldown_seconds=args.cooldown)
    log(f"[discover] total {len(discovered)} showtime(s) discovered")

    shows_by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for s in discovered:
        shows_by_date[s.date].append(asdict(s))

    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)

    discovery = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "movie_meta": movie_meta,
        "movie_plans": [asdict(p) for p in movie_plans],
        "shows_by_date": dict(shows_by_date),
        "proxy_pool": _PROXY_POOL.summary(),
    }
    discovery_path = out / DISCOVERY_FILENAME
    tmp = out / (DISCOVERY_FILENAME + ".tmp")
    tmp.write_text(json.dumps(discovery, indent=2), encoding="utf-8")
    os.replace(tmp, discovery_path)

    if not shows_by_date:
        log("[discover] no showtimes found for any target date", level="WARN", err=True)
    else:
        for dt in sorted(shows_by_date.keys()):
            log(f"[discover]   {dt}: {len(shows_by_date[dt])} showtime(s)")

    # Write initial per-date files (no seats) — fallback if all shards fail
    write_per_date_files(
        output_dir=args.output_dir,
        showtimes=discovered,
        target_dates=set(shows_by_date.keys()),
        prune=False)

    # Write initial index.json
    _rebuild_index(args.output_dir, sorted(shows_by_date.keys()))
    log(f"[discover] wrote {discovery_path} ({discovery_path.stat().st_size} B)")
    return 0


def run_shard(args) -> int:
    date = args.shard_date
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", date):
        log(f"invalid --shard-date '{date}' (expected YYYY-MM-DD)", level="ERROR", err=True)
        return 2

    discovery_path = Path(args.output_dir) / DISCOVERY_FILENAME
    if not discovery_path.exists():
        log(f"missing {discovery_path} — run --discover-only first", level="ERROR", err=True)
        return 2
    discovery = json.loads(discovery_path.read_text())
    raw_shows = discovery.get("shows_by_date", {}).get(date, [])

    if not raw_shows:
        log(f"[shard] no showtimes for {date} — nothing to do", level="WARN")
        # Still emit an empty date file so downstream knows it was intentional
        write_per_date_files(args.output_dir, [], {date}, prune=False)
        return 0

    shows = [_showtime_from_dict(d) for d in raw_shows]
    log(f"[shard] {date}: {len(shows)} showtime(s) to process")

    store_by_key: Dict[str, Showtime] = {}
    for s in shows:
        store_by_key[showtime_storage_key(s)] = s

    def checkpoint():
        write_per_date_files(
            output_dir=args.output_dir,
            showtimes=list(store_by_key.values()),
            target_dates={date},
            prune=False)

    t0 = time.time()
    log(f"[shard] writing initial seat-less snapshot for {date}")
    checkpoint()

    retry_stats = {"phase1_failed": [], "phase2_failed": [], "phase3_failed": []}
    if not args.no_seats:
        retry_stats = fetch_seats_three_phase(
            store_by_key=store_by_key,
            target_showtimes=shows,
            workers=args.workers,
            include_layouts=args.include_layouts,
            cooldown_seconds=args.cooldown,
            slow_gap_seconds=args.slow_gap,
            checkpoint_fn=checkpoint)

    log(f"[shard] writing final snapshot for {date}")
    checkpoint()

    elapsed = time.time() - t0
    print_shard_summary(date, list(store_by_key.values()), retry_stats, elapsed)
    return 0


def _rebuild_index(output_dir: str, dates: List[str]) -> None:
    out = Path(output_dir)
    payload = {
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cinema_chain": "Cineworld",
        "dates": [{"date": dt, "file": date_to_filename(dt)} for dt in dates],
    }
    idx = out / "index.json"
    tmp = out / "index.json.tmp"
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    os.replace(tmp, idx)


def write_csv(path, showtimes):
    fieldnames = ["movie_title","movie_slug","region_group","region_name",
        "cinema_name","address","postcode","date","time_display","time_24h","formats",
        "showtime_id","total_seats","sold_seats","available_seats","house_seats","broken_seats",
        "reserved_other_seats","total_blocked_and_holds","occupancy_pct","is_sold_out",
        "booking_url","flicks_cinema_url"]
    parent = os.path.dirname(os.path.abspath(path))
    if parent: os.makedirs(parent, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames); writer.writeheader()
        for s in showtimes:
            st = s.seat_stats
            writer.writerow({
                "movie_title": s.movie_title, "movie_slug": s.movie_slug,
                "region_group": s.region_group, "region_name": s.region_name,
                "cinema_name": s.cinema_name, "address": s.address, "postcode": s.postcode,
                "date": s.date, "time_display": s.time_display, "time_24h": s.time_24h,
                "formats": " / ".join(s.formats), "showtime_id": s.showtime_id,
                "total_seats": st.total_seats if st else "",
                "sold_seats": st.sold_seats if st else "",
                "available_seats": st.available_seats if st else "",
                "house_seats": st.house_seats if st else "",
                "broken_seats": st.broken_seats if st else "",
                "reserved_other_seats": st.reserved_seats if st else "",
                "total_blocked_and_holds": st.blocked_seats if st else "",
                "occupancy_pct": st.occupancy_pct if st else "",
                "is_sold_out": st.is_sold_out if st else "",
                "booking_url": s.booking_url, "flicks_cinema_url": s.flicks_cinema_url})
    log(f"[write] {path} ({len(showtimes)} rows)")


def run_finalize(args) -> int:
    out = Path(args.output_dir)
    if not out.exists():
        log(f"[finalize] no output dir {out} — nothing to do", level="WARN")
        return 0

    # Load discovery (for target-date list)
    target_dates: Set[str] = set()
    discovery_path = out / DISCOVERY_FILENAME
    if discovery_path.exists():
        try:
            discovery = json.loads(discovery_path.read_text())
            target_dates = set(discovery.get("shows_by_date", {}).keys())
            log(f"[finalize] discovery lists {len(target_dates)} date(s)")
        except Exception as exc:
            log(f"[finalize] could not read discovery: {exc}", level="WARN", err=True)

    # Read every per-date file
    all_shows: List[Showtime] = []
    dates_seen: Set[str] = set()
    for p in sorted(out.iterdir()):
        if not DATE_FILE_RE.match(p.name): continue
        try:
            payload = json.loads(p.read_text())
        except Exception as exc:
            log(f"[finalize] skipping malformed {p.name}: {exc}", level="WARN", err=True)
            continue
        dt = payload.get("date", "")
        dates_seen.add(dt)
        for movie_title, movie_data in payload.get("movies", {}).items():
            for entry in movie_data.get("showtimes", []):
                all_shows.append(
                    _showtime_from_date_file(movie_title, movie_data.get("slug", ""), dt, entry))

    all_shows.sort(key=lambda s: (s.date, s.movie_title, s.region_group, s.region_name, s.cinema_name, s.time_24h))
    log(f"[finalize] reconstructed {len(all_shows)} showtime(s) across {len(dates_seen)} date file(s)")

    # Rebuild index.json
    _rebuild_index(args.output_dir, sorted(dates_seen))
    log(f"[finalize] rewrote index.json with {len(dates_seen)} date(s)")

    # Write CSV
    write_csv(args.csv, all_shows)

    # Prune stale date files
    if target_dates and args.prune:
        keep = {date_to_filename(dt) for dt in target_dates}
        for p in sorted(out.iterdir()):
            if DATE_FILE_RE.match(p.name) and p.name not in keep:
                try:
                    p.unlink(); log(f"[finalize] pruned {p.name}")
                except OSError as exc:
                    log(f"[finalize] could not prune {p.name}: {exc}", level="WARN", err=True)

    # Final all-dates summary table
    if all_shows:
        by_movie, totals = _movie_stats_table(all_shows)
        sep = "─" * 90; bar = "═" * 90
        occ_total = (totals["sold"] / totals["total"] * 100) if totals["total"] else 0.0
        lines = ["", bar, f"  FINALIZE SUMMARY — all dates", bar,
                 f"  {'Movie':<34s} {'Shows':>6s} {'OK':>5s} {'Fail':>5s} "
                 f"{'Sold':>7s} {'Free':>7s} {'Blk':>6s} {'Occup':>7s} {'Out':>4s}", sep]
        for movie, m in sorted(by_movie.items(), key=lambda x: (-x[1]["shows"], x[0])):
            occ = (m["sold"] / m["total"] * 100) if m["total"] else 0.0
            lines.append(
                f"  {movie[:34]:<34s} {m['shows']:>6d} {m['seats_ok']:>5d} {m['failed']:>5d} "
                f"{m['sold']:>7d} {m['free']:>7d} {m['blocked']:>6d} {occ:>6.1f}% {m['soldout']:>4d}")
        lines.append(sep)
        lines.append(
            f"  {'TOTAL':<34s} {totals['shows']:>6d} {totals['seats_ok']:>5d} {totals['failed']:>5d} "
            f"{totals['sold']:>7d} {totals['free']:>7d} {totals['blocked']:>6d} {occ_total:>6.1f}% {totals['soldout']:>4d}")
        lines.append(bar)
        print("\n".join(lines), flush=True)

        summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_path:
            try:
                with open(summary_path, "a", encoding="utf-8") as f:
                    f.write(f"\n## Finalize Summary — all dates\n\n")
                    f.write("| Movie | Shows | OK | Fail | Sold | Free | Blocked | Occupancy | Sold Out |\n")
                    f.write("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
                    for movie, m in sorted(by_movie.items()):
                        occ = (m["sold"] / m["total"] * 100) if m["total"] else 0.0
                        f.write(f"| {movie} | {m['shows']} | {m['seats_ok']} | {m['failed']} "
                                f"| {m['sold']} | {m['free']} | {m['blocked']} | {occ:.1f}% | {m['soldout']} |\n")
                    f.write(f"| **TOTAL** | **{totals['shows']}** | **{totals['seats_ok']}** "
                            f"| **{totals['failed']}** | **{totals['sold']}** | **{totals['free']}** "
                            f"| **{totals['blocked']}** | **{occ_total:.1f}%** | **{totals['soldout']}** |\n")
            except Exception as exc:
                log(f"[finalize] could not write step summary: {exc}", level="WARN", err=True)

    return 0


# ─── plan loading ───────────────────────────────────────────────────────────

def load_movie_plans_from_args(args):
    override_dates = None
    raw_dates = args.dates if args.dates else ([args.date] if args.date else None)
    if raw_dates:
        if any(d.strip().lower() == "all" for d in raw_dates): override_dates = None
        else: override_dates = [d.strip() for d in raw_dates if re.match(r"^\d{4}-\d{2}-\d{2}$", d.strip())]
    config_path = args.config
    if not config_path and not args.movies and not args.movie_slug:
        for candidate in (os.path.join(os.getcwd(), "data", "tracked-movies.json"),
                          os.path.join(os.getcwd(), "tracked-movies.json"),
                          os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "tracked-movies.json")):
            if os.path.exists(candidate): config_path = candidate; break
    if config_path:
        log(f"[config] loading tracked-movies from {config_path}")
        with open(config_path, "r", encoding="utf-8") as cf: saved = json.load(cf)
        plans = []
        for item in saved:
            if not isinstance(item, dict) or item.get("enabled") is False: continue
            slug, url = parse_movie_input(item.get("flicksUrl") or item.get("flicksSlug") or "")
            dates = (override_dates if raw_dates is not None
                     else [d for d in (item.get("targetDates") or []) if re.match(r"^\d{4}-\d{2}-\d{2}$", str(d))])
            plans.append(TrackedMovieTarget(
                title=str(item.get("title") or slug_to_title(slug)), flicks_slug=slug, flicks_url=url,
                cineworld_film_id=str(item.get("cineworldFilmId") or ""),
                target_dates=dates if dates else override_dates))
        if plans: return plans
    if args.movies or args.movie_slug:
        raw_movies = args.movies if args.movies else [args.movie_slug]
        plans = []
        for raw in raw_movies:
            slug, url = parse_movie_input(raw)
            plans.append(TrackedMovieTarget(title=slug_to_title(slug), flicks_slug=slug, flicks_url=url,
                cineworld_film_id=DEFAULT_KING_FILM_ID if slug == DEFAULT_MOVIE_SLUG else "",
                target_dates=override_dates if raw_dates is not None else [DEFAULT_TARGET_DATE]))
        return plans
    log("[config] using built-in default tracked movies")
    return [TrackedMovieTarget(title=m["title"], flicks_slug=m["flicks_slug"], flicks_url=m["flicks_url"],
        cineworld_film_id=m["cineworld_film_id"],
        target_dates=override_dates if raw_dates is not None else list(m["target_dates"]))
        for m in DEFAULT_TRACKED_MOVIES]


# ─── main ───────────────────────────────────────────────────────────────────

def main() -> int:
    global _PROXY_DISABLED
    parser = argparse.ArgumentParser(
        description="Cineworld UK showtimes tracker — shardable, always-fresh, verbose live logs")
    parser.add_argument("--movie-slug", default=None)
    parser.add_argument("--movies", nargs="+")
    parser.add_argument("--config")
    parser.add_argument("--all", action="store_true", help="Scan all UK cities/regions")
    parser.add_argument("--regions", nargs="+")
    parser.add_argument("--city", nargs="+")
    parser.add_argument("--date", default=None, help="Single date YYYY-MM-DD, or 'all'")
    parser.add_argument("--dates", nargs="+", help="Target dates YYYY-MM-DD, or 'all'")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--cooldown", type=float, default=DEFAULT_COOLDOWN_SECONDS,
                        help="Cooldown seconds on HTTP 429 (default: 20)")
    parser.add_argument("--slow-gap", type=float, default=DEFAULT_SLOW_GAP_SECONDS,
                        help="Seconds between requests in slow mode after a 429 (default: 3)")
    parser.add_argument("--source", choices=["auto", "flicks", "cineworld"], default="auto")
    parser.add_argument("--no-seats", action="store_true")
    parser.add_argument("--include-layouts", action="store_true")
    parser.add_argument("--csv", default=DEFAULT_CSV_PATH)
    parser.add_argument("--list-regions", action="store_true")
    parser.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--no-prune", dest="prune", action="store_false", default=True)

    # Sharded modes
    parser.add_argument("--discover-only", action="store_true",
                        help="Run discovery only; write data/_discovery.json + seat-less date files")
    parser.add_argument("--shard-date", default=None, metavar="YYYY-MM-DD",
                        help="Fetch seats for one date from _discovery.json and write its date file")
    parser.add_argument("--finalize", action="store_true",
                        help="Rebuild index.json + CSV, prune stale files (no HTTP)")

    # Proxy controls
    parser.add_argument("--no-proxy", action="store_true",
                        help="Disable UK proxy rotation for Flicks (direct + OCAPI fallback only)")
    parser.add_argument("--proxy-timeout", type=float, default=DEFAULT_PROXY_TIMEOUT,
                        help=f"Per-proxy request timeout in seconds (default: {DEFAULT_PROXY_TIMEOUT})")

    args = parser.parse_args()
    _PROXY_DISABLED = args.no_proxy
    _PROXY_POOL.timeout = args.proxy_timeout

    if args.finalize:
        return run_finalize(args)
    if args.shard_date:
        return run_shard(args)

    # ── rest of flow needs plans + regions ──
    log("=" * 78)
    log("Cineworld UK Tracker — starting")
    log(f"  mode        : {'discover-only' if args.discover_only else 'single-process'}")
    log(f"  output_dir  : {args.output_dir}")
    log(f"  workers     : {args.workers}")
    log(f"  cooldown    : {args.cooldown:.0f}s on HTTP 429")
    log(f"  slow gap    : {args.slow_gap:.1f}s between requests in slow mode")
    log(f"  source      : {args.source}")
    log(f"  seats       : {'SKIPPED (--no-seats)' if args.no_seats else 'ALWAYS REFRESH'}")
    log(f"  flicks proxy: {'DISABLED (--no-proxy)' if args.no_proxy else 'UK rotation enabled'}")
    log("=" * 78)

    movie_plans = load_movie_plans_from_args(args)
    for p in movie_plans:
        log(f"  movie       : {p.title:<40s} slug={p.flicks_slug}  dates={p.target_dates or 'ALL'}")

    _, all_regions = fetch_movie_and_regions(movie_plans[0].flicks_slug)

    if args.list_regions:
        for r in all_regions:
            print(f"{r.group:24s} | {r.slug:28s} | {r.name}")
        return 0

    if args.all: selected = all_regions
    elif args.regions:
        wanted = {r.strip().lower() for r in args.regions}
        selected = [r for r in all_regions if r.slug.lower() in wanted]
    elif args.city:
        kws = [k.strip().lower() for k in args.city]
        selected = [r for r in all_regions
                    if any(k in r.name.lower() or k in r.group.lower() or k in r.slug.lower() for k in kws)]
    else:
        selected = all_regions

    if not selected:
        log("no matching regions — use --list-regions", level="ERROR", err=True)
        return 1
    log(f"[regions] {len(selected)} selected")
    for r in selected:
        log(f"  {r.group:<26s} | {r.slug:<28s} | {r.name}")

    if args.discover_only:
        return run_discover_only(args, movie_plans, selected)

    # ── Single-process mode (unchanged behavior, now uses 3-phase seat fetch) ──
    t0 = time.time()
    store_by_key: Dict[str, Showtime] = {}
    log("[store] starting fresh (always-refresh mode — no state loaded)")

    movie_meta, discovered = extract_cineworld_showtimes(
        movie_plans=movie_plans, target_regions=selected, workers=args.workers,
        source=args.source, cooldown_seconds=args.cooldown)
    log(f"[discovery] total {len(discovered)} showtime(s) discovered")
    for s in discovered:
        store_by_key[showtime_storage_key(s)] = s
    log(f"[store] {len(store_by_key)} showtime(s) in store")

    target_dates_set: Set[str] = set()
    all_dates_mode = False
    for p in movie_plans:
        if p.target_dates: target_dates_set.update(p.target_dates)
        else: all_dates_mode = True
    log(f"[dates] {'ALL discovered dates' if all_dates_mode else sorted(target_dates_set)}")

    def _resolve_target_dates(shows):
        if all_dates_mode: return {s.date for s in shows if s.date}
        return target_dates_set

    def _checkpoint():
        write_per_date_files(
            output_dir=args.output_dir,
            showtimes=sorted_store_showtimes(store_by_key),
            target_dates=_resolve_target_dates(sorted_store_showtimes(store_by_key)),
            prune=False)

    log("[write] initial snapshot (showtimes only, seats pending)")
    _checkpoint()

    retry_stats = {"phase1_failed": [], "phase2_failed": [], "phase3_failed": []}
    if not args.no_seats:
        log("[seats] beginning 3-phase seat fetch for ALL showtime(s)")
        retry_stats = fetch_seats_three_phase(
            store_by_key=store_by_key,
            target_showtimes=sorted_store_showtimes(store_by_key),
            workers=args.workers,
            include_layouts=args.include_layouts,
            cooldown_seconds=args.cooldown,
            slow_gap_seconds=args.slow_gap,
            checkpoint_fn=_checkpoint)
        log("[seats] seat fetch complete")

    log("[write] final snapshot (with seats + prune)")
    write_per_date_files(
        output_dir=args.output_dir,
        showtimes=sorted_store_showtimes(store_by_key),
        target_dates=_resolve_target_dates(sorted_store_showtimes(store_by_key)),
        prune=args.prune)
    write_csv(args.csv, sorted_store_showtimes(store_by_key))

    # Write discovery for compatibility with the sharded pipeline
    shows_by_date = defaultdict(list)
    for s in sorted_store_showtimes(store_by_key):
        shows_by_date[s.date].append(asdict(s))
    discovery_payload = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "movie_meta": movie_meta,
        "movie_plans": [asdict(p) for p in movie_plans],
        "shows_by_date": dict(shows_by_date),
        "proxy_pool": _PROXY_POOL.summary(),
    }
    out = Path(args.output_dir); out.mkdir(parents=True, exist_ok=True)
    (out / DISCOVERY_FILENAME).write_text(json.dumps(discovery_payload, indent=2))

    print_shard_summary("ALL DATES", sorted_store_showtimes(store_by_key),
                        retry_stats, time.time() - t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
