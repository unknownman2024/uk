#!/usr/bin/env python3
"""
Cineworld UK Showtimes Tracker — per-date JSON output, always-fresh, verbose live logs.

Design:
  • Per-date output: data/ddmmyyyy.json  (one small file per target date)
  • Filtered: only target movies × target dates
  • No Cineworld film IDs in output
  • Seats are ALWAYS re-fetched on every run (no --refresh-seats toggle)
  • Live streaming logs (works in GitHub Actions with `python3 -u`)
  • Checkpoint after every seat-fetch wave (crash-resilient for the run)
  • Fresh build each run — no stale state carried across runs

Usage:
  python3 main.py --all
  python3 main.py --all --output-dir data --workers 6 --cooldown 20
  python3 main.py --all --movies king eetha vrushakarma --dates 2026-12-03 2026-12-04
  python3 main.py --list-regions

Zero external dependencies (Python 3.9+ stdlib only).
"""

from __future__ import annotations

import argparse
import csv
import html as html_lib
import json
import os
import re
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

# ─── Force unbuffered, line-buffered output so logs stream live ─────────────
try:
    sys.stdout.reconfigure(line_buffering=True)   # type: ignore[attr-defined]
    sys.stderr.reconfigure(line_buffering=True)   # type: ignore[attr-defined]
except Exception:
    pass


def log(msg: str, *, level: str = "INFO", err: bool = False) -> None:
    """Timestamped, flushed log line so GitHub Actions shows it live."""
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
DEFAULT_JSON_PATH = "showtimes.json"
DEFAULT_CSV_PATH = "data/showtimes.csv"
DEFAULT_OUTPUT_DIR = "data"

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


# ─── region tables (unchanged) ──────────────────────────────────────────────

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


# ─── Flicks HTML parser (unchanged) ─────────────────────────────────────────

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


# ─── HTTP & fetch helpers (unchanged) ───────────────────────────────────────

def http_get(url, headers=None, timeout=15, retries=3, skip_long_429=True,
             cooldown_429=DEFAULT_COOLDOWN_SECONDS) -> str:
    req_headers = {"User-Agent": USER_AGENT}
    if headers: req_headers.update(headers)
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers=req_headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read().decode("utf-8", errors="ignore")
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                ra = exc.headers.get("Retry-After")
                if skip_long_429 and ra and ra.isdigit() and int(ra) > 15:
                    raise
            if exc.code in (429, 502, 503, 504) and attempt < retries:
                ra = exc.headers.get("Retry-After")
                if exc.code == 429:
                    wait_s = max(cooldown_429, float(ra)) if (ra and ra.isdigit()) else cooldown_429
                    log(f"HTTP 429 on {urllib.parse.urlparse(url).path}; waiting {wait_s:.0f}s "
                        f"before retry ({attempt + 1}/{retries})", level="WARN", err=True)
                else:
                    wait_s = 1.2 * (2 ** attempt)
                time.sleep(wait_s); continue
            raise
    raise RuntimeError(f"Exhausted retries for {url}")


def fetch_movie_and_regions(movie_slug):
    page_url = f"{FLICKS_BASE_URL}/movie/{movie_slug}/"
    log(f"fetching movie page {page_url}")
    try:
        page_html = http_get(page_url)
    except urllib.error.HTTPError as exc:
        if exc.code == 429:
            log(f"movie page 429 — using fallback region catalog", level="WARN", err=True)
            return ({"title": movie_slug.title(), "release_date": "24 December 2026", "url": page_url},
                    [Region(group=g, slug=s, name=n) for g, s, n in FALLBACK_REGIONS])
        raise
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
        regions = [Region(group=g, slug=s, name=n) for g, s, n in FALLBACK_REGIONS]
    log(f"movie '{movie_title}' ({release_date}); discovered {len(regions)} regions")
    return {"title": movie_title, "release_date": release_date, "url": page_url}, regions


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


# ─── Cineworld OCAPI (unchanged) ────────────────────────────────────────────

def fetch_cineworld_guest_token(sample_showtime_id="103-123223"):
    log(f"fetching Cineworld guest token via {CINEWORLD_WEB_BASE}/order/showtimes/{sample_showtime_id}/seats")
    seat_page = f"{CINEWORLD_WEB_BASE}/order/showtimes/{sample_showtime_id}/seats"
    page_html = http_get(seat_page, headers={
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-GB,en;q=0.9"})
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
    }, retries=retries, skip_long_429=False, cooldown_429=cooldown_429)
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


def upsert_showtimes_into_store(store_by_key, discovered):
    """Fresh build — no preservation, since seats are always re-fetched."""
    appended = updated = 0
    for s in discovered:
        key = showtime_storage_key(s)
        s.matched_regions = list(dict.fromkeys(s.matched_regions))
        store_by_key[key] = s
        if key in store_by_key: updated += 1
        else: appended += 1
    return appended, updated


def sorted_store_showtimes(store_by_key):
    return sorted(store_by_key.values(),
                  key=lambda s: (s.date, s.movie_title, s.region_group, s.region_name, s.cinema_name, s.time_24h))


# ─── per-date file writer ───────────────────────────────────────────────────

def write_per_date_files(
    output_dir: str,
    showtimes: List[Showtime],
    target_dates: Set[str],
    prune: bool = True,
) -> List[str]:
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
        yyyy, mm, dd = dt.split("-")
        fname = f"{dd}{mm}{yyyy}.json"
        fpath = out / fname
        tmp = out / (fname + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)
        os.replace(tmp, fpath)
        size = fpath.stat().st_size
        written.append(fname)
        log(f"[write] {fname:<16s} {len(shows):>5d} shows · {seats_done:>5d} with seats · {size:>6d} B")

    if prune:
        keep = set(written)
        for p in sorted(out.iterdir()):
            if not DATE_FILE_RE.match(p.name): continue
            if p.name not in keep:
                try:
                    p.unlink(); log(f"[prune] removed {p.name}")
                except OSError as exc:
                    log(f"could not prune {p.name}: {exc}", level="WARN", err=True)

    index_payload = {
        "updated_at": generated, "cinema_chain": "Cineworld",
        "dates": [{"date": dt,
                   "file": f"{dt.split('-')[2]}{dt.split('-')[1]}{dt.split('-')[0]}.json"}
                  for dt in sorted(by_date.keys())],
    }
    idx = out / "index.json"
    tmp = out / "index.json.tmp"
    tmp.write_text(json.dumps(index_payload, indent=2), encoding="utf-8")
    os.replace(tmp, idx)
    log(f"[write] index.json       {len(written)} date file(s)")
    return written


# ─── seat fetching (always refresh, per-wave checkpoint, verbose) ──────────

def fetch_seats_with_cooldown(
    store_by_key: Dict[str, Showtime],
    target_showtimes: List[Showtime],
    workers: int = 6,
    include_layouts: bool = False,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    checkpoint_fn: Optional[Callable[[], None]] = None,
) -> None:
    pending_ids: List[str] = []
    seen_ids: Set[str] = set()
    id_to_showtime: Dict[str, Showtime] = {}
    for s in target_showtimes:
        sid = s.showtime_id
        if not sid or sid in seen_ids: continue
        seen_ids.add(sid); id_to_showtime[sid] = s
        pending_ids.append(sid)

    total = len(pending_ids)
    log(f"[seats] {total} showtime(s) queued for fresh seat fetch (always-refresh mode)")
    if not pending_ids: return

    guest_token = fetch_cineworld_guest_token(pending_ids[0])
    wave_num = 0; loaded_total = 0

    def checkpoint():
        if checkpoint_fn:
            try: checkpoint_fn()
            except Exception as exc:
                log(f"checkpoint failed: {exc}", level="WARN", err=True)

    while pending_ids:
        wave_num += 1
        wave_ids = list(pending_ids)
        next_pending: List[str] = []
        consecutive_429 = 0
        aborted_wave = False
        wave_loaded = 0
        log(f"[seats] wave {wave_num}: fetching {len(wave_ids)} showtime(s) — "
            f"loaded {loaded_total}/{total} so far")

        with ThreadPoolExecutor(max_workers=min(workers, 4)) as pool:
            fut_map = {pool.submit(_fetch_one_seat_with_pacing, sid, guest_token, include_layouts): sid
                       for sid in wave_ids}
            for fut in as_completed(fut_map):
                sid = fut_map[fut]
                if aborted_wave:
                    next_pending.append(sid); continue
                st = id_to_showtime.get(sid)
                try:
                    stats = fut.result()
                    consecutive_429 = 0
                    for show in store_by_key.values():
                        if show.showtime_id == sid:
                            show.seat_stats = stats
                    wave_loaded += 1; loaded_total += 1
                    if st:
                        log(f"[seat]  ✓ {sid}  {st.movie_title:<28s} {st.date} {st.time_24h}  "
                            f"{st.cinema_name[:34]:<34s}  {stats.sold_seats}/{stats.total_seats} "
                            f"({stats.occupancy_pct}%)" + ("  [SOLD OUT]" if stats.is_sold_out else ""))
                    else:
                        log(f"[seat]  ✓ {sid}  {stats.sold_seats}/{stats.total_seats} ({stats.occupancy_pct}%)")
                except urllib.error.HTTPError as exc:
                    if exc.code == 429:
                        next_pending.append(sid); consecutive_429 += 1
                        log(f"[seat]  ✗ {sid}  HTTP 429 (consecutive {consecutive_429})",
                            level="WARN", err=True)
                        if consecutive_429 >= 3: aborted_wave = True
                    elif exc.code in (401, 403):
                        next_pending.append(sid); aborted_wave = True
                        log(f"[seat]  ✗ {sid}  HTTP {exc.code} (auth)", level="WARN", err=True)
                    elif exc.code in (500, 502, 503, 504):
                        next_pending.append(sid)
                        log(f"[seat]  ✗ {sid}  HTTP {exc.code}", level="WARN", err=True)
                    else:
                        log(f"[seat]  ✗ {sid}  HTTP {exc.code} (skipped)", level="WARN", err=True)
                except Exception as exc:
                    next_pending.append(sid)
                    log(f"[seat]  ✗ {sid}  {exc}", level="WARN", err=True)

        log(f"[seats] wave {wave_num}: loaded {wave_loaded} · "
            f"total {loaded_total}/{total} · {len(next_pending)} retry-pending")
        checkpoint()
        pending_ids = list(dict.fromkeys(next_pending))
        if pending_ids:
            wait_s = max(1.0, cooldown_seconds)
            log(f"[cooldown] rate-limited — sleeping {wait_s:.0f}s before retrying "
                f"{len(pending_ids)} showtime(s)", level="WARN", err=True)
            time.sleep(wait_s)
            try: guest_token = fetch_cineworld_guest_token(pending_ids[0])
            except Exception as exc:
                log(f"token refresh failed: {exc}", level="WARN", err=True)


def _fetch_one_seat_with_pacing(showtime_id, guest_token, include_layout):
    time.sleep(0.08)
    return fetch_showtime_seat_stats(showtime_id, guest_token,
                                     include_layout=include_layout, retries=0)


# ─── showtime discovery (unchanged) ─────────────────────────────────────────

def extract_cineworld_showtimes(movie_plans, target_regions, workers=6, source="auto",
                                cooldown_seconds=DEFAULT_COOLDOWN_SECONDS):
    first_slug = movie_plans[0].flicks_slug if movie_plans else DEFAULT_MOVIE_SLUG
    movie_meta, _ = fetch_movie_and_regions(first_slug)
    if len(movie_plans) > 1: movie_meta["title"] = f"{len(movie_plans)} Tracked Movies"
    elif movie_plans and movie_plans[0].title: movie_meta["title"] = movie_plans[0].title
    results: List[Showtime] = []
    use_cineworld_fallback = source == "cineworld"

    if not use_cineworld_fallback and movie_plans and target_regions:
        try:
            _ = fetch_region_dates(first_slug, target_regions[0].slug)
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                log("Flicks rate-limited (429) — switching to Cineworld Guest OCAPI", level="WARN", err=True)
                use_cineworld_fallback = True
            else: raise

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
                    if exc.code == 429: use_cineworld_fallback = True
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
                        if exc.code == 429: use_cineworld_fallback = True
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


# ─── legacy aggregate writer + CSV ──────────────────────────────────────────

def write_json_legacy(path, movie_meta, movie_plans, showtimes):
    total_seats = sum(s.seat_stats.total_seats for s in showtimes if s.seat_stats)
    total_sold = sum(s.seat_stats.sold_seats for s in showtimes if s.seat_stats)
    total_available = sum(s.seat_stats.available_seats for s in showtimes if s.seat_stats)
    seats_loaded = sum(1 for s in showtimes if s.seat_stats)
    payload = {
        "source": movie_meta["url"], "movie": movie_meta["title"],
        "movies_scanned": [asdict(p) for p in movie_plans],
        "release_date": movie_meta.get("release_date", ""),
        "extracted_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_showtimes": len(showtimes), "seats_loaded_shows": seats_loaded,
        "total_cinemas": len({s.cinema_name for s in showtimes}),
        "total_seats": total_seats, "total_sold_seats": total_sold,
        "total_available_seats": total_available,
        "showtimes": [asdict(s) for s in showtimes],
    }
    parent = os.path.dirname(os.path.abspath(path))
    if parent: os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)
    log(f"[write] {path} (legacy aggregate)")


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

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Cineworld UK showtimes tracker — per-date JSON, always-fresh, verbose live logs")
    parser.add_argument("--movie-slug", default=None)
    parser.add_argument("--movies", nargs="+")
    parser.add_argument("--config")
    parser.add_argument("--all", action="store_true", help="Scan all UK cities/regions")
    parser.add_argument("--regions", nargs="+")
    parser.add_argument("--city", nargs="+")
    parser.add_argument("--date", default=None, help="Single date YYYY-MM-DD, or 'all'")
    parser.add_argument("--dates", nargs="+", help="Target dates YYYY-MM-DD, or 'all'")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--cooldown", type=float, default=DEFAULT_COOLDOWN_SECONDS)
    parser.add_argument("--source", choices=["auto", "flicks", "cineworld"], default="auto")
    parser.add_argument("--no-seats", action="store_true")
    parser.add_argument("--include-layouts", action="store_true")
    parser.add_argument("--json", default=DEFAULT_JSON_PATH,
                        help="Legacy aggregate JSON (only used with --no-split-by-date)")
    parser.add_argument("--csv", default=DEFAULT_CSV_PATH)
    parser.add_argument("--list-regions", action="store_true")
    parser.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--no-split-by-date", dest="split_by_date", action="store_false", default=True)
    parser.add_argument("--no-prune", dest="prune", action="store_false", default=True)
    args = parser.parse_args()

    log("=" * 78)
    log("Cineworld UK Tracker — starting")
    log(f"  mode        : {'per-date files' if args.split_by_date else 'aggregate JSON'}")
    log(f"  output_dir  : {args.output_dir}")
    log(f"  workers     : {args.workers}")
    log(f"  cooldown    : {args.cooldown:.0f}s on HTTP 429")
    log(f"  source      : {args.source}")
    log(f"  seats       : {'SKIPPED (--no-seats)' if args.no_seats else 'ALWAYS REFRESH'}")
    log(f"  film IDs    : never in output")
    log("=" * 78)

    movie_plans = load_movie_plans_from_args(args)
    for p in movie_plans:
        log(f"  movie       : {p.title:<40s} slug={p.flicks_slug}  dates={p.target_dates or 'ALL'}")

    _, all_regions = fetch_movie_and_regions(movie_plans[0].flicks_slug)

    if args.list_regions:
        for r in all_regions:
            print(f"{r.group:24s} | {r.slug:28s} | {r.name}")
        return

    if args.all: selected = all_regions
    elif args.regions:
        wanted = {r.strip().lower() for r in args.regions}
        selected = [r for r in all_regions if r.slug.lower() in wanted]
    elif args.city:
        kws = [k.strip().lower() for k in args.city]
        selected = [r for r in all_regions if any(k in r.name.lower() or k in r.group.lower() or k in r.slug.lower() for k in kws)]
    else:
        selected = all_regions

    if not selected:
        log("no matching regions — use --list-regions", level="ERROR", err=True); sys.exit(1)
    log(f"[regions] {len(selected)} selected:")
    for r in selected:
        log(f"  {r.group:<26s} | {r.slug:<28s} | {r.name}")

    t0 = time.time()

    # Fresh build — never load previous state (always refresh)
    store_by_key: Dict[str, Showtime] = {}
    log("[store] starting fresh (always-refresh mode — no state loaded)")

    log("[discovery] beginning showtime discovery")
    movie_meta, discovered = extract_cineworld_showtimes(
        movie_plans=movie_plans, target_regions=selected, workers=args.workers,
        source=args.source, cooldown_seconds=args.cooldown)
    log(f"[discovery] total {len(discovered)} showtime(s) discovered")

    appended, _ = upsert_showtimes_into_store(store_by_key, discovered)
    log(f"[store] {len(store_by_key)} showtime(s) in store")

    # Compute target dates
    target_dates_set: Set[str] = set()
    all_dates_mode = False
    for p in movie_plans:
        if p.target_dates: target_dates_set.update(p.target_dates)
        else: all_dates_mode = True
    log(f"[dates] {'ALL discovered dates' if all_dates_mode else sorted(target_dates_set)}")

    def _resolve_target_dates(shows):
        if all_dates_mode: return {s.date for s in shows if s.date}
        return target_dates_set

    def _checkpoint(final: bool = False):
        shows = sorted_store_showtimes(store_by_key)
        if args.split_by_date:
            write_per_date_files(
                output_dir=args.output_dir, showtimes=shows,
                target_dates=_resolve_target_dates(shows),
                prune=(final and args.prune))
        else:
            write_json_legacy(args.json, movie_meta, movie_plans, shows)

    log("[write] initial per-date snapshot (showtimes only, seats pending)")
    _checkpoint()

    if not args.no_seats:
        log("[seats] beginning fresh seat fetch for ALL showtime(s)")
        fetch_seats_with_cooldown(
            store_by_key=store_by_key,
            target_showtimes=sorted_store_showtimes(store_by_key),
            workers=args.workers,
            include_layouts=args.include_layouts,
            cooldown_seconds=args.cooldown,
            checkpoint_fn=_checkpoint)
        log("[seats] seat fetch complete")

    log("[write] final per-date snapshot (with seats + prune)")
    _checkpoint(final=True)
    write_csv(args.csv, sorted_store_showtimes(store_by_key))

    all_shows = sorted_store_showtimes(store_by_key)
    elapsed = time.time() - t0
    cinemas_count = len({s.cinema_name for s in all_shows})
    total_seats = sum(s.seat_stats.total_seats for s in all_shows if s.seat_stats)
    total_sold = sum(s.seat_stats.sold_seats for s in all_shows if s.seat_stats)
    total_free = sum(s.seat_stats.available_seats for s in all_shows if s.seat_stats)
    log("=" * 78)
    log(f"Done in {elapsed:.2f}s")
    log(f"  showtimes : {len(all_shows)}")
    log(f"  venues    : {cinemas_count}")
    if not args.no_seats:
        log(f"  seats     : {total_sold} sold · {total_free} free · {total_seats} total")
    log(f"  output    : {args.output_dir}/" if args.split_by_date else f"  output    : {args.json}")
    log(f"  csv       : {args.csv}")
    log("=" * 78)


if __name__ == "__main__":
    main()
