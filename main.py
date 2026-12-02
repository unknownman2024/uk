#!/usr/bin/env python3
"""
Flicks.co.uk + Cineworld UK Multi-Movie Aggregate Showtimes & Guest Seat Extractor
— per-date file output edition

Fetches showtimes from Flicks (falling back to Cineworld Guest OCAPI on HTTP 429)
across all UK regions, and writes small per-date JSON files under --output-dir
(default data/).  Per-date files double as the incremental state store so the
running process can be interrupted mid-seat-fetch and resumed later.

Usage:
  # All UK cities, all tracked movies/dates (per-date output into data/):
  python3 extract_king_cineworld.py --all

  # Legacy single-file aggregate (old behaviour):
  python3 extract_king_cineworld.py --all --no-split-by-date --json showtimes.json

  # Keep Cineworld film IDs in output:
  python3 extract_king_cineworld.py --all --include-film-ids

  # Specific movies & dates:
  python3 extract_king_cineworld.py --all --movies king eetha vrushakarma \
      --dates 2026-12-03 2026-12-04

Zero external dependencies (Python 3.9+ standard library only).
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


# ─────────────────────── data classes ───────────────────────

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
    showtimes_updated_at: str = ""
    seat_stats_updated_at: str = ""


# ─────────────────────── region tables ───────────────────────
# (unchanged from your version — included verbatim)

FALLBACK_REGIONS: List[Tuple[str, str, str]] = [
    ("Channel Islands", "guernsey", "Guernsey"),
    ("Channel Islands", "jersey", "Jersey"),
    ("East Midlands", "derbyshire", "Derbyshire"),
    ("East Midlands", "leicestershire", "Leicestershire"),
    ("East Midlands", "lincolnshire", "Lincolnshire"),
    ("East Midlands", "northamptonshire", "Northamptonshire"),
    ("East Midlands", "nottinghamshire", "Nottinghamshire"),
    ("East of England", "bedfordshire", "Bedfordshire"),
    ("East of England", "cambridgeshire", "Cambridgeshire"),
    ("East of England", "essex", "Essex"),
    ("East of England", "hertfordshire", "Hertfordshire"),
    ("East of England", "norfolk", "Norfolk"),
    ("East of England", "suffolk", "Suffolk"),
    ("Isle of Man", "isle-of-man", "Isle of Man"),
    ("London", "london-central", "London"),
    ("London", "london-east", "London East"),
    ("London", "london-north", "London North"),
    ("London", "london-north-west", "London North West"),
    ("London", "london-south-east", "London South East"),
    ("London", "london-south-west", "London South West"),
    ("London", "london-west", "London West"),
    ("London", "outer-london-north", "Outer London - North"),
    ("London", "outer-london-north-east", "Outer London - North East"),
    ("London", "outer-london-south", "Outer London - South"),
    ("London", "outer-london-west", "Outer London - West"),
    ("North East", "county-durham", "County Durham"),
    ("North East", "northumberland", "Northumberland"),
    ("North East", "tyne-and-wear", "Tyne and Wear"),
    ("North West", "cheshire", "Cheshire"),
    ("North West", "cumbria", "Cumbria"),
    ("North West", "lancashire", "Lancashire"),
    ("North West", "manchester", "Manchester"),
    ("North West", "merseyside", "Merseyside"),
    ("Northern Ireland", "belfast", "Belfast"),
    ("Scotland", "aberdeenshire", "Aberdeenshire"),
    ("Scotland", "central-scotland", "Central Scotland"),
    ("Scotland", "edinburgh-and-lothians", "Edinburgh & Lothians"),
    ("Scotland", "glasgow", "Glasgow"),
    ("Scotland", "tayside", "Tayside"),
    ("South East", "berkshire", "Berkshire"),
    ("South East", "buckinghamshire", "Buckinghamshire"),
    ("South East", "east-sussex", "East Sussex"),
    ("South East", "hampshire", "Hampshire"),
    ("South East", "isle-of-wight", "Isle of Wight"),
    ("South East", "kent", "Kent"),
    ("South East", "oxfordshire", "Oxfordshire"),
    ("South East", "surrey", "Surrey"),
    ("South East", "west-sussex", "West Sussex"),
    ("South West", "bristol", "Bristol"),
    ("South West", "devon", "Devon"),
    ("South West", "gloucestershire", "Gloucestershire"),
    ("South West", "somerset", "Somerset"),
    ("South West", "wiltshire", "Wiltshire"),
    ("Wales", "cardiff", "Cardiff"),
    ("Wales", "clwyd", "Clwyd"),
    ("Wales", "gwent", "Gwent"),
    ("Wales", "gwynedd", "Gwynedd"),
    ("West Midlands", "birmingham", "Birmingham"),
    ("West Midlands", "shropshire", "Shropshire"),
    ("West Midlands", "staffordshire", "Staffordshire"),
    ("West Midlands", "warwickshire", "Warwickshire"),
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


# ─────────────────────── Flicks HTML parser (unchanged) ───────────────────────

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
            self._in_h4 = True
            self._text_buf = []
        elif tag == "small" and "cinema-address" in cls:
            self._in_address = True
            self._text_buf = []
        elif tag == "a" and "times-calendar-times__button" in cls:
            self._in_session_link = True
            optlabel = attr_map.get("data-optlabel", "")
            time_24h = ""
            m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)$", optlabel)
            if m:
                time_24h = m.group(1)[:5]
            self._current_session = {"booking_url": attr_map.get("href", ""),
                                     "time_display": "", "time_24h": time_24h, "formats": []}
        elif self._in_session_link and tag == "span":
            if "times-calendar-times__el__time" in cls:
                self._in_time_span = True
                self._text_buf = []
            elif "times-calendar-times__el__label" in cls:
                self._in_label_span = True
            elif self._in_label_span:
                self._in_label_inner_span = True
                self._text_buf = []

    def handle_endtag(self, tag):
        if not self._in_article or self._current_cinema is None:
            return
        if tag == "h4" and self._in_h4:
            self._current_cinema["name"] = "".join(self._text_buf).strip()
            self._in_h4 = False
        elif tag == "small" and self._in_address:
            self._current_cinema["address"] = "".join(self._text_buf).strip()
            self._in_address = False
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
            self._current_session = None
            self._in_session_link = False
        elif tag == "article":
            self._article_depth -= 1
            if self._article_depth <= 0:
                self.cinemas.append(self._current_cinema)
                self._current_cinema = None
                self._in_article = False

    def handle_data(self, data):
        if (self._in_h4 or self._in_address or self._in_time_span or self._in_label_inner_span):
            self._text_buf.append(data)


# ─────────────────────── HTTP & fetch helpers (unchanged) ───────────────────────

def http_get(url, headers=None, timeout=15, retries=3, skip_long_429=True,
             cooldown_429=DEFAULT_COOLDOWN_SECONDS) -> str:
    req_headers = {"User-Agent": USER_AGENT}
    if headers:
        req_headers.update(headers)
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
                    print(f"[cooldown] HTTP 429 on {urllib.parse.urlparse(url).path}; "
                          f"waiting {wait_s:.0f}s before retry ({attempt + 1}/{retries})...", file=sys.stderr)
                else:
                    wait_s = 1.2 * (2 ** attempt)
                time.sleep(wait_s)
                continue
            raise
    raise RuntimeError(f"Exhausted retries for {url}")


def fetch_movie_and_regions(movie_slug):
    page_url = f"{FLICKS_BASE_URL}/movie/{movie_slug}/"
    try:
        page_html = http_get(page_url)
    except urllib.error.HTTPError as exc:
        if exc.code == 429:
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
            raise ValueError(f"Only flicks.co.uk/movie/<slug>/ URLs are allowed: {raw}")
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
    m = POSTCODE_RE.search(address)
    return m.group(1).upper() if m else ""


def extract_showtime_id(booking_url):
    m = SHOWTIME_ID_RE.search(booking_url)
    return m.group(1) if m else ""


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


# ─────────────────────── Cineworld OCAPI (unchanged) ───────────────────────

def fetch_cineworld_guest_token(sample_showtime_id="103-123223"):
    seat_page = f"{CINEWORLD_WEB_BASE}/order/showtimes/{sample_showtime_id}/seats"
    page_html = http_get(seat_page, headers={
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-GB,en;q=0.9"})
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', page_html, re.S)
    if not m:
        raise RuntimeError("Could not locate __NEXT_DATA__ on Cineworld guest seat page")
    next_data = json.loads(m.group(1))
    token = (next_data.get("props", {}).get("pageProps", {})
             .get("environment", {}).get("gasToken", ""))
    if not token:
        raise RuntimeError("gasToken missing from Cineworld guest __NEXT_DATA__")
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
    sites_resp = cineworld_ocapi_get("/ocapi/v1/sites", guest_token)
    films_resp = cineworld_ocapi_get("/ocapi/v1/films", guest_token)
    films = films_resp.get("films", [])
    film_id_to_plan = {}
    for plan in movie_plans:
        matched = resolve_ocapi_film(plan, films)
        fid = (matched or {}).get("id") or plan.cineworld_film_id
        if not fid and plan.flicks_slug == DEFAULT_MOVIE_SLUG:
            fid = DEFAULT_KING_FILM_ID
        if not fid: continue
        film_id_to_plan[fid] = TrackedMovieTarget(
            title=plan.title or (matched or {}).get("title", {}).get("text") or slug_to_title(plan.flicks_slug),
            flicks_slug=plan.flicks_slug, flicks_url=plan.flicks_url,
            cineworld_film_id=fid, target_dates=plan.target_dates)
    if not film_id_to_plan:
        return []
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
    batches = [filtered_site_ids[i:i+5] for i in range(0, len(filtered_site_ids), 5)]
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
    session_tasks = []
    for dt, sids in date_to_sites.items():
        unique_sids = list(dict.fromkeys(sids))
        for i in range(0, len(unique_sids), 5):
            session_tasks.append((dt, unique_sids[i:i+5]))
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


# ─────────────────────── store: keys + serialisation ───────────────────────

def showtime_storage_key(s: Showtime) -> str:
    return f"{s.movie_slug}|{s.cinema_slug}|{s.date}|{s.time_24h}|{s.booking_url}"


def _dict_to_seat_stats(raw):
    if not isinstance(raw, dict): return None
    sid = str(raw.get("showtime_id") or raw.get("showtimeId") or "")
    if not sid: return None
    house = int(raw.get("house_seats", raw.get("houseSeats", 0)) or 0)
    broken = int(raw.get("broken_seats", raw.get("brokenSeats", 0)) or 0)
    reserved = int(raw.get("reserved_seats", raw.get("reservedSeats", 0)) or 0)
    blocked = raw.get("blocked_seats", raw.get("blockedSeats"))
    if blocked is None: blocked = house + broken + reserved
    return SeatStats(
        showtime_id=sid,
        total_seats=int(raw.get("total_seats", raw.get("totalSeats", 0)) or 0),
        sold_seats=int(raw.get("sold_seats", raw.get("soldSeats", 0)) or 0),
        available_seats=int(raw.get("available_seats", raw.get("availableSeats", 0)) or 0),
        reserved_seats=reserved, house_seats=house, broken_seats=broken, blocked_seats=int(blocked),
        status_counts=dict(raw.get("status_counts") or raw.get("statusCounts") or {}),
        occupancy_pct=float(raw.get("occupancy_pct", raw.get("occupancyPct", 0.0)) or 0.0),
        is_sold_out=bool(raw.get("is_sold_out", raw.get("isSoldOut", False))),
        screen_id=str(raw.get("screen_id") or raw.get("screenId") or ""),
        seat_layout=raw.get("seat_layout") or raw.get("seatLayout"))


def _dict_to_showtime(raw):
    if not isinstance(raw, dict): return None
    booking_url = str(raw.get("booking_url") or raw.get("bookingUrl") or "")
    if not booking_url: return None
    return Showtime(
        movie_title=str(raw.get("movie_title") or raw.get("movieTitle") or ""),
        movie_slug=str(raw.get("movie_slug") or raw.get("movieSlug") or ""),
        cineworld_film_id=str(raw.get("cineworld_film_id") or raw.get("cineworldFilmId") or ""),
        region_group=str(raw.get("region_group") or raw.get("regionGroup") or ""),
        region_name=str(raw.get("region_name") or raw.get("regionName") or ""),
        region_slug=str(raw.get("region_slug") or raw.get("regionSlug") or ""),
        matched_regions=list(raw.get("matched_regions") or raw.get("matchedRegions") or []),
        cinema_name=str(raw.get("cinema_name") or raw.get("cinemaName") or ""),
        cinema_slug=str(raw.get("cinema_slug") or raw.get("cinemaSlug") or ""),
        address=str(raw.get("address") or ""), postcode=str(raw.get("postcode") or ""),
        date=str(raw.get("date") or ""),
        time_display=str(raw.get("time_display") or raw.get("timeDisplay") or ""),
        time_24h=str(raw.get("time_24h") or raw.get("time24h") or ""),
        formats=list(raw.get("formats") or []), booking_url=booking_url,
        showtime_id=str(raw.get("showtime_id") or raw.get("showtimeId") or extract_showtime_id(booking_url)),
        flicks_cinema_url=str(raw.get("flicks_cinema_url") or raw.get("flicksCinemaUrl") or ""),
        seat_stats=_dict_to_seat_stats(raw.get("seat_stats") or raw.get("seatStats")),
        showtimes_updated_at=str(raw.get("showtimes_updated_at") or raw.get("showtimesUpdatedAt") or ""),
        seat_stats_updated_at=str(raw.get("seat_stats_updated_at") or raw.get("seatStatsUpdatedAt") or ""))


def load_existing_store(path):
    """Legacy loader for a single aggregate showtimes.json."""
    store = {}
    if not path or not os.path.exists(path): return store
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        items = []
        if isinstance(raw, dict):
            if isinstance(raw.get("showtimes"), list): items = raw["showtimes"]
            elif isinstance(raw.get("showtimesById"), dict): items = list(raw["showtimesById"].values())
        elif isinstance(raw, list):
            items = raw
        for item in items:
            st = _dict_to_showtime(item)
            if st: store[showtime_storage_key(st)] = st
    except Exception as exc:
        print(f"[warn] Could not read existing JSON store '{path}': {exc}", file=sys.stderr)
    return store


# ─────────────────────── NEW: per-date store load/save ───────────────────────

def load_store_from_date_files(output_dir: str) -> Dict[str, Showtime]:
    """Rebuild the in-memory store from data/ddmmyyyy.json files."""
    store: Dict[str, Showtime] = {}
    out = Path(output_dir)
    if not out.exists(): return store
    for path in sorted(out.iterdir()):
        if not DATE_FILE_RE.match(path.name): continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            print(f"[warn] Could not load {path.name}: {exc}", file=sys.stderr); continue
        dt = data.get("date", "")
        if not dt: continue
        gen = data.get("generated_at", "")
        for movie_title, movie_data in (data.get("movies") or {}).items():
            slug = movie_data.get("slug", "")
            for entry in movie_data.get("showtimes") or []:
                booking_url = entry.get("booking_url", "")
                if not booking_url: continue
                seat_data = entry.get("seats") or {}
                st_seat = None
                if seat_data:
                    sid = entry.get("showtime_id", "")
                    house = int(seat_data.get("house", 0) or 0)
                    broken = int(seat_data.get("broken", 0) or 0)
                    reserved = int(seat_data.get("reserved", 0) or 0)
                    st_seat = SeatStats(
                        showtime_id=sid,
                        total_seats=int(seat_data.get("total", 0) or 0),
                        sold_seats=int(seat_data.get("sold", 0) or 0),
                        available_seats=int(seat_data.get("available", 0) or 0),
                        reserved_seats=reserved, house_seats=house, broken_seats=broken,
                        blocked_seats=house + broken + reserved,
                        occupancy_pct=float(seat_data.get("occupancy_pct", 0.0) or 0.0),
                        is_sold_out=bool(seat_data.get("sold_out", False)))
                region = entry.get("region", "")
                st = Showtime(
                    movie_title=movie_title, movie_slug=slug,
                    cineworld_film_id=entry.get("film_id", ""),
                    region_name=region,
                    matched_regions=[region] if region else [],
                    cinema_name=entry.get("cinema", ""),
                    cinema_slug=entry.get("cinema_slug", ""),
                    postcode=entry.get("postcode", ""),
                    date=dt,
                    time_display=entry.get("time_display", ""),
                    time_24h=entry.get("time", ""),
                    formats=list(entry.get("formats") or []),
                    booking_url=booking_url,
                    showtime_id=entry.get("showtime_id", ""),
                    seat_stats=st_seat,
                    showtimes_updated_at=gen,
                    seat_stats_updated_at=gen if st_seat else "")
                store[showtime_storage_key(st)] = st
    return store


def write_per_date_files(
    output_dir: str,
    showtimes: List[Showtime],
    target_dates: Set[str],
    include_film_ids: bool = False,
    prune: bool = True,
) -> List[str]:
    """Write a compact per-date JSON file for every date in target_dates with shows."""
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
                        "sold": st.sold_seats,
                        "available": st.available_seats,
                        "total": st.total_seats,
                        "house": st.house_seats,
                        "broken": st.broken_seats,
                        "reserved": st.reserved_seats,
                        "occupancy_pct": st.occupancy_pct,
                        "sold_out": st.is_sold_out,
                    }
                if include_film_ids and s.cineworld_film_id:
                    entry["film_id"] = s.cineworld_film_id
                entries.append(entry)
            movies_out[movie_title] = {"slug": slug, "showtimes": entries}

        payload = {
            "date": dt,
            "generated_at": generated,
            "cinema_chain": "Cineworld",
            "movies": movies_out,
        }
        yyyy, mm, dd = dt.split("-")
        fname = f"{dd}{mm}{yyyy}.json"
        fpath = out / fname
        tmp = out / (fname + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)
        os.replace(tmp, fpath)
        written.append(fname)

    if prune:
        keep = set(written)
        for p in out.iterdir():
            if not DATE_FILE_RE.match(p.name): continue
            if p.name not in keep:
                try:
                    p.unlink()
                    print(f"[prune] removed stale date file {p.name}")
                except OSError as exc:
                    print(f"[warn] could not prune {p.name}: {exc}", file=sys.stderr)

    index_payload = {
        "updated_at": generated,
        "cinema_chain": "Cineworld",
        "dates": [
            {"date": dt,
             "file": f"{dt.split('-')[2]}{dt.split('-')[1]}{dt.split('-')[0]}.json"}
            for dt in sorted(by_date.keys())
        ],
    }
    idx_tmp = out / "index.json.tmp"
    idx_tmp.write_text(json.dumps(index_payload, indent=2), encoding="utf-8")
    os.replace(idx_tmp, out / "index.json")
    return written


# ─────────────────────── upsert / sort (unchanged) ───────────────────────

def upsert_showtimes_into_store(store_by_key, discovered, refresh_seats=False):
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    appended = updated = 0
    stats_by_sid = {}
    if not refresh_seats:
        for existing in store_by_key.values():
            if existing.showtime_id and existing.seat_stats:
                stats_by_sid[existing.showtime_id] = (existing.seat_stats, existing.seat_stats_updated_at)
    for s in discovered:
        key = showtime_storage_key(s)
        prev = store_by_key.get(key)
        merged_regions = list(dict.fromkeys((prev.matched_regions if prev else []) + s.matched_regions))
        preserved_stats = None; preserved_stats_at = ""
        if not refresh_seats:
            if prev and prev.seat_stats:
                preserved_stats = prev.seat_stats; preserved_stats_at = prev.seat_stats_updated_at
            elif s.showtime_id and s.showtime_id in stats_by_sid:
                preserved_stats, preserved_stats_at = stats_by_sid[s.showtime_id]
        s.matched_regions = merged_regions
        s.showtimes_updated_at = now_iso
        if preserved_stats:
            s.seat_stats = preserved_stats; s.seat_stats_updated_at = preserved_stats_at
        store_by_key[key] = s
        if prev: updated += 1
        else: appended += 1
    return appended, updated


def sorted_store_showtimes(store_by_key):
    return sorted(store_by_key.values(),
                  key=lambda s: (s.date, s.movie_title, s.region_group, s.region_name, s.cinema_name, s.time_24h))


# ─────────────────────── seat fetching loop (with checkpoint hook) ───────────────────────

def fetch_seats_with_cooldown(
    store_by_key: Dict[str, Showtime],
    target_showtimes: List[Showtime],
    json_path: str,
    movie_meta: Dict[str, str],
    movie_plans: List[TrackedMovieTarget],
    workers: int = 6,
    include_layouts: bool = False,
    refresh_seats: bool = False,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    checkpoint_fn: Optional[Callable[[], None]] = None,
) -> None:
    stats_by_id: Dict[str, Tuple[SeatStats, str]] = {}
    if not refresh_seats:
        for s in store_by_key.values():
            if s.showtime_id and s.seat_stats:
                stats_by_id[s.showtime_id] = (s.seat_stats, s.seat_stats_updated_at)

    pending_ids: List[str] = []
    seen_ids: Set[str] = set()
    for s in target_showtimes:
        sid = s.showtime_id
        if not sid or sid in seen_ids: continue
        seen_ids.add(sid)
        if not refresh_seats and (s.seat_stats is not None or sid in stats_by_id): continue
        pending_ids.append(sid)

    skipped = len(seen_ids) - len(pending_ids)
    total_pending = len(pending_ids)
    if skipped > 0:
        print(f"[seats] skipping {skipped} showtime(s) already stored with seats; "
              f"{total_pending} leftover to fetch.")
    if not pending_ids: return

    guest_token = fetch_cineworld_guest_token(pending_ids[0])
    wave_num = 0; loaded_total = 0

    def checkpoint():
        if checkpoint_fn:
            try: checkpoint_fn()
            except Exception as exc:
                print(f"[warn] checkpoint failed: {exc}", file=sys.stderr)
        else:
            write_json(json_path, movie_meta, movie_plans, sorted_store_showtimes(store_by_key))

    while pending_ids:
        wave_num += 1
        wave_ids = list(pending_ids)
        next_pending: List[str] = []
        consecutive_429 = 0
        aborted_wave = False
        wave_loaded = 0
        print(f"[seats] wave {wave_num}: fetching {len(wave_ids)} showtime(s) "
              f"({loaded_total}/{total_pending} loaded so far)...")
        with ThreadPoolExecutor(max_workers=min(workers, 4)) as pool:
            fut_map = {pool.submit(_fetch_one_seat_with_pacing, sid, guest_token, include_layouts): sid
                       for sid in wave_ids}
            for fut in as_completed(fut_map):
                sid = fut_map[fut]
                if aborted_wave:
                    next_pending.append(sid); continue
                try:
                    stats = fut.result()
                    consecutive_429 = 0
                    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                    stats_by_id[sid] = (stats, now_iso)
                    for st in store_by_key.values():
                        if st.showtime_id == sid:
                            st.seat_stats = stats; st.seat_stats_updated_at = now_iso
                    wave_loaded += 1; loaded_total += 1
                except urllib.error.HTTPError as exc:
                    if exc.code == 429:
                        next_pending.append(sid); consecutive_429 += 1
                        if consecutive_429 >= 3: aborted_wave = True
                    elif exc.code in (401, 403):
                        next_pending.append(sid); aborted_wave = True
                    elif exc.code in (500, 502, 503, 504):
                        next_pending.append(sid)
                    else:
                        print(f"[warn] seat stats skipped for {sid} (HTTP {exc.code})", file=sys.stderr)
                except Exception as exc:
                    print(f"[warn] seat stats retry queued for {sid}: {exc}", file=sys.stderr)
                    next_pending.append(sid)

        checkpoint()
        pending_ids = list(dict.fromkeys(next_pending))
        if pending_ids:
            wait_s = max(1.0, cooldown_seconds)
            print(f"[cooldown] rate-limited (wave loaded {wave_loaded}). "
                  f"Checkpoint saved. Cooling {wait_s:.0f}s before retrying {len(pending_ids)} showtime(s)...")
            time.sleep(wait_s)
            try: guest_token = fetch_cineworld_guest_token(pending_ids[0])
            except Exception: pass


def _fetch_one_seat_with_pacing(showtime_id, guest_token, include_layout):
    time.sleep(0.08)
    return fetch_showtime_seat_stats(showtime_id, guest_token,
                                     include_layout=include_layout, retries=0)


# ─────────────────────── showtime discovery (unchanged) ───────────────────────

def extract_cineworld_showtimes(movie_plans, target_regions, workers=6, source="auto",
                                cooldown_seconds=DEFAULT_COOLDOWN_SECONDS):
    first_slug = movie_plans[0].flicks_slug if movie_plans else DEFAULT_MOVIE_SLUG
    movie_meta, _ = fetch_movie_and_regions(first_slug)
    if len(movie_plans) > 1: movie_meta["title"] = f"{len(movie_plans)} Tracked Movies"
    elif movie_plans and movie_plans[0].title: movie_meta["title"] = movie_plans[0].title
    results: List[Showtime] = []
    use_cineworld_fallback = source == "cineworld"
    if not use_cineworld_fallback and movie_plans and target_regions:
        try: _ = fetch_region_dates(first_slug, target_regions[0].slug)
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                print("[info] Flicks 429; switching to Cineworld Guest OCAPI...", file=sys.stderr)
                use_cineworld_fallback = True
            else: raise
    if not use_cineworld_fallback:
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
                    print(f"[warn] dates failed {plan.flicks_slug}/{reg.slug}: {exc}", file=sys.stderr)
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
                        print(f"[warn] sessions failed {plan.flicks_slug}/{reg.slug} {dt}: {exc}", file=sys.stderr)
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
    if use_cineworld_fallback or not results:
        guest_token = fetch_cineworld_guest_token()
        results = extract_via_cineworld_ocapi(
            movie_plans=movie_plans, target_regions=target_regions,
            guest_token=guest_token, workers=workers)
    return movie_meta, results


# ─────────────────────── legacy single-file + CSV + summary (unchanged) ───────────────────────

def build_movie_date_summary(showtimes):
    by_movie = {}; by_movie_date = {}
    for s in showtimes:
        slug = s.movie_slug or "unknown"
        m_entry = by_movie.setdefault(slug, {"movie_title": s.movie_title or slug, "movie_slug": slug,
            "cineworld_film_id": s.cineworld_film_id, "dates": set(), "venues": set(), "shows_count": 0,
            "seats_loaded_shows": 0, "total_seats": 0, "sold_seats": 0, "available_seats": 0,
            "house_seats": 0, "broken_seats": 0, "reserved_other_seats": 0, "total_blocked_and_holds": 0})
        md_entry = by_movie_date.setdefault(f"{slug}|{s.date}", {"movie_title": s.movie_title or slug,
            "movie_slug": slug, "cineworld_film_id": s.cineworld_film_id, "date": s.date, "venues": set(),
            "shows_count": 0, "seats_loaded_shows": 0, "total_seats": 0, "sold_seats": 0,
            "available_seats": 0, "house_seats": 0, "broken_seats": 0, "reserved_other_seats": 0,
            "total_blocked_and_holds": 0})
        for entry in (m_entry, md_entry):
            if s.cinema_slug: entry["venues"].add(s.cinema_slug)
            entry["shows_count"] += 1
            if s.seat_stats:
                st = s.seat_stats
                entry["seats_loaded_shows"] += 1
                entry["total_seats"] += st.total_seats; entry["sold_seats"] += st.sold_seats
                entry["available_seats"] += st.available_seats; entry["house_seats"] += st.house_seats
                entry["broken_seats"] += st.broken_seats; entry["reserved_other_seats"] += st.reserved_seats
                entry["total_blocked_and_holds"] += st.blocked_seats
        if s.date: m_entry["dates"].add(s.date)
    def finalize(entries, include_dates_list):
        out = []
        for e in entries:
            tot = e["total_seats"]
            row = {"movie_title": e["movie_title"], "movie_slug": e["movie_slug"],
                   "cineworld_film_id": e["cineworld_film_id"], "venues_count": len(e["venues"]),
                   "shows_count": e["shows_count"], "seats_loaded_shows": e["seats_loaded_shows"],
                   "total_seats": tot, "sold_seats": e["sold_seats"], "available_seats": e["available_seats"],
                   "house_seats": e["house_seats"], "broken_seats": e["broken_seats"],
                   "reserved_other_seats": e["reserved_other_seats"],
                   "total_blocked_and_holds": e["total_blocked_and_holds"],
                   "sold_pct": round((e["sold_seats"] / tot) * 100, 1) if tot > 0 else 0.0}
            if include_dates_list: row["dates"] = sorted(e["dates"])
            else: row["date"] = e["date"]
            out.append(row)
        return out
    return {"by_movie": sorted(finalize(list(by_movie.values()), True), key=lambda r: r["movie_title"]),
            "by_movie_date": sorted(finalize(list(by_movie_date.values()), False), key=lambda r: (r["date"], r["movie_title"]))}


def write_json(path, movie_meta, movie_plans, showtimes):
    """Legacy single-file aggregate (used only when --no-split-by-date)."""
    total_seats = sum(s.seat_stats.total_seats for s in showtimes if s.seat_stats)
    total_sold = sum(s.seat_stats.sold_seats for s in showtimes if s.seat_stats)
    total_available = sum(s.seat_stats.available_seats for s in showtimes if s.seat_stats)
    total_house = sum(s.seat_stats.house_seats for s in showtimes if s.seat_stats)
    total_broken = sum(s.seat_stats.broken_seats for s in showtimes if s.seat_stats)
    total_reserved = sum(s.seat_stats.reserved_seats for s in showtimes if s.seat_stats)
    total_blocked = sum(s.seat_stats.blocked_seats for s in showtimes if s.seat_stats)
    seats_loaded = sum(1 for s in showtimes if s.seat_stats)
    breakdowns = build_movie_date_summary(showtimes)
    payload = {
        "source": movie_meta["url"], "movie": movie_meta["title"],
        "movies_scanned": [asdict(p) for p in movie_plans],
        "release_date": movie_meta.get("release_date", ""),
        "extracted_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_showtimes": len(showtimes), "seats_loaded_shows": seats_loaded,
        "seats_pending_shows": len(showtimes) - seats_loaded,
        "total_cinemas": len({s.cinema_name for s in showtimes}),
        "total_seats": total_seats, "total_sold_seats": total_sold,
        "total_available_seats": total_available, "total_house_seats": total_house,
        "total_broken_seats": total_broken, "total_reserved_other_seats": total_reserved,
        "total_blocked_and_holds": total_blocked,
        "by_movie": breakdowns["by_movie"], "by_movie_date": breakdowns["by_movie_date"],
        "showtimes": [asdict(s) for s in showtimes],
    }
    parent = os.path.dirname(os.path.abspath(path))
    if parent: os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


def write_csv(path, showtimes):
    fieldnames = ["movie_title","movie_slug","cineworld_film_id","region_group","region_name","region_slug",
        "matched_regions","cinema_name","address","postcode","date","time_display","time_24h","formats",
        "showtime_id","total_seats","sold_seats","available_seats","house_seats","broken_seats",
        "reserved_other_seats","total_blocked_and_holds","occupancy_pct","is_sold_out","booking_url",
        "flicks_cinema_url"]
    parent = os.path.dirname(os.path.abspath(path))
    if parent: os.makedirs(parent, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames); writer.writeheader()
        for s in showtimes:
            st = s.seat_stats
            writer.writerow({
                "movie_title": s.movie_title, "movie_slug": s.movie_slug,
                "cineworld_film_id": s.cineworld_film_id, "region_group": s.region_group,
                "region_name": s.region_name, "region_slug": s.region_slug,
                "matched_regions": " | ".join(s.matched_regions), "cinema_name": s.cinema_name,
                "address": s.address, "postcode": s.postcode, "date": s.date,
                "time_display": s.time_display, "time_24h": s.time_24h,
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


# ─────────────────────── plan loading (unchanged) ───────────────────────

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
        film_ids = args.film_ids or []
        plans = []
        for idx, raw in enumerate(raw_movies):
            slug, url = parse_movie_input(raw)
            fid = film_ids[idx].strip() if idx < len(film_ids) else (DEFAULT_KING_FILM_ID if slug == DEFAULT_MOVIE_SLUG else "")
            plans.append(TrackedMovieTarget(title=slug_to_title(slug), flicks_slug=slug, flicks_url=url,
                cineworld_film_id=fid,
                target_dates=override_dates if raw_dates is not None else [DEFAULT_TARGET_DATE]))
        return plans
    return [TrackedMovieTarget(title=m["title"], flicks_slug=m["flicks_slug"], flicks_url=m["flicks_url"],
        cineworld_film_id=m["cineworld_film_id"],
        target_dates=override_dates if raw_dates is not None else list(m["target_dates"]))
        for m in DEFAULT_TRACKED_MOVIES]


# ─────────────────────── main ───────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Cineworld UK showtimes tracker — per-date JSON output, filtered, no film IDs by default")
    parser.add_argument("--movie-slug", default=None)
    parser.add_argument("--movies", nargs="+")
    parser.add_argument("--film-ids", nargs="+")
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
    parser.add_argument("--refresh-seats", action="store_true")
    parser.add_argument("--include-layouts", action="store_true")
    parser.add_argument("--json", default=DEFAULT_JSON_PATH,
                        help=f"Legacy aggregate JSON path (used only with --no-split-by-date; default: {DEFAULT_JSON_PATH})")
    parser.add_argument("--csv", default=DEFAULT_CSV_PATH, help=f"CSV path (default: {DEFAULT_CSV_PATH})")
    parser.add_argument("--list-regions", action="store_true")

    # ─── NEW flags ───
    parser.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR,
                        help=f"Directory for per-date JSON files (default: {DEFAULT_OUTPUT_DIR})")
    parser.add_argument("--no-split-by-date", dest="split_by_date", action="store_false", default=True,
                        help="Disable per-date splitting — write a single legacy aggregate JSON")
    parser.add_argument("--include-film-ids", action="store_true",
                        help="Include Cineworld film IDs in the output (off by default)")
    parser.add_argument("--no-prune", dest="prune", action="store_false", default=True,
                        help="Do not delete stale per-date files from --output-dir")

    args = parser.parse_args()

    movie_plans = load_movie_plans_from_args(args)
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
        print("No matching regions. Use --list-regions.", file=sys.stderr); sys.exit(1)

    movie_desc = ", ".join(p.title for p in movie_plans)
    mode = "per-date files" if args.split_by_date else "aggregate JSON"
    print(f"Mode: {mode}. Scanning {len(selected)} UK region(s) for "
          f"{len(movie_plans)} movie(s) [{movie_desc}]"
          f"{' → ' + args.output_dir if args.split_by_date else ''}...")

    # ─── load existing state ───
    if args.split_by_date:
        store_by_key = load_store_from_date_files(args.output_dir)
        if not store_by_key and os.path.exists(args.json):
            print(f"[migrate] importing legacy state from {args.json}")
            store_by_key = load_existing_store(args.json)
    else:
        store_by_key = load_existing_store(args.json)
    prev_store_count = len(store_by_key)

    t0 = time.time()
    movie_meta, discovered_showtimes = extract_cineworld_showtimes(
        movie_plans=movie_plans, target_regions=selected, workers=args.workers,
        source=args.source, cooldown_seconds=args.cooldown)

    appended, updated = upsert_showtimes_into_store(
        store_by_key, discovered_showtimes, refresh_seats=args.refresh_seats)
    print(f"[store] {prev_store_count} existing -> {len(store_by_key)} total "
          f"(+{appended} appended, {updated} updated).")

    # ─── compute target_dates set ───
    target_dates_set: Set[str] = set()
    all_dates_mode = False
    for p in movie_plans:
        if p.target_dates: target_dates_set.update(p.target_dates)
        else: all_dates_mode = True

    def _resolve_target_dates(shows):
        if all_dates_mode:
            return {s.date for s in shows if s.date}
        return target_dates_set

    def _checkpoint(final: bool = False):
        shows = sorted_store_showtimes(store_by_key)
        if args.split_by_date:
            write_per_date_files(
                output_dir=args.output_dir,
                showtimes=shows,
                target_dates=_resolve_target_dates(shows),
                include_film_ids=args.include_film_ids,
                prune=(final and args.prune))
        else:
            write_json(args.json, movie_meta, movie_plans, shows)

    _checkpoint()  # initial save (so partial run is observable)

    if not args.no_seats:
        fetch_seats_with_cooldown(
            store_by_key=store_by_key,
            target_showtimes=sorted_store_showtimes(store_by_key),
            json_path=args.json,
            movie_meta=movie_meta,
            movie_plans=movie_plans,
            workers=args.workers,
            include_layouts=args.include_layouts,
            refresh_seats=args.refresh_seats,
            cooldown_seconds=args.cooldown,
            checkpoint_fn=_checkpoint)

    all_stored_showtimes = sorted_store_showtimes(store_by_key)
    _checkpoint(final=True)
    write_csv(args.csv, all_stored_showtimes)

    elapsed = time.time() - t0
    cinemas_count = len({s.cinema_name for s in all_stored_showtimes})
    total_seats = sum(s.seat_stats.total_seats for s in all_stored_showtimes if s.seat_stats)
    total_sold = sum(s.seat_stats.sold_seats for s in all_stored_showtimes if s.seat_stats)
    total_free = sum(s.seat_stats.available_seats for s in all_stored_showtimes if s.seat_stats)
    print(f"\nDone in {elapsed:.2f}s → {len(all_stored_showtimes)} showtimes across {cinemas_count} venues.")
    if not args.no_seats:
        print(f"Seat total: {total_sold} sold · {total_free} free · {total_seats} total.")
    if args.split_by_date:
        print(f"Per-date JSON: {args.output_dir}/")
    else:
        print(f"Aggregate JSON: {args.json}")
    print(f"CSV: {args.csv}")


if __name__ == "__main__":
    main()
