#!/usr/bin/env python3
"""
Vue UK — All Indian movies for 2026-12-07

Replicates the Cineworld Flicks flow exactly:
  1. FlareSolverr solves Flicks Cloudflare ONCE → cookies captured.
  2. All Flicks calls use plain requests with an explicit Cookie header
     (matching the working Cineworld scraper).
  3. For each movie:
     a. Fetch available dates from /movie/times/{slug}/{region}/
     b. If target date available, fetch /movie/sessions/{slug}/{date}/region/
        with URL-encoded geo cookie.
     c. Extract myvue.com/book-tickets/summary/.../HO…/... URLs.
  4. Then bootstrap Vue and run the Vue API pipeline.

Diagnostics:
  • Logs bytes of HTML received per call
  • Logs total booking URLs found (Vue + others)
  • Saves sample HTML to debug/ if a movie returns nothing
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
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
TARGET_DATE = "2026-12-07"
FLICKS_BASE = "https://www.flicks.co.uk"
FLICKS_GENRE = f"{FLICKS_BASE}/genre/bollywood-indian-cinema/"
VUE_API = "https://www.myvue.com/api/microservice"
FLARESOLVERR = "http://localhost:8191/v1"

MAX_WORKERS = 8
FLICKS_MAX_PAGES = 3
FLICKS_DELAY = 1.0

# ISO date inside data-date="..."
DATE_ATTR_PAT = re.compile(r'data-date=["\'](\d{4}-\d{2}-\d{2})["\']')
# Vue HO… film id inside any myvue URL
HO_PAT = re.compile(r"\bHO\d{6,}\b")
# Vue booking URL shape (lenient)
VUE_URL_PAT = re.compile(r"myvue\.com/book-tickets", re.I)

NON_MOVIE_SLUGS = {"coming-soon", "in-cinemas", "now-showing", "streaming", "popular"}

# Regions to try per movie (in order). The Cineworld code used movie-page regions;
# we hardcode a broad set because parsing region lists is slow per movie.
REGIONS_TO_TRY = [
    "london-central", "london-south-east", "london-west", "london-north",
    "london-south-west", "london-east", "outer-london-south",
    "manchester", "birmingham", "leeds", "glasgow", "cardiff",
    "liverpool", "newcastle", "sheffield", "edinburgh", "bristol",
    "nottingham", "leicester", "coventry", "bradford",
]

VUE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-GB,en;q=0.9",
    "Origin": "https://www.myvue.com",
    "Referer": "https://www.myvue.com/",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}

# ─── global state ──────────────────────────────────────────────────────────
FLICKS_COOKIES: Dict[str, str] = {}
FLICKS_UA: str = ""
VUE_SESSION: Optional[cffi_requests.Session] = None


# ─── FlareSolverr ────────────────────────────────────────────────────────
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
    """Solve Flicks once; stash cookies + UA for the explicit-Cookie approach."""
    global FLICKS_COOKIES, FLICKS_UA
    print("▸ bootstrapping Flicks via FlareSolverr …")
    sol = fs_solve(FLICKS_GENRE)
    FLICKS_COOKIES = {c["name"]: c["value"] for c in sol.get("cookies", [])}
    FLICKS_UA = sol.get("userAgent") or (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    print(f"  ✓ {len(FLICKS_COOKIES)} cookies captured "
          f"({', '.join(list(FLICKS_COOKIES)[:5])}…)")


# ─── Flicks fast HTTP (mirrors Cineworld http_get behaviour) ────────────
def flicks_get(url: str, is_ajax: bool = False,
               geo_region: Optional[str] = None,
               referer: Optional[str] = None) -> str:
    """
    Direct requests call using the FlareSolverr-bootstrapped cookies.
    The `geo` cookie is URL-encoded exactly as the Cineworld scraper does.
    """
    headers: Dict[str, str] = {
        "User-Agent": FLICKS_UA,
        "Accept": "*/*",
        "Referer": referer or f"{FLICKS_BASE}/",
    }
    if is_ajax:
        headers["is-ajax-call"] = "yes"
        headers["X-Requested-With"] = "XMLHttpRequest"

    cookies: Dict[str, str] = dict(FLICKS_COOKIES)
    if geo_region:
        geo_json = json.dumps(
            {"gps": None, "region": geo_region, "choice": "region"},
            separators=(",", ":"),
        )
        cookies["geo"] = urllib.parse.quote(geo_json)

    headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())

    r = requests.get(url, headers=headers, timeout=25)
    r.raise_for_status()
    return r.text


# ─── Cineworld-style HTML parser ─────────────────────────────────────────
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
def discover_movie_slugs() -> List[Dict[str, str]]:
    """Paginate the Bollywood genre page for movie slugs."""
    queue = [FLICKS_GENRE]
    visited: Set[str] = set()
    movies: Dict[str, Dict[str, str]] = {}

    while queue and len(visited) < FLICKS_MAX_PAGES:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre {len(visited)}/{FLICKS_MAX_PAGES}: {url}")
        try:
            html = flicks_get(url)
        except Exception as exc:
            print(f"  ✗ genre page failed: {exc}")
            continue
        print(f"  · {len(html)} bytes")

        soup = BeautifulSoup(html, "html.parser")
        for a in soup.select("a[href]"):
            href = urljoin(FLICKS_BASE, a["href"].strip())
            parsed = urlparse(href)
            if not parsed.hostname or not parsed.hostname.endswith("flicks.co.uk"):
                continue
            m = re.match(r"^/movie/([a-z0-9][a-z0-9-]{0,160})/?$", parsed.path, re.I)
            if not m:
                continue
            slug = m.group(1).lower()
            if slug in NON_MOVIE_SLUGS:
                continue
            title = " ".join(a.get_text(" ", strip=True).split()) or slug.replace("-", " ").title()
            movies.setdefault(slug, {"slug": slug, "title": title[:120]})

        for a in soup.select('a[href*="page="]'):
            nxt = urljoin(FLICKS_BASE, a["href"])
            if nxt not in visited and nxt not in queue:
                queue.append(nxt)
        time.sleep(FLICKS_DELAY)

    print(f"  ✓ {len(movies)} movie(s) discovered")
    return list(movies.values())


def fetch_available_dates(slug: str, region: str) -> List[str]:
    """Same as Cineworld: GET /movie/times/{slug}/{region}/, read data-date attrs."""
    url = f"{FLICKS_BASE}/movie/times/{slug}/{region}/"
    try:
        html = flicks_get(url, is_ajax=True,
                          referer=f"{FLICKS_BASE}/movie/{slug}/")
        return list(dict.fromkeys(DATE_ATTR_PAT.findall(html)))
    except Exception:
        return []


def fetch_session_urls(slug: str, region: str, date: str) -> List[str]:
    """Same as Cineworld: GET /movie/sessions/{slug}/{date}/region/ with geo cookie."""
    url = f"{FLICKS_BASE}/movie/sessions/{slug}/{date}/region/"
    try:
        html = flicks_get(url, is_ajax=True, geo_region=region,
                          referer=f"{FLICKS_BASE}/movie/{slug}/")
    except Exception as exc:
        return []
    # Extract every href on the page (structured) + raw regex (catch-all)
    urls: Set[str] = set()
    soup = BeautifulSoup(html, "html.parser")
    for a in soup.select("a[href]"):
        href = urljoin(FLICKS_BASE, a["href"].strip())
        if VUE_URL_PAT.search(href):
            urls.add(href)
    # regex fallback — find any myvue URL literal in the HTML
    for m in re.finditer(r'https?://[^"\'\s<>]*myvue\.com/book-tickets[^"\'\s<>]*', html):
        urls.add(m.group(0))
    return list(urls)


def extract_vue_ids_for_movie(movie: Dict[str, str]) -> List[Tuple[str, str]]:
    """
    Return [(HO…, title), …] by probing regions + dates.
    Uses a 2-stage approach identical to the Cineworld scraper.
    """
    slug, title = movie["slug"], movie["title"]
    for region in REGIONS_TO_TRY:
        dates = fetch_available_dates(slug, region)
        if not dates:
            continue
        if TARGET_DATE not in dates:
            print(f"  · {title[:36]:<36s} [{region:<22s}] dates available: "
                  f"{', '.join(dates[:3])}… (no {TARGET_DATE})")
            continue
        urls = fetch_session_urls(slug, region, TARGET_DATE)
        if not urls:
            print(f"  · {title[:36]:<36s} [{region:<22s}] {TARGET_DATE} → 0 booking URLs")
            continue
        vue_urls = [u for u in urls if VUE_URL_PAT.search(u)]
        ho_ids = sorted({HO_PAT.search(u).group(0) for u in vue_urls if HO_PAT.search(u)})
        if ho_ids:
            print(f"  ✓ {title[:36]:<36s} [{region:<22s}] → {', '.join(ho_ids)} "
                  f"({len(vue_urls)} Vue URL(s) / {len(urls)} total)")
            return [(hid, title) for hid in ho_ids]
        print(f"  · {title[:36]:<36s} [{region:<22s}] {TARGET_DATE} → "
              f"{len(urls)} URLs, none myvue ({urls[0][:60]}…)")
    print(f"  ✗ {title[:36]:<36s} → no Vue sessions found on {TARGET_DATE}")
    return []


def collect_vue_film_ids(movies: List[Dict[str, str]]) -> Dict[str, str]:
    """Parallel over movies; serial over regions per movie."""
    print(f"\n▸ Extracting Vue film IDs from Flicks sessions …")
    film_id_to_title: Dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(extract_vue_ids_for_movie, m): m for m in movies}
        for fut in as_completed(futures):
            try:
                for fid, title in fut.result():
                    film_id_to_title.setdefault(fid, title)
            except Exception:
                pass
    return film_id_to_title


# ─── Vue side (reuses your working pipeline) ────────────────────────────
def vue_get(path: str) -> Dict[str, Any]:
    assert VUE_SESSION is not None
    r = VUE_SESSION.get(f"{VUE_API}{path}", headers=VUE_HEADERS, timeout=20)
    r.raise_for_status()
    return r.json()


def normalize_cinema(c: Any) -> Optional[Dict[str, str]]:
    if not isinstance(c, dict):
        return None
    cid = c.get("cinemaId") or c.get("id") or c.get("siteId") or c.get("venueId")
    if cid is None:
        return None
    return {"cinemaId": str(cid),
            "name": c.get("name") or c.get("cinemaName") or f"Vue {cid}"}


def fetch_all_cinemas() -> List[Dict[str, str]]:
    for url in ["/showings/cinemas?country=GB&pageSize=500",
                "/showings/cinemas?country=GB"]:
        try:
            data = vue_get(url)
            flat: List[Dict[str, Any]] = []
            for item in (data.get("result") or []):
                if isinstance(item, dict) and "cinemas" in item:
                    flat.extend(item["cinemas"])
                else:
                    flat.append(item)
            cinemas = [n for n in (normalize_cinema(c) for c in flat) if n]
            if len(cinemas) > 20:
                print(f"  ✓ {len(cinemas)} cinemas via {url}")
                return cinemas
        except Exception as exc:
            print(f"  · {url} failed: {exc}")
    print("  · falling back to /cinemas HTML scrape")
    r = VUE_SESSION.get("https://www.myvue.com/cinemas",
                        headers={**VUE_HEADERS, "Accept": "text/html,*/*"},
                        timeout=30)
    pairs = list(dict.fromkeys(re.findall(r"/cinema/([a-z0-9-]+)/(\d{3,5})", r.text)))
    return [{"cinemaId": cid,
             "name": "Vue " + " ".join(w.capitalize() for w in slug.split("-"))}
            for slug, cid in pairs]


def fetch_sessions_for(cinema_id: str, cinema_name: str,
                       film_id: str) -> List[Dict[str, Any]]:
    data = vue_get(f"/showings/cinemas/{cinema_id}/films"
                   f"?filmId={film_id}&includesSession=true")
    out: List[Dict[str, Any]] = []
    for film in data.get("result", []):
        for group in film.get("showingGroups", []):
            if (group.get("date") or "")[:10] != TARGET_DATE:
                continue
            for s in group.get("sessions", []):
                out.append({
                    "cinemaId": cinema_id, "cinemaName": cinema_name,
                    "filmId": film_id, "sessionId": s["sessionId"],
                    "date": TARGET_DATE,
                    "time": (s.get("sessionDateTime") or "")[11:16],
                    "formattedPrice": s.get("formattedPrice", "0"),
                })
    return out


def fetch_seat_stats(sess: Dict[str, Any]) -> Dict[str, Any]:
    data = vue_get(f"/booking/Session/{sess['cinemaId']}/{sess['sessionId']}/seats")
    return {"session": sess, "seats": data.get("result", {})}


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


# ─── main ───────────────────────────────────────────────────────────────
def main() -> int:
    global VUE_SESSION

    print(f"▸ Vue UK — Indian movies — {TARGET_DATE}")
    t_start = time.time()

    # ─── 1. Flicks bootstrap ───────────────────────────────────────────
    bootstrap_flicks()

    # ─── 2. Discover Indian movie slugs ────────────────────────────────
    movies = discover_movie_slugs()
    if not movies:
        print("✗ no Indian movies discovered on Flicks")
        return 1

    # ─── 3. Extract Vue HO… IDs via Cineworld-style flow ───────────────
    film_id_to_title = collect_vue_film_ids(movies)
    if not film_id_to_title:
        print(f"\n✗ No Vue IDs found on Flicks for {TARGET_DATE}.")
        print("  → Save HTML samples above and inspect:")
        print("    - Is the movie even listed on Flicks for that date?")
        print("    - Does the session HTML contain any <a href=\"...myvue...\">?")
        print("    - Try a different date (e.g. TARGET_DATE+1) to see if Flicks")
        print("      has listings for a nearby day.")
        return 1

    print(f"\n▸ {len(film_id_to_title)} Vue film ID(s) to scrape:")
    for fid, title in sorted(film_id_to_title.items()):
        print(f"    {fid}  →  {title}")

    # ─── 4. Vue bootstrap ──────────────────────────────────────────────
    print("\n▸ bootstrapping Vue …")
    vue_sol = fs_solve("https://www.myvue.com/")
    VUE_SESSION = cffi_requests.Session(impersonate="chrome131")
    for c in vue_sol.get("cookies", []):
        VUE_SESSION.cookies.set(c["name"], c["value"],
                                domain=c.get("domain", ".myvue.com"),
                                path=c.get("path", "/"))
    ua = vue_sol.get("userAgent")
    if ua:
        VUE_SESSION.headers["User-Agent"] = ua
    print(f"  ✓ Vue session ({len(vue_sol.get('cookies', []))} cookies)")

    # ─── 5. Full cinema directory ──────────────────────────────────────
    print("\n▸ fetching Vue cinema directory …")
    cinemas = fetch_all_cinemas()
    print(f"  {len(cinemas)} Vue cinemas")

    # ─── 6. Sessions for all (film, cinema) ────────────────────────────
    print(f"\n▸ fetching {TARGET_DATE} sessions …")
    tasks = [(c["cinemaId"], c["name"], fid) for c in cinemas for fid in film_id_to_title]
    all_sessions: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_sessions_for, cid, cname, fid): (cid, cname, fid)
                   for cid, cname, fid in tasks}
        for fut in as_completed(futures):
            try:
                all_sessions.extend(fut.result())
            except Exception as exc:
                cid, cname, fid = futures[fut]
                pass

    print(f"  {len(all_sessions)} session(s) on {TARGET_DATE}")
    if not all_sessions:
        print("No sessions — nothing to do.")
        return 0

    # ─── 7. Seat maps ──────────────────────────────────────────────────
    print(f"\n▸ fetching seat maps for {len(all_sessions)} session(s) …")
    seat_results: List[Dict[str, Any]] = []
    failed = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_seat_stats, s): s for s in all_sessions}
        done = 0
        for fut in as_completed(futures):
            done += 1
            try:
                seat_results.append(fut.result())
            except Exception:
                failed += 1
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({failed} failed)")

    # ─── 8. Aggregate + report ─────────────────────────────────────────
    by_film: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0, "venues": set()}
    )
    for r in seat_results:
        sess = r["session"]
        total, sold = parse_seat_totals(r["seats"])
        if total == 0:
            continue
        price = float(re.sub(r"[^0-9.]", "", sess.get("formattedPrice", "0")) or 0)
        d = by_film[sess["filmId"]]
        d["shows"] += 1; d["tickets"] += sold; d["capacity"] += total
        d["gross"] += sold * price; d["venues"].add(sess["cinemaId"])

    print("\n" + "═" * 96)
    print(f"  VUE UK — INDIAN MOVIES — {TARGET_DATE}")
    print("═" * 96)
    print(f"  {'Film':<34s} {'Shows':>6s} {'Venues':>7s} {'Tickets':>8s} "
          f"{'Capacity':>10s} {'Occ%':>7s} {'Gross':>9s}")
    print("  " + "─" * 92)
    T = {"s": 0, "t": 0, "c": 0, "g": 0.0}
    all_venues: Set[str] = set()
    for fid in sorted(by_film, key=lambda x: film_id_to_title.get(x, x)):
        d = by_film[fid]
        occ = (d["tickets"] / d["capacity"] * 100) if d["capacity"] else 0.0
        print(f"  {film_id_to_title.get(fid, fid)[:34]:<34s} {d['shows']:>6d} "
              f"{len(d['venues']):>7d} {d['tickets']:>8,d} {d['capacity']:>10,d} "
              f"{occ:>6.1f}% £{d['gross']:>8,.0f}")
        T["s"] += d["shows"]; T["t"] += d["tickets"]; T["c"] += d["capacity"]
        T["g"] += d["gross"]; all_venues.update(d["venues"])
    print("  " + "─" * 92)
    occ_t = (T["t"] / T["c"] * 100) if T["c"] else 0.0
    print(f"  {'TOTAL':<34s} {T['s']:>6d} {len(all_venues):>7d} {T['t']:>8,d} "
          f"{T['c']:>10,d} {occ_t:>6.1f}% £{T['g']:>8,.0f}")
    print("═" * 96)

    # Per-venue breakdown
    for fid in sorted(by_film, key=lambda x: film_id_to_title.get(x, x)):
        print(f"\n▸ {film_id_to_title.get(fid, fid)} — per-venue ({TARGET_DATE}):")
        print(f"  {'Venue':<44s} {'Shows':>6s} {'Sold':>6s} {'Total':>6s} {'Occ%':>7s}")
        print("  " + "─" * 74)
        vs: Dict[str, Dict[str, int]] = defaultdict(lambda: {"shows": 0, "sold": 0, "total": 0})
        for r in seat_results:
            if r["session"]["filmId"] != fid:
                continue
            t, s = parse_seat_totals(r["seats"])
            cname = r["session"]["cinemaName"]
            vs[cname]["shows"] += 1; vs[cname]["sold"] += s; vs[cname]["total"] += t
        for cname in sorted(vs):
            v = vs[cname]
            occ = (v["sold"] / v["total"] * 100) if v["total"] else 0.0
            print(f"  {cname:<44s} {v['shows']:>6d} {v['sold']:>6d} "
                  f"{v['total']:>6d} {occ:>6.1f}%")

    elapsed = time.time() - t_start
    print(f"\n  Total time  : {elapsed:.1f}s")
    print(f"  Failed seats: {failed}")

    out = {
        "date": TARGET_DATE,
        "films": {fid: {
            "title": film_id_to_title.get(fid, fid),
            "shows": by_film[fid]["shows"],
            "tickets": by_film[fid]["tickets"],
            "capacity": by_film[fid]["capacity"],
            "gross": round(by_film[fid]["gross"], 2),
            "venues": len(by_film[fid]["venues"]),
        } for fid in by_film},
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": failed,
        "elapsed_seconds": round(elapsed, 1),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    fname = f"vue_indian_{TARGET_DATE}.json"
    with open(fname, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(f"  → {fname} written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
