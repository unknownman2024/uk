#!/usr/bin/env python3
"""
Vue UK — All Indian movies for 2026-12-07

Pipeline:
  1. FlareSolverr solves Flicks Cloudflare ONCE → bootstrap curl_cffi session.
  2. Crawl Flicks Bollywood genre page(s) → list of Indian movie slugs.
  3. For each movie, hit Flicks' REGIONAL SESSIONS endpoint for target date.
     That HTML fragment contains myvue.com/book-tickets/.../HO…/… links.
  4. Extract Vue HO… film IDs from those booking URLs.
  5. FlareSolverr solves Vue Cloudflare ONCE → bootstrap curl_cffi session.
  6. Fetch full Vue cinema directory (~91 UK sites).
  7. For each (film_id, cinema), query Vue sessions for target date.
  8. Fetch seat maps, aggregate per film × per venue.

Requires:
  pip install curl_cffi requests beautifulsoup4
  A running FlareSolverr container on http://localhost:8191/v1
"""

import json
import re
import sys
import time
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
FLICKS_DELAY = 1.2

VUE_ID_PAT = re.compile(r"/book-tickets/summary/\d+/(HO\d+)/\d+")
NON_MOVIE_SLUGS = {"coming-soon", "in-cinemas", "now-showing", "streaming", "popular"}

# Flicks region slugs to try in order — break on first hit for a movie
REGIONS_TO_TRY = [
    "london-central", "london-south-east", "london-west",
    "manchester", "birmingham", "glasgow", "leeds", "cardiff",
]

VUE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-GB,en;q=0.9",
    "Origin": "https://www.myvue.com",
    "Referer": "https://www.myvue.com/",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}

FLICKS_SESSION: Optional[cffi_requests.Session] = None
VUE_SESSION: Optional[cffi_requests.Session] = None


# ─── FlareSolverr ────────────────────────────────────────────────────────
def fs_solve(url: str, headers: Optional[Dict[str, str]] = None,
             cookies: Optional[List[Dict[str, str]]] = None,
             max_timeout_ms: int = 120000) -> Dict[str, Any]:
    """Call FlareSolverr once and return the full solution dict."""
    payload = {
        "cmd": "request.get",
        "url": url,
        "maxTimeout": max_timeout_ms,
        "returnOnlyCookies": False,
    }
    if headers:
        payload["headers"] = headers
    if cookies:
        payload["cookies"] = cookies

    print(f"  ▸ FlareSolverr: {url[:80]}")
    try:
        r = requests.post(FLARESOLVERR, json=payload,
                          timeout=max_timeout_ms / 1000 + 30)
        r.raise_for_status()
        data = r.json()
    except Exception as exc:
        raise RuntimeError(f"FlareSolverr RPC failed: {exc}") from exc

    if data.get("status") != "ok":
        raise RuntimeError(f"FlareSolverr challenge failed: {data.get('message')}")
    return data["solution"]


def build_curl_session(solution: Dict[str, Any], domain: str) -> cffi_requests.Session:
    """Create a curl_cffi session seeded with FlareSolverr's cookies + UA."""
    s = cffi_requests.Session(impersonate="chrome131")
    for c in solution.get("cookies", []):
        s.cookies.set(c["name"], c["value"],
                      domain=c.get("domain", domain),
                      path=c.get("path", "/"))
    ua = solution.get("userAgent")
    if ua:
        s.headers["User-Agent"] = ua
    return s


# ─── Flicks sessions HTML parser (adapts Cineworld's parser) ─────────────
class SessionsHTMLParser(HTMLParser):
    """Parses Flicks session fragments — same markup as Cineworld scraper."""
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.cinemas: List[Dict[str, Any]] = []
        self._in_article = False
        self._article_depth = 0
        self._current_cinema: Optional[Dict[str, Any]] = None
        self._in_h4 = self._in_address = False
        self._in_session_link = self._in_time_span = False
        self._in_label_span = self._in_label_inner = False
        self._current_session: Optional[Dict[str, Any]] = None
        self._text_buf: List[str] = []

    def handle_starttag(self, tag, attrs):
        a = {k: (v or "") for k, v in attrs}
        cls = a.get("class", "")
        if tag == "article" and "timetable__article" in cls:
            self._in_article = True
            self._article_depth = 1
            self._current_cinema = {"name": "", "slug": "", "flicks_url": "",
                                    "address": "", "sessions": []}
            return
        if not self._in_article or self._current_cinema is None:
            return
        if tag == "article":
            self._article_depth += 1
        if tag == "a" and not self._current_cinema["flicks_url"]:
            href = a.get("href", "")
            if href.startswith("/cinema/"):
                self._current_cinema["flicks_url"] = FLICKS_BASE + href
                self._current_cinema["slug"] = href.strip("/").split("/")[-1]
        if tag == "h4":
            self._in_h4 = True; self._text_buf = []
        elif tag == "small" and "cinema-address" in cls:
            self._in_address = True; self._text_buf = []
        elif tag == "a" and "times-calendar-times__button" in cls:
            self._in_session_link = True
            label = a.get("data-optlabel", "")
            t24 = ""
            m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)$", label)
            if m: t24 = m.group(1)[:5]
            self._current_session = {"booking_url": a.get("href", ""),
                                     "time_display": "", "time_24h": t24, "formats": []}
        elif self._in_session_link and tag == "span":
            if "times-calendar-times__el__time" in cls:
                self._in_time_span = True; self._text_buf = []
            elif "times-calendar-times__el__label" in cls:
                self._in_label_span = True
            elif self._in_label_span:
                self._in_label_inner = True; self._text_buf = []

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
        elif tag == "span" and self._in_label_inner:
            v = "".join(self._text_buf).strip()
            if v and self._current_session is not None:
                self._current_session["formats"].append(v)
            self._in_label_inner = False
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
        if self._in_h4 or self._in_address or self._in_time_span or self._in_label_inner:
            self._text_buf.append(data)


# ─── Flicks fast HTTP (via bootstrapped curl_cffi session) ──────────────
def flicks_get(url: str, headers: Optional[Dict[str, str]] = None,
               geo_region: Optional[str] = None) -> str:
    assert FLICKS_SESSION is not None
    h = {"Accept": "*/*", "Referer": f"{FLICKS_BASE}/"}
    if headers:
        h.update(headers)
    if geo_region:
        geo_val = json.dumps({"gps": None, "region": geo_region, "choice": "region"},
                             separators=(",", ":"))
        FLICKS_SESSION.cookies.set("geo", geo_val, domain=".flicks.co.uk")
    r = FLICKS_SESSION.get(url, headers=h, timeout=25)
    r.raise_for_status()
    return r.text


# ─── Step 1: discover Indian movies on Flicks ───────────────────────────
def discover_indian_movies() -> List[Dict[str, str]]:
    """Paginate the Bollywood genre page → [(slug, title), …]."""
    queue = [FLICKS_GENRE]
    visited: Set[str] = set()
    movies: Dict[str, Dict[str, str]] = {}

    while queue and len(visited) < FLICKS_MAX_PAGES:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre page {len(visited)}/{FLICKS_MAX_PAGES}: {url}")
        try:
            html = flicks_get(url)
        except Exception as exc:
            print(f"  ✗ genre page failed: {exc}")
            continue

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

        # pagination
        for a in soup.select('a[href*="page="]'):
            nxt = urljoin(FLICKS_BASE, a["href"])
            if nxt not in visited and nxt not in queue:
                queue.append(nxt)

        time.sleep(FLICKS_DELAY)

    print(f"  ✓ {len(movies)} Indian movie(s) discovered")
    return list(movies.values())


# ─── Step 2: extract Vue film IDs from Flicks regional sessions ────────
def fetch_vue_film_ids_for_movie(movie: Dict[str, str]) -> List[Tuple[str, str]]:
    """Returns [(film_id, movie_title), …] — empty if no Vue URLs found."""
    slug = movie["slug"]
    title = movie["title"]
    for region in REGIONS_TO_TRY:
        try:
            html = flicks_get(
                f"{FLICKS_BASE}/movie/sessions/{slug}/{TARGET_DATE}/region/",
                headers={"is-ajax-call": "yes",
                         "Referer": f"{FLICKS_BASE}/movie/{slug}/"},
                geo_region=region,
            )
            parser = SessionsHTMLParser()
            parser.feed(html)
            found: Set[str] = set()
            for cinema in parser.cinemas:
                for sess in cinema["sessions"]:
                    m = VUE_ID_PAT.search(sess.get("booking_url", ""))
                    if m:
                        found.add(m.group(1))
            if found:
                print(f"  ✓ {title[:38]:<38s} → {', '.join(sorted(found))}  [{region}]")
                return [(fid, title) for fid in sorted(found)]
        except Exception:
            continue
    print(f"  · {title[:38]:<38s} → no Vue URLs on {TARGET_DATE}")
    return []


def collect_vue_film_ids(movies: List[Dict[str, str]]) -> Dict[str, str]:
    """Runs Flicks-session lookup in parallel. Returns {film_id: title}."""
    print(f"\n▸ Extracting Vue film IDs from Flicks regional sessions …")
    film_id_to_title: Dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = {pool.submit(fetch_vue_film_ids_for_movie, m): m for m in movies}
        for fut in as_completed(futures):
            try:
                for fid, title in fut.result():
                    film_id_to_title.setdefault(fid, title)
            except Exception:
                pass
    return film_id_to_title


# ─── Vue cinema directory (reuses your working fix) ─────────────────────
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
            result = data.get("result") or []
            flat = []
            for item in result:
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

    # HTML scrape fallback
    print("  · falling back to /cinemas HTML scrape")
    r = VUE_SESSION.get("https://www.myvue.com/cinemas",
                        headers={**VUE_HEADERS, "Accept": "text/html,*/*"},
                        timeout=30)
    pairs = list(dict.fromkeys(re.findall(r"/cinema/([a-z0-9-]+)/(\d{3,5})", r.text)))
    return [{"cinemaId": cid,
             "name": "Vue " + " ".join(w.capitalize() for w in slug.split("-"))}
            for slug, cid in pairs]


# ─── Vue sessions & seats ───────────────────────────────────────────────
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
    global FLICKS_SESSION, VUE_SESSION

    print(f"▸ Vue UK — all Indian movies — {TARGET_DATE}")
    t_start = time.time()

    # ─── 1. Bootstrap Flicks via FlareSolverr ───────────────────────────
    print("\n▸ bootstrapping Flicks …")
    flicks_solution = fs_solve(FLICKS_GENRE)
    FLICKS_SESSION = build_curl_session(flicks_solution, ".flicks.co.uk")
    print(f"  ✓ Flicks session ({len(flicks_solution.get('cookies', []))} cookies)")

    # ─── 2. Discover Indian movies ──────────────────────────────────────
    movies = discover_indian_movies()
    if not movies:
        print("✗ no Indian movies discovered on Flicks")
        return 1

    # ─── 3. Extract Vue film IDs ────────────────────────────────────────
    film_id_to_title = collect_vue_film_ids(movies)
    if not film_id_to_title:
        print(f"\n✗ no Vue film IDs found on Flicks for {TARGET_DATE}")
        print("  → The movies may not be showing at Vue on this date,")
        print("    or Flicks hasn't listed Vue sessions yet.")
        return 1

    print(f"\n▸ {len(film_id_to_title)} Vue film ID(s) to scrape:")
    for fid, title in sorted(film_id_to_title.items()):
        print(f"    {fid}  →  {title}")

    # ─── 4. Bootstrap Vue via FlareSolverr ──────────────────────────────
    print("\n▸ bootstrapping Vue …")
    vue_solution = fs_solve("https://www.myvue.com/")
    VUE_SESSION = build_curl_session(vue_solution, ".myvue.com")
    print(f"  ✓ Vue session ({len(vue_solution.get('cookies', []))} cookies)")

    # ─── 5. Full Vue cinema directory ───────────────────────────────────
    print("\n▸ fetching Vue cinema directory …")
    cinemas = fetch_all_cinemas()
    print(f"  {len(cinemas)} Vue cinemas")

    # ─── 6. Sessions for every (film, cinema) ───────────────────────────
    print(f"\n▸ fetching {TARGET_DATE} sessions across all films × cinemas …")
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
                print(f"  ✗ {fid} @ {cname}: {exc}")

    print(f"  {len(all_sessions)} session(s) on {TARGET_DATE}")
    if not all_sessions:
        print("No sessions — nothing to do.")
        return 0

    # ─── 7. Seat maps ───────────────────────────────────────────────────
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
            except Exception as exc:
                failed += 1
                if failed <= 5:
                    s = futures[fut]
                    print(f"  ✗ seat {s['cinemaId']}/{s['sessionId']}: {exc}")
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({failed} failed)")

    # ─── 8. Aggregate per film ──────────────────────────────────────────
    by_film: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0,
                 "venues": set()}
    )
    for r in seat_results:
        sess = r["session"]
        total, sold = parse_seat_totals(r["seats"])
        if total == 0:
            continue
        price = float(re.sub(r"[^0-9.]", "", sess.get("formattedPrice", "0")) or 0)
        d = by_film[sess["filmId"]]
        d["shows"] += 1
        d["tickets"] += sold
        d["capacity"] += total
        d["gross"] += sold * price
        d["venues"].add(sess["cinemaId"])

    # ─── 9. Summary table ──────────────────────────────────────────────
    print("\n" + "═" * 100)
    print(f"  VUE UK — INDIAN MOVIES — {TARGET_DATE}")
    print("═" * 100)
    print(f"  {'Film':<34s} {'Shows':>6s} {'Venues':>7s} {'Tickets':>8s} "
          f"{'Capacity':>10s} {'Occ%':>7s} {'Gross':>9s}")
    print("  " + "─" * 96)

    total_shows = total_tickets = total_capacity = 0
    total_gross = 0.0
    all_venues: Set[str] = set()

    for fid in sorted(by_film, key=lambda x: film_id_to_title.get(x, x)):
        d = by_film[fid]
        occ = (d["tickets"] / d["capacity"] * 100) if d["capacity"] else 0.0
        title = film_id_to_title.get(fid, fid)
        print(f"  {title[:34]:<34s} {d['shows']:>6d} {len(d['venues']):>7d} "
              f"{d['tickets']:>8,d} {d['capacity']:>10,d} {occ:>6.1f}% "
              f"£{d['gross']:>8,.0f}")
        total_shows += d["shows"]
        total_tickets += d["tickets"]
        total_capacity += d["capacity"]
        total_gross += d["gross"]
        all_venues.update(d["venues"])

    print("  " + "─" * 96)
    total_occ = (total_tickets / total_capacity * 100) if total_capacity else 0.0
    print(f"  {'TOTAL':<34s} {total_shows:>6d} {len(all_venues):>7d} "
          f"{total_tickets:>8,d} {total_capacity:>10,d} {total_occ:>6.1f}% "
          f"£{total_gross:>8,.0f}")
    print("═" * 100)

    # ─── 10. Per-venue breakdown per film ──────────────────────────────
    for fid in sorted(by_film, key=lambda x: film_id_to_title.get(x, x)):
        title = film_id_to_title.get(fid, fid)
        print(f"\n▸ {title} — per-venue breakdown ({TARGET_DATE}):")
        print(f"  {'Venue':<44s} {'Shows':>6s} {'Sold':>6s} {'Total':>6s} {'Occ%':>7s}")
        print("  " + "─" * 74)
        venue_stats: Dict[str, Dict[str, int]] = defaultdict(
            lambda: {"shows": 0, "sold": 0, "total": 0}
        )
        for r in seat_results:
            if r["session"]["filmId"] != fid:
                continue
            cname = r["session"]["cinemaName"]
            t, s = parse_seat_totals(r["seats"])
            venue_stats[cname]["shows"] += 1
            venue_stats[cname]["sold"] += s
            venue_stats[cname]["total"] += t
        for cname in sorted(venue_stats):
            v = venue_stats[cname]
            occ = (v["sold"] / v["total"] * 100) if v["total"] else 0.0
            print(f"  {cname:<44s} {v['shows']:>6d} {v['sold']:>6d} "
                  f"{v['total']:>6d} {occ:>6.1f}%")

    elapsed = time.time() - t_start
    print(f"\n  Total time  : {elapsed:.1f}s")
    print(f"  Failed seats: {failed}")

    # ─── 11. JSON output ──────────────────────────────────────────────
    out = {
        "date": TARGET_DATE,
        "films": {
            fid: {
                "title": film_id_to_title.get(fid, fid),
                "shows": by_film[fid]["shows"],
                "tickets": by_film[fid]["tickets"],
                "capacity": by_film[fid]["capacity"],
                "gross": round(by_film[fid]["gross"], 2),
                "venues": len(by_film[fid]["venues"]),
            } for fid in by_film
        },
        "per_film_venue": {},
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": failed,
        "elapsed_seconds": round(elapsed, 1),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    for fid in by_film:
        vs: Dict[str, Dict[str, int]] = defaultdict(
            lambda: {"shows": 0, "sold": 0, "total": 0}
        )
        for r in seat_results:
            if r["session"]["filmId"] != fid:
                continue
            cname = r["session"]["cinemaName"]
            t, s = parse_seat_totals(r["seats"])
            vs[cname]["shows"] += 1
            vs[cname]["sold"] += s
            vs[cname]["total"] += t
        out["per_film_venue"][fid] = dict(vs)

    fname = f"vue_indian_{TARGET_DATE}.json"
    with open(fname, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(f"  → {fname} written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
