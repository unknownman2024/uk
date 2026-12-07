#!/usr/bin/env python3
"""
Vue UK — All Indian Movies for 2026-12-07

Pipeline:
  1. Use FlareSolverr to fetch Flicks' Bollywood & Indian Cinema genre page
     and each movie page (bypassing Cloudflare on Flicks too).
  2. Extract every movie slug + any Vue booking URLs from the movie page.
  3. Parse the Vue film ID (HO…) from those booking URLs.
  4. For each film ID, run the Vue API pipeline (all cinemas → all sessions
     on 2026-12-07 → seat maps) and emit a per‑movie + per‑venue report.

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
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
TARGET_DATE = "2026-12-07"          # day to report
FLICKS_GENRE_URL = "https://www.flicks.co.uk/genre/bollywood-indian-cinema/"
FLICKS_BASE = "https://www.flicks.co.uk"
BASE_API = "https://www.myvue.com/api/microservice"
FLARESOLVERR_URL = "http://localhost:8191/v1"

MAX_WORKERS = 8                     # Vue API concurrency
FLICKS_MAX_PAGES = 5                # genre pagination
FLICKS_DELAY = 1.5                  # polite delay between Flicks pages

COMMON_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-GB,en;q=0.9",
    "Origin": "https://www.myvue.com",
    "Referer": "https://www.myvue.com/",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}

VUE_FILM_ID_RE = re.compile(r"/book-tickets/summary/\d+/(HO\d+)/\d+")
SESSION = None                      # global curl_cffi session (Vue)
FLICKS_SESSION = None               # global curl_cffi session (Flicks)


# ─── FlareSolverr helpers ─────────────────────────────────────────────────
def solve_challenge(target_url: str, max_timeout_ms: int = 120000) -> Dict[str, Any]:
    """Ask FlareSolverr to GET a URL, solve the challenge, return solution."""
    payload = {
        "cmd": "request.get",
        "url": target_url,
        "maxTimeout": max_timeout_ms,
        "returnOnlyCookies": False,
    }
    print(f"  ▸ FlareSolverr solving: {target_url}")
    try:
        resp = requests.post(
            FLARESOLVERR_URL,
            json=payload,
            timeout=max_timeout_ms / 1000 + 30,
        )
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        raise RuntimeError(f"FlareSolverr RPC failed: {exc}") from exc

    if data.get("status") != "ok":
        raise RuntimeError(f"FlareSolverr challenge failed: {data.get('message')}")
    return data["solution"]


def build_curl_session(solution: Dict[str, Any], domain: str) -> cffi_requests.Session:
    """Create a curl_cffi session seeded with FlareSolverr cookies + UA."""
    s = cffi_requests.Session(impersonate="chrome131")
    for c in solution.get("cookies", []):
        s.cookies.set(
            c["name"],
            c["value"],
            domain=c.get("domain", domain),
            path=c.get("path", "/"),
        )
    ua = solution.get("userAgent")
    if ua:
        s.headers["User-Agent"] = ua
    return s


# ─── Flicks scraping ──────────────────────────────────────────────────────
def fetch_flicks_page(url: str) -> str:
    """GET a Flicks page through FlareSolverr (returns HTML string)."""
    solution = solve_challenge(url)
    html = solution.get("response", "")
    if not html:
        raise RuntimeError(f"FlareSolverr returned no HTML for {url}")
    return html


def extract_movie_links(html: str) -> List[Dict[str, str]]:
    """Find all /movie/<slug>/ links on a genre page."""
    soup = BeautifulSoup(html, "html.parser")
    out: Dict[str, Dict[str, str]] = {}
    for a in soup.select("a[href]"):
        href = urljoin(FLICKS_BASE, a["href"].strip())
        parsed = urlparse(href)
        if not parsed.hostname or not parsed.hostname.endswith("flicks.co.uk"):
            continue
        m = re.match(r"^/movie/([a-z0-9][a-z0-9-]{0,160})/?$", parsed.path, re.I)
        if not m:
            continue
        slug = m.group(1).lower()
        if slug in {"coming-soon", "in-cinemas", "now-showing"}:
            continue
        title = " ".join(a.get_text(" ", strip=True).split()) or slug.replace("-", " ").title()
        out.setdefault(slug, {
            "slug": slug,
            "title": title[:120],
            "url": f"{FLICKS_BASE}/movie/{slug}/",
        })
    return list(out.values())


def extract_vue_booking_urls(movie_html: str, movie_url: str) -> List[str]:
    """Pull Vue booking URLs from a movie page HTML."""
    soup = BeautifulSoup(movie_html, "html.parser")
    vue_urls: List[str] = []
    seen: Set[str] = set()
    for a in soup.select("a[href]"):
        href = urljoin(movie_url, a["href"].strip())
        if "myvue.com" in href and href not in seen:
            seen.add(href)
            vue_urls.append(href)
    # Also look for raw myvue URLs embedded in scripts
    for m in re.finditer(r'https?://[^"\'\s]*myvue\.com/book-tickets/summary/\d+/HO\d+/\d+', movie_html):
        if m.group(0) not in seen:
            seen.add(m.group(0))
            vue_urls.append(m.group(0))
    return vue_urls


def discover_indian_movies() -> List[Dict[str, Any]]:
    """
    Paginate the Bollywood genre page, then visit each movie page
    to collect any Vue booking URLs and extract the film ID.
    """
    queue = [FLICKS_GENRE_URL]
    visited: Set[str] = set()
    movies: Dict[str, Dict[str, Any]] = {}

    while queue and len(visited) < FLICKS_MAX_PAGES:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)
        print(f"▸ Flicks genre page {len(visited)}/{FLICKS_MAX_PAGES}: {url}")
        try:
            html = fetch_flicks_page(url)
        except Exception as exc:
            print(f"  ✗ genre page failed: {exc}")
            continue

        page_movies = extract_movie_links(html)
        for m in page_movies:
            movies.setdefault(m["slug"], m)

        # pagination
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.select('a[href*="page="]'):
            nxt = urljoin(FLICKS_BASE, a["href"])
            if nxt not in visited and nxt not in queue:
                queue.append(nxt)

        time.sleep(FLICKS_DELAY)

    print(f"  ✓ {len(movies)} unique Indian movie page(s) found")

    # now visit each movie page to find Vue booking URLs
    enriched: List[Dict[str, Any]] = []
    for slug, m in movies.items():
        try:
            html = fetch_flicks_page(m["url"])
            vue_urls = extract_vue_booking_urls(html, m["url"])
            film_ids = sorted({
                mm.group(1) for u in vue_urls for mm in [VUE_FILM_ID_RE.search(u)] if mm
            })
            enriched.append({**m, "vue_urls": vue_urls, "film_ids": film_ids})
            if film_ids:
                print(f"    ✓ {m['title'][:40]:<40s} → {', '.join(film_ids)}")
            else:
                print(f"    · {m['title'][:40]:<40s} → no Vue URLs")
        except Exception as exc:
            print(f"    ✗ {slug}: {exc}")
        time.sleep(FLICKS_DELAY)

    return enriched


# ─── Vue cinema directory (same as your working version) ──────────────────
def normalize_cinema(c: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(c, dict):
        return None
    cid = c.get("cinemaId") or c.get("id") or c.get("siteId") or c.get("venueId")
    if cid is None:
        return None
    return {
        "cinemaId": str(cid),
        "name": c.get("name") or c.get("cinemaName") or f"Vue {cid}",
    }


def api_get(path: str, **kwargs) -> Dict[str, Any]:
    assert SESSION is not None
    resp = SESSION.get(
        f"{BASE_API}{path}",
        headers=COMMON_HEADERS,
        timeout=20,
        **kwargs,
    )
    resp.raise_for_status()
    return resp.json()


def fetch_all_cinemas() -> List[Dict[str, Any]]:
    """Try paginated API first, fall back to HTML scrape."""
    for url in [
        "/showings/cinemas?country=GB&pageSize=500",
        "/showings/cinemas?country=GB",
    ]:
        try:
            data = api_get(url)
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

    print("  · falling back to HTML scrape of /cinemas")
    resp = SESSION.get(
        "https://www.myvue.com/cinemas",
        headers={**COMMON_HEADERS, "Accept": "text/html,*/*"},
        timeout=30,
    )
    resp.raise_for_status()
    pairs = list(dict.fromkeys(re.findall(r"/cinema/([a-z0-9-]+)/(\d{3,5})", resp.text)))
    return [
        {"cinemaId": cid, "name": "Vue " + " ".join(w.capitalize() for w in slug.split("-"))}
        for slug, cid in pairs
    ]


# ─── Vue sessions & seat maps ────────────────────────────────────────────
def fetch_sessions(cinema: Dict[str, Any], film_id: str) -> List[Dict[str, Any]]:
    cinema_id = cinema["cinemaId"]
    data = api_get(
        f"/showings/cinemas/{cinema_id}/films"
        f"?filmId={film_id}&includesSession=true"
    )
    sessions: List[Dict[str, Any]] = []
    for film in data.get("result", []):
        for group in film.get("showingGroups", []):
            date = (group.get("date") or "")[:10]
            if date != TARGET_DATE:
                continue
            for s in group.get("sessions", []):
                sessions.append({
                    "cinemaId": cinema_id,
                    "cinemaName": cinema["name"],
                    "filmId": film_id,
                    "sessionId": s["sessionId"],
                    "date": date,
                    "time": (s.get("sessionDateTime") or "")[11:16],
                    "formattedPrice": s.get("formattedPrice", "0"),
                })
    return sessions


def fetch_seat_stats(sess: Dict[str, Any]) -> Dict[str, Any]:
    data = api_get(f"/booking/Session/{sess['cinemaId']}/{sess['sessionId']}/seats")
    return {"session": sess, "seats": data.get("result", {})}


def parse_seat_totals(seat_result: Dict[str, Any]) -> Tuple[int, int]:
    total = sold = 0
    for row in seat_result.get("seatRows", []) or []:
        for col in row.get("columns", []) or []:
            if not col or not isinstance(col.get("seatStatus"), int):
                continue
            if col["seatStatus"] == 3:
                continue
            total += 1
            if col["seatStatus"] == 1:
                sold += 1
    return total, sold


# ─── main pipeline ───────────────────────────────────────────────────────
def main() -> int:
    global SESSION

    print(f"▸ Vue UK — all Indian movies — {TARGET_DATE}")
    t_start = time.time()

    # ─── 1. discover Indian movies on Flicks → Vue film IDs ─────────────
    indian = discover_indian_movies()
    with_film_ids = [m for m in indian if m["film_ids"]]
    if not with_film_ids:
        print("✗ no Indian movies with Vue film IDs found — aborting")
        return 1

    film_id_to_title: Dict[str, str] = {}
    for m in with_film_ids:
        for fid in m["film_ids"]:
            film_id_to_title.setdefault(fid, m["title"])

    print(f"\n▸ {len(film_id_to_title)} Vue film ID(s) to process:")
    for fid, title in sorted(film_id_to_title.items()):
        print(f"    {fid}  →  {title}")

    # ─── 2. init Vue session via FlareSolverr ────────────────────────────
    print("\n▸ initialising Vue session …")
    vue_solution = solve_challenge("https://www.myvue.com/")
    SESSION = build_curl_session(vue_solution, ".myvue.com")
    print(f"  ✓ Vue session ready ({len(vue_solution.get('cookies', []))} cookies)")

    # ─── 3. full cinema directory ────────────────────────────────────────
    print("▸ fetching full cinema directory …")
    cinemas = fetch_all_cinemas()
    print(f"  {len(cinemas)} cinemas")

    # ─── 4. sessions for every film × every cinema ─────────────────────
    print(f"\n▸ fetching {TARGET_DATE} sessions for all films …")
    all_sessions: List[Dict[str, Any]] = []
    per_film_counts: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))

    tasks = [(c, fid) for c in cinemas for fid in film_id_to_title]
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_sessions, c, fid): (c, fid) for c, fid in tasks}
        for fut in as_completed(futures):
            c, fid = futures[fut]
            try:
                sess = fut.result()
                all_sessions.extend(sess)
                for s in sess:
                    per_film_counts[fid][s["cinemaName"]] += 1
            except Exception as exc:
                print(f"  ✗ {fid} @ {c['name']}: {exc}")

    print(f"  {len(all_sessions)} session(s) on {TARGET_DATE}")
    if not all_sessions:
        print("No sessions found — nothing to do.")
        return 0

    # ─── 5. seat maps ───────────────────────────────────────────────────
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
                if failed <= 10:
                    print(f"  ✗ seat {futures[fut]['cinemaId']}/{futures[fut]['sessionId']}: {exc}")
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({failed} failed)")

    # ─── 6. aggregate per film ──────────────────────────────────────────
    print("\n" + "═" * 100)
    print(f"  VUE UK — INDIAN MOVIES — {TARGET_DATE}")
    print("═" * 100)
    print(f"  {'Film':<36s} {'Shows':>6s} {'Venues':>7s} {'Tickets':>8s} "
          f"{'Capacity':>10s} {'Occ%':>7s} {'Gross':>9s}")
    print("  " + "─" * 96)

    by_film: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0,
                 "venues": set()}
    )
    for r in seat_results:
        sess = r["session"]
        fid = sess["filmId"]
        total, sold = parse_seat_totals(r["seats"])
        if total == 0:
            continue
        price = float(re.sub(r"[^0-9.]", "", sess.get("formattedPrice", "0")) or 0)
        d = by_film[fid]
        d["shows"] += 1
        d["tickets"] += sold
        d["capacity"] += total
        d["gross"] += sold * price
        d["venues"].add(sess["cinemaId"])

    total_shows = total_tickets = total_capacity = 0
    total_gross = 0.0
    all_venues = set()
    for fid in sorted(by_film, key=lambda x: film_id_to_title.get(x, x)):
        d = by_film[fid]
        occ = (d["tickets"] / d["capacity"] * 100) if d["capacity"] else 0.0
        title = film_id_to_title.get(fid, fid)
        print(f"  {title[:36]:<36s} {d['shows']:>6d} {len(d['venues']):>7d} "
              f"{d['tickets']:>8,d} {d['capacity']:>10,d} {occ:>6.1f}% "
              f"£{d['gross']:>8,.0f}")
        total_shows += d["shows"]
        total_tickets += d["tickets"]
        total_capacity += d["capacity"]
        total_gross += d["gross"]
        all_venues.update(d["venues"])

    print("  " + "─" * 96)
    total_occ = (total_tickets / total_capacity * 100) if total_capacity else 0.0
    print(f"  {'TOTAL':<36s} {total_shows:>6d} {len(all_venues):>7d} "
          f"{total_tickets:>8,d} {total_capacity:>10,d} {total_occ:>6.1f}% "
          f"£{total_gross:>8,.0f}")
    print("═" * 100)

    # ─── 7. per-venue breakdown per film ────────────────────────────────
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
    print(f"\n  Total time : {elapsed:.1f}s")
    print(f"  Failed seats: {failed}")

    # ─── 8. JSON output ─────────────────────────────────────────────────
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
            }
            for fid in by_film
        },
        "per_film_venue": {
            fid: {
                cname: {"shows": v["shows"], "sold": v["sold"], "total": v["total"]}
                for cname, v in venue_stats.items()
            }
            for fid in by_film
            for venue_stats in [defaultdict(lambda: {"shows": 0, "sold": 0, "total": 0})]
            # note: this comprehension reuses venue_stats per fid — see note below
        },
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": failed,
        "elapsed_seconds": round(elapsed, 1),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    # Build per_film_venue cleanly (the comprehension above is illustrative)
    out["per_film_venue"] = {}
    for fid in by_film:
        vs: Dict[str, Dict[str, int]] = defaultdict(lambda: {"shows": 0, "sold": 0, "total": 0})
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
