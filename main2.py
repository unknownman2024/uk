#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)

Fixes:
  • Normalizes cinema dicts from both response shapes
    (nested .cinemas vs flat array with "id" instead of "cinemaId").
  • Tries pagination params (pageSize/limit/size) to get past the
    default 19-cinema pagination from ?country=GB.
  • Falls back to HTML scraping of /cinemas and alternate endpoints.
  • Logs the actual keys of the first cinema so shape is visible.
"""

import json
import re
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

import requests
from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
FILM_ID = "HO00021059"
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"
FLARESOLVERR_URL = "http://localhost:8191/v1"
MAX_WORKERS = 8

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

SESSION: Optional[cffi_requests.Session] = None


# ─── FlareSolverr ────────────────────────────────────────────────────────
def solve_challenge_via_flaresolverr(target_url="https://www.myvue.com/",
                                      max_timeout_ms=120000) -> Dict[str, Any]:
    payload = {"cmd": "request.get", "url": target_url,
               "maxTimeout": max_timeout_ms, "returnOnlyCookies": False}
    print(f"▸ asking FlareSolverr to solve challenge on {target_url} …")
    try:
        resp = requests.post(FLARESOLVERR_URL, json=payload,
                             timeout=max_timeout_ms / 1000 + 30)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        raise RuntimeError(f"FlareSolverr RPC failed: {exc}") from exc
    if data.get("status") != "ok":
        raise RuntimeError(f"FlareSolverr could not solve challenge: {data.get('message')}")
    solution = data["solution"]
    print(f"  ✓ challenge solved ({len(solution.get('cookies', []))} cookies)")
    return solution


def build_session_from_flaresolverr(solution):
    global SESSION
    SESSION = cffi_requests.Session(impersonate="chrome131")
    for c in solution.get("cookies", []):
        SESSION.cookies.set(c["name"], c["value"],
                            domain=c.get("domain", ".myvue.com"),
                            path=c.get("path", "/"))
    ua = solution.get("userAgent")
    if ua:
        SESSION.headers["User-Agent"] = ua
    print(f"  ✓ session seeded with {len(solution.get('cookies', []))} cookies")


# ─── API wrapper ─────────────────────────────────────────────────────────
def api_get(path: str, **kwargs) -> Dict[str, Any]:
    assert SESSION is not None
    resp = SESSION.get(f"{BASE_API}{path}", headers=COMMON_HEADERS,
                       timeout=20, **kwargs)
    resp.raise_for_status()
    return resp.json()


# ─── cinema normalization ────────────────────────────────────────────────
def normalize_cinema(c: Any) -> Optional[Dict[str, Any]]:
    """Turn any cinema-ish dict into {cinemaId, name, slug?}."""
    if not isinstance(c, dict):
        return None
    cid = (c.get("cinemaId") or c.get("id") or c.get("siteId")
           or c.get("venueId") or c.get("CinemaId") or c.get("ID"))
    if cid is None:
        return None
    name = (c.get("name") or c.get("cinemaName") or c.get("Name")
            or c.get("title") or f"Vue {cid}")
    return {
        "cinemaId": str(cid),
        "name": str(name),
        "slug": c.get("slug") or c.get("cinemaSlug") or "",
    }


def extract_cinemas_from_response(data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Handles BOTH shapes:
      {result: [{cinemas: [...]}]}   ← with filmId
      {result: [{id: ..., name: ...}, ...]}  ← without filmId
    """
    result = data.get("result") or []
    if not isinstance(result, list):
        return []

    flat: List[Dict[str, Any]] = []
    for item in result:
        if not isinstance(item, dict):
            continue
        if "cinemas" in item and isinstance(item["cinemas"], list):
            flat.extend(item["cinemas"])
        else:
            flat.append(item)

    return [n for n in (normalize_cinema(c) for c in flat) if n]


# ─── strategies to get the full cinema list ──────────────────────────────
def _try_api_url(path: str) -> List[Dict[str, Any]]:
    try:
        data = api_get(path)
    except Exception as exc:
        print(f"  · {path} failed: {exc}")
        return []
    cinemas = extract_cinemas_from_response(data)
    if cinemas:
        print(f"  · {path} → {len(cinemas)} cinema(s)")
        print(f"    sample keys: {list(cinemas[0].keys())}")
    return cinemas


def strategy_paginated_api() -> List[Dict[str, Any]]:
    """Try ?country=GB with pagination params — the plain call gave only 19."""
    urls = [
        "/showings/cinemas?country=GB&pageSize=500",
        "/showings/cinemas?country=GB&pageSize=200",
        "/showings/cinemas?country=GB&limit=500",
        "/showings/cinemas?country=GB&size=500",
        "/showings/cinemas?country=GB&perPage=500",
        "/showings/cinemas?country=GB&all=true",
        "/showings/cinemas?country=GB",
    ]
    best: List[Dict[str, Any]] = []
    for url in urls:
        result = _try_api_url(url)
        if len(result) > len(best):
            best = result
        if len(result) >= 80:
            return result
    return best


def strategy_alternate_endpoints() -> List[Dict[str, Any]]:
    """Try other plausible cinema-listing endpoints."""
    paths = [
        "/cinemas?country=GB", "/cinemas", "/cinemas/list?country=GB",
        "/cinemas/all?country=GB", "/sites?country=GB", "/sites",
    ]
    best: List[Dict[str, Any]] = []
    for path in paths:
        result = _try_api_url(path)
        if len(result) > len(best):
            best = result
        if len(result) >= 80:
            return result
    return best


def strategy_html_scrape() -> List[Dict[str, Any]]:
    """Fallback: parse /cinemas page for cinema IDs or slug/id pairs."""
    print("  · fetching https://www.myvue.com/cinemas HTML …")
    try:
        resp = SESSION.get("https://www.myvue.com/cinemas",
                           headers={**COMMON_HEADERS, "Accept": "text/html,*/*"},
                           timeout=30)
        resp.raise_for_status()
        html = resp.text
    except Exception as exc:
        print(f"  ✗ HTML fetch failed: {exc}")
        return []

    # Strategy A: /cinema/{slug}/{id}
    pairs = list(dict.fromkeys(
        re.findall(r'/cinema/([a-z0-9-]+)/(\d{3,5})', html)
    ))
    if len(pairs) >= 20:
        print(f"  ✓ {len(pairs)} slug/id pairs from links")
        return [{"cinemaId": cid, "slug": slug,
                 "name": "Vue " + " ".join(w.capitalize() for w in slug.split("-"))}
                for slug, cid in pairs]

    # Strategy B: embedded JSON "cinemaId":12345
    ids = list(dict.fromkeys(
        re.findall(r'"cinemaId"\s*:\s*"?(\d{3,5})"?', html)
    ))
    if len(ids) >= 20:
        print(f"  ✓ {len(ids)} cinemaIds from embedded JSON")
        return [{"cinemaId": cid, "name": f"Vue {cid}", "slug": ""} for cid in ids]

    # Strategy C: slugs only — fetch each page to resolve ID
    slugs = list(dict.fromkeys(
        re.findall(r'href="/cinema/([a-z0-9-]+)"', html)
    ))
    if len(slugs) >= 20:
        print(f"  · {len(slugs)} slugs — resolving IDs via per-page fetch …")

        def _resolve(slug):
            try:
                r = SESSION.get(f"https://www.myvue.com/cinema/{slug}",
                                headers=COMMON_HEADERS, timeout=15)
                m = re.search(r'"cinemaId"\s*:\s*"?(\d{3,5})"?', r.text)
                if m:
                    return {"cinemaId": m.group(1), "slug": slug,
                            "name": "Vue " + " ".join(w.capitalize() for w in slug.split("-"))}
            except Exception:
                pass
            return None

        out = []
        with ThreadPoolExecutor(max_workers=10) as pool:
            for r in pool.map(_resolve, slugs):
                if r:
                    out.append(r)
        print(f"  ✓ resolved {len(out)}/{len(slugs)} cinema IDs")
        return out

    print(f"  ⚠ HTML: {len(pairs)} pairs / {len(ids)} ids / {len(slugs)} slugs")
    return []


def strategy_wide_release_film() -> List[Dict[str, Any]]:
    """Last resort: get cinemas showing some film — filmId returns cinemaId-keyed."""
    # First try King itself; if that returns <20, we already know it's not useful.
    try:
        data = api_get(f"/showings/cinemas?filmId={FILM_ID}")
        cinemas = extract_cinemas_from_response(data)
        if cinemas:
            print(f"  · filmId={FILM_ID} → {len(cinemas)} cinemas")
            return cinemas
    except Exception as exc:
        print(f"  ✗ wide-release fallback failed: {exc}")
    return []


def fetch_all_cinemas() -> List[Dict[str, Any]]:
    strategies = [
        ("paginated API", strategy_paginated_api),
        ("alternate endpoints", strategy_alternate_endpoints),
        ("HTML scrape", strategy_html_scrape),
        ("wide-release film", strategy_wide_release_film),
    ]
    best: List[Dict[str, Any]] = []
    for label, fn in strategies:
        print(f"▸ strategy: {label} …")
        try:
            cinemas = fn()
        except Exception as exc:
            print(f"  ✗ strategy crashed: {exc}")
            cinemas = []
        if len(cinemas) > len(best):
            best = cinemas
        if len(best) >= 80:
            break
    print(f"  → using {len(best)} cinemas")
    return best


# ─── sessions (defensive) ────────────────────────────────────────────────
def fetch_sessions_for_cinema(cinema: Dict[str, Any]
                              ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    cinema_id = cinema.get("cinemaId")
    if not cinema_id:
        return [], {}
    cinema_name = cinema.get("name") or cinema_id
    data = api_get(
        f"/showings/cinemas/{cinema_id}/films"
        f"?filmId={FILM_ID}&includesSession=true"
    )
    sessions, per_date = [], defaultdict(int)
    for film in data.get("result", []):
        for group in film.get("showingGroups", []):
            date = (group.get("date") or "")[:10]
            if not date:
                continue
            for sess in group.get("sessions", []):
                sessions.append({
                    "cinemaId": cinema_id, "cinemaName": cinema_name,
                    "sessionId": sess["sessionId"], "date": date,
                    "time": (sess.get("sessionDateTime") or "")[11:16],
                    "formattedPrice": sess.get("formattedPrice", "0"),
                })
                per_date[date] += 1
    return sessions, dict(per_date)


def fetch_seat_stats(sess: Dict[str, Any]) -> Dict[str, Any]:
    cid, sid = sess["cinemaId"], sess["sessionId"]
    data = api_get(f"/booking/Session/{cid}/{sid}/seats")
    return {"session": sess, "seats": data.get("result", {})}


# ─── parsing & aggregation ───────────────────────────────────────────────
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


def aggregate_by_date(results):
    agg = defaultdict(lambda: {"shows": 0, "tickets": 0, "capacity": 0,
                               "gross": 0.0, "theatres": set(), "FF": 0, "HF": 0})
    for r in results:
        sess = r["session"]; date = sess["date"]
        total, sold = parse_seat_totals(r["seats"])
        if total == 0:
            continue
        price = float(re.sub(r"[^0-9.]", "", sess.get("formattedPrice", "0")) or 0)
        occ = (sold / total) * 100
        d = agg[date]
        d["shows"] += 1; d["tickets"] += sold; d["capacity"] += total
        d["gross"] += sold * price; d["theatres"].add(sess["cinemaId"])
        if occ >= 50: d["FF"] += 1
        if occ >= 90: d["HF"] += 1
    for d in agg.values():
        d["theatres"] = len(d["theatres"])
    return dict(agg)


# ─── main ────────────────────────────────────────────────────────────────
def main() -> int:
    print(f"▸ Vue UK scraper — film={FILM_ID}")
    t_start = time.time()

    solution = solve_challenge_via_flaresolverr("https://www.myvue.com/")
    build_session_from_flaresolverr(solution)

    cinemas = fetch_all_cinemas()
    if not cinemas:
        print("No cinemas returned — nothing to do.")
        return 0

    print("▸ fetching King sessions across all cinemas & all dates …")
    all_sessions, per_cinema = [], {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_sessions_for_cinema, c): c for c in cinemas}
        for fut in as_completed(futures):
            c = futures[fut]
            try:
                sessions, per_date = fut.result()
                all_sessions.extend(sessions)
                per_cinema[c["cinemaId"]] = {
                    "name": c.get("name") or c["cinemaId"],
                    "per_date": per_date, "total": len(sessions)}
            except Exception as exc:
                print(f"  ✗ sessions {c.get('cinemaId')}: {exc}")

    print("\n▸ Per-cinema King session counts:")
    print(f"    {'Cinema':<44s} {'ID':<8s}  Dates")
    print("    " + "─" * 90)
    for cid in sorted(per_cinema, key=lambda x: per_cinema[x]["name"]):
        info = per_cinema[cid]
        dates_str = ", ".join(f"{d}:{n}" for d, n in sorted(info["per_date"].items())) or "(none)"
        print(f"    {info['name']:<44s} {cid:<8s}  {dates_str}")

    sessions_by_date = defaultdict(list)
    for s in all_sessions:
        sessions_by_date[s["date"]].append(s)

    print(f"\n▸ Chain-wide King sessions per date ({len(all_sessions)} total):")
    for date in sorted(sessions_by_date):
        venues = len({s["cinemaId"] for s in sessions_by_date[date]})
        print(f"    {date}  →  {len(sessions_by_date[date]):>3d} session(s) "
              f"across {venues} venue(s)")

    if not all_sessions:
        print("\nNo King sessions returned for any date.")
        return 0

    print(f"\n▸ fetching seat maps for {len(all_sessions)} session(s) …")
    seat_results, failed = [], []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_seat_stats, s): s for s in all_sessions}
        done = 0
        for fut in as_completed(futures):
            done += 1
            sess = futures[fut]
            try:
                seat_results.append(fut.result())
            except Exception as exc:
                failed.append(sess)
                if len(failed) <= 10:
                    print(f"  ✗ seats {sess['cinemaId']}/{sess['sessionId']}: {exc}")
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({len(failed)} failed)")

    elapsed = time.time() - t_start
    agg = aggregate_by_date(seat_results)
    if not agg:
        print("No seat data aggregated.")
        return 0

    print("\n" + "═" * 92)
    print(f"  VUE UK — {FILM_ID} — ALL DATES")
    print("═" * 92)
    print(f"  {'Date':<12s} {'Shows':>6s} {'Venues':>7s} {'Tickets':>9s} "
          f"{'Capacity':>10s} {'Occ%':>7s} {'Gross':>10s} {'FF':>4s} {'HF':>4s}")
    print("  " + "─" * 88)
    totals = {"shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0, "ff": 0, "hf": 0}
    venues_all = set()
    for date in sorted(agg):
        d = agg[date]
        occ = (d["tickets"] / d["capacity"] * 100) if d["capacity"] else 0.0
        print(f"  {date:<12s} {d['shows']:>6d} {d['theatres']:>7d} "
              f"{d['tickets']:>9,d} {d['capacity']:>10,d} {occ:>6.1f}% "
              f"£{d['gross']:>9,.0f} {d['FF']:>4d} {d['HF']:>4d}")
        for k, v in [("shows", d["shows"]), ("tickets", d["tickets"]),
                     ("capacity", d["capacity"]), ("gross", d["gross"]),
                     ("ff", d["FF"]), ("hf", d["HF"])]:
            totals[k] += v
        venues_all.update(s["cinemaId"] for s in sessions_by_date[date])
    print("  " + "─" * 88)
    occ_total = (totals["tickets"] / totals["capacity"] * 100) if totals["capacity"] else 0.0
    print(f"  {'TOTAL':<12s} {totals['shows']:>6d} {len(venues_all):>7d} "
          f"{totals['tickets']:>9,d} {totals['capacity']:>10,d} {occ_total:>6.1f}% "
          f"£{totals['gross']:>9,.0f} {totals['ff']:>4d} {totals['hf']:>4d}")
    print("═" * 92)

    target_seats = [r for r in seat_results if r["session"]["date"] == TARGET_DATE]
    if target_seats:
        print(f"\n▸ {TARGET_DATE} per-venue breakdown:")
        print(f"  {'Venue':<44s} {'Shows':>6s} {'Sold':>6s} {'Total':>6s} {'Occ%':>7s}")
        print("  " + "─" * 74)
        by_venue = defaultdict(lambda: {"shows": 0, "sold": 0, "total": 0})
        for r in target_seats:
            cname = r["session"]["cinemaName"]
            total, sold = parse_seat_totals(r["seats"])
            by_venue[cname]["shows"] += 1
            by_venue[cname]["sold"] += sold
            by_venue[cname]["total"] += total
        for cname in sorted(by_venue):
            v = by_venue[cname]
            occ = (v["sold"] / v["total"] * 100) if v["total"] else 0.0
            print(f"  {cname:<44s} {v['shows']:>6d} {v['sold']:>6d} "
                  f"{v['total']:>6d} {occ:>6.1f}%")
        vshows = sum(v["shows"] for v in by_venue.values())
        vsold = sum(v["sold"] for v in by_venue.values())
        vtotal = sum(v["total"] for v in by_venue.values())
        vocc = (vsold / vtotal * 100) if vtotal else 0.0
        print(f"  {'SUBTOTAL':<44s} {vshows:>6d} {vsold:>6d} {vtotal:>6d} {vocc:>6.1f}%")

    print(f"\n  Total time : {elapsed:.1f}s")
    print(f"  Failed seats: {len(failed)}")

    out = {
        "filmId": FILM_ID,
        "aggregate_by_date": {dt: {**d, "theatres": d["theatres"]} for dt, d in agg.items()},
        "per_cinema": per_cinema,
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": len(failed),
        "cinemas_count": len(cinemas),
        "elapsed_seconds": round(elapsed, 1),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    fname = "vue_king_all_dates.json"
    with open(fname, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(f"  → {fname} written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
