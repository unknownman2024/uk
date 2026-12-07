#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)

Fixes geo-filtering of /showings/cinemas:
  1. Try ?country=GB query param.
  2. Try setting country/geo/region cookies to GB.
  3. Fallback: use a wide-release film to get the full cinema list.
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
FILM_ID = "HO00021059"                      # King
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"
FLARESOLVERR_URL = "http://localhost:8191/v1"
MAX_WORKERS = 8

# A film that is showing at virtually every Vue site — used only if
# /showings/cinemas still returns a filtered list. Replace with a current
# wide-release film ID if needed. (You can find one by calling /films
# on any busy cinema and picking a title with many sessions.)
WIDE_RELEASE_FILM_ID = "HO00021059"   # placeholder – see note below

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


# ─── FlareSolverr (unchanged) ────────────────────────────────────────────
def solve_challenge_via_flaresolverr(target_url: str = "https://www.myvue.com/",
                                      max_timeout_ms: int = 120000) -> Dict[str, Any]:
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
    print(f"  ✓ challenge solved ({len(solution.get('cookies', []))} cookies returned)")
    return solution


def build_session_from_flaresolverr(solution: Dict[str, Any]) -> None:
    global SESSION
    SESSION = cffi_requests.Session(impersonate="chrome131")
    for cookie in solution.get("cookies", []):
        SESSION.cookies.set(cookie["name"], cookie["value"],
                            domain=cookie.get("domain", ".myvue.com"),
                            path=cookie.get("path", "/"))
    ua = solution.get("userAgent")
    if ua:
        SESSION.headers["User-Agent"] = ua
    print(f"  ✓ curl_cffi session seeded with {len(solution.get('cookies', []))} cookies")


# ─── API wrapper ─────────────────────────────────────────────────────────
def api_get(path: str, **kwargs) -> Dict[str, Any]:
    assert SESSION is not None
    resp = SESSION.get(f"{BASE_API}{path}", headers=COMMON_HEADERS,
                       timeout=20, **kwargs)
    resp.raise_for_status()
    return resp.json()


# ─── 1. try country query param ─────────────────────────────────────────
def fetch_cinemas_country_param() -> Optional[List[Dict[str, Any]]]:
    for param in ("country=GB", "country=UK", "market=GB", "region=GB"):
        try:
            data = api_get(f"/showings/cinemas?{param}")
            result = data.get("result") or []
            if isinstance(result, list) and len(result) > 3:
                print(f"  ✓ ?{param} returned {len(result)} cinemas")
                return result
        except Exception:
            pass
    return None


# ─── 2. try setting cookies ─────────────────────────────────────────────
def fetch_cinemas_cookie_override() -> Optional[List[Dict[str, Any]]]:
    original = {c.name: c.value for c in SESSION.cookies}
    for cname in ("country", "geo", "region", "market"):
        for cval in ("GB", "UK"):
            SESSION.cookies.set(cname, cval, domain=".myvue.com")
    try:
        data = api_get("/showings/cinemas")
        result = data.get("result") or []
        if isinstance(result, list) and len(result) > 3:
            print(f"  ✓ cookie override returned {len(result)} cinemas")
            return result
    except Exception:
        pass
    # restore original cookies on failure
    SESSION.cookies.clear()
    for name, value in original.items():
        SESSION.cookies.set(name, value, domain=".myvue.com")
    return None


# ─── 3. fallback: wide-release film ─────────────────────────────────────
def fetch_cinemas_via_wide_release() -> Optional[List[Dict[str, Any]]]:
    print(f"  · trying wide-release film {WIDE_RELEASE_FILM_ID} …")
    try:
        data = api_get(f"/showings/cinemas?filmId={WIDE_RELEASE_FILM_ID}")
        result = data.get("result") or []
        if result and isinstance(result[0], dict) and "cinemas" in result[0]:
            cinemas = result[0]["cinemas"]
        else:
            cinemas = result
        if isinstance(cinemas, list) and len(cinemas) > 3:
            print(f"  ✓ wide-release film returned {len(cinemas)} cinemas")
            return cinemas
    except Exception as exc:
        print(f"  ✗ wide-release fallback failed: {exc}")
    return None


# ─── main fetch with all three strategies ────────────────────────────────
def fetch_all_cinemas() -> List[Dict[str, Any]]:
    for name, fn in [
        ("country query param", fetch_cinemas_country_param),
        ("cookie override", fetch_cinemas_cookie_override),
        ("wide-release fallback", fetch_cinemas_via_wide_release),
    ]:
        print(f"▸ strategy: {name} …")
        cinemas = fn()
        if cinemas and len(cinemas) > 3:
            return cinemas
    # last resort: return whatever /showings/cinemas gives (may be 3)
    print("  ⚠ all strategies failed — returning default /showings/cinemas")
    data = api_get("/showings/cinemas")
    result = data.get("result") or []
    return result


# ─── sessions (unchanged) ───────────────────────────────────────────────
def fetch_sessions_for_cinema(cinema: Dict[str, Any]
                              ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    cinema_id = cinema["cinemaId"]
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


def parse_seat_totals(seat_result: Dict[str, Any]) -> Tuple[int, int]:
    total = sold = 0
    for row in seat_result.get("seatRows", []) or []:
        for col in row.get("columns", []) or []:
            if not col or not isinstance(col.get("seatStatus"), int):
                continue
            status = col["seatStatus"]
            if status == 3:
                continue
            total += 1
            if status == 1:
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


# ─── main ───────────────────────────────────────────────────────────────
def main() -> int:
    print(f"▸ Vue UK scraper — film={FILM_ID}  (full directory fix)")
    t_start = time.time()

    solution = solve_challenge_via_flaresolverr("https://www.myvue.com/")
    build_session_from_flaresolverr(solution)

    print("▸ fetching full Vue UK cinema directory …")
    cinemas = fetch_all_cinemas()
    print(f"  {len(cinemas)} total Vue cinemas")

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
        print(f"    {date}  →  {len(sessions_by_date[date]):>3d} session(s) across {venues} venue(s)")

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
        totals["shows"] += d["shows"]; totals["tickets"] += d["tickets"]
        totals["capacity"] += d["capacity"]; totals["gross"] += d["gross"]
        totals["ff"] += d["FF"]; totals["hf"] += d["HF"]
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
            print(f"  {cname:<44s} {v['shows']:>6d} {v['sold']:>6d} {v['total']:>6d} {occ:>6.1f}%")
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
