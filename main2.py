#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)

Cloudflare bypass via FlareSolverr RPC:
  • Calls FlareSolverr's /v1 API directly with cmd="request.get".
  • Solves the challenge on myvue.com, harvests cookies, then uses
    curl_cffi for fast API calls.

Key fix vs. previous version:
  • /showings/cinemas is called WITHOUT ?filmId=… so it returns the full
    Vue UK directory (~91 cinemas), not just the 8 sites with on‑sale
    King tickets.
  • minEmbargoLevel is omitted from the per‑cinema films call so
    scheduled‑but‑not‑yet‑bookable sessions are included.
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
TARGET_DATE = "2026-12-24"           # only used for the final per‑venue breakdown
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


# ─── FlareSolverr RPC ─────────────────────────────────────────────────────
def solve_challenge_via_flaresolverr(target_url: str = "https://www.myvue.com/",
                                      max_timeout_ms: int = 120000) -> Dict[str, Any]:
    payload = {
        "cmd": "request.get",
        "url": target_url,
        "maxTimeout": max_timeout_ms,
        "returnOnlyCookies": False,
    }
    print(f"▸ asking FlareSolverr to solve challenge on {target_url} …")
    try:
        resp = requests.post(FLARESOLVERR_URL, json=payload, timeout=max_timeout_ms / 1000 + 30)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        raise RuntimeError(f"FlareSolverr RPC failed: {exc}") from exc

    if data.get("status") != "ok":
        raise RuntimeError(
            f"FlareSolverr could not solve challenge: {data.get('message')}\n"
            "→ Increase maxTimeout, give the container more CPU/RAM, "
            "or check `docker logs flaresolverr`."
        )

    solution = data["solution"]
    print(f"  ✓ challenge solved ({len(solution.get('cookies', []))} cookies returned)")
    return solution


def build_session_from_flaresolverr(solution: Dict[str, Any]) -> None:
    global SESSION
    SESSION = cffi_requests.Session(impersonate="chrome131")
    for cookie in solution.get("cookies", []):
        SESSION.cookies.set(
            cookie["name"],
            cookie["value"],
            domain=cookie.get("domain", ".myvue.com"),
            path=cookie.get("path", "/"),
        )
    ua = solution.get("userAgent")
    if ua:
        SESSION.headers["User-Agent"] = ua
    print(f"  ✓ curl_cffi session seeded with {len(solution.get('cookies', []))} cookies")


# ─── API wrapper ──────────────────────────────────────────────────────────
def api_get(path: str, **kwargs) -> Dict[str, Any]:
    assert SESSION is not None, "call build_session_from_flaresolverr() first"
    resp = SESSION.get(
        f"{BASE_API}{path}",
        headers=COMMON_HEADERS,
        timeout=20,
        **kwargs,
    )
    resp.raise_for_status()
    return resp.json()


# ─── data fetching ────────────────────────────────────────────────────────
def fetch_all_cinemas() -> List[Dict[str, Any]]:
    """
    Fetch the FULL Vue UK cinema directory.
    NOTE: no ?filmId=… here — that would restrict to only sites with
    on‑sale sessions for King.
    """
    data = api_get("/showings/cinemas")
    # Response shape: {"result": [{"cinemas": [...]}]}
    result = data.get("result") or []
    if result and isinstance(result[0], dict) and "cinemas" in result[0]:
        return result[0]["cinemas"]
    return result


def fetch_sessions_for_cinema(cinema: Dict[str, Any]
                              ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """
    Fetch ALL sessions for this cinema across ALL dates.
    minEmbargoLevel is intentionally omitted so embargoed sessions
    (scheduled-but-not-yet-bookable) also appear.
    """
    cinema_id = cinema["cinemaId"]
    cinema_name = cinema.get("name") or cinema_id

    data = api_get(
        f"/showings/cinemas/{cinema_id}/films"
        f"?filmId={FILM_ID}&includesSession=true"
    )

    sessions: List[Dict[str, Any]] = []
    per_date_counts: Dict[str, int] = defaultdict(int)

    for film in data.get("result", []):
        for group in film.get("showingGroups", []):
            date = (group.get("date") or "")[:10]
            if not date:
                continue
            for sess in group.get("sessions", []):
                sessions.append({
                    "cinemaId": cinema_id,
                    "cinemaName": cinema_name,
                    "sessionId": sess["sessionId"],
                    "date": date,
                    "time": (sess.get("sessionDateTime") or "")[11:16],
                    "formattedPrice": sess.get("formattedPrice", "0"),
                })
                per_date_counts[date] += 1

    return sessions, dict(per_date_counts)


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
            status = col["seatStatus"]
            if status == 3:
                continue
            total += 1
            if status == 1:
                sold += 1
    return total, sold


def aggregate_by_date(results: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    agg: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0,
                 "theatres": set(), "FF": 0, "HF": 0}
    )
    for r in results:
        sess = r["session"]
        date = sess["date"]
        total, sold = parse_seat_totals(r["seats"])
        if total == 0:
            continue
        price = 0.0
        if sess.get("formattedPrice"):
            price = float(re.sub(r"[^0-9.]", "", sess["formattedPrice"]) or 0)
        occ = (sold / total) * 100
        d = agg[date]
        d["shows"] += 1
        d["tickets"] += sold
        d["capacity"] += total
        d["gross"] += sold * price
        d["theatres"].add(sess["cinemaId"])
        if occ >= 50:
            d["FF"] += 1
        if occ >= 90:
            d["HF"] += 1
    for d in agg.values():
        d["theatres"] = len(d["theatres"])
    return dict(agg)


# ─── main ─────────────────────────────────────────────────────────────────
def main() -> int:
    print(f"▸ Vue UK scraper — film={FILM_ID}  (ALL dates, full cinema directory)")
    t_start = time.time()

    # ── 1. FlareSolverr auth ──
    try:
        solution = solve_challenge_via_flaresolverr("https://www.myvue.com/")
    except Exception as exc:
        print(f"✗ FlareSolverr failed: {exc}", file=sys.stderr)
        return 1

    build_session_from_flaresolverr(solution)

    # ── 2. FULL cinema directory ──
    print("▸ fetching full Vue UK cinema directory …")
    try:
        cinemas = fetch_all_cinemas()
    except Exception as exc:
        print(f"✗ cinema directory failed: {exc}", file=sys.stderr)
        return 1
    print(f"  {len(cinemas)} total Vue cinemas")

    if not cinemas:
        print("No cinemas returned — nothing to do.")
        return 0

    # ── 3. sessions across ALL cinemas × ALL dates ──
    print("▸ fetching King sessions across all cinemas & all dates …")
    all_sessions: List[Dict[str, Any]] = []
    per_cinema: Dict[str, Dict[str, Any]] = {}

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_sessions_for_cinema, c): c for c in cinemas}
        for fut in as_completed(futures):
            c = futures[fut]
            try:
                sessions, per_date = fut.result()
                all_sessions.extend(sessions)
                per_cinema[c["cinemaId"]] = {
                    "name": c.get("name") or c["cinemaId"],
                    "per_date": per_date,
                    "total": len(sessions),
                }
            except Exception as exc:
                print(f"  ✗ sessions {c.get('cinemaId')}: {exc}")

    # ── 3a. per‑cinema × per‑date cross‑check ──
    print("\n▸ Per‑cinema King session counts (cross‑check):")
    print(f"    {'Cinema':<44s} {'ID':<8s}  Dates (date:count)")
    print("    " + "─" * 90)
    for cid in sorted(per_cinema.keys(), key=lambda x: per_cinema[x]["name"]):
        info = per_cinema[cid]
        if not info["per_date"]:
            dates_str = "(none)"
        else:
            dates_str = ", ".join(
                f"{d}:{n}" for d, n in sorted(info["per_date"].items())
            )
        print(f"    {info['name']:<44s} {cid:<8s}  {dates_str}")

    # ── 3b. chain‑wide sessions per date ──
    sessions_by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for s in all_sessions:
        sessions_by_date[s["date"]].append(s)

    print(f"\n▸ Chain‑wide King sessions per date ({len(all_sessions)} total):")
    for date in sorted(sessions_by_date.keys()):
        venues = len({s["cinemaId"] for s in sessions_by_date[date]})
        print(f"    {date}  →  {len(sessions_by_date[date]):>3d} session(s) "
              f"across {venues} venue(s)")

    if not all_sessions:
        print("\nNo King sessions returned for any date.")
        return 0

    # ── 4. seat maps for every session ──
    print(f"\n▸ fetching seat maps for {len(all_sessions)} session(s) …")
    seat_results: List[Dict[str, Any]] = []
    failed_sessions: List[Dict[str, Any]] = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_seat_stats, s): s for s in all_sessions}
        done = 0
        for fut in as_completed(futures):
            done += 1
            sess = futures[fut]
            try:
                seat_results.append(fut.result())
            except Exception as exc:
                failed_sessions.append(sess)
                if len(failed_sessions) <= 10:
                    print(f"  ✗ seats {sess['cinemaId']}/{sess['sessionId']}: {exc}")
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({len(failed_sessions)} failed)")

    elapsed = time.time() - t_start
    agg = aggregate_by_date(seat_results)
    if not agg:
        print("No seat data aggregated.")
        return 0

    # ── 5. per‑date summary table ──
    print("\n" + "═" * 92)
    print(f"  VUE UK — {FILM_ID} — ALL DATES")
    print("═" * 92)
    print(f"  {'Date':<12s} {'Shows':>6s} {'Venues':>7s} {'Tickets':>9s} "
          f"{'Capacity':>10s} {'Occ%':>7s} {'Gross':>10s} {'FF':>4s} {'HF':>4s}")
    print("  " + "─" * 88)

    total_shows = total_tickets = total_capacity = 0
    total_gross = 0.0
    total_ff = total_hf = 0
    all_venues = set()

    for date in sorted(agg.keys()):
        d = agg[date]
        occ = (d["tickets"] / d["capacity"] * 100) if d["capacity"] else 0.0
        print(f"  {date:<12s} {d['shows']:>6d} {d['theatres']:>7d} "
              f"{d['tickets']:>9,d} {d['capacity']:>10,d} {occ:>6.1f}% "
              f"£{d['gross']:>9,.0f} {d['FF']:>4d} {d['HF']:>4d}")
        total_shows += d["shows"]
        total_tickets += d["tickets"]
        total_capacity += d["capacity"]
        total_gross += d["gross"]
        total_ff += d["FF"]
        total_hf += d["HF"]
        all_venues.update(s["cinemaId"] for s in sessions_by_date[date])

    print("  " + "─" * 88)
    total_occ = (total_tickets / total_capacity * 100) if total_capacity else 0.0
    print(f"  {'TOTAL':<12s} {total_shows:>6d} {len(all_venues):>7d} "
          f"{total_tickets:>9,d} {total_capacity:>10,d} {total_occ:>6.1f}% "
          f"£{total_gross:>9,.0f} {total_ff:>4d} {total_hf:>4d}")
    print("═" * 92)

    # ── 6. per‑venue breakdown for the target date ──
    target_seats = [r for r in seat_results if r["session"]["date"] == TARGET_DATE]
    if target_seats:
        print(f"\n▸ {TARGET_DATE} per‑venue breakdown:")
        print(f"  {'Venue':<44s} {'Shows':>6s} {'Sold':>6s} {'Total':>6s} {'Occ%':>7s}")
        print("  " + "─" * 74)
        by_venue: Dict[str, Dict[str, Any]] = defaultdict(
            lambda: {"shows": 0, "sold": 0, "total": 0}
        )
        for r in target_seats:
            cname = r["session"]["cinemaName"]
            total, sold = parse_seat_totals(r["seats"])
            by_venue[cname]["shows"] += 1
            by_venue[cname]["sold"] += sold
            by_venue[cname]["total"] += total

        for cname in sorted(by_venue.keys()):
            v = by_venue[cname]
            occ = (v["sold"] / v["total"] * 100) if v["total"] else 0.0
            print(f"  {cname:<44s} {v['shows']:>6d} {v['sold']:>6d} "
                  f"{v['total']:>6d} {occ:>6.1f}%")
        print("  " + "─" * 74)
        vshows = sum(v["shows"] for v in by_venue.values())
        vsold = sum(v["sold"] for v in by_venue.values())
        vtotal = sum(v["total"] for v in by_venue.values())
        vocc = (vsold / vtotal * 100) if vtotal else 0.0
        print(f"  {'SUBTOTAL':<44s} {vshows:>6d} {vsold:>6d} {vtotal:>6d} {vocc:>6.1f}%")
    else:
        print(f"\n⚠ No sessions found for {TARGET_DATE}.")

    print(f"\n  Total time : {elapsed:.1f}s")
    print(f"  Failed seats: {len(failed_sessions)}")

    # ── 7. JSON output ──
    out = {
        "filmId": FILM_ID,
        "aggregate_by_date": {
            dt: {**d, "theatres": d["theatres"]} for dt, d in agg.items()
        },
        "per_cinema": per_cinema,
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": len(failed_sessions),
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
