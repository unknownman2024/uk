#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)

Cloudflare bypass via FlareSolverr:
  • flatesolverr-session provides a drop-in requests.Session that routes
    requests through a FlareSolverr Docker container.
  • FlareSolverr launches undetected Chrome, solves the challenge, and
    returns cookies that the session reuses for all subsequent API calls.

Requires: a running FlareSolverr container on http://localhost:8191/v1
"""

import json
import re
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

from flaresolverr_session import Session

# ─── config ────────────────────────────────────────────────────────────────
FILM_ID = "HO00021059"
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"
FLARESOLVERR_URL = "http://localhost:8191/v1"
MAX_WORKERS = 4  # FlareSolverr launches a browser per request — keep low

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

SESSION: Optional[Session] = None


# ─── session setup ─────────────────────────────────────────────────────────
def init_session() -> None:
    """
    Create a FlareSolverr-backed session.
    The first call to /auth/token will trigger Cloudflare challenge solving.
    """
    global SESSION
    print("▸ initialising FlareSolverr session …")
    SESSION = Session(FLARESOLVERR_URL, session_id="vue-king")

    # Warm-up call: this triggers FlareSolverr to solve the challenge
    # and store the resulting cookies (microservicesToken, cf_clearance, etc.)
    try:
        resp = SESSION.post(
            f"{BASE_API}/auth/token",
            headers=COMMON_HEADERS,
            timeout=120,  # FlareSolverr needs time to launch Chrome + solve
        )
        resp.raise_for_status()
        print("  ✓ session ready — Cloudflare challenge solved")
    except Exception as exc:
        print(f"✗ FlareSolverr session init failed: {exc}", file=sys.stderr)
        raise


def api_get(path: str, **kwargs) -> Dict[str, Any]:
    assert SESSION is not None, "call init_session() first"
    resp = SESSION.get(
        f"{BASE_API}{path}",
        headers=COMMON_HEADERS,
        timeout=60,
        **kwargs,
    )
    resp.raise_for_status()
    return resp.json()


# ─── data fetching ─────────────────────────────────────────────────────────
def fetch_cinemas() -> List[Dict[str, Any]]:
    data = api_get(f"/showings/cinemas?filmId={FILM_ID}")
    result = data.get("result") or []
    return result[0].get("cinemas", []) if result else []


def fetch_sessions_for_cinema(cinema: Dict[str, Any]) -> List[Dict[str, Any]]:
    cinema_id = cinema["cinemaId"]
    cinema_name = cinema.get("name") or cinema_id
    data = api_get(
        f"/showings/cinemas/{cinema_id}/films"
        f"?filmId={FILM_ID}&minEmbargoLevel=1&includesSession=true"
    )
    sessions = []
    for film in data.get("result", []):
        for group in film.get("showingGroups", []):
            if (group.get("date") or "")[:10] != TARGET_DATE:
                continue
            for sess in group.get("sessions", []):
                sessions.append({
                    "cinemaId": cinema_id,
                    "cinemaName": cinema_name,
                    "sessionId": sess["sessionId"],
                    "date": TARGET_DATE,
                    "formattedPrice": sess.get("formattedPrice", "0"),
                })
    return sessions


def fetch_seat_stats(sess: Dict[str, Any]) -> Dict[str, Any]:
    cid, sid = sess["cinemaId"], sess["sessionId"]
    data = api_get(f"/booking/Session/{cid}/{sid}/seats")
    return {"session": sess, "seats": data.get("result", {})}


# ─── parsing & aggregation (same as before) ───────────────────────────────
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


def aggregate(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    agg: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0,
                 "theatres": set(), "FF": 0, "HF": 0}
    )
    for r in results:
        sess = r["session"]
        total, sold = parse_seat_totals(r["seats"])
        if total == 0:
            continue
        price = 0.0
        if sess.get("formattedPrice"):
            price = float(re.sub(r"[^0-9.]", "", sess["formattedPrice"]) or 0)
        occ = (sold / total) * 100
        d = agg[TARGET_DATE]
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
    print(f"▸ Vue UK scraper — film={FILM_ID}  date={TARGET_DATE}")
    t_start = time.time()

    init_session()

    print("▸ fetching cinema list …")
    try:
        cinemas = fetch_cinemas()
    except Exception as exc:
        print(f"✗ cinema list failed: {exc}", file=sys.stderr)
        return 1
    print(f"  {len(cinemas)} cinemas")

    if not cinemas:
        print("No cinemas returned — nothing to do.")
        return 0

    print("▸ fetching sessions …")
    all_sessions: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_sessions_for_cinema, c): c for c in cinemas}
        for fut in as_completed(futures):
            c = futures[fut]
            try:
                all_sessions.extend(fut.result())
            except Exception as exc:
                print(f"  ✗ sessions {c.get('cinemaId')}: {exc}")

    print(f"  {len(all_sessions)} session(s) on {TARGET_DATE}")
    if not all_sessions:
        return 0

    print("▸ fetching seat maps …")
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
            if done % 5 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({len(failed_sessions)} failed)")

    elapsed = time.time() - t_start
    agg = aggregate(seat_results)
    if not agg:
        print("No seat data aggregated.")
        return 0

    row = agg[TARGET_DATE]
    occ = (row["tickets"] / row["capacity"] * 100) if row["capacity"] else 0.0
    atp = (row["gross"] / row["tickets"]) if row["tickets"] else 0.0

    print("\n" + "═" * 72)
    print(f"  VUE UK — {FILM_ID} — {TARGET_DATE}")
    print("═" * 72)
    print(f"  Shows      : {row['shows']}")
    print(f"  Venues     : {row['theatres']}")
    print(f"  Tickets    : {row['tickets']:,}")
    print(f"  Capacity   : {row['capacity']:,}")
    print(f"  Occupancy  : {occ:.2f}%")
    print(f"  Gross      : £{row['gross']:,.0f}")
    print(f"  ATP        : £{atp:.2f}")
    print(f"  ≥50 % FF   : {row['FF']}")
    print(f"  ≥90 % HF   : {row['HF']}")
    print(f"  Total time : {elapsed:.1f}s")
    print("═" * 72)

    out = {
        "date": TARGET_DATE,
        "filmId": FILM_ID,
        "aggregate": row,
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": len(failed_sessions),
        "elapsed_seconds": round(elapsed, 1),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    fname = f"vue_king_{TARGET_DATE}.json"
    with open(fname, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(f"  → {fname} written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
