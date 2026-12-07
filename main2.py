#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)
Requires: pip install curl_cffi
"""

import json
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional

from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
FILM_ID = "HO00021059"          # King
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"
MAX_WORKERS = 8

# ─── session / token handling ──────────────────────────────────────────────
SESSION = cffi_requests.Session(impersonate="chrome")

def _api_url(path: str) -> str:
    return f"{BASE_API}{path}"

def obtain_guest_token() -> None:
    """
    POST /api/microservice/auth/token sets the microservicesToken cookie
    (12‑hour lifetime) and the Cloudflare __cflb cookie[reference:1].
    curl_cffi carries these cookies automatically for later calls.
    """
    resp = SESSION.post(
        _api_url("/auth/token"),
        headers={"Accept": "application/json", "Origin": "https://www.myvue.com"},
        timeout=20,
    )
    resp.raise_for_status()
    if "microservicesToken" not in SESSION.cookies:
        raise RuntimeError("Guest token cookie was not set")

def api_get(path: str, **kwargs) -> Dict[str, Any]:
    """Authenticated GET against the Vue microservice."""
    resp = SESSION.get(
        _api_url(path),
        headers={"Accept": "application/json", "Referer": "https://www.myvue.com/"},
        timeout=20,
        **kwargs,
    )
    resp.raise_for_status()
    return resp.json()

# ─── data fetching ─────────────────────────────────────────────────────────
def fetch_cinemas() -> List[Dict[str, Any]]:
    """All Vue cinemas that are showing the film."""
    data = api_get(f"/showings/cinemas?filmId={FILM_ID}")
    return data["result"][0]["cinemas"] if data.get("result") else []

def fetch_sessions_for_cinema(cinema: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    All sessions for a cinema, flattened and filtered to TARGET_DATE.
    Each session dict carries cinemaId, sessionId, date, price.
    """
    cinema_id = cinema["cinemaId"]
    data = api_get(
        f"/showings/cinemas/{cinema_id}/films?filmId={FILM_ID}&minEmbargoLevel=1&includesSession=true"
    )
    sessions: List[Dict[str, Any]] = []
    for film in data.get("result", []):
        for group in film.get("showingGroups", []):
            date = (group.get("date") or "")[:10]
            if date != TARGET_DATE:
                continue
            for sess in group.get("sessions", []):
                sessions.append({
                    "cinemaId": cinema_id,
                    "cinemaName": cinema.get("name", cinema_id),
                    "sessionId": sess["sessionId"],
                    "date": date,
                    "formattedPrice": sess.get("formattedPrice", "0"),
                })
    return sessions

def fetch_seat_stats(session: Dict[str, Any]) -> Dict[str, Any]:
    """
    GET /booking/Session/{cinemaId}/{sessionId}/seats
    Returns the raw JSON. Cloudflare is bypassed by curl_cffi’s TLS profile[reference:2].
    """
    cid = session["cinemaId"]
    sid = session["sessionId"]
    data = api_get(f"/booking/Session/{cid}/{sid}/seats")
    return {"session": session, "seats": data.get("result", {})}

# ─── seat-map parsing (mirrors your JS logic) ──────────────────────────────
def parse_seat_totals(seat_result: Dict[str, Any]) -> (int, int):
    """
    Returns (total, sold).
    seatStatus: 1 = sold, 3 = unavailable (ignored), anything else = available.
    """
    total = sold = 0
    for row in seat_result.get("seatRows", []):
        for col in row.get("columns", []):
            if not col or not isinstance(col.get("seatStatus"), int):
                continue
            status = col["seatStatus"]
            if status == 3:          # physically unavailable
                continue
            total += 1
            if status == 1:          # already sold
                sold += 1
    return total, sold

# ─── aggregation ───────────────────────────────────────────────────────────
def aggregate(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    agg: Dict[str, Dict[str, Any]] = defaultdict(lambda: {
        "shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0,
        "theatres": set(), "FF": 0, "HF": 0,
    })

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

    # finalise sets → counts
    for d in agg.values():
        d["theatres"] = len(d["theatres"])
    return dict(agg)

# ─── main ──────────────────────────────────────────────────────────────────
def main() -> None:
    print("▸ obtaining guest token …")
    obtain_guest_token()

    print("▸ fetching cinema list …")
    cinemas = fetch_cinemas()
    print(f"  {len(cinemas)} cinemas showing the film")

    # sessions are cheap; fetch them with a small thread pool
    all_sessions: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_sessions_for_cinema, c): c for c in cinemas}
        for fut in as_completed(futures):
            try:
                all_sessions.extend(fut.result())
            except Exception as exc:
                print(f"  ✗ sessions for {futures[fut]['cinemaId']}: {exc}")

    print(f"  {len(all_sessions)} session(s) on {TARGET_DATE}")

    if not all_sessions:
        print("Nothing to fetch — exiting.")
        return

    # seat maps are the heavy part; fetch with the same concurrency limit
    seat_results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_seat_stats, s): s for s in all_sessions}
        done = 0
        for fut in as_completed(futures):
            done += 1
            try:
                seat_results.append(fut.result())
            except Exception as exc:
                sess = futures[fut]
                print(f"  ✗ seats {sess['cinemaId']}/{sess['sessionId']}: {exc}")
            if done % 20 == 0:
                print(f"    … {done}/{len(all_sessions)} seat maps processed")

    agg = aggregate(seat_results)
    if not agg:
        print("No seat data could be aggregated.")
        return

    row = agg[TARGET_DATE]
    occ = (row["tickets"] / row["capacity"] * 100) if row["capacity"] else 0
    atp = (row["gross"] / row["tickets"]) if row["tickets"] else 0

    # ─── report ────────────────────────────────────────────────────────────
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
    print("═" * 72)

    # optional: dump JSON for downstream use
    with open("vue_king_2026-12-24.json", "w", encoding="utf-8") as fh:
        json.dump({"date": TARGET_DATE, "filmId": FILM_ID, "aggregate": row,
                   "sessions": len(all_sessions)}, fh, indent=2, default=str)
    print("  → vue_king_2026-12-24.json written")

if __name__ == "__main__":
    main()
