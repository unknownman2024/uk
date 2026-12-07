#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)

Cloudflare bypass strategy (in order):
  1. curl_cffi impersonation ladder (chrome131 → safari18_0 → edge101 …)
  2. cloudscraper fallback with a Chrome browser profile
  3. If both blocked → raises with a clear message (use FlareSolverr / proxy)

Requires:
  pip install curl_cffi cloudscraper
"""

import json
import re
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional

from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
FILM_ID = "HO00021059"            # King
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"
MAX_WORKERS = 8

# Fingerprints tried top-to-bottom; first one that clears Cloudflare wins.
IMPERSONATE_LADDER = [
    "chrome131",
    "chrome124",
    "chrome120",
    "safari18_0",
    "edge101",
]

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

SESSION: Optional[Any] = None       # curl_cffi.Session OR cloudscraper
_EFFECTIVE_PROFILE: Optional[str] = None


# ─── helpers ───────────────────────────────────────────────────────────────
def _api_url(path: str) -> str:
    return f"{BASE_API}{path}"


def _is_blocked(resp) -> bool:
    """Cloudflare block heuristic."""
    return resp.status_code in (403, 503) or "cf-mitigated" in resp.headers


def _new_curl_session(profile: str) -> cffi_requests.Session:
    return cffi_requests.Session(impersonate=profile)


# ─── auth ──────────────────────────────────────────────────────────────────
def obtain_guest_token() -> None:
    """
    POST /api/microservice/auth/token sets the microservicesToken cookie.

    Strategy:
      1. curl_cffi ladder — try each Chrome/Safari/Edge fingerprint until one
         clears Cloudflare.
      2. cloudscraper fallback — different TLS stack + JS challenge solver.
      3. Raise with a helpful message if everything is blocked.
    """
    global SESSION, _EFFECTIVE_PROFILE

    token_path = "/auth/token"
    last_err: Optional[Exception] = None

    # ── pass 1: curl_cffi impersonation ladder ──
    for profile in IMPERSONATE_LADDER:
        session = _new_curl_session(profile)
        for attempt in (1, 2):
            try:
                resp = session.post(
                    _api_url(token_path),
                    headers=COMMON_HEADERS,
                    timeout=20,
                )
            except Exception as exc:
                last_err = exc
                time.sleep(1.0 * attempt)
                continue

            if _is_blocked(resp):
                last_err = RuntimeError(
                    f"curl_cffi impersonate={profile}: HTTP {resp.status_code} "
                    f"(Cloudflare block)"
                )
                time.sleep(1.5 * attempt)
                continue

            try:
                resp.raise_for_status()
            except Exception as exc:
                last_err = exc
                break

            if "microservicesToken" not in session.cookies:
                last_err = RuntimeError(
                    f"impersonate={profile}: 200 OK but no microservicesToken cookie"
                )
                break

            SESSION = session
            _EFFECTIVE_PROFILE = profile
            print(f"  ✓ authenticated via curl_cffi impersonate={profile}")
            return

    # ── pass 2: cloudscraper fallback ──
    print("  ⚠ curl_cffi ladder failed — trying cloudscraper …")
    try:
        import cloudscraper
    except ImportError:
        raise RuntimeError(
            "Both curl_cffi and cloudscraper are blocked/unavailable.\n"
            f"Last curl_cffi error: {last_err}\n"
            "Install cloudscraper: pip install cloudscraper\n"
            "If it's still 403, your IP is flagged by Cloudflare — "
            "use FlareSolverr or a residential proxy."
        )

    try:
        scraper = cloudscraper.create_scraper(
            browser={"browser": "chrome", "platform": "windows", "mobile": False},
            delay=5,
        )
        resp = scraper.post(
            _api_url(token_path),
            headers=COMMON_HEADERS,
            timeout=45,
        )
    except Exception as exc:
        raise RuntimeError(
            f"cloudscraper request failed: {exc}\n"
            f"Last curl_cffi error: {last_err}"
        )

    if _is_blocked(resp):
        raise RuntimeError(
            f"cloudscraper also blocked: HTTP {resp.status_code}. "
            f"Last curl_cffi error: {last_err}\n"
            "→ Your runner IP is flagged by Cloudflare.\n"
            "→ Fix: use FlareSolverr (see workflow) or a residential proxy."
        )
    resp.raise_for_status()

    if "microservicesToken" not in scraper.cookies:
        raise RuntimeError(
            "cloudscraper got 200 but no microservicesToken cookie was set.\n"
            f"Last curl_cffi error: {last_err}"
        )

    SESSION = scraper
    _EFFECTIVE_PROFILE = "cloudscraper"
    print("  ✓ authenticated via cloudscraper")


# ─── API wrapper ───────────────────────────────────────────────────────────
def api_get(path: str, **kwargs) -> Dict[str, Any]:
    """Authenticated GET against the Vue microservice."""
    assert SESSION is not None, "call obtain_guest_token() first"
    resp = SESSION.get(
        _api_url(path),
        headers=COMMON_HEADERS,
        timeout=20,
        **kwargs,
    )
    resp.raise_for_status()
    return resp.json()


# ─── data fetching ─────────────────────────────────────────────────────────
def fetch_cinemas() -> List[Dict[str, Any]]:
    """All Vue cinemas showing the film."""
    data = api_get(f"/showings/cinemas?filmId={FILM_ID}")
    result = data.get("result") or []
    if not result:
        return []
    return result[0].get("cinemas", [])


def fetch_sessions_for_cinema(cinema: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    All sessions for a cinema, flattened and filtered to TARGET_DATE.
    """
    cinema_id = cinema["cinemaId"]
    cinema_name = cinema.get("name") or cinema_id
    data = api_get(
        f"/showings/cinemas/{cinema_id}/films"
        f"?filmId={FILM_ID}&minEmbargoLevel=1&includesSession=true"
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
                    "cinemaName": cinema_name,
                    "sessionId": sess["sessionId"],
                    "date": date,
                    "formattedPrice": sess.get("formattedPrice", "0"),
                })
    return sessions


def fetch_seat_stats(session: Dict[str, Any]) -> Dict[str, Any]:
    """
    GET /booking/Session/{cinemaId}/{sessionId}/seats
    Returns {"session": ..., "seats": <raw seat-map JSON>}.
    """
    cid = session["cinemaId"]
    sid = session["sessionId"]
    data = api_get(f"/booking/Session/{cid}/{sid}/seats")
    return {"session": session, "seats": data.get("result", {})}


# ─── seat-map parsing (mirrors the JS prototype) ──────────────────────────
def parse_seat_totals(seat_result: Dict[str, Any]) -> (int, int):
    """
    Returns (total, sold).
    seatStatus: 1 = sold, 3 = unavailable (ignored), anything else = available.
    """
    total = sold = 0
    for row in seat_result.get("seatRows", []) or []:
        for col in row.get("columns", []) or []:
            if not col or not isinstance(col.get("seatStatus"), int):
                continue
            status = col["seatStatus"]
            if status == 3:            # physically unavailable — ignore
                continue
            total += 1
            if status == 1:            # already sold
                sold += 1
    return total, sold


# ─── aggregation ───────────────────────────────────────────────────────────
def aggregate(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    agg: Dict[str, Dict[str, Any]] = defaultdict(lambda: {
        "shows": 0,
        "tickets": 0,
        "capacity": 0,
        "gross": 0.0,
        "theatres": set(),
        "FF": 0,
        "HF": 0,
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

    for d in agg.values():
        d["theatres"] = len(d["theatres"])
    return dict(agg)


# ─── main ──────────────────────────────────────────────────────────────────
def main() -> int:
    print(f"▸ Vue UK scraper — film={FILM_ID}  date={TARGET_DATE}")

    print("▸ obtaining guest token …")
    try:
        obtain_guest_token()
    except Exception as exc:
        print(f"✗ auth failed: {exc}", file=sys.stderr)
        return 1

    print("▸ fetching cinema list …")
    try:
        cinemas = fetch_cinemas()
    except Exception as exc:
        print(f"✗ cinema list failed: {exc}", file=sys.stderr)
        return 1
    print(f"  {len(cinemas)} cinemas showing the film")

    if not cinemas:
        print("No cinemas returned — nothing to do.")
        return 0

    # ── sessions (cheap) ──
    print("▸ fetching sessions per cinema …")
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
        print("Nothing to fetch — exiting.")
        return 0

    # ── seat maps (heavy) ──
    print("▸ fetching seat maps …")
    seat_results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_seat_stats, s): s for s in all_sessions}
        done = 0
        failed = 0
        for fut in as_completed(futures):
            done += 1
            sess = futures[fut]
            try:
                seat_results.append(fut.result())
            except Exception as exc:
                failed += 1
                print(f"  ✗ seats {sess['cinemaId']}/{sess['sessionId']}: {exc}")
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} seat maps processed "
                      f"({failed} failed)")

    agg = aggregate(seat_results)
    if not agg:
        print("No seat data could be aggregated.")
        return 0

    row = agg[TARGET_DATE]
    occ = (row["tickets"] / row["capacity"] * 100) if row["capacity"] else 0.0
    atp = (row["gross"] / row["tickets"]) if row["tickets"] else 0.0

    # ── report ──
    print()
    print("═" * 72)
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

    # ── JSON dump ──
    out = {
        "date": TARGET_DATE,
        "filmId": FILM_ID,
        "aggregate": row,
        "sessions": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": len(all_sessions) - len(seat_results),
        "auth_via": _EFFECTIVE_PROFILE,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    fname = f"vue_king_{TARGET_DATE}.json"
    with open(fname, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(f"  → {fname} written")

    return 0


if __name__ == "__main__":
    sys.exit(main())
