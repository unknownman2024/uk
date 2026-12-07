#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24) with proxy rotation.

Proxy strategy:
  1. Download UK proxy lists from multiple GitHub sources.
  2. Validate each proxy by hitting the Vue /auth/token endpoint.
  3. Use the first working proxy with curl_cffi to fetch data.

Requires:
  pip install curl_cffi
"""

import json
import re
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
FILM_ID = "HO00021059"
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"
MAX_WORKERS = 8
PROXY_VALIDATION_WORKERS = 20  # concurrent proxy tests
PROXY_TIMEOUT = 15

# GitHub-hosted UK proxy sources (raw text; one proxy per line)
UK_PROXY_SOURCES = [
    "https://raw.githubusercontent.com/xyzs996/free-proxy-health-list/main/proxies/countries/gb/data.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/GB/data.txt",
    "https://raw.githubusercontent.com/Bes-js/public-proxy-list/main/proxies.txt",
]

# First profile that works with the chosen proxy will be used
IMPERSONATE_PROFILES = ["chrome131", "chrome124", "chrome120", "safari18_0"]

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
_PROXY_USED: Optional[str] = None


# ─── proxy fetching & validation ──────────────────────────────────────────
def fetch_uk_proxies() -> List[str]:
    """Download and deduplicate UK proxies from all sources."""
    proxies = set()
    for url in UK_PROXY_SOURCES:
        try:
            resp = cffi_requests.get(url, impersonate="chrome120", timeout=20)
            resp.raise_for_status()
            for line in resp.text.splitlines():
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                # Normalise "protocol://ip:port" -> "http://ip:port"
                if "://" in line:
                    proto, rest = line.split("://", 1)
                    if proto.lower() in ("http", "https", "socks4", "socks5"):
                        line = f"http://{rest}"  # treat all as HTTP CONNECT for simplicity
                # Basic IP:port check
                if re.match(r"^\d{1,3}(\.\d{1,3}){3}:\d+$", line.replace("http://", "")):
                    proxies.add(line)
            print(f"  ✓ {len(proxies)} candidates from {url.split('/')[-1]}")
        except Exception as exc:
            print(f"  ⚠ source failed {url.split('/')[-1]}: {exc}")
    return list(proxies)


def _test_proxy(proxy_url: str) -> Optional[str]:
    """
    Return the proxy URL if it can reach Vue's /auth/token and gets a token cookie,
    else None.
    """
    try:
        session = cffi_requests.Session(impersonate="chrome120")
        resp = session.post(
            f"{BASE_API}/auth/token",
            headers=COMMON_HEADERS,
            proxies={"http": proxy_url, "https": proxy_url},
            timeout=PROXY_TIMEOUT,
        )
        if resp.status_code == 200 and "microservicesToken" in session.cookies:
            return proxy_url
    except Exception:
        pass
    return None


def find_working_proxy() -> Optional[str]:
    """Fetch proxies, test them concurrently, return the first working one."""
    print("▸ fetching UK proxies …")
    candidates = fetch_uk_proxies()
    if not candidates:
        print("  ✗ no UK proxy candidates found")
        return None

    print(f"▸ testing {len(candidates)} proxy(ies) against Vue API …")
    working = None
    with ThreadPoolExecutor(max_workers=PROXY_VALIDATION_WORKERS) as pool:
        futures = {pool.submit(_test_proxy, p): p for p in candidates}
        for fut in as_completed(futures):
            result = fut.result()
            if result:
                working = result
                # Cancel remaining futures
                for f in futures:
                    f.cancel()
                break

    if working:
        print(f"  ✓ working proxy found: {working}")
    else:
        print("  ✗ no working UK proxy found")
    return working


# ─── session setup ────────────────────────────────────────────────────────
def obtain_guest_token_with_proxy(proxy_url: str) -> None:
    """Create a session through the proxy and obtain a token."""
    global SESSION, _PROXY_USED

    for profile in IMPERSONATE_PROFILES:
        session = cffi_requests.Session(impersonate=profile)
        try:
            resp = session.post(
                f"{BASE_API}/auth/token",
                headers=COMMON_HEADERS,
                proxies={"http": proxy_url, "https": proxy_url},
                timeout=30,
            )
        except Exception as exc:
            print(f"  ⚠ {profile} via proxy failed: {exc}")
            continue

        if resp.status_code == 200 and "microservicesToken" in session.cookies:
            SESSION = session
            _PROXY_USED = proxy_url
            print(f"  ✓ authenticated via proxy ({proxy_url}) using {profile}")
            return

        print(f"  ⚠ {profile} via proxy HTTP {resp.status_code}")

    raise RuntimeError(
        f"Could not authenticate through proxy {proxy_url} with any profile. "
        "Proxy may be dead or blocked for this target."
    )


# ─── API wrapper ──────────────────────────────────────────────────────────
def api_get(path: str, **kwargs) -> Dict[str, Any]:
    assert SESSION is not None, "call obtain_guest_token_with_proxy() first"
    resp = SESSION.get(
        f"{BASE_API}{path}",
        headers=COMMON_HEADERS,
        proxies={"http": _PROXY_USED, "https": _PROXY_USED} if _PROXY_USED else None,
        timeout=20,
        **kwargs,
    )
    resp.raise_for_status()
    return resp.json()


# ─── data fetching ────────────────────────────────────────────────────────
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


def fetch_seat_stats(session: Dict[str, Any]) -> Dict[str, Any]:
    cid, sid = session["cinemaId"], session["sessionId"]
    data = api_get(f"/booking/Session/{cid}/{sid}/seats")
    return {"session": session, "seats": data.get("result", {})}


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
    for d in agg.values():
        d["theatres"] = len(d["theatres"])
    return dict(agg)


# ─── main ─────────────────────────────────────────────────────────────────
def main() -> int:
    print(f"▸ Vue UK scraper — film={FILM_ID}  date={TARGET_DATE}")

    print("▸ searching for a working UK proxy …")
    proxy = find_working_proxy()
    if not proxy:
        print("✗ no working proxy found. Consider residential proxies or FlareSolverr.",
              file=sys.stderr)
        return 1

    print("▸ obtaining guest token through proxy …")
    try:
        obtain_guest_token_with_proxy(proxy)
    except Exception as exc:
        print(f"✗ auth failed: {exc}", file=sys.stderr)
        return 1

    print("▸ fetching cinema list …")
    try:
        cinemas = fetch_cinemas()
    except Exception as exc:
        print(f"✗ cinema list failed: {exc}", file=sys.stderr)
        return 1
    print(f"  {len(cinemas)} cinemas")

    if not cinemas:
        print("No cinemas returned.")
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
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_seat_stats, s): s for s in all_sessions}
        done = failed = 0
        for fut in as_completed(futures):
            done += 1
            sess = futures[fut]
            try:
                seat_results.append(fut.result())
            except Exception as exc:
                failed += 1
                print(f"  ✗ seats {sess['cinemaId']}/{sess['sessionId']}: {exc}")
            if done % 20 == 0 or done == len(all_sessions):
                print(f"    … {done}/{len(all_sessions)} ({failed} failed)")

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
    print(f"  Proxy      : {_PROXY_USED}")
    print("═" * 72)

    out = {
        "date": TARGET_DATE, "filmId": FILM_ID, "aggregate": row,
        "sessions": len(all_sessions), "seats_fetched": len(seat_results),
        "seats_failed": len(all_sessions) - len(seat_results),
        "proxy": _PROXY_USED,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    fname = f"vue_king_{TARGET_DATE}.json"
    with open(fname, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(f"  → {fname} written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
