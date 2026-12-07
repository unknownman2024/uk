#!/usr/bin/env python3
"""
Vue UK — King advance bookings scraper (2026-12-24)

Changes vs. previous version:
  • Pulls from ProxyScrape (5-min refresh), Proxifly (5-min), xyzs996 (30-min),
    and a minute-fresh raw list — 4 independent high-quality sources.
  • Validation timeout back to 8 s (5 s was causing false negatives on TLS).
  • Initial seed batch is 3× larger so a stale source can't zero the pool.
  • Adds a lightweight IP-reputation pre-check (ipinfo.io) before full auth,
    so dead proxies fail in ~1 s instead of waiting for a TLS timeout.

Requires: pip install curl_cffi
"""

import json
import re
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from queue import Empty, Queue
from typing import Any, Dict, List, Optional, Tuple

from curl_cffi import requests as cffi_requests

# ─── config ────────────────────────────────────────────────────────────────
FILM_ID = "HO00021059"
TARGET_DATE = "2026-12-24"
BASE_API = "https://www.myvue.com/api/microservice"

# ── speed / resilience tuning ──
POOL_SIZE             = 6
MAX_CONCURRENCY       = 3
REQUEST_RETRIES       = 5
PROXY_TIMEOUT          = 8       # 5 s caused too many false negatives
IP_CHECK_TIMEOUT       = 3       # fast pre-check before full auth
VALIDATE_WORKERS       = 100
MAX_VALIDATE_ATTEMPTS  = 500     # cap total wasted effort
INITIAL_SEED_MULTIPLIER = 3      # first batch = pool_size × 3

IMPERSONATE_PROFILES = ["chrome131", "chrome124", "chrome120", "safari18_0", "edge101"]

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

# ── HIGH-QUALITY UK PROXY SOURCES ──
# All are pre-filtered to GB or can be filtered client-side.
# Refresh cadence noted in comments.
UK_PROXY_SOURCES = [
    # ProxyScrape GB HTTP shard — refreshed every 5 min from v4 API
    "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/GB/http/data.txt",
    # ProxyScrape GB SOCKS5 shard — refreshed every 5 min
    "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/GB/socks5/data.txt",
    # Proxifly GB HTTPS shard — refreshed every 5 min
    "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/GB/data.txt",
    # xyzs996 GB list — verified, rechecked every 30 min
    "https://raw.githubusercontent.com/xyzs996/free-proxy-health-list/main/proxies/countries/gb/data.txt",
    # Minute-fresh raw list (global; we'll filter UK by trying auth anyway)
    "https://raw.githubusercontent.com/komutan234/Proxy-List-Free/main/proxies/http.txt",
]


# ─── proxy list fetching (parallel) ───────────────────────────────────────
def fetch_uk_proxies() -> List[str]:
    proxies: set = set()
    lock = threading.Lock()

    def _fetch_one(url: str) -> None:
        try:
            resp = cffi_requests.get(url, impersonate="chrome120", timeout=10)
            if resp.status_code != 200:
                return
            local = set()
            for line in resp.text.splitlines():
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                # Normalise protocol://ip:port -> http://ip:port
                if "://" in line:
                    proto, rest = line.split("://", 1)
                    if proto.lower() in ("http", "https", "socks4", "socks5"):
                        line = f"http://{rest}"
                raw = line.replace("http://", "")
                if re.match(r"^\d{1,3}(\.\d{1,3}){3}:\d+$", raw):
                    local.add(line)
            with lock:
                proxies.update(local)
            print(f"  · {len(local)} from {url.split('/')[-1]}")
        except Exception as exc:
            print(f"  ⚠ source failed {url.split('/')[-1]}: {exc}")

    with ThreadPoolExecutor(max_workers=len(UK_PROXY_SOURCES)) as ex:
        list(ex.map(_fetch_one, UK_PROXY_SOURCES))

    return list(proxies)


# ─── fast IP pre-check ────────────────────────────────────────────────────
def _proxy_reachable(proxy_url: str) -> bool:
    """1-second-ish check: does the proxy tunnel to ipinfo.io at all?"""
    try:
        resp = cffi_requests.get(
            "https://ipinfo.io/json",
            impersonate="chrome120",
            proxies={"http": proxy_url, "https": proxy_url},
            timeout=IP_CHECK_TIMEOUT,
        )
        return resp.status_code == 200 and "ip" in resp.text
    except Exception:
        return False


# ─── full auth validation ─────────────────────────────────────────────────
def _auth_on_proxy(proxy_url: str) -> Optional[cffi_requests.Session]:
    """
    Two-stage:
      1. Cheap IP reachability check (~1-3 s) — skips dead proxies fast.
      2. Full /auth/token with each impersonation profile.
    """
    if not _proxy_reachable(proxy_url):
        return None

    for profile in IMPERSONATE_PROFILES:
        try:
            session = cffi_requests.Session(impersonate=profile)
            resp = session.post(
                f"{BASE_API}/auth/token",
                headers=COMMON_HEADERS,
                proxies={"http": proxy_url, "https": proxy_url},
                timeout=PROXY_TIMEOUT,
            )
            if resp.status_code == 200 and "microservicesToken" in session.cookies:
                return session
        except Exception:
            continue
    return None


# ─── pool ─────────────────────────────────────────────────────────────────
class FastProxyPool:
    def __init__(self, target_size: int, max_concurrency: int):
        self.target_size = target_size
        self._available: Queue = Queue()
        self._sem = threading.Semaphore(max_concurrency)
        self._candidates: List[str] = []
        self._used = 0
        self._lock = threading.Lock()
        self._validate_attempts = 0
        self._stats = {"validated": 0, "failed_validation": 0, "died_in_use": 0}
        self._seeded = False

    def _fill_pool(self, initial: bool = False) -> None:
        need = self.target_size - self._available.qsize()
        if need <= 0 or self._validate_attempts >= MAX_VALIDATE_ATTEMPTS:
            return

        with self._lock:
            if self._used >= len(self._candidates):
                self._candidates = fetch_uk_proxies()
                self._used = 0
                if not self._candidates:
                    return

            multiplier = INITIAL_SEED_MULTIPLIER if initial else 6
            batch_size = min(
                need * multiplier,
                len(self._candidates) - self._used,
                MAX_VALIDATE_ATTEMPTS - self._validate_attempts,
            )
            batch = self._candidates[self._used : self._used + batch_size]
            self._used += batch_size
            self._validate_attempts += batch_size

        if not batch:
            return

        print(f"  · validating {len(batch)} candidate(s) …")
        with ThreadPoolExecutor(max_workers=VALIDATE_WORKERS) as ex:
            futures = {ex.submit(_auth_on_proxy, p): p for p in batch}
            for fut in as_completed(futures):
                if self._available.qsize() >= self.target_size:
                    for f in futures:
                        f.cancel()
                    break
                try:
                    session = fut.result()
                except Exception:
                    session = None
                if session:
                    self._available.put((futures[fut], session))
                    self._stats["validated"] += 1
                else:
                    self._stats["failed_validation"] += 1

        self._seeded = True
        print(
            f"  · pool now {self._available.qsize()}/{self.target_size} "
            f"(validated={self._stats['validated']}, "
            f"dead={self._stats['failed_validation']})"
        )

    def seed(self) -> None:
        """Initial aggressive seed."""
        self._fill_pool(initial=True)

    def acquire(self, timeout: float = 60.0) -> Optional[Tuple[str, cffi_requests.Session]]:
        if not self._sem.acquire(timeout=timeout):
            return None
        try:
            try:
                return self._available.get_nowait()
            except Empty:
                self._fill_pool()
                try:
                    return self._available.get(timeout=timeout)
                except Empty:
                    self._sem.release()
                    return None
        except Exception:
            self._sem.release()
            raise

    def release(self, pair: Tuple[str, cffi_requests.Session], ok: bool) -> None:
        if ok:
            self._available.put(pair)
        else:
            self._stats["died_in_use"] += 1
        self._sem.release()

    def stats(self) -> Dict[str, int]:
        return {**self._stats, "available": self._available.qsize()}


POOL: Optional[FastProxyPool] = None


# ─── API ──────────────────────────────────────────────────────────────────
def api_get(path: str, retries: int = REQUEST_RETRIES) -> Dict[str, Any]:
    last_err: Optional[Exception] = None
    for attempt in range(retries):
        pair = POOL.acquire()
        if pair is None:
            raise RuntimeError("Proxy pool exhausted")
        proxy_url, session = pair
        try:
            resp = session.get(
                f"{BASE_API}{path}",
                headers=COMMON_HEADERS,
                proxies={"http": proxy_url, "https": proxy_url},
                timeout=20,
            )
            if resp.status_code == 200:
                POOL.release(pair, ok=True)
                return resp.json()
            last_err = RuntimeError(f"HTTP {resp.status_code} via {proxy_url}")
            POOL.release(pair, ok=False)
        except Exception as exc:
            last_err = exc
            POOL.release(pair, ok=False)
        if attempt < retries - 1:
            time.sleep(0.3 * (attempt + 1))
    raise RuntimeError(f"All {retries} attempts failed for {path}: {last_err}")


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
                sessions.append(
                    {
                        "cinemaId": cinema_id,
                        "cinemaName": cinema_name,
                        "sessionId": sess["sessionId"],
                        "date": TARGET_DATE,
                        "formattedPrice": sess.get("formattedPrice", "0"),
                    }
                )
    return sessions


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


def aggregate(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    agg: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {
            "shows": 0, "tickets": 0, "capacity": 0, "gross": 0.0,
            "theatres": set(), "FF": 0, "HF": 0,
        }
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
    global POOL
    print(f"▸ Vue UK scraper — film={FILM_ID}  date={TARGET_DATE}")
    t_start = time.time()

    POOL = FastProxyPool(target_size=POOL_SIZE, max_concurrency=MAX_CONCURRENCY)

    print("▸ seeding proxy pool (aggressive initial batch) …")
    POOL.seed()
    if POOL._available.qsize() == 0:
        print(
            "✗ still zero proxies after aggressive seeding.\n"
            "  → Your network may be blocking proxy traffic entirely.\n"
            "  → Or all 5 sources returned stale lists simultaneously.\n"
            "  → Try again in 5 min (ProxyScrape/Proxifly refresh on a cron).",
            file=sys.stderr,
        )
        return 1
    print(f"  ✓ pool ready ({POOL._available.qsize()} validated)")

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
    with ThreadPoolExecutor(max_workers=MAX_CONCURRENCY) as pool:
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
    with ThreadPoolExecutor(max_workers=MAX_CONCURRENCY) as pool:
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
            if done % 10 == 0 or done == len(all_sessions):
                print(
                    f"    … {done}/{len(all_sessions)} ({len(failed_sessions)} failed) "
                    f"| pool: {POOL.stats()}"
                )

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
    print(f"  Pool stats : {POOL.stats()}")
    print(f"  Total time : {elapsed:.1f}s")
    print("═" * 72)

    out = {
        "date": TARGET_DATE,
        "filmId": FILM_ID,
        "aggregate": row,
        "sessions_total": len(all_sessions),
        "seats_fetched": len(seat_results),
        "seats_failed": len(failed_sessions),
        "pool_stats": POOL.stats(),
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
