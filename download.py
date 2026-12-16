"""Download NYC TLC trip records (public: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
into data/landing. Parallel, idempotent (skips files whose size matches the server's), atomic
(writes .part then renames). Usage: python download.py [months] [first YYYY-MM]"""

import concurrent.futures as cf
import sys
import time
import urllib.request
from pathlib import Path

BASE = "https://d37ci6vzurychx.cloudfront.net"
LANDING = Path(__file__).parent / "data" / "landing"
HEADERS = {"User-Agent": "taxi-lakehouse-downloader"}


def months(first: str, n: int):
    y, m = map(int, first.split("-"))
    for _ in range(n):
        yield f"{y}-{m:02d}"
        m += 1
        if m > 12:
            y, m = y + 1, 1


def fetch(url: str, dest: Path) -> str:
    req = urllib.request.Request(url, method="HEAD", headers=HEADERS)
    with urllib.request.urlopen(req, timeout=30) as r:
        size = int(r.headers["Content-Length"])
    if dest.exists() and dest.stat().st_size == size:
        return f"skip {dest.name}"
    part = dest.with_suffix(".part")
    for attempt in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=60) as r, open(part, "wb") as f:
                while chunk := r.read(1 << 20):
                    f.write(chunk)
            if part.stat().st_size == size:
                part.replace(dest)
                return f"got {dest.name} {size / 1e6:.0f} MB"
        except OSError as e:
            err = e
            time.sleep(10 * (attempt + 1))  # network blips (DNS, resets) usually clear in seconds
    raise RuntimeError(f"{dest.name}: failed after 5 attempts ({err})")


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 24
    first = sys.argv[2] if len(sys.argv) > 2 else "2024-10"
    (LANDING / "reference").mkdir(parents=True, exist_ok=True)
    jobs = [(f"{BASE}/misc/taxi_zone_lookup.csv", LANDING / "reference" / "taxi_zone_lookup.csv")]
    for kind in ("fhvhv", "yellow"):
        (LANDING / kind).mkdir(parents=True, exist_ok=True)
        jobs += [(f"{BASE}/trip-data/{kind}_tripdata_{ym}.parquet", LANDING / kind / f"{kind}_tripdata_{ym}.parquet")
                 for ym in months(first, n)]
    with cf.ThreadPoolExecutor(6) as pool:
        failed = 0
        for fut in cf.as_completed([pool.submit(fetch, u, d) for u, d in jobs]):
            try:
                print(fut.result(), flush=True)
            except RuntimeError as e:  # one bad file must not stop the rest; rerun picks it up
                failed += 1
                print(f"FAILED {e}", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
