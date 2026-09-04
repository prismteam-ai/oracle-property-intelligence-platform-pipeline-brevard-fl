"""FDOR Cadastral Centroids extractor — the Brevard property spine.

Windows on OBJECTID rather than paginating with resultOffset: the ArcGIS
service rejects offsets past ~172,000 ("Invalid query parameters"), so deep
pagination cannot reach all 347,497 Brevard parcels. OBJECTID ranges are
offset-free, resumable, and parallelisable.
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import requests

from pipeline import config as C

WORKERS = 8          # polite concurrency against a public ArcGIS service
WINDOW = 2000        # OBJECTID span per request; server maxRecordCount is 2000
UA = "oracle-property-intelligence-brevard/1.0 (+github actions; public data ingest)"


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": UA})
    return s


def record_hash(attrs: dict) -> str:
    payload = json.dumps(attrs, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


def oid_bounds(sess: requests.Session) -> tuple[int, int, int]:
    """(min_oid, max_oid, count) for the county."""
    stats = ('[{"statisticType":"min","onStatisticField":"OBJECTID","outStatisticFieldName":"mn"},'
             '{"statisticType":"max","onStatisticField":"OBJECTID","outStatisticFieldName":"mx"}]')
    r = sess.get(f"{C.FDOR_LAYER}/query",
                 params={"where": f"CO_NO={C.FDOR_CO_NO}", "outStatistics": stats, "f": "json"},
                 timeout=90)
    r.raise_for_status()
    a = r.json()["features"][0]["attributes"]
    c = sess.get(f"{C.FDOR_LAYER}/query",
                 params={"where": f"CO_NO={C.FDOR_CO_NO}", "returnCountOnly": "true", "f": "json"},
                 timeout=90)
    return int(a["mn"]), int(a["mx"]), int(c.json()["count"])


def fetch_window(sess: requests.Session, lo: int, hi: int, retries: int = 4) -> list[dict]:
    params = {
        "where": f"CO_NO={C.FDOR_CO_NO} AND OBJECTID>={lo} AND OBJECTID<{hi}",
        "outFields": ",".join(C.FDOR_FIELDS),
        "outSR": 4326,
        "f": "json",
    }
    delay = 2.0
    for attempt in range(retries):
        try:
            r = sess.get(f"{C.FDOR_LAYER}/query", params=params, timeout=120)
            r.raise_for_status()
            body = r.json()
            if "error" in body:
                raise RuntimeError(f"ArcGIS error window {lo}-{hi}: {body['error']}")
            return body.get("features", [])
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(delay)
            delay *= 2
    return []


def extract(max_windows: int | None = None, out_dir: Path | None = None) -> dict:
    out_dir = out_dir or (C.RAW / "fdor")
    out_dir.mkdir(parents=True, exist_ok=True)
    sess = _session()

    started = datetime.now(timezone.utc)
    mn, mx, total = oid_bounds(sess)
    windows = [(lo, min(lo + WINDOW, mx + 1)) for lo in range(mn, mx + 1, WINDOW)]
    if max_windows is not None:
        windows = windows[:max_windows]

    todo = [(i, lo, hi) for i, (lo, hi) in enumerate(windows)
            if not ((out_dir / f"oid-{i:04d}.ndjson").exists()
                    and (out_dir / f"oid-{i:04d}.ndjson").stat().st_size > 0)]

    written = fetched = 0
    lock = threading.Lock()

    def do(job) -> int:
        i, lo, hi = job
        feats = fetch_window(sess, lo, hi)
        target = out_dir / f"oid-{i:04d}.ndjson"
        tmp = target.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            for f in feats:
                a = dict(f.get("attributes", {}))
                g = f.get("geometry") or {}
                a["_lon"], a["_lat"] = g.get("x"), g.get("y")
                a["_hash"] = record_hash(f.get("attributes", {}))
                fh.write(json.dumps(a, separators=(",", ":")) + "\n")
        tmp.rename(target)   # atomic: a partial window never looks complete to a resume
        return len(feats)

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for n in ex.map(do, todo):
            with lock:
                written += 1
                fetched += n

    return {
        "source_system": C.FDOR_SOURCE_SYSTEM,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "server_count": total,
        "oid_range": [mn, mx],
        "windows_total": len(windows),
        "windows_written_this_run": written,
        "records_fetched_this_run": fetched,
        "out_dir": str(out_dir),
    }


if __name__ == "__main__":
    import sys
    n = int(sys.argv[1]) if len(sys.argv) > 1 else None
    print(json.dumps(extract(max_windows=n), indent=2))
