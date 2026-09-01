"""Pipeline orchestrator: transform -> reconcile -> run history -> publish.

Extraction is a separate step (pipeline.sources.*) because it is the slow,
network-bound part and is cached between runs. This module is the idempotent
part: it can be re-run over the same raw payloads and produce the same output.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from pipeline import config as C
from pipeline.publish.parquet import publish
from pipeline.reconcile.link import link
from pipeline.transform.permits import build as build_permits
from pipeline.transform.properties import build as build_properties

RUNS_FILE = C.DATA / "runs.json"


def _previous_counts() -> dict:
    """Row counts from the last run, for delta reporting."""
    if not RUNS_FILE.exists():
        return {}
    try:
        runs = json.loads(RUNS_FILE.read_text())
        return runs[-1].get("records_by_table", {}) if runs else {}
    except Exception:
        return {}


def _source_inventory(con: duckdb.DuckDBPyConnection) -> list[dict]:
    """Per-source record counts and provenance, read back from the data itself."""
    out = []
    for table in ("properties", "permits"):
        try:
            rows = con.execute(f"""
                SELECT source_system, count(*) n, max(source_artifact_uri) uri,
                       max(loaded_at) loaded
                FROM {table} GROUP BY 1 ORDER BY n DESC""").fetchall()
        except duckdb.Error:
            continue
        for s, n, uri, loaded in rows:
            out.append({"source_system": s, "table": table, "records": int(n),
                        "uri": uri, "status": "loaded",
                        "collected_at": str(loaded)})
    return out


def run(dataset_version: str | None = None, run_id: str | None = None) -> dict:
    started = datetime.now(timezone.utc)
    run_id = run_id or started.strftime("r%Y%m%d%H%M")
    dataset_version = dataset_version or f"{started.strftime('%Y-%m-%d')}.{run_id}"

    con = duckdb.connect()
    build_properties(run_id=run_id, dataset_version=dataset_version, con=con)

    link_stats: dict = {}
    have_permits = any((C.RAW / "accela").glob("*.csv")) if (C.RAW / "accela").exists() else False
    if have_permits:
        build_permits(run_id=run_id, con=con)
        link_stats = link(con, current_year=started.year)

    counts = {}
    for t in ("properties", "permits"):
        try:
            counts[t] = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        except duckdb.Error:
            pass

    prev = _previous_counts()
    deltas = {t: counts[t] - prev.get(t, 0) for t in counts}
    sources = _source_inventory(con)

    limitations = [
        "BCPAO, brevardfl.gov, BASS and FL DBPR return HTTP 403 to automated and "
        "non-US traffic (Cloudflare); ingestion runs from a US-hosted runner.",
        "Accela Construct API requires a registered App ID; the public Citizen "
        "Access portal is used instead and is the slowest source in the pipeline.",
        "FDOR ArcGIS rejects resultOffset beyond ~172,000, so extraction windows "
        "on OBJECTID rather than paginating.",
        "The FDOR statewide layer carries only current-roll-year sales, so owner "
        "tenure cannot be established from it alone.",
        "Accela permit history begins in 2003; earlier permits are not exposed.",
    ]

    manifest = publish(con, run_id=run_id, dataset_version=dataset_version)
    manifest["sources"] = sources
    manifest["limitations"] = limitations
    manifest["link_stats"] = link_stats
    (C.DATA / "latest.json").write_text(json.dumps(manifest, indent=2))
    (C.DATA / "v" / dataset_version / "manifest.json").write_text(json.dumps(manifest, indent=2))

    # CIDs are part of publishing, not an afterthought: running it separately
    # meant a re-run could leave latest.json without them.
    from pipeline.publish.ipfs import publish as publish_ipfs
    ipfs_result = publish_ipfs()

    record = {
        "run_id": run_id,
        "ipfs": ipfs_result,
        "dataset_version": dataset_version,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "records_by_table": counts,
        "deltas": deltas,
        "sources": [s["source_system"] for s in sources],
        "link_stats": link_stats,
        "limitations": limitations,
    }
    runs = json.loads(RUNS_FILE.read_text()) if RUNS_FILE.exists() else []
    runs.append(record)
    RUNS_FILE.write_text(json.dumps(runs, indent=2))

    return record


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
