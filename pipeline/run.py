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
from pipeline.sources.accela_contractor_detail import extract as extract_contractors
from pipeline.sources.overture_places import extract as extract_places
from pipeline.transform.businesses import build as build_businesses
from pipeline.transform.contractors import build as build_contractors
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
    for table in ("properties", "permits", "contractors", "businesses"):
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
    contractor_stats: dict = {}
    have_permits = any((C.RAW / "accela").glob("*.csv")) if (C.RAW / "accela").exists() else False
    if have_permits:
        build_permits(run_id=run_id, con=con)
        link_stats = link(con, current_year=started.year)

        # Contractor identity isn't in the bulk export -- only on each
        # permit's own detail page. Bounded to open roofing permits: this is
        # exactly what the README's demo asks about, and scraping all 400k+
        # permits for a criterion this narrow isn't proportional.
        targets = [r[0] for r in con.execute(
            "SELECT permit_number FROM permits WHERE is_roofing AND is_open").fetchall()]
        extraction = extract_contractors(targets)
        contractor_stats = build_contractors(con)
        contractor_stats["extraction"] = extraction

    # No scraping, no bot-blocking, no credentials -- a public S3 Parquet
    # dataset filtered to Brevard, same city gazetteer used for
    # owner_is_out_of_area so the two can't disagree on the county boundary.
    business_stats = extract_places()
    business_stats.update(build_businesses(run_id=run_id, con=con))

    counts = {}
    for t in ("properties", "permits", "contractors", "businesses"):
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
        "Contractor identity is only on each permit's own Accela detail page, "
        "not the bulk export; harvested for open roofing permits only (what the "
        "demo asks about), not all 400k+ permits, to keep load on the county "
        "portal proportional to the need.",
        "BBB (bbb.org) returns a Cloudflare bot challenge on every request, "
        "including robots.txt itself; ratings cannot be harvested at any real "
        "scale, so bbb_available=false is the honest value for every "
        "contractor rather than a fabricated or guessed score.",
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
        "contractor_stats": contractor_stats,
        "business_stats": business_stats,
        "limitations": limitations,
    }
    runs = json.loads(RUNS_FILE.read_text()) if RUNS_FILE.exists() else []
    runs.append(record)
    RUNS_FILE.write_text(json.dumps(runs, indent=2))

    return record


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
