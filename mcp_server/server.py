"""Stateless MCP server over the published Brevard dataset.

Holds no database of its own: it reads the same published Parquet the UI and the
CRM read, resolved from a `latest.json` pointer that may be a local path, a
GitHub Pages URL, or an IPFS gateway URL. Nothing here is hosted, so it adds no
ongoing infrastructure cost -- each consumer runs it locally.

    DATASET_URL=https://<host>/data/latest.json python -m mcp_server.server
"""
from __future__ import annotations

import json
import os
import urllib.request
from typing import Any

import duckdb
from mcp.server.mcpserver import MCPServer   # mcp>=2.0 (was FastMCP in 1.x)

DATASET_URL = os.getenv("DATASET_URL", "data/latest.json")
EARTH_MI = 3958.8

mcp = MCPServer("brevard-property-intelligence")
_state: dict[str, Any] = {}


def _load() -> tuple[duckdb.DuckDBPyConnection, dict]:
    """Connect once and register every table named in the manifest."""
    if "con" in _state:
        return _state["con"], _state["manifest"]

    if DATASET_URL.startswith(("http://", "https://")):
        with urllib.request.urlopen(DATASET_URL, timeout=60) as r:
            manifest = json.load(r)
        root = DATASET_URL.rsplit("/", 1)[0]
    else:
        manifest = json.loads(open(DATASET_URL).read())
        root = os.path.dirname(os.path.abspath(DATASET_URL))

    con = duckdb.connect()
    if root.startswith("http"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
    for name, t in manifest["tables"].items():
        files = [f"'{root}/{t['path']}{f}'" for f in t["files"]]
        con.execute(f"CREATE OR REPLACE VIEW {name} AS "
                    f"SELECT * FROM read_parquet([{','.join(files)}])")
    _state.update(con=con, manifest=manifest)
    return con, manifest


def _rows(con, sql: str, params: list | None = None) -> list[dict]:
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


# NB: binds three parameters -- centre latitude appears twice. Operands are
# parenthesised so a negative longitude can never render as `lon--80.8`, where
# `--` would open a SQL comment and silently truncate the statement.
HAVERSINE = (f"{EARTH_MI}*2*asin(sqrt(pow(sin(radians(lat-(?))/2),2)"
             f"+cos(radians(?))*cos(radians(lat))"
             f"*pow(sin(radians(lon-(?))/2),2)))")


def _haversine_params(lat: float, lon: float) -> list[float]:
    return [lat, lat, lon]


@mcp.tool()
def describe_dataset() -> dict:
    """Dataset version, per-table row counts, CIDs, coverage and known limitations."""
    _, m = _load()
    return {
        "dataset_version": m["dataset_version"],
        "county": m["county"],
        "generated_at": m["generated_at"],
        "contract_version": m.get("contract_version"),
        "tables": {k: {"rows": v["row_count"], "cid": v.get("cid")}
                   for k, v in m["tables"].items()},
        "ipfs": m.get("ipfs", {}),
        "coverage": m.get("coverage", {}),
        "limitations": m.get("limitations", []),
    }


@mcp.tool()
def search_properties(center_lat: float, center_lon: float, radius_miles: float,
                      min_roof_age_years: int | None = None,
                      out_of_area_owner: bool | None = None,
                      max_results: int = 50) -> dict:
    """Properties within a radius, optionally filtered by roof age and owner location.

    roof_age_years is NULL when its basis is UNKNOWN, so such parcels never
    silently satisfy a minimum-age filter. Each result reports its roof_age_basis.
    """
    con, m = _load()
    import math
    d_lat = radius_miles / 69.0
    d_lon = radius_miles / (69.0 * max(0.1, abs(math.cos(math.radians(center_lat)))))

    dist = HAVERSINE
    where = ["lat BETWEEN ? AND ?", "lon BETWEEN ? AND ?"]
    # bound in the order the placeholders appear in the final statement
    params: list = [center_lat - d_lat, center_lat + d_lat,
                    center_lon - d_lon, center_lon + d_lon]
    if min_roof_age_years is not None:
        where.append("roof_age_years >= ?")
        params.append(min_roof_age_years)
    if out_of_area_owner:
        where.append("owner_is_out_of_area")

    sql = (f"SELECT parcel_id, situs_address, situs_city, owner_name, owner_state, "
           f"year_built, roof_age_years, roof_age_basis, owner_tenure_years, "
           f"owner_tenure_basis, owner_is_out_of_area, lat, lon, "
           f"round({dist},2) AS distance_miles, source_system, run_id "
           f"FROM properties WHERE {' AND '.join(where)} AND {dist} <= ? "
           f"ORDER BY roof_age_years DESC NULLS LAST LIMIT ?")
    bound = (_haversine_params(center_lat, center_lon)   # SELECT distance_miles
             + params                                     # bbox (+ optional roof age)
             + _haversine_params(center_lat, center_lon)  # WHERE distance
             + [radius_miles, max_results])
    rows = _rows(con, sql, bound)
    return {"dataset_version": m["dataset_version"], "count": len(rows),
            "results": rows}


@mcp.tool()
def search_permits(is_roofing: bool = True, is_open: bool | None = None,
                   min_open_years: float | None = None,
                   city: str | None = None, max_results: int = 50) -> dict:
    """Permits, defaulting to roofing. Ordered by how long they have been open.

    permit_status_normalized UNKNOWN counts as open and is reported as such
    rather than being silently ranked among confirmed open permits.
    """
    con, m = _load()
    if "permits" not in m["tables"]:
        return {"error": "permits not present in this dataset version",
                "dataset_version": m["dataset_version"]}
    where, params = ["1=1"], []
    if is_roofing:
        where.append("is_roofing")
    if is_open is not None:
        where.append("is_open" if is_open else "NOT is_open")
    if min_open_years is not None:
        where.append("permit_open_days >= ?")
        params.append(int(min_open_years * 365))
    if city:
        where.append("upper(permit_address) LIKE ?")
        params.append(f"%{city.upper()}%")
    rows = _rows(con,
        f"SELECT permit_number, permit_type, permit_status_raw, "
        f"permit_status_normalized, is_open, CAST(issued_date AS VARCHAR) issued_date, "
        f"permit_open_days, round(permit_open_days/365.0,1) open_years, "
        f"permit_address, parcel_id, match_method, match_confidence, "
        f"contractor_entity_id, source_system, run_id "
        f"FROM permits WHERE {' AND '.join(where)} "
        f"ORDER BY permit_open_days DESC NULLS LAST LIMIT ?", params + [max_results])
    return {"dataset_version": m["dataset_version"], "count": len(rows),
            "note": "contractor_entity_id and BBB rating are null where not "
                    "harvested; they are never inferred",
            "results": rows}


@mcp.tool()
def get_property(parcel_id: str) -> dict:
    """One parcel by its FDOR PARCEL_ID, with its permit history."""
    con, m = _load()
    # loaded_at is TIMESTAMP; cast like every other date column here, or
    # json.dumps chokes on the raw datetime (found by testing this tool
    # against the live dataset, not assumed).
    prop = _rows(con, "SELECT * REPLACE (CAST(loaded_at AS VARCHAR) AS loaded_at) "
                      "FROM properties WHERE parcel_id = ?", [parcel_id])
    if not prop:
        return {"error": "not found", "parcel_id": parcel_id}
    permits = []
    if "permits" in m["tables"]:
        permits = _rows(con,
            "SELECT permit_number, permit_type, permit_status_raw, is_open, "
            "is_roofing, CAST(issued_date AS VARCHAR) issued_date, permit_open_days "
            "FROM permits WHERE parcel_id = ? ORDER BY issued_date DESC", [parcel_id])
    return {"dataset_version": m["dataset_version"], "property": prop[0], "permits": permits}


@mcp.tool()
def get_contractor(entity_id: str) -> dict:
    """A contractor by entity_id, with the permits harvested for them.

    bbb_available is always false: bbb.org returns a Cloudflare bot challenge
    on every request (checked directly, including robots.txt itself), so
    ratings cannot be harvested at any real scale. This is the honest value,
    not a fabricated or guessed score.
    """
    con, m = _load()
    if "contractors" not in m["tables"]:
        return {"error": "contractors not present in this dataset version",
                "dataset_version": m["dataset_version"]}
    # loaded_at/bbb_harvested_at are TIMESTAMP; cast to VARCHAR like every
    # other date column returned here, or json.dumps chokes on the raw
    # datetime (the same class of bug already fixed for issued_date below).
    rows = _rows(con, "SELECT * REPLACE (CAST(loaded_at AS VARCHAR) AS loaded_at, "
                      "CAST(bbb_harvested_at AS VARCHAR) AS bbb_harvested_at) "
                      "FROM contractors WHERE entity_id = ?", [entity_id])
    if not rows:
        return {"error": "not found", "entity_id": entity_id}
    permits = _rows(con,
        "SELECT permit_number, permit_address, permit_status_normalized, "
        "is_open, CAST(issued_date AS VARCHAR) issued_date "
        "FROM permits WHERE contractor_entity_id = ? ORDER BY issued_date DESC",
        [entity_id])
    return {"dataset_version": m["dataset_version"], "contractor": rows[0], "permits": permits}


@mcp.tool()
def get_run_history(limit: int = 10) -> dict:
    """Pipeline run history: timestamps, record counts, deltas and limitations."""
    _, m = _load()
    path = os.path.join(os.path.dirname(os.path.abspath(DATASET_URL)), "runs.json") \
        if not DATASET_URL.startswith("http") else None
    if path and os.path.exists(path):
        return {"runs": json.loads(open(path).read())[-limit:]}
    return {"runs": [{"run_id": m.get("run_id"),
                      "dataset_version": m["dataset_version"],
                      "generated_at": m["generated_at"],
                      "records": {k: v["row_count"] for k, v in m["tables"].items()},
                      "limitations": m.get("limitations", [])}]}


if __name__ == "__main__":
    mcp.run()
