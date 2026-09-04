"""Write contract tables to partitioned Parquet + latest.json.

Row groups are kept small (64k rows) so a radius query's byte-range reads stay
tight: combined with the geohash ordering applied in the transform, lat/lon
min/max stats let DuckDB skip most row groups without downloading them.
"""
from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from pipeline import config as C

# Small row groups so a radius query's byte-range reads stay tight. Combined with
# geohash ordering, lat/lon min/max stats let DuckDB skip most groups.
ROW_GROUP_SIZE = 10_000


def _default_pages_base_url() -> str:
    """The Pages URL this run will actually deploy to.

    Derived from GITHUB_REPOSITORY (Actions sets this to "owner/repo"
    automatically) so a fork publishes a manifest pointing at itself, not
    at whatever repo the code happened to originate from. An explicit
    PAGES_BASE_URL env var wins outright, for a custom domain or other
    override; a hardcoded fallback covers local/dev runs outside Actions.
    """
    if override := os.environ.get("PAGES_BASE_URL"):
        return override.rstrip("/")
    if repo := os.environ.get("GITHUB_REPOSITORY"):
        owner, _, name = repo.partition("/")
        return f"https://{owner}.github.io/{name}/data"
    return (
        "https://prismteam-ai.github.io/"
        "oracle-property-intelligence-platform-pipeline-brevard-fl/data"
    )


PAGES_BASE_URL_DEFAULT = _default_pages_base_url()


def write_table(con: duckdb.DuckDBPyConnection, table: str, out_dir: Path,
                partition_by: str | None = None) -> list[dict]:
    """Write one contract table; returns per-file metadata."""
    out_dir.mkdir(parents=True, exist_ok=True)
    files: list[dict] = []

    if partition_by:
        parts = [r[0] for r in con.execute(
            f"SELECT DISTINCT {partition_by} FROM {table} "
            f"WHERE {partition_by} IS NOT NULL ORDER BY 1").fetchall()]
        parts.append(None)  # rows with no partition value still have to ship
    else:
        parts = [None]

    for part in parts:
        if partition_by and part is not None:
            where, name = f"WHERE {partition_by} = '{part}'", f"part-{part}.parquet"
        elif partition_by:
            where, name = f"WHERE {partition_by} IS NULL", "part-unknown.parquet"
        else:
            where, name = "", f"{table}.parquet"

        target = out_dir / name
        n = con.execute(f"SELECT count(*) FROM {table} {where}").fetchone()[0]
        if n == 0:
            continue
        # only the geospatially sorted tables carry the internal _geohash column
        has_gh = con.execute(
            "SELECT count(*) FROM duckdb_columns() "
            "WHERE table_name = ? AND column_name = '_geohash'", [table]).fetchone()[0]
        sel = "SELECT * RENAME (_geohash AS geohash)" if has_gh else "SELECT *"
        con.execute(f"""
            COPY ({sel} FROM {table} {where})
            TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD,
                           ROW_GROUP_SIZE {ROW_GROUP_SIZE})
        """)
        files.append({"file": name, "rows": n, "bytes": target.stat().st_size})
    return files


def collect_coverage(con: duckdb.DuckDBPyConnection) -> dict:
    """Basis distributions for the UI coverage panel and the CRM's, so neither
    recomputes them client-side over hundreds of thousands of rows."""
    def dist(col: str) -> dict:
        try:
            return {str(k): int(v) for k, v in con.execute(
                f"SELECT {col}, count(*) FROM properties GROUP BY 1 ORDER BY 2 DESC"
            ).fetchall()}
        except Exception:
            return {}

    cov = {"roof_age_basis": dist("roof_age_basis"),
           "owner_tenure_basis": dist("owner_tenure_basis")}
    try:
        cov["contractor_coverage"] = dict(con.execute(
            "SELECT 'open_roofing_permits_with_contractor', count(*) FROM permits "
            "WHERE is_roofing AND is_open AND contractor_entity_id IS NOT NULL "
            "UNION ALL "
            "SELECT 'open_roofing_permits_total', count(*) FROM permits "
            "WHERE is_roofing AND is_open"
        ).fetchall())
    except Exception:
        cov["contractor_coverage"] = {}
    try:
        cov["act_yr_blt_decade"] = {str(int(k)): int(v) for k, v in con.execute(
            "SELECT (year_built // 10) * 10 AS d, count(*) FROM properties "
            "WHERE year_built IS NOT NULL GROUP BY 1 ORDER BY 1"
        ).fetchall()}
    except Exception:
        cov["act_yr_blt_decade"] = {}
    return cov


def build_manifest(run_id: str, dataset_version: str, tables: dict,
                   base_url: str = PAGES_BASE_URL_DEFAULT, ipfs: dict | None = None) -> dict:
    return {
        "dataset_version": dataset_version,
        "run_id": run_id,
        "county": C.COUNTY_NAME,
        "county_fips": C.COUNTY_FIPS,
        "fdor_co_no": C.FDOR_CO_NO,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "base_url": base_url,
        "ipfs": ipfs or {"root_cid": None, "ipns": None},
        "contract_version": "1.1",
        "tables": tables,
    }


KEEP_VERSIONS = 2   # current + one prior, so a consumer mid-fetch is not orphaned


def prune_versions(data_dir: Path, keep: int = KEEP_VERSIONS) -> list[str]:
    """Drop old immutable version directories.

    Versions are immutable so consumers can pin them, but they accumulate: four
    runs reached 342 MB. Keep the newest few; the rest live on in IPFS by CID.
    """
    vdir = data_dir / "v"
    if not vdir.exists():
        return []
    versions = sorted((d for d in vdir.iterdir() if d.is_dir()),
                      key=lambda d: d.stat().st_mtime, reverse=True)
    dropped = []
    for d in versions[keep:]:
        shutil.rmtree(d)
        dropped.append(d.name)
    return dropped


def publish(con: duckdb.DuckDBPyConnection, run_id: str, dataset_version: str,
            data_dir: Path | None = None, ipfs: dict | None = None) -> dict:
    data_dir = data_dir or C.DATA
    vdir = data_dir / "v" / dataset_version
    # geohash4 gives ~8 spatially-compact partitions; zip3 gave only 3 and pruned
    # nothing for radius queries (a single county is 1-2 zip3 values).
    spec = {"properties": "geohash4", "permits": None,
            "contractors": None, "businesses": None, "runs": None}

    tables: dict = {}
    for table, part_col in spec.items():
        if not con.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE table_name = ?", [table]
        ).fetchone()[0]:
            continue
        files = write_table(con, table, vdir / table, partition_by=part_col)
        tables[table] = {
            "path": f"v/{dataset_version}/{table}/",
            "files": [f["file"] for f in files],
            "row_count": sum(f["rows"] for f in files),
            "bytes": sum(f["bytes"] for f in files),
            "partitioned_by": part_col,
            "sorted_by": "geohash" if part_col else None,
            "prune_key": "geohash" if part_col else None,
            "schema_version": "1.1.0",
            "cid": None,
        }

    manifest = build_manifest(run_id, dataset_version, tables, ipfs=ipfs)
    manifest["coverage"] = collect_coverage(con)
    manifest["pruned_versions"] = prune_versions(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "latest.json").write_text(json.dumps(manifest, indent=2))
    (vdir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest
