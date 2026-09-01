"""Transform raw FDOR records into the contract `properties` table.

Owns the derived signals the CRM consumes (roof_age_years + basis,
owner_tenure_years, owner_is_out_of_area) so the two UIs cannot disagree.

Rows are sorted by geohash before writing so Parquet row-group min/max stats on
lat/lon let DuckDB skip most row groups during radius queries over HTTP range
reads. (zip3 partitioning alone prunes almost nothing inside a single county.)
"""
from __future__ import annotations

from datetime import datetime, timezone

import duckdb

from pipeline import config as C

_B32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def geohash(lat: float | None, lon: float | None, precision: int = 9) -> str:
    """Standard geohash. Sorting by this clusters nearby parcels in the file."""
    if lat is None or lon is None:
        return ""
    lat_r, lon_r = (-90.0, 90.0), (-180.0, 180.0)
    out, bit, ch, even = [], 0, 0, True
    while len(out) < precision:
        if even:
            mid = (lon_r[0] + lon_r[1]) / 2
            if lon > mid:
                ch = (ch << 1) | 1; lon_r = (mid, lon_r[1])
            else:
                ch <<= 1; lon_r = (lon_r[0], mid)
        else:
            mid = (lat_r[0] + lat_r[1]) / 2
            if lat > mid:
                ch = (ch << 1) | 1; lat_r = (mid, lat_r[1])
            else:
                ch <<= 1; lat_r = (lat_r[0], mid)
        even = not even
        bit += 1
        if bit == 5:
            out.append(_B32[ch]); bit = ch = 0
    return "".join(out)


def build(run_id: str, dataset_version: str, con: duckdb.DuckDBPyConnection | None = None):
    """Read raw ndjson -> contract properties table, geospatially sorted."""
    con = con or duckdb.connect()
    con.create_function(
        "geohash", lambda la, lo: geohash(la, lo), ["DOUBLE", "DOUBLE"], "VARCHAR"
    )

    raw_glob = str(C.RAW / "fdor" / "*.ndjson")
    cities = "(" + ",".join(f"'{c}'" for c in sorted(C.BREVARD_CITIES)) + ")"
    now_year = datetime.now(timezone.utc).year

    con.execute(f"""
    CREATE OR REPLACE TABLE properties AS
    WITH src AS (SELECT * FROM read_json_auto('{raw_glob}', union_by_name=true)),
    base AS (
      SELECT
        CAST(PARCEL_ID AS VARCHAR)                                   AS parcel_id,
        upper(regexp_replace(CAST(PARCEL_ID AS VARCHAR),'[^A-Za-z0-9]','','g')) AS parcel_id_norm,
        CAST(_lat AS DOUBLE)                                         AS lat,
        CAST(_lon AS DOUBLE)                                         AS lon,
        nullif(nullif(trim(CAST(PHY_ADDR1 AS VARCHAR)),''),'UNKNOWN')  AS situs_address,
        nullif(nullif(trim(CAST(PHY_CITY AS VARCHAR)),''),'UNKNOWN')   AS situs_city,
        CASE WHEN PHY_ZIPCD IS NULL OR CAST(PHY_ZIPCD AS BIGINT)=0 THEN NULL
             ELSE lpad(CAST(CAST(PHY_ZIPCD AS BIGINT) AS VARCHAR),5,'0') END AS situs_zip,
        nullif(nullif(trim(CAST(OWN_NAME AS VARCHAR)),''),'UNKNOWN')   AS owner_name,
        nullif(nullif(trim(CAST(OWN_CITY AS VARCHAR)),''),'UNKNOWN')   AS owner_city,
        nullif(trim(CAST(OWN_STATE AS VARCHAR)),'')                  AS owner_state,
        CASE WHEN OWN_ZIPCD IS NULL OR CAST(OWN_ZIPCD AS BIGINT)=0 THEN NULL
             ELSE lpad(CAST(CAST(OWN_ZIPCD AS BIGINT) AS VARCHAR),5,'0') END AS owner_zip,
        nullif(CAST(ACT_YR_BLT AS INTEGER),0)                        AS year_built,
        nullif(CAST(EFF_YR_BLT AS INTEGER),0)                        AS eff_year_built,
        nullif(CAST(SALE_YR1 AS INTEGER),0)                          AS last_sale_year,
        nullif(CAST(TRY_CAST(SALE_MO1 AS INTEGER) AS INTEGER),0)     AS last_sale_month,
        nullif(CAST(SALE_PRC1 AS BIGINT),0)                          AS last_sale_price,
        CAST(JV AS BIGINT)                                           AS just_value,
        nullif(trim(CAST(DOR_UC AS VARCHAR)),'')                     AS land_use_code,
        nullif(CAST(TOT_LVG_AR AS INTEGER),0)                        AS living_area_sqft,
        CAST(NO_BULDNG AS INTEGER)                                   AS building_count,
        CAST(_hash AS VARCHAR)                                       AS source_record_hash
      FROM src
      WHERE PARCEL_ID IS NOT NULL
    ),
    derived AS (
      SELECT *,
        -- roof age: no permit data yet, so basis falls to year built.
        -- Phase 3 promotes a roofing permit to basis where one exists.
        CASE WHEN year_built IS NOT NULL THEN 'ACT_YR_BLT'
             WHEN eff_year_built IS NOT NULL THEN 'EFF_YR_BLT'
             ELSE 'UNKNOWN' END                                      AS roof_age_basis,
        COALESCE(year_built, eff_year_built)                         AS roof_basis_year
      FROM base
    )
    SELECT
      parcel_id, parcel_id_norm, lat, lon,
      situs_address, situs_city, situs_zip,
      owner_name, owner_city, owner_state, owner_zip,
      year_built, eff_year_built,
      roof_age_basis, roof_basis_year,
      -- NULL when basis is UNKNOWN, so "roof older than N" never silently matches
      CASE WHEN roof_basis_year IS NULL THEN NULL
           ELSE {now_year} - roof_basis_year END                     AS roof_age_years,
      -- FDOR's statewide layer carries only CURRENT-ROLL-YEAR sales (observed range
      -- 2024-2025, 0 for ~89% of parcels), so it cannot establish long tenure on its
      -- own. NULL means unknown, never "just sold". Basis is published alongside so
      -- consumers can tell a real tenure from an absent one.
      CASE WHEN last_sale_year IS NULL THEN NULL
           ELSE {now_year} - last_sale_year END                      AS owner_tenure_years,
      CASE WHEN last_sale_year IS NOT NULL THEN 'FDOR_ROLL_SALE'
           ELSE 'UNKNOWN_NO_SALE_IN_ROLL' END                        AS owner_tenure_basis,
      CASE WHEN owner_state IS NULL THEN NULL
           WHEN owner_state <> 'FL' THEN TRUE
           WHEN owner_city IS NULL THEN NULL
           WHEN upper(owner_city) IN {cities} THEN FALSE
           ELSE TRUE END                                             AS owner_is_out_of_area,
      CASE WHEN owner_state IS NULL THEN NULL
           WHEN owner_state <> 'FL' THEN 'OUT_OF_STATE'
           WHEN owner_city IS NOT NULL AND upper(owner_city) NOT IN {cities}
             THEN 'OUT_OF_COUNTY' END                                AS owner_out_of_area_reason,
      last_sale_year, last_sale_month, last_sale_price,
      just_value, land_use_code, living_area_sqft, building_count,
      '{C.FDOR_SOURCE_SYSTEM}'                                       AS source_system,
      parcel_id                                                      AS source_record_key,
      source_record_hash,
      '{C.FDOR_LAYER}'                                               AS source_artifact_uri,
      now()                                                          AS loaded_at,
      '{run_id}'                                                     AS run_id,
      substr(situs_zip,1,3)                                          AS zip3,
      substr(geohash(lat, lon),1,4)                                  AS geohash4,
      geohash(lat, lon)                                              AS _geohash
    FROM derived
    ORDER BY _geohash            -- geospatial locality => row-group pruning on lat/lon
    """)
    return con


if __name__ == "__main__":
    import json, sys
    con = build(run_id="dev", dataset_version="dev")
    n = con.execute("SELECT count(*) FROM properties").fetchone()[0]
    print(json.dumps({"rows": n}, indent=2))
