"""Business/POI records from Overture Places -- a public S3 Parquet dataset,
no scraping, no bot-blocking, no credentials.

A rectangular bbox alone isn't enough: Brevard is a long, narrow coastal
county, and a bbox tight enough to bound it still catches a corner of
neighbouring Osceola County (confirmed directly -- a bbox pass returned
Kenansville, FL, which is Osceola, not Brevard). The bbox is kept only as a
cheap row-group-pruning pre-filter; the real boundary is an exact match
against the same BREVARD_CITIES gazetteer used elsewhere in this pipeline for
out-of-area determination, so the two can't disagree on what counts as
"in Brevard".
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from pipeline import config as C

SOURCE_SYSTEM = "OVERTURE_PLACES"
RELEASE = "2026-08-19.0"
PLACES_PATH = (
    f"s3://overturemaps-us-west-2/release/{RELEASE}/theme=places/type=place/*"
)
# Loose pre-filter for scan pruning only (a few tenths of a degree of margin
# around the real, empirically-checked Brevard parcel extent of lat
# 27.8227-28.7910); BREVARD_CITIES is the real boundary.
BBOX = {"xmin": -81.0, "xmax": -80.4, "ymin": 27.75, "ymax": 28.85}


def extract(out_path: Path | None = None) -> dict:
    out_path = out_path or (C.RAW / "overture" / "places.parquet")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-west-2';")

    cities_sql = ", ".join(f"'{c}'" for c in sorted(C.BREVARD_CITIES))
    con.execute(f"""
    COPY (
      SELECT
        id                                    AS overture_id,
        names.primary                         AS business_name,
        categories.primary                    AS category,
        addresses[1].freeform                 AS address,
        addresses[1].locality                 AS city,
        addresses[1].region                   AS region,
        addresses[1].postcode                 AS zip,
        ST_X(geometry)                        AS lon,
        ST_Y(geometry)                        AS lat,
        confidence
      FROM read_parquet('{PLACES_PATH}', filename=true, hive_partitioning=1)
      WHERE bbox.xmin BETWEEN {BBOX['xmin']} AND {BBOX['xmax']}
        AND bbox.ymin BETWEEN {BBOX['ymin']} AND {BBOX['ymax']}
        AND upper(trim(addresses[1].region)) = 'FL'
        AND upper(trim(addresses[1].locality)) IN ({cities_sql})
    ) TO '{out_path}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT count(*) FROM read_parquet('{out_path}')").fetchone()[0]
    return {
        "source_system": SOURCE_SYSTEM,
        "release": RELEASE,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "records": int(n),
        "out_path": str(out_path),
    }


if __name__ == "__main__":
    print(json.dumps(extract(), indent=2))
