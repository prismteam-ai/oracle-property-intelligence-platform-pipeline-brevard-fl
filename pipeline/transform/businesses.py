"""Transform harvested Overture Places records into the contract
`businesses` table.
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb

from pipeline import config as C
from pipeline.sources.overture_places import SOURCE_SYSTEM


def build(run_id: str, con: duckdb.DuckDBPyConnection | None = None,
         raw_path: Path | None = None) -> dict:
    con = con or duckdb.connect()
    raw_path = raw_path or (C.RAW / "overture" / "places.parquet")

    if not raw_path.exists():
        con.execute("""
        CREATE OR REPLACE TABLE businesses (
          entity_id VARCHAR, business_name VARCHAR, category VARCHAR,
          sunbiz_document_number VARCHAR, status VARCHAR, registered_agent VARCHAR,
          principal_address VARCHAR, city VARCHAR, lat DOUBLE, lon DOUBLE,
          source VARCHAR,
          source_system VARCHAR, source_record_key VARCHAR, source_record_hash VARCHAR,
          source_artifact_uri VARCHAR, loaded_at TIMESTAMP, run_id VARCHAR
        )
        """)
        return {"businesses": 0}

    con.execute(f"""
    CREATE OR REPLACE TABLE businesses AS
    SELECT
      md5(overture_id)                          AS entity_id,
      business_name,
      category,
      CAST(NULL AS VARCHAR)                     AS sunbiz_document_number,
      CAST(NULL AS VARCHAR)                      AS status,
      CAST(NULL AS VARCHAR)                      AS registered_agent,
      address                                   AS principal_address,
      city,
      lat, lon,
      'OVERTURE'                                 AS source,
      '{SOURCE_SYSTEM}'                          AS source_system,
      overture_id                                AS source_record_key,
      md5(coalesce(business_name,'') || coalesce(address,'')
          || coalesce(CAST(lat AS VARCHAR),'') || coalesce(CAST(lon AS VARCHAR),''))
                                                 AS source_record_hash,
      'overturemaps-us-west-2 (public S3, no scraping)' AS source_artifact_uri,
      now()                                      AS loaded_at,
      '{run_id}'                                 AS run_id
    FROM read_parquet('{raw_path}')
    QUALIFY row_number() OVER (PARTITION BY overture_id ORDER BY overture_id) = 1
    """)

    return {"businesses": con.execute("SELECT count(*) FROM businesses").fetchone()[0]}


if __name__ == "__main__":
    con = duckdb.connect()
    print(json.dumps(build(run_id="dev", con=con), indent=2))
