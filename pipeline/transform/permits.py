"""Transform Accela permit exports into the contract `permits` table.

Brevard's portal spans two eras of record naming -- legacy
"Building/Residential/Expedited/Reroof" and modern "RES Reroof" -- and status
casing varies ("FINALED" / "Final" / "Finaled"). Both are normalised here, with
the raw value preserved so nothing is lost.
"""
from __future__ import annotations

from datetime import datetime, timezone

import duckdb

from pipeline import config as C

SOURCE_SYSTEM = "ACCELA_ACA_BREVARD"

# raw status (upper-cased, trimmed) -> contract vocabulary
STATUS_MAP = {
    "FINALED": "CLOSED", "FINAL": "CLOSED", "CLOSED": "CLOSED",
    "TEMP CO ISSUED": "ISSUED", "ISSUED": "ISSUED", "ACTIVE": "OPEN",
    "REVIEW IN-PROGRESS": "IN_REVIEW", "REVISION": "IN_REVIEW",
    "AWAITING CLIENT FEEDBACK": "IN_REVIEW",
    "AWAITING CLENT FEEDBACK": "IN_REVIEW",   # misspelt in the source data
    "EXPIRED": "EXPIRED", "WITHDRAWN": "WITHDRAWN",
    "VOID": "VOID", "DENIED": "WITHDRAWN",
}
CLOSED_STATES = ("CLOSED", "EXPIRED", "WITHDRAWN", "VOID")

# Ordered: the first match wins and is recorded in roofing_match_rule.
ROOFING_RULES = [
    ("REROOF", "%REROOF%"),
    ("RE-ROOF", "%RE-ROOF%"),
    ("ROOFING", "%ROOFING%"),
    ("ROOF_REPAIR", "%ROOF REPAIR%"),
    ("ROOF_REPLACE", "%ROOF REPLACE%"),
    ("SHINGLE", "%SHINGLE%"),
    ("TILE_ROOF", "%TILE ROOF%"),
    ("METAL_ROOF", "%METAL ROOF%"),
    ("ROOF", "%ROOF%"),
]


def _status_case() -> str:
    whens = "\n".join(
        f"        WHEN upper(trim(status_raw)) = '{k}' THEN '{v}'"
        for k, v in STATUS_MAP.items())
    return f"CASE\n{whens}\n        ELSE 'UNKNOWN' END"


def _roofing_case(col: str) -> tuple[str, str]:
    whens = "\n".join(
        f"        WHEN upper({col}) LIKE '{pat}' THEN '{name}'"
        for name, pat in ROOFING_RULES)
    rule = f"CASE\n{whens}\n        ELSE NULL END"
    return rule, f"({rule}) IS NOT NULL"


def build(run_id: str, con: duckdb.DuckDBPyConnection | None = None):
    con = con or duckdb.connect()
    raw_glob = str(C.RAW / "accela" / "*.csv")
    rule_expr, is_roof_expr = _roofing_case("coalesce(type_raw,'') || ' ' || coalesce(notes,'')")
    today = datetime.now(timezone.utc).date().isoformat()

    con.execute(f"""
    CREATE OR REPLACE TABLE permits AS
    WITH src AS (
      SELECT
        "Application #"     AS permit_number,
        "Status"            AS status_raw,
        "Application Type"  AS type_raw,
        "Date"              AS date_raw,
        "Address"           AS address_raw,
        "Expiration Date"   AS expiry_raw,
        "Short Notes"       AS notes
      FROM read_csv_auto('{raw_glob}', header=true, union_by_name=true,
                         all_varchar=true, ignore_errors=true)
      WHERE "Application #" IS NOT NULL AND trim("Application #") <> ''
    ),
    typed AS (
      SELECT
        trim(permit_number)                                    AS permit_number,
        nullif(trim(status_raw),'')                            AS permit_status_raw,
        nullif(trim(type_raw),'')                              AS permit_type,
        nullif(trim(notes),'')                                 AS work_description,
        nullif(trim(address_raw),'')                           AS permit_address,
        try_strptime(trim(date_raw),   '%m/%d/%Y')::DATE       AS issued_date,
        try_strptime(trim(expiry_raw), '%m/%d/%Y')::DATE       AS expiration_date,
        {_status_case()}                                       AS permit_status_normalized,
        {rule_expr}                                            AS roofing_match_rule
      FROM src
    )
    SELECT
      permit_number                                            AS permit_id,
      permit_number,
      CAST(NULL AS VARCHAR)                                    AS parcel_id,
      'UNMATCHED'                                              AS match_method,
      CAST(NULL AS DOUBLE)                                     AS match_confidence,
      permit_type, work_description,
      roofing_match_rule IS NOT NULL                           AS is_roofing,
      roofing_match_rule,
      permit_status_raw, permit_status_normalized,
      permit_status_normalized NOT IN {CLOSED_STATES}          AS is_open,
      issued_date, expiration_date,
      CASE WHEN permit_status_normalized NOT IN {CLOSED_STATES} AND issued_date IS NOT NULL
           THEN date_diff('day', issued_date, DATE '{today}')
           END                                                 AS permit_open_days,
      permit_address,
      CAST(NULL AS DOUBLE)  AS permit_lat,
      CAST(NULL AS DOUBLE)  AS permit_lon,
      CAST(NULL AS VARCHAR) AS geocode_source,
      CAST(NULL AS DOUBLE)  AS geocode_confidence,
      CAST(NULL AS VARCHAR) AS contractor_entity_id,
      '{SOURCE_SYSTEM}'                                        AS source_system,
      permit_number                                            AS source_record_key,
      md5(coalesce(permit_status_raw,'') || coalesce(permit_type,'')
          || coalesce(permit_address,'') || coalesce(CAST(issued_date AS VARCHAR),''))
                                                               AS source_record_hash,
      'https://aca-prod.accela.com/BREVARD/'                   AS source_artifact_uri,
      now()                                                    AS loaded_at,
      '{run_id}'                                               AS run_id
    FROM typed
    QUALIFY row_number() OVER (PARTITION BY permit_number ORDER BY issued_date DESC NULLS LAST) = 1
    """)
    return con


if __name__ == "__main__":
    import json
    con = build(run_id="dev")
    q = lambda s: con.execute(s).fetchone()[0]
    print(json.dumps({
        "permits": q("SELECT count(*) FROM permits"),
        "roofing": q("SELECT count(*) FROM permits WHERE is_roofing"),
        "open": q("SELECT count(*) FROM permits WHERE is_open"),
        "open_roofing": q("SELECT count(*) FROM permits WHERE is_open AND is_roofing"),
    }, indent=2))
    print("\nstatus normalisation:")
    for r in con.execute("""SELECT permit_status_normalized, count(*) c
        FROM permits GROUP BY 1 ORDER BY c DESC""").fetchall():
        print(f"   {r[0]:<12} {r[1]:>8,}")
    print("\nlongest-open roofing permits:")
    for r in con.execute("""SELECT permit_number, permit_status_raw, issued_date,
        permit_open_days, permit_address FROM permits
        WHERE is_open AND is_roofing AND permit_open_days IS NOT NULL
        ORDER BY permit_open_days DESC LIMIT 6""").fetchall():
        print(f"   {r[0]:<16} {r[1]:<12} {r[2]} {r[3]:>6,}d  {(r[4] or '')[:44]}")
