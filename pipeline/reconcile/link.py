"""Link permits to parcels and promote roof-age basis.

Accela permit records carry a street address but no parcel id, so the join is
by normalised address. Every match records how it was made and how confident we
are, and unmatched permits keep a NULL parcel_id rather than a guess.
"""
from __future__ import annotations

import duckdb

# Street-type variants that differ between the two sources' address styles.
_ABBREV = [
    ("STREET", "ST"), ("AVENUE", "AVE"), ("BOULEVARD", "BLVD"), ("DRIVE", "DR"),
    ("ROAD", "RD"), ("LANE", "LN"), ("COURT", "CT"), ("CIRCLE", "CIR"),
    ("PLACE", "PL"), ("TERRACE", "TER"), ("PARKWAY", "PKWY"), ("HIGHWAY", "HWY"),
    ("TRAIL", "TRL"), ("NORTH", "N"), ("SOUTH", "S"), ("EAST", "E"), ("WEST", "W"),
]


def _norm_sql(col: str) -> str:
    """Uppercase, strip punctuation, collapse spaces, standardise street types."""
    e = f"upper(trim({col}))"
    e = f"regexp_replace({e}, '[.,#]', '', 'g')"
    for long, short in _ABBREV:
        e = f"regexp_replace({e}, '(^| ){long}( |$)', '\\1{short}\\2', 'g')"
    return f"trim(regexp_replace({e}, '\\s+', ' ', 'g'))"


def link(con: duckdb.DuckDBPyConnection, current_year: int) -> dict:
    """Match permits->parcels by address, then promote roof_age_basis."""
    # Permit addresses look like "2680 DONNA DR, TITUSVILLE FL 32796":
    # split the street part from the city/state/zip tail before normalising.
    con.execute(f"""
    CREATE OR REPLACE TEMP TABLE permit_addr AS
    SELECT permit_id,
           {_norm_sql("split_part(permit_address, ',', 1)")} AS street_norm,
           upper(trim(regexp_replace(split_part(permit_address, ',', 2),
                 '\\s+(FL|FLORIDA)\\s*\\d*$', '', 'g')))      AS city_norm
    FROM permits WHERE permit_address IS NOT NULL
    """)
    con.execute(f"""
    CREATE OR REPLACE TEMP TABLE parcel_addr AS
    SELECT parcel_id,
           {_norm_sql("situs_address")} AS street_norm,
           upper(trim(situs_city))      AS city_norm
    FROM properties WHERE situs_address IS NOT NULL
    """)

    # street+city is the confident join; street-only is accepted at lower
    # confidence but only when it is unambiguous across the county.
    con.execute("""
    CREATE OR REPLACE TEMP TABLE matches AS
    WITH street_city AS (
      SELECT pa.permit_id, pc.parcel_id, 'ADDRESS_CITY' AS how, 0.95 AS conf
      FROM permit_addr pa JOIN parcel_addr pc
        ON pa.street_norm = pc.street_norm AND pa.city_norm = pc.city_norm
      QUALIFY count(*) OVER (PARTITION BY pa.permit_id) = 1
    ),
    street_only AS (
      SELECT pa.permit_id, pc.parcel_id, 'ADDRESS' AS how, 0.80 AS conf
      FROM permit_addr pa JOIN parcel_addr pc ON pa.street_norm = pc.street_norm
      WHERE pa.permit_id NOT IN (SELECT permit_id FROM street_city)
      QUALIFY count(*) OVER (PARTITION BY pa.permit_id) = 1
    )
    SELECT * FROM street_city UNION ALL SELECT * FROM street_only
    """)

    con.execute("""
    CREATE OR REPLACE TABLE permits AS
    SELECT p.* REPLACE (
             m.parcel_id                        AS parcel_id,
             coalesce(m.how, 'UNMATCHED')       AS match_method,
             m.conf                             AS match_confidence)
    FROM permits p LEFT JOIN matches m USING (permit_id)
    """)

    # A matched roofing permit is real evidence of roof age, so it outranks the
    # building-age proxy. Only closed/finaled roofing work counts as a completed
    # roof; an open permit means the work may not have happened yet.
    con.execute(f"""
    CREATE OR REPLACE TEMP TABLE roof_permit AS
    SELECT parcel_id, max(year(issued_date)) AS permit_year
    FROM permits
    WHERE is_roofing AND parcel_id IS NOT NULL AND issued_date IS NOT NULL
      AND permit_status_normalized = 'CLOSED'
    GROUP BY parcel_id
    """)
    con.execute(f"""
    CREATE OR REPLACE TABLE properties AS
    SELECT p.* REPLACE (
        CASE WHEN r.permit_year IS NOT NULL THEN 'PERMIT'
             ELSE p.roof_age_basis END                       AS roof_age_basis,
        coalesce(r.permit_year, p.roof_basis_year)           AS roof_basis_year,
        CASE WHEN coalesce(r.permit_year, p.roof_basis_year) IS NULL THEN NULL
             ELSE {current_year} - coalesce(r.permit_year, p.roof_basis_year)
        END                                                  AS roof_age_years)
    FROM properties p LEFT JOIN roof_permit r USING (parcel_id)
    """)

    q = lambda s: con.execute(s).fetchone()[0]
    return {
        "permits_total": q("SELECT count(*) FROM permits"),
        "permits_matched": q("SELECT count(*) FROM permits WHERE parcel_id IS NOT NULL"),
        "match_address_city": q("SELECT count(*) FROM permits WHERE match_method='ADDRESS_CITY'"),
        "match_address_only": q("SELECT count(*) FROM permits WHERE match_method='ADDRESS'"),
        "parcels_with_permit_roof_age": q(
            "SELECT count(*) FROM properties WHERE roof_age_basis='PERMIT'"),
    }
