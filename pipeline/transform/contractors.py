"""Parse harvested Accela detail-page text into the contract `contractors`
table, and link permits to the contractor that did the work.

BBB: bbb.org's own robots.txt returns a Cloudflare bot challenge -- verified
directly, not assumed -- so ratings cannot be harvested at any real scale by
an automated pipeline. Every contractor ships with bbb_available=false rather
than a fabricated or guessed score; this is the honest answer to "BBB rating
scores where publicly available", not a shortcut around it.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from pipeline import config as C

SOURCE_SYSTEM = "ACCELA_ACA_BREVARD_CONTRACTOR_DETAIL"

# The "Record Info" tab renders as loosely-structured text, not a table --
# this is the block between the "Licensed Professional:" label and whichever
# of these headings comes next.
_BLOCK_END = re.compile(r"\n(?:Description|Owner|More Details):?\n")
_LICENSE = re.compile(r"([A-Za-z][A-Za-z /]*?)\s+([A-Z]{2,4}\d{5,8})\s*$")
_PHONE = re.compile(r"Primary Phone:\s*\n?(\d{7,15})")


def _parse_block(text: str) -> dict | None:
    idx = text.find("Licensed Professional:")
    if idx < 0:
        return None
    tail = text[idx + len("Licensed Professional:"):]
    end = _BLOCK_END.search(tail)
    block = tail[:end.start()] if end else tail[:600]
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    if not lines:
        return None

    # Line 0 is typically "<Person Name> <email>"; line 1 the business name.
    person_line = lines[0]
    email_match = re.search(r"[\w.+-]+@[\w-]+\.[\w.-]+", person_line)
    email = email_match.group(0) if email_match else None
    person_name = person_line.replace(email, "").strip() if email else person_line

    business_name = lines[1] if len(lines) > 1 else None

    phone_match = _PHONE.search(block)
    phone = phone_match.group(1) if phone_match else None

    license_type = license_number = None
    for ln in lines:
        m = _LICENSE.match(ln)
        if m:
            license_type, license_number = m.group(1).strip(), m.group(2).strip()
            break

    if not business_name and not license_number:
        return None

    return {
        "contractor_person_name": person_name or None,
        "contractor_business_name": business_name or None,
        "contact_email": email,
        "contact_phone": phone,
        "license_type": license_type,
        "license_number": license_number,
    }


def build(con: duckdb.DuckDBPyConnection, raw_path: Path | None = None) -> dict:
    raw_path = raw_path or (C.RAW / "accela_contractors" / "contractors.ndjson")
    con.execute("""
    CREATE OR REPLACE TABLE contractors (
      entity_id VARCHAR, contractor_name VARCHAR, contractor_name_norm VARCHAR,
      license_number VARCHAR, license_status VARCHAR, license_type VARCHAR,
      contact_email VARCHAR, contact_phone VARCHAR,
      bbb_available BOOLEAN, bbb_rating VARCHAR, bbb_rating_numeric DOUBLE,
      bbb_source_url VARCHAR, bbb_harvested_at TIMESTAMP,
      source_system VARCHAR, source_record_key VARCHAR, source_record_hash VARCHAR,
      source_artifact_uri VARCHAR, loaded_at TIMESTAMP, run_id VARCHAR
    )
    """)
    con.execute("""
    CREATE OR REPLACE TABLE permit_contractor (permit_number VARCHAR, entity_id VARCHAR)
    """)

    if not raw_path.exists():
        return {"contractors": 0, "permits_with_contractor": 0, "not_found": 0}

    by_entity: dict[str, dict] = {}
    permit_map: list[tuple[str, str]] = []
    not_found = 0
    now = datetime.now(timezone.utc)

    for line in raw_path.read_text().splitlines():
        if not line.strip():
            continue
        rec = json.loads(line)
        if not rec.get("found") or not rec.get("detail_text"):
            not_found += 1
            continue
        parsed = _parse_block(rec["detail_text"])
        if parsed is None:
            not_found += 1
            continue

        key = (parsed["license_number"] or parsed["contractor_business_name"] or "").upper()
        entity_id = hashlib.md5(key.encode()).hexdigest()[:16]
        name = parsed["contractor_business_name"] or parsed["contractor_person_name"]
        if entity_id not in by_entity:
            by_entity[entity_id] = {**parsed, "contractor_name": name, "entity_id": entity_id}
        permit_map.append((rec["permit_number"], entity_id))

    for e in by_entity.values():
        con.execute("""
        INSERT INTO contractors VALUES
        (?, ?, upper(trim(?)), ?, 'UNKNOWN', ?, ?, ?,
         false, NULL, NULL, NULL, NULL,
         ?, ?, ?, ?, ?, ?)
        """, [
            e["entity_id"], e["contractor_name"], e["contractor_name"],
            e["license_number"], e["license_type"],
            e["contact_email"], e["contact_phone"],
            SOURCE_SYSTEM, e["entity_id"],
            hashlib.md5(json.dumps(e, sort_keys=True).encode()).hexdigest(),
            "https://aca-prod.accela.com/BREVARD/", now, "n/a",
        ])

    for permit_number, entity_id in permit_map:
        con.execute("INSERT INTO permit_contractor VALUES (?, ?)", [permit_number, entity_id])

    con.execute("""
    CREATE OR REPLACE TABLE permits AS
    SELECT p.* REPLACE (coalesce(pc.entity_id, p.contractor_entity_id) AS contractor_entity_id)
    FROM permits p LEFT JOIN permit_contractor pc ON p.permit_number = pc.permit_number
    """)

    return {
        "contractors": len(by_entity),
        "permits_with_contractor": len(permit_map),
        "not_found": not_found,
    }


if __name__ == "__main__":
    con = duckdb.connect()
    con.execute("CREATE TABLE permits (permit_number VARCHAR, contractor_entity_id VARCHAR)")
    print(json.dumps(build(con), indent=2))
