# Consumer contract v1.1

The published dataset is a stable, versioned interface. The Roofing CRM
(`prismteam-ai/roofing-crm`) consumes it; this document is the contract.

## Pointer

`data/latest.json` is the only mutable file. `data/v/<dataset_version>/` is
immutable once written, so a consumer may pin a CID and trust it forever.

```json
{ "dataset_version": "...", "run_id": "...", "county": "BREVARD",
  "county_fips": "12009", "fdor_co_no": 15, "generated_at": "<iso8601>",
  "base_url": "https://<pages-host>/data", "contract_version": "1.1",
  "ipfs": { "root_cid": "bafy…", "ipns": "k51…", "mode": "filebase-pinned|local-cid-only" },
  "tables": { "<name>": { "path": "v/<version>/<name>/", "files": ["…"],
              "row_count": 0, "bytes": 0, "partitioned_by": "geohash4",
              "sorted_by": "geohash", "prune_key": "geohash", "cid": "bafy…" } },
  "coverage": { "roof_age_basis": {}, "owner_tenure_basis": {}, "act_yr_blt_decade": {} },
  "sources": [], "limitations": [] }
```

Read `partitioned_by` and `prune_key` from the manifest; do not hardcode them.

## Tables

Every row carries `source_system`, `source_record_key`, `source_record_hash`,
`source_artifact_uri`, `loaded_at`, `run_id`.

**`properties`** — `parcel_id` (PK), `parcel_id_norm`, `lat`, `lon` (EPSG:4326),
`geohash`, `situs_address/city/zip`, `owner_name/city/state/zip`, `year_built`,
`eff_year_built`, `roof_age_basis`, `roof_basis_year`, `roof_age_years`,
`owner_tenure_years`, `owner_tenure_basis`, `owner_is_out_of_area`,
`owner_out_of_area_reason`, `last_sale_year/month/price`, `just_value`,
`land_use_code`, `living_area_sqft`, `building_count`.

**`permits`** — `permit_id` (PK), `permit_number`, `parcel_id` (nullable),
`match_method`, `match_confidence`, `permit_type`, `work_description`,
`is_roofing`, `roofing_match_rule`, `permit_status_raw`,
`permit_status_normalized`, `is_open`, `issued_date`, `expiration_date`,
`permit_open_days`, `permit_address`, `permit_lat`, `permit_lon`,
`geocode_source`, `geocode_confidence`, `contractor_entity_id`.
**`contractor_entity_id` is only populated for open roofing permits** (~538
at time of writing) — see Honesty constraints below for why the other
400k+ permits carry `NULL` here rather than a guess.

**`contractors`** — `entity_id` (PK), `contractor_name(_norm)`,
`license_number`, `license_type`, `license_status` (currently always
`UNKNOWN` — not harvested), `contact_email`, `contact_phone`,
`bbb_available` (BOOLEAN, always `false` — see Honesty constraints),
`bbb_rating`, `bbb_rating_numeric`, `bbb_source_url`, `bbb_harvested_at`.

**`businesses`** — `entity_id` (PK), `business_name`, `category`,
`sunbiz_document_number` (always `NULL` — Sunbiz not yet integrated),
`status`, `registered_agent`, `principal_address`, `city`, `lat`, `lon`,
`source` (currently always `OVERTURE`).

## Join keys

`parcel_id` is the FDOR `PARCEL_ID` **verbatim**, and it contains spaces and a
literal asterisk — e.g. `21 3529-02-*-11`. Use it for identity and display;
join on `parcel_id_norm`. `permits.parcel_id` is nullable because Accela
records carry no parcel id; the join is by normalised address, recorded in
`match_method` (`ADDRESS_CITY` 0.95 / `ADDRESS` 0.80 / `UNMATCHED`).

## Vocabularies

`permit_status_normalized` ∈ `OPEN | IN_REVIEW | ISSUED | INSPECTIONS | CLOSED |
EXPIRED | WITHDRAWN | VOID | UNKNOWN`. `is_open` = not in
(`CLOSED`, `EXPIRED`, `WITHDRAWN`, `VOID`). **`UNKNOWN` counts as open and
should be surfaced as unconfirmed rather than silently ranked.**

`is_roofing` matches REROOF, RE-ROOF, ROOFING, ROOF REPAIR, ROOF REPLACE,
SHINGLE, TILE ROOF, METAL ROOF, ROOF — first match wins and is recorded in
`roofing_match_rule`.

## Derived signals — owned here, consumed downstream

Consumers must not recompute these, or the two surfaces will disagree on screen.

| Field | Definition |
|---|---|
| `roof_age_years` | `current_year − roof_basis_year`. **NULL when basis is `UNKNOWN`.** |
| `roof_age_basis` | `PERMIT` (closed roofing permit — real evidence) → `ACT_YR_BLT` → `EFF_YR_BLT` → `UNKNOWN` |
| `owner_tenure_years` | `current_year − last_sale_year`; **NULL when the FDOR sale year is absent, which is common. NULL means unknown, never "recently sold".** |
| `owner_tenure_basis` | `FDOR_ROLL_SALE` (real) or `UNKNOWN_NO_SALE_IN_ROLL` (absence of evidence) |
| `owner_is_out_of_area` | `owner_state <> 'FL'` or owner city outside Brevard |
| `permit_open_days` | `today − issued_date`, only when `is_open` |

## Reading the data

Both transports support cross-origin byte-range reads (verified: `206`, exact
byte counts, `access-control-allow-origin: *`):

- **GitHub Pages** — fast path, `accept-ranges: bytes`
- **IPFS gateways** — `ipfs.io`, `dweb.link`, `gateway.pinata.cloud` honour
  `Range` and return `content-range` (they do not advertise `accept-ranges`)

Rows are sorted by `geohash`, giving **non-overlapping row-group statistics**, so
a geohash-prefix predicate prunes precisely. Because geohash is a Z-order curve,
`lat` ranges *overlap* within a file — filter on **both `lat` and `lon`** before
haversine refinement, or prune on `geohash` prefixes directly.

## Honesty constraints

`bbb_available` is an explicit boolean. `false` with all `bbb_*` NULL means not
harvested — render "not available". A rating is never invented for a named
business, and demo-only enrichment would ship in a differently named table.
