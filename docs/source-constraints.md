# Source constraints and pipeline speed

Every constraint below was measured against the live source, not assumed.

## Geo-blocking is the pipeline's central constraint

Development egress is Serbia (AS44143). Florida county and state portals return
HTTP 403 to non-US, automated traffic:

| Source | Result | Cause |
|---|---|---|
| FDOR Cadastral Centroids (Esri-hosted) | ✅ 200 | not geo-fenced |
| Accela Citizen Access (`aca-prod.accela.com`) | ✅ 200 | Accela-hosted |
| `bcpao.us` (Property Appraiser) | ❌ 403 | Cloudflare "Attention Required" |
| `brevardfl.gov`, BASS | ❌ 403 / 503 | Cloudflare |
| `myfloridalicense.com` (DBPR) | ❌ 403 | Cloudflare |
| Accela Construct API | ❌ 403 | "App is disabled" — needs a registered App ID |

**Mitigation:** ingestion runs on GitHub Actions, whose runners are US-hosted.
The workflow asserts `country == "US"` before extracting, so a silent regional
change fails loudly instead of quietly producing a short dataset.

## FDOR: deep pagination is broken past ~172,000 rows

`resultOffset` beyond roughly 172,000 returns
`{"code":400,"message":"Cannot perform query. Invalid query parameters."}`.
A first implementation using offset pagination silently stopped at 174,000 of
347,497 parcels.

**Mitigation:** extraction windows on `OBJECTID` (range 279,727–629,362, 175
windows of 2,000). Offsets are never used, windows are independent and
therefore parallelisable and resumable.

**Throughput:** 8 concurrent workers, full county in **~31 seconds**.

## FDOR: sale history is current-roll-year only

`SALE_YR1` is `0` for ~87% of parcels; non-zero values observed only in
2024–2025. The layer carries current-roll-year sales, not parcel history, so
**owner tenure cannot be derived from it**. `owner_tenure_basis` records this
per row and absence is never rendered as long tenure.

## Accela: the slowest source in the pipeline

The portal is ASP.NET WebForms and needs a real browser:

- Date inputs are **masked and pre-filled**. `page.fill()` appends, producing
  `08/28/202101/01/2024`, which the server rejects as an invalid `DateTime`.
  Values must be set through the native `value` setter.
- Search posts an encrypted 63 KB `__VIEWSTATE`; there is no
  `__EVENTVALIDATION` field. Plain HTTP POSTs return "Invalid viewstate".
- The results grid pages **10 rows at a time**, but "Download results" exports
  the **entire** result set as CSV — 23,995 records for a one-year window.

**Mitigation:** one CSV export per calendar year instead of paginating.
~60 s per year, ~27 requests for the full history.

**Coverage limit:** permit history begins in **2003**. Earlier years return no
results through this portal.

## Contractor identity: not in the bulk export, and BBB is unreachable

The bulk CSV export used for permits has no contractor column — confirmed by
inspecting it directly. Contractor identity does exist, but only on each
permit's own Accela detail page, under a "Record Info" tab that loads via an
AJAX postback, in a block labelled **"Licensed Professional:"** (not
"Contractor" — the advanced-search form's field names describe what you can
search *by*, not how the result renders; this cost real time to find).

Getting it means one detail-page visit per permit. Fetching all 434,643+
permits for this would be disproportionate to the need, so it is **bounded to
open roofing permits** (538 at time of writing) — exactly what the README's
own demo transcript asks about. `contractor_entity_id` is `NULL` on every
other permit; this is a documented scope limit, not a matching failure.

**BBB (bbb.org) is not reachable by an automated pipeline at all.** Every
request — including a plain fetch of `robots.txt` itself — returns a
Cloudflare "Just a moment..." bot challenge. This was checked directly, not
assumed. `bbb_available=false` is therefore the honest value for every
contractor, never a fabricated or guessed score.

## Business records: Overture Places, no scraping needed

Business/POI data comes from Overture Places, a public S3 Parquet dataset —
no scraping, no bot-blocking, no credentials, ~9 seconds for the whole county.
One real finding from building this: a rectangular bounding box alone is not
a safe proxy for "Brevard County" — a box tight enough to bound the county
still caught a corner of neighbouring Osceola County (a `Kenansville, FL`
result, which is Osceola). The bbox is now a loose pre-filter only; the real
boundary is an exact match against the same `BREVARD_CITIES` gazetteer used
for `owner_is_out_of_area`, so the two can never disagree on the county line.

That check also surfaced a real, separate bug: `BREVARD_CITIES` included
`"SEBASTIAN"` on an unverified assumption that South Brevard (Micco/Barefoot
Bay) uses it as a USPS mailing city. Checked directly against real FDOR
parcel data: **zero** Brevard parcels actually carry `PHY_CITY='SEBASTIAN'`
— only `MICCO` and `BAREFOOT BAY`, both already listed separately. The entry
was dead weight for properties and actively wrong for Overture, where it
pulled in real businesses in the actual town of Sebastian, FL (Indian River
County, confirmed by their coordinates sitting south of Brevard's true
latitude floor). Removed.

## Data-quality notes carried through the pipeline

- Two eras of record naming coexist: legacy `Building/Residential/Expedited/Reroof`
  and modern `RES Reroof`. Both classify as roofing; `roofing_match_rule`
  records which rule fired.
- Status casing varies (`FINALED` / `Final` / `Finaled`) and the source contains
  a misspelling, `Awaiting Clent Feedback`. All are normalised; the raw value is
  preserved in `permit_status_raw`.
- `PHY_ADDR1` uses the literal string `UNKNOWN` as a null sentinel.
- Permit records carry a street address but **no parcel id**, so the permit ↔
  parcel join is by normalised address. ~72% match; the remainder keep a NULL
  `parcel_id` rather than a guess.

## Measured timings

| Stage | Time |
|---|---|
| FDOR extract (347,497 parcels, 8 workers) | ~31 s |
| Accela extract | ~60 s per year × 23 years |
| Transform + reconcile + publish | ~4 s |
| Published output | 20.7 MB properties + 5.1 MB permits |
