# Elephant oracle skills — conformance and deviations

The assignment points at [elephant-xyz/skills](https://github.com/elephant-xyz/skills).
This pipeline follows those conventions where they are public and compatible,
and substitutes deliberately where they are not. Every substitution is recorded
here with its reason.

## Followed

| Elephant skill | How it is honoured |
|---|---|
| `county-discovery` | Appraisal portal, permit vendor, parcel format and **anti-bot measures** researched and documented in `source-constraints.md`. |
| `county-permit-adapter` | Accela template: browser-driven harvest of Accela Citizen Access. |
| `county-query-table-publish` | Query tables exported as partitioned Parquet with a stable `latest.json` pointer. |
| `county-open-data-publish` | Filebase + IPNS publishing, prefix split within one bucket (`elephant-oracle-open-data-brevard/open-data/`, `elephant-oracle-open-data-brevard/query-tables/`) — see deviation below. |
| `deploy-open-data-mcp` | Stateless MCP surface over published artifacts; no server to host. |
| `county-ingest-run` | Bounded, resumable ingestion windows with failure isolation. |
| `elephant-query-db` | Its lexicon-aligned logical-table model and the `source_system` / `source_record_key` / `source_record_hash` / `source_artifact_uri` / `loaded_at` provenance block. |

## Substituted, with reasons

| Component | Status | Substitution |
|---|---|---|
| `elephant-pipeline` | **Private / 404** — not clonable, though every skill assumes it | GitHub Actions orchestration |
| `oracle-node` / `permit-node` | Public, but require `ELEPHANT_API_KEY`, `ELEPHANT_ORACLE_KEY_ID`, `ELEPHANT_FROM_ADDRESS`, `ELEPHANT_RPC_URL` (blockchain) and deploy **always-on AWS** Step Functions + SQS + Lambda | Not used. The assignment poster confirmed **"AWS is not required for this solution"**, and always-on AWS would contradict the no-ongoing-cost requirement. |
| `elephant-query-db` | Public, but **Postgres** — a billable always-on service | Same logical schema, materialised as DuckDB/Parquet, which the assignment mandates anyway |
| Restate + Docker Compose local stack | Assumes the private `elephant-pipeline` | GitHub Actions, which additionally supplies the **US egress** the sources require |
| Two-bucket Filebase split | Filebase's free tier caps a new account at **one bucket** | One bucket (`elephant-oracle-open-data-brevard`), two key prefixes (`open-data/`, `query-tables/`) standing in for the two buckets. Object-level CIDs are identical either way and independently verifiable; only the physical container changed. Bucket name is env-configurable (`FILEBASE_BUCKET`) if a second bucket becomes available later. |

## Where this pipeline goes further

- **US egress is treated as an asserted precondition**, not an assumption: the
  workflow fails if the runner is not in the US, rather than silently producing
  a partial dataset.
- **Evidence tiering.** Roof age is published with its basis, and a building-age
  proxy is never presented as a measured roof age.
