# Cost model — why Oracle carries no ongoing infrastructure cost

The assignment requires that Oracle not carry ongoing infrastructure cost by
default. Nothing here bills, and there is no always-on compute.

| Layer | Runs on | Always-on? | Cost |
|---|---|---|---|
| Extract / transform / publish | GitHub Actions | No — cron + dispatch | Free (public repo) |
| Artifact hosting | GitHub Pages | Static files | Free |
| IPFS pinning + IPNS | Filebase free tier | Storage only | Free (5 GB, no card) |
| Query engine | DuckDB-WASM in the viewer's browser | No | Free |
| MCP server | `npx`, on the consumer's machine | No | Free |

**There is no backend service.** Each conventional component has a static
equivalent:

| Conventional | Used here |
|---|---|
| API server | Parquet + HTTP range requests |
| PostGIS radius query | Haversine in SQL over DuckDB-WASM |
| Vector database | DuckDB full-text + typed intent templates |
| Job scheduler | GitHub Actions cron |
| Object storage | GitHub Pages + IPFS |

The query engine runs on the **viewer's** machine, so serving cost does not
scale with usage — a thousand users cost exactly what one costs.

## The deliberate trade-off

This architecture is **read-only at runtime**: a published dataset cannot be
written to from the browser. That is correct for a publishing pipeline, and it
is the reason the cost is zero. Any consumer needing writes (for example a CRM's
lead records) must own that surface itself.

## What would change the bill

- Private repository → Actions minutes stop being free.
- Dataset beyond Filebase's 5 GB free tier → paid pinning. Current published
  size is ~26 MB, roughly 0.5% of the tier.
- Wanting a hosted, always-on MCP endpoint rather than `npx` per consumer.
