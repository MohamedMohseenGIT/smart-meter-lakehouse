# How to explain this in an interview (one page)

## The 30-second version

> "Apps should never talk to Delta files directly. I put a thin **REST API** in front: the client sends
> `GET /meters/{id}/daily-usage` over HTTPS with its own token; the API validates the input, checks a
> cache, and runs a **parameterised** query on a **SQL Warehouse** with a **service principal** that only
> has `SELECT` on the gold schema. Unity Catalog enforces permissions and records the read; query history
> and a request id let me trace any response back to the exact SQL. For dashboards and ad-hoc that's
> enough; for high-QPS, millisecond lookups I'd sync the gold table into **Lakebase/Postgres** and serve
> from there."

## The hops and their cost (rough orders of magnitude; measure your own)

| Hop | Typical latency | Main lever |
|---|---|---|
| Client → API (same region) | 1–20 ms | keep API near users / CDN for static |
| API → SQL Warehouse: new connection | 0.3–1 s | **connection pool** (reuse sessions) |
| Warehouse query on small, clustered Delta table | 0.2–2 s | liquid clustering on `meter_id`, Photon, result cache |
| Serverless warehouse cold start | seconds | keep warm in business hours, or a serving DB |
| Cache hit in the API | < 5 ms | TTL aligned with data freshness (gold refreshes daily → hours is fine) |
| Postgres / Lakebase point lookup | 1–10 ms | index on `(meter_id, reading_date)` |

## Topics they will probe

**Caching.** Gold refreshes once a day (06:30 job), so a TTL of minutes–hours is safe. Layers: API in-memory
(per instance, this PoC) → shared Redis/ElastiCache for many instances → warehouse result cache (automatic,
invalidated when the Delta table changes). Say how you invalidate: TTL, or bust on the job's success event.

**Auth (two hops, two identities).**
* Client → API: OAuth2/OIDC JWT from the company IdP (Entra ID / Cognito), validated at an API gateway; API
  keys only for machine partners; rate limiting per client.
* API → Databricks: **service principal with OAuth M2M**, least privilege (`SELECT` on gold only), secret in
  AWS Secrets Manager / Azure Key Vault. Never a personal PAT in production.
* Row-level needs (a customer sees only their meter) → UC row filters, or pass the end user through
  (on-behalf-of auth) so UC enforces it.

**Why not hit Delta directly for OLTP-style traffic?**
* Delta is files on object storage, optimised for **scans**, not 10k concurrent single-row lookups.
* Every query needs compute (a warehouse) → latency of hundreds of ms+, cold starts, cost per DBU.
* No row-level locking or high-rate small writes; each commit creates files (small-file problem).
* Concurrency limits: a warehouse queues queries beyond its clusters.
* Rule of thumb: **analytics and moderate QPS → SQL Warehouse; high QPS / ms latency / writes → OLTP store.**

**Security basics.** HTTPS everywhere (TLS: encryption + server identity). Parameterised SQL (no string
concatenation of user input → no SQL injection). Validate inputs (the API returns 422 before SQL runs).
Gold has no direct PII (PII vault in silver with column masks, see ADR-0002).

**Observability.** One `request_id` per request in logs + response header + query tag; latency split into
connect / query / total; `Server-Timing` header. In Databricks: Query History / `system.query.history`,
and reads in `system.access.table_lineage` joined by `statement_id`. Alert on p95 latency and 5xx rate.

## Serving-layer options (with Azure equivalents)

| Need | Databricks / AWS option | Azure equivalent | Latency / fit |
|---|---|---|---|
| Dashboards, ad-hoc, moderate-QPS APIs | **Databricks SQL Warehouse** (this PoC) | Azure Databricks SQL Warehouse; Fabric SQL analytics endpoint | 100s ms–s; zero data copy |
| High-QPS point lookups, app writes | **Lakebase** (managed Postgres, synced tables from UC) or Amazon RDS/Aurora Postgres | Lakebase on Azure Databricks (check region availability); Azure Database for PostgreSQL; Cosmos DB | ms; needs a sync pipeline |
| Very high scale key-value | DynamoDB | Cosmos DB | single-digit ms |
| Predictions / features at request time | **Model Serving** (+ feature serving) | Azure Databricks Model Serving; Azure ML online endpoints | 10s–100s ms |
| Hosting the API itself | Databricks Apps; ECS/Fargate; Lambda + API Gateway | Databricks Apps; Azure Container Apps / App Service / Functions + **API Management** | – |
| Natural-language access | Genie (already in this repo) | Genie; Fabric Copilot | seconds |

**Build vs buy talking point:** start with the SQL Warehouse (no new store, governance stays in UC);
move a data product to Lakebase only when measured QPS/latency needs it. That's a cost-and-complexity
trade-off, not a default.

## Likely follow-up questions

1. *How do you scale this to 1,000 requests/s?* → Stateless API behind a load balancer, autoscaling; pool
   connections; cache; move lookups to Lakebase; warehouse for the long tail.
2. *How do you version the API?* → `/v1/...` in the path; additive changes only; data contract on the gold
   table so a schema change can't silently break the API.
3. *What if the warehouse is down?* → Timeouts + retries with backoff, return 503 with a clear error, serve
   stale cache if acceptable, `/health` stays cheap and separate from a deep readiness check.
4. *How do you know who read customer data?* → UC audit logs (`system.access.audit`), query history,
   lineage system table, service principal per consuming app.
