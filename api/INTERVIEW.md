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

## Five serving architectures compared (this PoC = Option 1)

| Aspect | Option 1: Gold Delta + SQL Warehouse (Baseline) | Option 2: Gold MVs + SQL Warehouse | Option 3: Lakebase Synced Tables (Postgres) | Option 4: Hybrid (Lakebase + Gold MVs) | Option 5: S3 + DuckDB + FastAPI (Embedded OLAP) |
|---|---|---|---|---|---|
| **Core Architecture** | FastAPI queries Gold Delta tables over a SQL Warehouse. | FastAPI queries pre-computed Gold MVs over a SQL Warehouse. | Gold tables auto-sync to Lakebase Postgres; FastAPI queries Postgres. | FastAPI routes point lookups/writes to Lakebase; charts to Gold MVs. | DuckDB runs inside FastAPI, querying Parquet/Delta on S3 directly. |
| **Read Latency** | ~500ms – 5s+ (runtime joins & file scans). | ~200ms – 1.5s uncached; <5ms with Redis/memory cache. | ~5ms – 15ms consistently (indexed B-tree lookups). | <15ms for device pages; ~300ms – 1s for analytics. | ~20ms – 150ms if cached on local NVMe/RAM; ~300ms – 2s cold over S3 HTTP range requests. |
| **Write-Back Support** (UI notes, tags, alert acks) | Poor. Delta is slow for single-row writes. | Poor. MVs are read-only. | Excellent. Full transactional Postgres (INSERT/UPDATE). | Excellent. Handled natively by Lakebase. | None. S3 + DuckDB is strictly read-only for serving UI data. |
| **Concurrency** (simultaneous UI users) | Low to Moderate. Bounded by SQL Warehouse queues. | Moderate. Scales with SQL Warehouse clusters. | Very High. Handles thousands of concurrent lookups. | Very High. Offloads UI traffic from SQL Warehouse. | Moderate. Bound by FastAPI container CPU/RAM & Uvicorn worker memory limits. |
| **Complex Analytics** (fleet GROUP BY, 90-day trends) | Good. Handles large scans, slower on the fly. | Excellent. Heavy aggregations are pre-computed. | Poor to Moderate. Postgres slows on huge raw scans. | Excellent. Uses the best engine for each workload. | Very Good. Vectorized OLAP engine is fast on local/partitioned Parquet, though limited by single-node RAM. |
| **Data Freshness** | Immediate upon Gold ETL commit. | Gold ETL + MV refresh schedule. | Gold ETL + sync lag (seconds to minutes). | Real-time for app state; Gold sync lag for telemetry. | Immediate on S3 read (unless cached locally on FastAPI disk/RAM, which adds cache TTL lag). |
| **Storage & Compute Cost** | Low storage. High 24/7 SQL Warehouse cost. | Low extra storage. Often allows smaller SQL Warehouse. | Duplicated storage. Pay for Lakebase + sync pipeline. | Highest footprint. Pay for Lakebase + SQL Warehouse. | Lowest compute cost. Eliminates SQL Warehouse & Lakebase; pay only S3 GET requests + slightly larger FastAPI container RAM. |
| **Operational Complexity** | Lowest. Single SQL connection in FastAPI. | Low. Manage MV refresh + single SQL connection. | Medium. Manage Synced Tables + 60-min OAuth tokens. | High. Two connection pools + query routing logic. | Medium-High. Must manage S3 credentials, Delta log/Parquet compatibility, local disk caching, and multi-worker RAM usage. |

**Caveats to say out loud (an interviewer will probe these):**
- Latencies are indicative orders of magnitude, not benchmarks. Measure your own (see the hops table above).
- Option 1 "24/7 cost" applies only if you keep the warehouse warm for the API. Serverless auto-stops, but then the first user pays the cold start.
- Option 5 bypasses Unity Catalog: reading S3 files directly means no UC grants, row filters/column masks or lineage on those reads. That is often the deciding argument against it in a governed (GDPR/PII) platform. DuckDB also needs its `delta` extension to read Delta correctly (raw Parquet reads ignore the transaction log and can return deleted rows).
- Option 3's token lifetime (Lakebase OAuth tokens expire after about an hour) and synced-table modes (snapshot / triggered / continuous) should be checked in the current docs before quoting them.
- **Default path:** start with Option 1 → add MVs (Option 2) when the same aggregations repeat → add Lakebase (Option 3/4) only when measured QPS or write-back needs it.

## Likely follow-up questions

1. *How do you scale this to 1,000 requests/s?* → Stateless API behind a load balancer, autoscaling; pool
   connections; cache; move lookups to Lakebase; warehouse for the long tail.
2. *How do you version the API?* → `/v1/...` in the path; additive changes only; data contract on the gold
   table so a schema change can't silently break the API.
3. *What if the warehouse is down?* → Timeouts + retries with backoff, return 503 with a clear error, serve
   stale cache if acceptable, `/health` stays cheap and separate from a deep readiness check.
4. *How do you know who read customer data?* → UC audit logs (`system.access.audit`), query history,
   lineage system table, service principal per consuming app.
