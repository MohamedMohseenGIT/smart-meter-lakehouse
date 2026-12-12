# Notes (short, for future me / Claude)

- **What**: FastAPI app in `api/` serving `gold.fact_daily_consumption` via the Databricks SQL Warehouse
  (`databricks-sql-connector`). Branch `feature/serving-api-poc`. Built 2026-12-12.
- **Run**: `cd api && .venv/bin/uvicorn app:app --reload --port 8000` → `/` (UI), `/docs` (Swagger), `/health`.
- **Demo mode**: no `api/.env` → fake rows, labelled `source: demo`. With `.env` → real warehouse.
- **Config** (`api/.env`, gitignored): `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN`,
  `GOLD_TABLE` (dev = `workspace.dev_<user>_sm_gold.fact_daily_consumption`), optional `API_KEY`, `CACHE_TTL_S`.
- **Python**: works on macOS system Python 3.9 (pins in `requirements.txt`; connector ≥4.4 needs 3.10+).
- **Key ideas to remember**: two hops = two identities (client→API key/JWT, API→Databricks SP);
  parameterised SQL; request_id in log + header + query tag; cache because gold is daily;
  Delta is for scans, not OLTP → Lakebase/Postgres for ms lookups.
- **Not yet verified against the real workspace**: the `system.query.history` / `table_lineage` queries in
  README Part 4, and whether `client_application` shows the `user_agent_entry`.
- **Preview gotcha**: the app's preview runner can't read `~/Documents` (macOS privacy), so start uvicorn
  from a terminal and open `http://localhost:8000`.
- **Next ideas**: connection pool, service principal (OAuth M2M), deploy as a Databricks App, Lakebase sync.
