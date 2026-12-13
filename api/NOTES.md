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
- **Layers (3-tier)**:

  | Layer | In this PoC | Language | Job |
  |---|---|---|---|
  | Frontend (presentation) | `static/index.html` in the browser | HTML + plain JavaScript (React in bigger apps) | show data, take clicks |
  | Backend = API service (application) | Python runtime + Uvicorn (ASGI server) + FastAPI (framework) + `app.py` (our code) | Python | endpoints, validation, auth, cache, which SQL to run |
  | Data layer | SQL Warehouse (compute) + gold Delta table on S3 (storage) | SQL | run the query, hold the data |

  The **endpoint** is the FastAPI URL (`GET /meters/{id}/daily-usage`), not the warehouse. The warehouse
  *backs* it. The browser never talks to the warehouse; only the backend does, with its own token.
  "Backend" is relative: to FastAPI, the warehouse is its backing store (like Postgres to an app).
  Interview line: "A FastAPI backend service is the serving layer. Its data layer is a Databricks SQL
  Warehouse (compute) over gold Delta tables (storage)."
- **Databricks App** (README Part 5): `resources/serving_api.app.yml` deploys `api/` with the bundle.
  `AUTH_MODE` in `warehouse.py`: `app` (app's service principal, injected `DATABRICKS_CLIENT_ID`) / `pat` (.env) / `demo`.
  Manual once: GRANT SELECT on the gold table to the app's service principal. Free Edition: 3 apps, 24 h auto-stop.
  Deployed and verified 2026-12-13 (real rows, cache, 404). App SP `app-4x4d3d meter-api`, granted SELECT on the
  dev gold table only. Gotchas: bundle `config.command` was ignored → start command is in `api/app.yaml`; bundle `config.env` REPLACES app.yaml env (keep all env in the bundle);
  conda base python3 (3.8) breaks the wheel build → `conda deactivate` before `bundle deploy`.
- **Releases**: `scripts/deploy_app_release.sh <tag> dev` deploys a GitHub tag (Git source + `resolved_commit`).
  Bundle can't hold a tag `git_source` (API: only with auto_deploy), so the bundle owns app + repo link + env,
  the script owns which release is live. Jobs UI shows branch + commit only (no tag name): release_v00 = 2e48462.
  One command per release: `scripts/cut_release.sh v01 dev` → branch `release/v01` from main + tag `release_v01`
  (same commit) → bundle deploy from the branch (jobs show `release/v01 (<commit>)`) → app from the tag.
  Branch and tag names differ on purpose (same name = ambiguous Git ref). Hotfix = PR into the release branch.
- **Next ideas**: connection pool, Lakebase sync, grant the SP via the bundle instead of manual SQL.
