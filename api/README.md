# Serving API PoC: lakehouse data over REST

A ~150-line FastAPI backend that serves `gold.fact_daily_consumption` to any client (browser, curl, another
service) through a Databricks SQL Warehouse. Built to *see* every hop of a request.

```
api/
  app.py            FastAPI app: endpoints, request logging, cache, optional API key
  warehouse.py      the only code that talks to Databricks (credentials live here, via .env)
  static/index.html the client: a button, the hops, curl, a chart, the trace, the raw JSON
  .env.example      copy to .env (gitignored) and fill in
  INTERVIEW.md      one-page "how to explain this" summary
  NOTES.md          short notes to pick this up later
```

## Part 1: the basics in data-engineering terms

| Web concept | What it is | Data-engineering analogy |
|---|---|---|
| **Client** | The program that *asks* (browser, curl, mobile app) | A BI tool sending a query |
| **Server / backend** | The program that *answers*; holds secrets, enforces rules | The SQL Warehouse, but for your own logic |
| **API** | The contract: which URLs exist, what they accept and return | A table's schema plus the allowed queries |
| **HTTP request** | Method + URL + headers + (optional) body | A SQL statement plus session settings |
| **HTTP response** | Status code + headers + body | Query result plus a success/error code |
| **GET / POST** | GET reads (safe, cacheable, repeatable); POST creates or triggers | `SELECT` vs `INSERT` / running a job |
| **URL** `https://host:8000/meters/M000001/daily-usage?limit=30` | scheme · host · port · **path** · **query params** | catalog.schema.table + WHERE clause |
| **Endpoint** | One method + path, e.g. `GET /meters/{id}/daily-usage` | One view/data product you expose |
| **Path param** `{id}` | Identifies *which* resource | The primary key in the WHERE |
| **Query param** `?limit=30&start=…` | Filters/options on it | Extra predicates, LIMIT |
| **Status codes** | 2xx ok · 4xx *caller's* fault · 5xx *server's* fault | 200 = job succeeded, 422 = bad input, 404 = no rows, 401 = no permission, 500/503 = cluster down |
| **JSON** | Text format for the body: `{"key": value, "list": [...]}` | A row as a struct / `to_json()` |
| **Headers** | Metadata on request/response (`Authorization`, `Content-Type`, `X-Request-ID`) | Spark conf / job tags |
| **Auth token** | A secret string proving who you are, sent as a header | A PAT or service principal for your job |
| **HTTPS** | HTTP inside TLS: **encrypted** (nobody on the network reads the token), **authenticated** (the certificate proves it really is `cloud.databricks.com`), **tamper-proof** | Encryption in transit for S3/Kinesis |

**Two hops, two sets of credentials**: the client authenticates to *your API* (here: optional `X-API-Key`);
*your API* authenticates to Databricks with a token the client never sees. That is the whole point of a
backend (same idea as boto3 calling Bedrock: the server holds the keys).

## Part 2: the request flow

```mermaid
sequenceDiagram
    participant B as ① Browser / curl
    participant A as ② FastAPI (localhost:8000)
    participant W as ③ SQL Warehouse (serverless)
    participant D as ④ Delta table (UC: gold.fact_daily_consumption)
    B->>A: GET /meters/M000001/daily-usage?limit=30  (HTTP, X-API-Key)
    A->>A: validate input (422 if bad), log request_id, check cache
    alt cache hit (≤ 60 s old)
        A-->>B: 200 JSON (no warehouse call)
    else cache miss
        A->>W: parameterised SQL over HTTPS (Bearer token)
        W->>D: UC permission check, read Parquet files (data skipping)
        D-->>W: rows
        W-->>A: result set + statement_id
        A-->>B: 200 JSON {data, trace}  (+ X-Request-ID, Server-Timing headers)
    end
```

What the server logs for one click (same `request_id` everywhere):

```
INFO [5a1e13be] SQL: SELECT reading_date, kwh_import, ... WHERE meter_id = :meter_id ORDER BY reading_date DESC LIMIT 30 | params={'meter_id': 'M000001'}
INFO [5a1e13be] warehouse statement_id=01ef... rows=30 connect=850ms query=420ms
INFO [5a1e13be] GET /meters/M000001/daily-usage?limit=30 -> 200 in 1290ms
INFO [f8b94ef4] cache HIT (no warehouse call)
INFO [f8b94ef4] GET /meters/M000001/daily-usage?limit=30 -> 200 in 4ms
```

## Part 3: run it

### Step 1: install (once)

```bash
cd api
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

You can already run it now in **demo mode** (fake rows, clearly labelled) to click around:

```bash
.venv/bin/uvicorn app:app --reload --port 8000
```

### Step 2: create credentials (you do this; never paste them in chat)

In `https://dbc-f32a645b-cff1.cloud.databricks.com`:

1. **Token**: avatar (top right) → **Settings** → **User › Developer** → **Access tokens** → **Manage** →
   **Generate new token**. Comment `meter-api-poc`, lifetime 30 days. Copy it once.
2. **Warehouse**: left sidebar **SQL Warehouses** → *Serverless Starter Warehouse* → **Connection details**
   tab → copy **Server hostname** and **HTTP path**.
3. **Table name**: left sidebar **Catalog** → `workspace` → `dev_<your_user>_sm_gold` →
   `fact_daily_consumption`. Check the **Sample data** tab has rows (otherwise run the `daily_ingest` job first).
4. `cp .env.example .env` and fill in the values. `.env` is gitignored (check: `git check-ignore -v api/.env`).

Restart uvicorn. `/health` now says `"mode": "databricks"`. The first call may take 10–20 s if the warehouse
was stopped (serverless cold start); the next ones are much faster.

> Production version of step 1: a **service principal** with OAuth M2M (client id + secret) that has only
> `USE CATALOG`, `USE SCHEMA` and `SELECT` on the gold schema, not your personal token.

### Step 3: click through it

| Where | What to do | What you learn |
|---|---|---|
| `http://localhost:8000/` | Pick a meter, **Call the API**. Click again. | Hops light up; 2nd call is a cache **HIT** (~5 ms vs ~1 s) |
| same page, section 5 | Read the trace | The exact SQL, bound parameters, connect vs query time, `statement_id` |
| `http://localhost:8000/docs` | `GET /meters/{meter_id}/daily-usage` → **Try it out** → `M000001` → **Execute** | Swagger is generated from the Python type hints; shows the curl too |
| `/docs`, meter id `abc` | Execute | **422**: validation rejects it before any SQL runs |
| Browser DevTools → Network | Click the request | Status, headers, `Server-Timing`, `X-Request-ID` |
| Terminal | see below | The same HTTP call without a browser |

```bash
curl -i "http://localhost:8000/meters/M000001/daily-usage?limit=5"
```

```bash
curl -s "http://localhost:8000/health"
```

Set `API_KEY=letmein` in `.env`, restart, and the call returns **401** until you add `-H "X-API-Key: letmein"`.

## Part 4: see the API's reads inside Databricks

1. **Query History** (left sidebar → **Query History**): filter on your user and the Starter Warehouse.
   Each click is one `SELECT ... WHERE meter_id = :meter_id` with its duration, rows read, and
   **query profile** (files pruned, cache use). Match it with the `statement_id` from the trace.
2. **System tables** (if enabled in your workspace), in the SQL editor:

```sql
-- every statement the API ran. Not verified on Free Edition yet: if client_application does not show
-- our user_agent_entry, filter on statement_id (from the trace) or statement_text instead.
SELECT statement_id, start_time, total_duration_ms, read_rows, client_application, statement_text
FROM system.query.history
WHERE client_application ILIKE '%smart-meter-api-poc%' OR statement_text ILIKE '%WHERE meter_id = :meter_id%'
ORDER BY start_time DESC LIMIT 20;

-- lineage: reads of the gold table, joined to the query that did them
SELECT l.event_time, l.created_by, l.source_table_full_name, q.client_application
FROM system.access.table_lineage l
JOIN system.query.history q USING (statement_id)
WHERE l.source_table_name = 'fact_daily_consumption' AND l.target_table_full_name IS NULL  -- read-only
ORDER BY l.event_time DESC LIMIT 20;
```

3. **Catalog Explorer → table → Lineage tab**: shows the *pipeline/job* that writes the table (upstream).
   Honest caveat: an external client (our API, any JDBC/ODBC tool) is not a Databricks "entity", so it does
   **not** appear as a named node in the graph. Its reads are still recorded in `system.access.table_lineage`
   with an empty `entity_metadata`, linked to the query by `statement_id` (see the docs:
   https://docs.databricks.com/aws/en/admin/system-tables/lineage). Query tags (`app=meter-api`,
   `request_id=…`, set per statement in `warehouse.py`) make the request traceable end to end.

## Part 5: run it as a Databricks App (Databricks is the machine, not your Mac)

Same code, different machine. Databricks builds a container from `requirements.txt`, runs
`uvicorn app:app` on serverless compute and adds HTTPS, workspace sign-in (SSO) and a **service
principal** for the app. No token, no `.env`: `warehouse.py` sees `DATABRICKS_CLIENT_ID` and switches
to `AUTH_MODE = "app"` (OAuth M2M). Defined as code in `resources/serving_api.app.yml` (app, warehouse
resource, `GOLD_TABLE`) plus `api/app.yaml` (start command `uvicorn app:app --host 0.0.0.0 --port 8000`).

| | On your Mac | As a Databricks App |
|---|---|---|
| Machine | your laptop | Databricks serverless container |
| Start command | you run `uvicorn` | `config.command` in the bundle |
| API → Databricks identity | your PAT (`.env`) | the app's own service principal |
| Who can call it | anyone on localhost | signed-in workspace users |
| Logs | your terminal | app page → **Logs** tab |
| `/health` mode | `demo` or `pat` | `app` |

**Steps (you run these; the CLI login is yours):**

1. Sign in the CLI again if needed: `databricks auth login --host https://dbc-f32a645b-cff1.cloud.databricks.com`
2. From the repo root: `databricks bundle deploy -t dev`. If it fails building the wheel with
   "requires a different Python: 3.8", your shell's `python3` is conda base: run `conda deactivate` first.
   (uploads `api/`; `.env` and `.venv` are gitignored, so not uploaded).
3. Put code in the app, one of two ways:
   - **Release (prod-like):** `scripts/deploy_app_release.sh release_v00 dev` deploys that **GitHub tag**
     (folder `api/`) with the bundle's settings, waits, and prints the deployed commit. The app's Source then
     shows GitHub + the tag, not a workspace folder. Rollback = the same command with the previous tag.
   - **Dev loop:** `databricks bundle run meter_api -t dev` uploads your *local* `api/` (uncommitted code).
   Release flow: PR → merge to `main` → `scripts/cut_release.sh vNN dev`. It branches `release/vNN` from
   `main`, tags it `release_vNN` (GitHub release), deploys the bundle from that branch (so every job's Git panel
   shows `release/vNN (<commit>)`), then deploys the app from the tag.
4. **Give the app's service principal read access to the gold table** (once). Find its ID:
   left sidebar **Compute → Apps** tab → your `…meter-api` app → **Authorization** (service principal
   name and application ID). Then in the SQL editor:
   ```sql
   GRANT USE CATALOG ON CATALOG workspace TO `<app-sp-application-id>`;
   GRANT USE SCHEMA ON SCHEMA workspace.dev_<your_user>_sm_gold TO `<app-sp-application-id>`;
   GRANT SELECT ON TABLE workspace.dev_<your_user>_sm_gold.fact_daily_consumption TO `<app-sp-application-id>`;
   ```
   Least privilege: SELECT on one table, nothing else. The warehouse `CAN_USE` is granted by the bundle.
5. Open the app URL → same page, same chart. `/docs` works too. `/health` shows `"mode":"app"`.
6. Query History now shows the queries run **by the service principal**, not by you.

Deployed 2026-12-13: `https://meter-api-7474660966211335.aws.databricksapps.com`. Measured from Belgium:
first call ~5 s (warehouse warming up), then ~1.7 s on a cache miss (connect ~450 ms + query ~670 ms),
~0.7 s on a cache hit (network + the Apps sign-in proxy). Unknown meter → 404, as on the laptop.

Free Edition limits: up to 3 apps; an app auto-stops 24 h after start/deploy (just start it again);
one 2X-Small warehouse. Stop it when done: `databricks apps stop <app-name>` or the **Stop** button.

curl from your terminal now needs a bearer token (the app sits behind workspace sign-in), for example
`curl -H "Authorization: Bearer $(databricks auth token --host https://dbc-f32a645b-cff1.cloud.databricks.com | jq -r .access_token)" https://<app-url>/health`.
