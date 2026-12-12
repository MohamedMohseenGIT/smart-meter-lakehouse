# Hands-on lab: understand the serving API by poking it

**Goal of this lab:** by the end you can say, from your own experience, what happens between a click in a
browser and a row in a Delta table, and why each piece exists.

**How each step works:** *What* we do → *Why* → *Do it* → *You should see* → *What you learned*.
Keep two terminals side by side:

| Terminal | Role | What you do there |
|---|---|---|
| **A: server** | the kitchen | runs the API; you only *watch* its log |
| **B: client** | the customer | you type the `curl` commands |

The story in one line:
`client (browser/curl) → Uvicorn (listens) → FastAPI (checks + decides) → SQL Warehouse (runs SQL) → Delta table (stores data) → JSON back`

---

## Part A: learn HTTP with demo data (no Databricks needed, ~20 min)

### Step 1: Start the server
**What:** start the program that *is* the API.
**Why:** an API is just a program listening on a port. No program, no API.

First check **where you are**: the last word of your prompt is the current folder
(`...MacBook-Air api %` = you are in `api`). Unsure? Run `pwd`.

The safest way is the full (absolute) path, which works from any folder:

```bash
cd /Users/mohamedmohseen/Documents/principal-de-interview-prep/smart-meter-lakehouse/api && .venv/bin/uvicorn app:app --reload --port 8000
```

Already inside `api/`? Then just:

```bash
.venv/bin/uvicorn app:app --reload --port 8000
```

**You should see:** `Uvicorn running on http://127.0.0.1:8000`. This terminal is now **A**: leave it running
and open a second one for the client commands (**B**).
Errors here? See **Troubleshooting** at the bottom.
**Learned:** `127.0.0.1` / `localhost` = "this computer". `8000` = the port (like a door number).
`--reload` restarts the server when you save a `.py` file.

---

### Step 2: The simplest request: health check
**What:** ask the API "are you alive?"
**Why:** load balancers call `/health` every few seconds to decide if an instance should get traffic.
It must be cheap, so ours does **not** touch Databricks.

```bash
curl -sS http://localhost:8000/health
```

**You should see:** `{"status":"ok","mode":"demo","table":"..."}`, and in terminal A:
`[a1b2c3d4] GET /health -> 200 in 0ms`
**Learned:** a request went in, a JSON response came out, status `200` = OK.
`mode: demo` means no `.env` yet, so the data will be fake.

---

### Step 3: Look inside a full HTTP response
**What:** ask for data and show *everything* that comes back, not just the body.
**Why:** a response has three parts. Knowing them is 80% of debugging any API.

```bash
curl -i "http://localhost:8000/meters/M000001/daily-usage?limit=3"
```

**You should see:**
```
HTTP/1.1 200 OK                      ← 1. status line
content-type: application/json       ← 2. headers (metadata)
x-request-id: 5eed7c3b
server-timing: total;dur=55
                                     ← blank line separates headers from body
{"meter_id":"M000001","days":3,"data":[...],"trace":{...}}   ← 3. body (JSON)
```

Read the URL piece by piece:

| Part | Value | Meaning | DE analogy |
|---|---|---|---|
| host:port | `localhost:8000` | which server | which workspace |
| path | `/meters/M000001/daily-usage` | which resource | which table/view |
| path param | `M000001` | which item | `WHERE meter_id = ...` |
| query param | `?limit=3` | options | `LIMIT 3` |

**Learned:** status + headers + body. The `x-request-id` in the header is the same id as in terminal A's
log, which is how you trace one request through a system.

---

### Step 4: See the SQL the API wrote for you
**What:** compare what *you* sent with what the *server* ran.
**Why:** the client never writes SQL. The backend translates a safe, simple URL into SQL.
That's the core job of a serving API.

```bash
curl -sS "http://localhost:8000/meters/M000001/daily-usage?limit=3" | python3 -m json.tool | tail -15
```

**You should see** in the `trace` part, and in terminal A:
```
SELECT reading_date, kwh_import, ... FROM workspace.sm_gold.fact_daily_consumption
WHERE meter_id = :meter_id ORDER BY reading_date DESC LIMIT 3
params={'meter_id': 'M000001'}
```
**Learned:** `:meter_id` is a **bound parameter**. The value travels separately from the SQL text, so a
user typing `M000001' OR 1=1 --` can never change the query (no SQL injection).

---

### Step 5: Same request again: the cache
**What:** repeat Step 3 exactly.
**Why:** gold is refreshed once a day, so asking the warehouse the same question twice in a minute wastes
time and money.

```bash
curl -i "http://localhost:8000/meters/M000001/daily-usage?limit=3"
```

**You should see:** terminal A says `cache HIT (no warehouse call)`; `server-timing` drops to ~1–5 ms;
`"cache": "HIT"` in the trace. After 60 s (`CACHE_TTL_S`) it becomes a MISS again.
**Learned:** caching is the #1 latency lever. The trade-off is freshness, so pick a TTL that matches how
often the data changes.

---

### Step 6: Break it on purpose: 422, 400, 404
**What:** send three kinds of "wrong" requests.
**Why:** a good API rejects garbage at the door, before spending compute, and tells the caller *exactly*
what kind of wrong it was.

**6a. Malformed input → 422** (meter must be `M` + 6 digits; limit must be 1–366)
```bash
curl -i "http://localhost:8000/meters/abc/daily-usage"
```

```bash
curl -i "http://localhost:8000/meters/M000001/daily-usage?limit=5000"
```
**You should see:** `422 Unprocessable Entity` with JSON saying *what* is wrong
(`String should match pattern...` / `less than or equal to 366`). Terminal A shows **no** `SQL:` line.

**6b. Well-formed but breaks a business rule → 400** (start after end)
```bash
curl -i "http://localhost:8000/meters/M000001/daily-usage?start=2026-12-10&end=2026-12-01"
```
**You should see:** `400 Bad Request` and `start (2026-12-10) must be on or before end (2026-12-01)`.
Each date is valid on its own (so no 422), but together they make no sense. Our code in `app.py` checks
that. Again **no** `SQL:` line.

**6c. Valid request, nothing there → 404**
```bash
curl -i "http://localhost:8000/meters/M999999/daily-usage"
```
**You should see:** `404 Not Found`. This time terminal A **does** show a `SQL:` line: the query ran and
returned 0 rows. (Demo mode only "knows" M000001–M000010.)

**Learned:** status code families:

| Code | Family | Who's at fault | Who decided | Example here |
|---|---|---|---|---|
| 200 | 2xx success | nobody | | normal call |
| 400 | 4xx client error | caller: request breaks a rule | **our code** | start after end |
| 401 | 4xx | caller: not authenticated | our code | missing API key (Step 9) |
| 404 | 4xx | caller: asked for something that doesn't exist | our code, **after** SQL | `M999999` |
| 422 | 4xx | caller: malformed input | **FastAPI**, automatically | `abc`, `limit=5000` |
| 500 / 503 | 5xx server error | us / a dependency | | warehouse down, bug |

Only the 404 cost a warehouse query. 400, 401 and 422 are stopped in FastAPI for free.

---

### Step 7: The browser is just another client
**What:** open http://localhost:8000, type a meter (suggestions appear as you type), click
**Call the API** twice.
**Why:** to see that the page sends the *same* HTTP request as curl. Section 3 on the page prints it.

**You should see:** the 5 hop boxes light up; the 2nd click shows `skipped (cache hit)`; section 5 shows
the SQL; section 6 the raw JSON.
**Now repeat Step 6 in the page:** type `abc` (422), set Start after End (400), type `M999999` (404).
Watch the hop boxes: for 422/400 the warehouse box says `skipped: FastAPI rejected it`; for 404 it says
`query ran, 0 rows`. The curl box always shows the equivalent command.
**Extra:** right-click → **Inspect** → **Network** tab → click again → click the `daily-usage` row.
You'll find the same status, headers (`x-request-id`, `server-timing`) and JSON as Step 3.
**Learned:** frontend = HTML + JavaScript that calls the API with `fetch()`. It holds no secrets and no SQL.

---

### Step 8: Swagger: the API documents itself
**What:** open http://localhost:8000/docs → `GET /meters/{meter_id}/daily-usage` → **Try it out** →
`M000002` → **Execute**.
**Why:** other teams consume your API through this contract. FastAPI generates it from the Python type
hints in `app.py` (`meter_id: str = Path(pattern=...)`, `limit: int = Query(ge=1, le=366)`).

**You should see:** the curl command, the request URL, the response code and body. Try `abc` here too.
**Learned:** the code *is* the contract. Change a rule in `app.py`, save, refresh `/docs`, and it updates.

---

### Step 9: Auth: lock the door with an API key
**What:** require clients to send a secret header.
**Why:** this is hop 1's identity (client → API). Hop 2 (API → Databricks) has its own token that the
client never sees.

1. Create `api/.env` containing one line: `API_KEY=letmein`
2. In terminal A press **Ctrl+C**, then ↑ + Enter to restart (`.env` changes need a restart).

```bash
curl -i "http://localhost:8000/meters/M000001/daily-usage?limit=3"
```

```bash
curl -i -H "X-API-Key: letmein" "http://localhost:8000/meters/M000001/daily-usage?limit=3"
```

**You should see:** first `401 Unauthorized`, then `200 OK`. `/health` still works without a key (on purpose).
In the browser page, type `letmein` in the X-API-Key box.
**Learned:** `-H` adds a header; credentials travel in headers. In production: a JWT from Entra ID /
Cognito instead of a fixed key, and always over **HTTPS** so nobody on the network can read it.
Remove the `API_KEY` line (and restart) when done.

---

### Step 10: Kill the kitchen
**What:** stop the server (Ctrl+C in terminal A) and run Step 2 again.
**Why:** to feel the difference between "the API returned an error" and "there is no API".

**You should see:** `curl: (7) Failed to connect to localhost port 8000: Connection refused`. No status
code at all, because nothing answered.
**Learned:** a 5xx means the server is up but failed. Connection refused means nothing is listening.
In production the load balancer's health check would remove that instance. Restart it afterwards.

---

## Part B: real data from your gold table (~15 min, needs your token)

### Step 11: Connect the API to Databricks
**What:** give the backend its credentials.
**Why:** demo mode faked hops ③ and ④. Now they become real.

Follow `api/README.md` → Part 3 → Step 2 (token, warehouse HTTP path, table name) and fill `api/.env`.
Restart terminal A.

```bash
curl -sS http://localhost:8000/health
```

**You should see:** `"mode":"databricks"` and your real table name.

### Step 12: First real call: feel the cold start
```bash
curl -sS "http://localhost:8000/meters" | python3 -m json.tool
```

```bash
time curl -sS -o /dev/null "http://localhost:8000/meters/M000001/daily-usage?limit=30"
```

**You should see:** the first call may take 10–20 s (the serverless warehouse wakes up). Terminal A now
shows `warehouse statement_id=... connect=...ms query=...ms`. Run it again with `limit=31` (a different
query, so no cache): much faster.
**Learned:** latency = connect + queue + query + network. *Connect* is expensive, which is why real APIs
keep a connection pool.

### Step 13: A real 404
```bash
curl -i "http://localhost:8000/meters/M999999/daily-usage"
```
**You should see:** `404 Not Found`, same as Step 6c, but now it's your **real** gold table saying "no
rows". Open Query History: you'll find this query there, which shows that a 404 still costs a warehouse call.
**Learned:** 422 = "malformed question"; 400 = "well-formed but breaks a rule"; 404 = "good question,
nothing there".

---

## Part C: see your API from inside Databricks (~10 min)

### Step 14: Find your query in Query History
**What:** in Databricks, left sidebar → **Query History** → filter on the Starter Warehouse.
**Why:** platform teams must be able to answer "who ran what, when, and how expensive was it?"

**You should see:** your `SELECT ... WHERE meter_id = :meter_id` statements. Open one → compare its id
with the `statement_id` in the trace → open the **query profile** (rows read, files pruned, time).
**Learned:** every API call is auditable on the Databricks side, and linked to your log by `statement_id`.

### Step 15: Lineage
**What:** **Catalog** → your `fact_daily_consumption` → **Lineage** tab. Then run the
`system.access.table_lineage` query from `api/README.md` Part 4.
**You should see:** the graph shows the pipeline/job that *writes* the table. Your API's reads are in the
system table (not as a named node, because external clients aren't Databricks entities).
**Learned:** lineage = who writes it (graph) + who reads it (system tables + query history).

---

## Check yourself (answer out loud, then ask Claude for feedback)

1. Which part *listens* for requests, and which part *decides* what to do with them?
2. Why did Step 6 never reach Databricks? Why is that good for cost?
3. Why was Step 5 faster, and what's the risk of a long cache TTL?
4. Name the two tokens in this system. Who holds each, and why must the browser never see the Databricks one?
5. What's the difference between a 404, a 422, a 503 and "connection refused"?
6. Why wouldn't you serve 5,000 requests/second for single meters straight from a SQL Warehouse? What would you use?

---

## Troubleshooting (real errors hit during this lab)

| You see | What it means | Fix |
|---|---|---|
| `cd: no such file or directory: api` | You are already inside `api/` (relative path `api/api` doesn't exist) | Drop `cd api &&`, or use the full path from Step 1 |
| `ERROR: [Errno 48] Address already in use` | Another program already listens on port 8000 (often a server you started earlier). One port = one listener. | Stop it: Ctrl+C in its terminal, or find it with `lsof -nP -iTCP:8000 -sTCP:LISTEN` and `kill <PID>`. Or use `--port 8001` and change URLs to `:8001` |
| `curl -s ...` prints nothing | `-s` (silent) hides errors; usually the server isn't running | Use `-sS` (silent but shows errors), then start the server |
| `curl: (7) Failed to connect ... Connection refused` | Nothing is listening on that port | Start the server (Step 1) |
| `.venv/bin/uvicorn: No such file or directory` | The virtual environment isn't created yet | In `api/`: `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt` |
| `"mode":"demo"` after creating `.env` | Server started before `.env` existed, or a value is empty | Check all 3 `DATABRICKS_*` values, then restart (Ctrl+C, ↑, Enter) |
| `401 Unauthorized` | `API_KEY` is set in `.env` | Add `-H "X-API-Key: <value>"`, or remove `API_KEY` and restart |
