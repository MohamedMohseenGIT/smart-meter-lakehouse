"""Hop 3 of the request: the API (our backend) talks to the Databricks SQL Warehouse.

The backend is the only place that holds the Databricks credentials. The browser never sees them.
Every query is timed and logged, so you can match a log line to an entry in Databricks Query History.
"""
import logging
import os
import random
import re
import time
from datetime import date, timedelta

log = logging.getLogger("meter-api")

HOST = os.getenv("DATABRICKS_HOST", "").replace("https://", "").rstrip("/")
HTTP_PATH = os.getenv("DATABRICKS_HTTP_PATH", "")
TOKEN = os.getenv("DATABRICKS_TOKEN", "")
GOLD_TABLE = os.getenv("GOLD_TABLE", "workspace.sm_gold.fact_daily_consumption")

# Table names cannot be bound as SQL parameters, so the configured name is validated instead.
# Values that come from the user (meter_id, dates) are ALWAYS passed as parameters (no SQL injection).
if not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+", GOLD_TABLE):
    raise ValueError(f"GOLD_TABLE must be catalog.schema.table, got {GOLD_TABLE!r}")

# Where is this code running? That decides WHO the API is when it talks to Databricks.
#   "app"  : inside a Databricks App. Databricks injects the app's own service principal
#            (DATABRICKS_CLIENT_ID/SECRET) and the warehouse id. No token anywhere. (Production pattern.)
#   "pat"  : on your laptop with api/.env. Uses YOUR personal access token.
#   "demo" : no credentials at all. Returns fake rows, clearly labelled.
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
if os.getenv("DATABRICKS_CLIENT_ID") and WAREHOUSE_ID:
    AUTH_MODE = "app"
    HTTP_PATH = f"/sql/1.0/warehouses/{WAREHOUSE_ID}"
elif HOST and HTTP_PATH and TOKEN:
    AUTH_MODE = "pat"
else:
    AUTH_MODE = "demo"
DEMO_MODE = AUTH_MODE == "demo"


def _auth_kwargs() -> dict:
    """Credentials for sql.connect: service principal (OAuth M2M) in a Databricks App, else your token."""
    if AUTH_MODE == "app":
        from databricks.sdk.core import Config  # reads the env vars Databricks Apps injects
        cfg = Config()
        return {"server_hostname": cfg.host.replace("https://", "").rstrip("/"),
                "credentials_provider": lambda: cfg.authenticate}
    return {"server_hostname": HOST, "access_token": TOKEN}


def run_query(sql_text: str, params: dict, request_id: str) -> dict:
    """Run one parameterised SELECT and return rows plus a trace of what happened."""
    if DEMO_MODE:
        return _fake_result(sql_text, params)

    from databricks import sql  # imported lazily so demo mode needs no connector

    t0 = time.perf_counter()
    # A new connection per request keeps the code simple. A real service keeps a pool (see INTERVIEW.md).
    with sql.connect(
        http_path=HTTP_PATH,
        **_auth_kwargs(),
        user_agent_entry="smart-meter-api-poc",          # shows up as the client in Query History
    ) as conn:
        connect_ms = (time.perf_counter() - t0) * 1000
        with conn.cursor() as cur:
            t1 = time.perf_counter()
            # query_tags are stored with the statement, so Query History can be filtered by app/request.
            cur.execute(sql_text, params, query_tags={"app": "meter-api", "request_id": request_id})
            cols = [c[0] for c in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            query_ms = (time.perf_counter() - t1) * 1000
            statement_id = cur.query_id

    log.info("[%s] warehouse statement_id=%s rows=%d connect=%.0fms query=%.0fms",
             request_id, statement_id, len(rows), connect_ms, query_ms)
    return {"rows": rows, "source": f"sql_warehouse ({AUTH_MODE})", "statement_id": statement_id,
            "connect_ms": round(connect_ms), "query_ms": round(query_ms)}


def _fake_result(sql_text: str, params: dict) -> dict:
    time.sleep(0.05)
    if "DISTINCT meter_id" in sql_text:
        rows = [{"meter_id": f"M{i:06d}"} for i in range(1, 11)]
    elif params["meter_id"] > "M000010":   # demo "table" only knows M000001..M000010, so others give a 404
        rows = []
    else:
        rng = random.Random(params["meter_id"])
        end = min(params.get("end", date.max), date.today() - timedelta(days=1))
        start = params.get("start", date.min)
        rows = []
        limit = int(re.search(r"LIMIT (\d+)", sql_text).group(1))
        for i in range(limit - 1, -1, -1):
            if end - timedelta(days=i) < start:
                continue
            imp = round(rng.uniform(6, 14), 3)
            exp = round(rng.uniform(0, 4), 3)
            rows.append({"meter_id": params.get("meter_id"), "reading_date": end - timedelta(days=i),
                         "kwh_import": imp, "kwh_export": exp, "net_kwh": round(imp - exp, 3),
                         "energy_cost_eur": round(imp * 0.31, 2), "completeness_pct": 100.0})
    return {"rows": rows, "source": "demo (no .env yet, fake data)", "statement_id": None,
            "connect_ms": 0, "query_ms": 50}
