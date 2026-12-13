"""The agent's three tools, one per source.

  query_gold              SQL      aggregates over the gold star schema (SQL Warehouse)
  search_knowledge_base   RAG      customer-service docs (Vector Search, managed embeddings)
  get_meter_daily_usage   API      one meter's daily usage from meter-api (Databricks App)

All three authenticate with the same Databricks identity (Config(): a CLI profile on a laptop,
the platform's credentials on Databricks), so Unity Catalog permissions decide what the agent can read.
"""

from __future__ import annotations

import json
import os

import requests
from databricks import sql
from databricks.sdk.core import Config
from databricks_langchain import VectorSearchRetrieverTool
from langchain_core.tools import tool
from sql_guard import UnsafeSQL, guard_select

CFG = Config()   # laptop: CLI profile (OAuth U2M); Databricks App: the app's service principal (OAuth M2M)


def refresh_token_env() -> None:
    """ChatDatabricks (via MLflow 3.1) and the Vector Search client only accept host + token, not OAuth.
    Hand them a fresh short-lived OAuth token from CFG via env vars: in memory only, never written.
    CFG keeps the real credentials and refreshes the token, so call this before building the agent."""
    if CFG.auth_type == "pat":
        return
    os.environ["DATABRICKS_HOST"] = CFG.host
    os.environ["DATABRICKS_TOKEN"] = CFG.authenticate()["Authorization"].split(" ", 1)[1]
    for key in ("DATABRICKS_CONFIG_PROFILE", "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET"):
        os.environ.pop(key, None)   # avoid "more than one auth method" in later Config() calls


refresh_token_env()
GOLD_SCHEMA = os.environ["GOLD_SCHEMA"]                   # catalog.schema of the gold layer
WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]
KB_INDEX = os.environ["KB_INDEX"]                         # catalog.schema.index
METER_API_URL = os.environ["METER_API_URL"].rstrip("/")

# dim_customer is left out on purpose: it holds postal code and city (quasi-identifiers).
ALLOWED_TABLES = {"fact_daily_consumption", "v_daily_region_consumption", "dim_tariff", "grid_daily",
                  "meter_anomalies", "churn_scores"}


@tool
def query_gold(sql_query: str) -> str:
    """Run ONE read-only Spark SQL SELECT on the gold layer for totals, averages, rankings and trends
    across meters, regions, tariffs, days or prices. Use short table names only. Tables:
    - fact_daily_consumption(reading_date date, meter_id, customer_key, region, tariff_plan, kwh_import,
      kwh_export, net_kwh, peak_hour_kwh, evening_peak_kwh, energy_cost_eur, completeness_pct):
      one row per meter per day
    - v_daily_region_consumption(reading_date, day_name, is_weekend, region, tariff_plan, customers,
      kwh_import, kwh_export, energy_cost_eur, avg_completeness_pct): pre-aggregated per day/region/tariff
    - dim_tariff(tariff_plan, tariff_name, margin_eur_kwh, fixed_price_eur_kwh)
    - grid_daily(market_local_date, avg_price_eur_mwh, max_price_eur_mwh, min_price_eur_mwh, renewable_share)
    - meter_anomalies(meter_id, reading_date, kwh_import, hist_mean, z_score, anomaly_type)
    - churn_scores(customer_key, cutoff_date, churn_probability, risk_band, model_version)
    Results are capped at 100 rows. Returns JSON with the executed SQL and the rows."""
    try:
        safe_sql = guard_select(sql_query, ALLOWED_TABLES)
    except UnsafeSQL as err:
        return f"REJECTED: {err}. Rewrite the query."
    catalog, schema = GOLD_SCHEMA.split(".")
    try:
        with sql.connect(server_hostname=CFG.host.replace("https://", "").rstrip("/"),
                         http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                         credentials_provider=lambda: CFG.authenticate,
                         catalog=catalog, schema=schema) as conn, conn.cursor() as cur:
            cur.execute(safe_sql)
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    except Exception as err:                              # let the LLM see the error and fix its SQL
        return f"SQL ERROR: {str(err)[:400]}"
    return json.dumps({"sql": safe_sql, "rows": rows}, default=str)


def make_kb_search() -> VectorSearchRetrieverTool:
    """Built on demand: creating it checks that the index exists."""
    return VectorSearchRetrieverTool(
        index_name=KB_INDEX,
        num_results=4,
        columns=["chunk_id", "source", "section", "content"],
        tool_name="search_knowledge_base",
        tool_description=("Search the supplier's customer-service documents: tariffs and how prices work, "
                          "bills, outages and compensation, solar injection, privacy and GDPR. Use for "
                          "explanations and policies, not for numbers about usage."),
    )


@tool
def get_meter_daily_usage(meter_id: str, start: str = "", end: str = "") -> str:
    """Get one meter's daily usage (kwh_import, kwh_export, net_kwh, energy_cost_eur, completeness_pct)
    from the meter REST API. meter_id looks like M000123. start/end are optional YYYY-MM-DD dates;
    without them the latest 31 days are returned."""
    params = {k: v for k, v in {"start": start, "end": end, "limit": 31}.items() if v}
    resp = requests.get(f"{METER_API_URL}/meters/{meter_id}/daily-usage", params=params,
                        headers=CFG.authenticate(), timeout=60)
    if resp.status_code != 200:
        return f"API ERROR {resp.status_code}: {resp.text[:300]}"
    body = resp.json()
    body.pop("trace", None)                               # API debug info, not useful to the LLM
    return json.dumps(body, default=str)


def all_tools() -> list:
    return [query_gold, make_kb_search(), get_meter_daily_usage]
