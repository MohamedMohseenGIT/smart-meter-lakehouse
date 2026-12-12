"""A tiny REST API that serves the gold table fact_daily_consumption.

    browser / curl  --HTTP-->  this FastAPI app  --Thrift over HTTPS-->  SQL Warehouse  -->  Delta table

Run:  uvicorn app:app --reload --port 8000   (from the api/ folder)
Then: http://localhost:8000/        (button + chart)
      http://localhost:8000/docs    (Swagger UI, generated from this file)
"""
import logging
import os
import time
import uuid
from datetime import date
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

load_dotenv(Path(__file__).parent / ".env")  # must run before importing warehouse (it reads env vars)

import warehouse
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.responses import FileResponse

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("meter-api")

app = FastAPI(title="Smart-meter serving API (PoC)",
              description="Serves gold.fact_daily_consumption through a Databricks SQL Warehouse.")

API_KEY = os.getenv("API_KEY", "")      # optional: the key a CLIENT must send to call THIS api
CACHE_TTL_S = int(os.getenv("CACHE_TTL_S", "60"))
_cache: dict = {}                        # {cache_key: (expires_at, payload)}: in-memory, per process


# ---------- Hop 2: every request passes through here (log + timing + request id) ----------
@app.middleware("http")
async def trace_requests(request: Request, call_next):
    request.state.request_id = uuid.uuid4().hex[:8]
    t0 = time.perf_counter()
    response = await call_next(request)
    total_ms = (time.perf_counter() - t0) * 1000
    response.headers["X-Request-ID"] = request.state.request_id
    response.headers["Server-Timing"] = f"total;dur={total_ms:.0f}"   # visible in browser DevTools > Network
    log.info("[%s] %s %s -> %d in %.0fms", request.state.request_id, request.method,
             request.url.path + (f"?{request.url.query}" if request.url.query else ""),
             response.status_code, total_ms)
    return response


def require_api_key(x_api_key: Optional[str] = Header(default=None)):
    """Auth between client and API. Only enforced when API_KEY is set in .env."""
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Missing or wrong X-API-Key header")


def cached_query(sql_text: str, params: dict, request_id: str) -> dict:
    key = (sql_text, tuple(sorted(params.items())))
    hit = _cache.get(key)
    if hit and hit[0] > time.time():
        log.info("[%s] cache HIT (no warehouse call)", request_id)
        return {**hit[1], "cache": "HIT", "connect_ms": 0, "query_ms": 0}
    log.info("[%s] SQL: %s | params=%s", request_id, " ".join(sql_text.split()), params)
    result = warehouse.run_query(sql_text, params, request_id)
    _cache[key] = (time.time() + CACHE_TTL_S, result)
    return {**result, "cache": "MISS"}


# ---------- Endpoints ----------
@app.get("/", include_in_schema=False)
def ui():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/health", tags=["ops"])
def health():
    """Liveness check for load balancers. Deliberately does NOT call the warehouse (cheap and fast)."""
    return {"status": "ok", "mode": "demo" if warehouse.DEMO_MODE else "databricks",
            "table": warehouse.GOLD_TABLE}


@app.get("/meters", tags=["meters"], dependencies=[Depends(require_api_key)])
def list_meters(request: Request, limit: int = Query(10, ge=1, le=100)):
    """A few meter ids to try."""
    sql_text = f"SELECT DISTINCT meter_id FROM {warehouse.GOLD_TABLE} ORDER BY meter_id LIMIT {int(limit)}"
    res = cached_query(sql_text, {}, request.state.request_id)
    return {"meters": [r["meter_id"] for r in res["rows"]], "trace": _trace(request, sql_text, {}, res)}


@app.get("/meters/{meter_id}/daily-usage", tags=["meters"], dependencies=[Depends(require_api_key)])
def daily_usage(
    request: Request,
    meter_id: str = PathParam(..., pattern=r"^M\d{6}$", examples=["M000001"]),
    start: Optional[date] = Query(None, description="First day, YYYY-MM-DD"),
    end: Optional[date] = Query(None, description="Last day, YYYY-MM-DD"),
    limit: int = Query(30, ge=1, le=366, description="Max days returned (most recent first)"),
):
    """Daily kWh and cost for one meter, read from the gold Delta table.

    Errors: 422 = malformed input (FastAPI checks types/patterns), 400 = well-formed but breaks a business
    rule (start after end), 404 = valid request but no rows for this meter.
    """
    if start and end and start > end:
        raise HTTPException(status_code=400, detail=f"start ({start}) must be on or before end ({end})")
    where = ["meter_id = :meter_id"]
    params: dict = {"meter_id": meter_id}
    if start:
        where.append("reading_date >= :start")
        params["start"] = start
    if end:
        where.append("reading_date <= :end")
        params["end"] = end
    # limit is a validated int (FastAPI rejects anything else), so inlining it is safe.
    sql_text = f"""
        SELECT reading_date, kwh_import, kwh_export, net_kwh, energy_cost_eur, completeness_pct
        FROM {warehouse.GOLD_TABLE}
        WHERE {' AND '.join(where)}
        ORDER BY reading_date DESC
        LIMIT {int(limit)}"""
    res = cached_query(sql_text, params, request.state.request_id)
    if not res["rows"]:
        raise HTTPException(status_code=404, detail=f"No data for meter {meter_id}")
    rows = sorted(res["rows"], key=lambda r: r["reading_date"])   # oldest first, for charts
    return {"meter_id": meter_id, "days": len(rows), "data": rows,
            "trace": _trace(request, sql_text, params, res)}


def _trace(request: Request, sql_text: str, params: dict, res: dict) -> dict:
    """Returned in the JSON so the UI can show every hop. A real API would only log this."""
    return {"request_id": request.state.request_id, "source": res["source"], "cache": res["cache"],
            "sql": " ".join(sql_text.split()), "params": {k: str(v) for k, v in params.items()},
            "connect_ms": res["connect_ms"], "query_ms": res["query_ms"],
            "statement_id": res["statement_id"]}
