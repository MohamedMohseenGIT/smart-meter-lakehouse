# Smart-meter agent (LangGraph): SQL + RAG + API

One question in, one answer out. The LLM picks the source; LangGraph runs the loop.

```
question ─► LangGraph agent (LLM: databricks-meta-llama-3-3-70b-instruct)
               │ decides which tool(s), in which order
     ┌─────────┼───────────────────────┐
     ▼         ▼                       ▼
 query_gold   search_knowledge_base   get_meter_daily_usage
 SQL          RAG                     API
 SQL Warehouse  Vector Search index    meter-api (Databricks App)
 gold tables    kb_chunks_index        /meters/{id}/daily-usage
     └─────────┴───────────────────────┘
               ▼
        answer + "Sources:" line
```

| Tool | Use for | Source | Guardrails |
|---|---|---|---|
| `query_gold` | totals, rankings, trends | gold Delta tables via SQL Warehouse | `sql_guard.py`: one SELECT, allow-listed tables (no `dim_customer` PII), 100-row cap |
| `search_knowledge_base` | how tariffs, bills, outages, solar, GDPR work | `sm_ml.kb_chunks_index` (Delta Sync, `gte-large-en`) | top 4 chunks, returns source + section |
| `get_meter_daily_usage` | one meter's usage | `meter-api` REST app | API validates the meter ID and dates |

## Run it (laptop)

1. Prerequisites: `databricks auth login --profile dbc-f32a645b-cff1`, the `meter-api` app running, and the
   RAG index built once (job `smart-meter-genai-rag`, task `build_index`).
2. Install:
   ```bash
   cd agent && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
   cp .env.example .env      # ids and URLs only, no secrets; auth comes from the CLI profile
   ```
3. Ask:
   ```bash
   .venv/bin/python agent.py "Which region used the most electricity?"
   .venv/bin/python agent.py            # 4 demo questions (SQL, RAG, API, API+RAG)
   ```
   Output shows each tool call (`->`), a preview of each result (`<-`), then the answer.

## Chat app in Databricks (`smart-meter-chat`)

Streamlit UI (`app.py`) around the same agent. **Compute → Apps → smart-meter-chat**, or
https://smart-meter-chat-7474660966211335.aws.databricksapps.com. Each answer has a "How I answered"
expander showing the tool calls, so you can see the routing.

| Piece | Where |
|---|---|
| Start command, settings | `app.yaml` (warehouse and LLM come from app resources via `valueFrom`) |
| Identity | the app's own service principal (`app-… smart-meter-chat`, client id `6570b985-…`) |
| Its access (least privilege) | `USE CATALOG workspace`; `USE SCHEMA` on sm_gold and sm_ml; `SELECT` on the 6 allow-listed gold tables and `kb_chunks_index`; `CAN_USE` on warehouse, Vector Search endpoint `smart-meter-vs` and app `meter-api`; `CAN_QUERY` on the LLM endpoint. **No** access to `dim_customer` or the PII vault. |

Redeploy after a code change (dev loop, uploads this folder; `.gitignore` keeps `.env`/`.venv` out):
```bash
databricks sync agent /Workspace/Users/<you>/apps/smart-meter-chat --full
databricks apps deploy smart-meter-chat --source-code-path /Workspace/Users/<you>/apps/smart-meter-chat
```
Not in the bundle yet: deployed by hand so the dev jobs stay on `release/v01`. Next: add it to `resources/`
and deploy it from a release tag like `meter-api`.

## Genie space (`Smart Meter Energy Insights`)

No-code text-to-SQL for business users. **SQL → Genie → Smart Meter Energy Insights.** Built from
`genie/build_space.py` (tables + descriptions, instructions, 2 example SQLs, 3 joins, 4 sample questions;
`dim_customer` left out). Re-create: `python genie/build_space.py > space.json` then
`databricks genie create-space <warehouse_id> "$(cat space.json)" --title "..."`.
Tested: "Which region used the most electricity last month?" → Flanders, 205,235.8 kWh (it reused the example SQL).

| | Genie | Chat app (agent) |
|---|---|---|
| Answers from | gold tables only (writes SQL) | tables + support docs + meter-api |
| Built with | UI / Genie API, no code | LangGraph + Streamlit + Databricks App |
| Runs as | the signed-in user (their UC grants) | the app's service principal |
| Best for | self-service BI, ad-hoc numbers | "explain + show me" questions mixing data and policy |

## Tested (2026-12-13, dev workspace)

| Question | Tools the agent chose | Answer (short) |
|---|---|---|
| Which region used the most electricity? | `query_gold` | Flanders, 635,626 kWh |
| What does the dynamic tariff mean? | `search_knowledge_base` (first call had a bad argument, it read the error and retried) | hourly day-ahead price + 5 c/kWh margin |
| M000001's last 3 days? | `get_meter_daily_usage` | 13.2 / 13.8 / 12.4 kWh (20-22 Nov) |
| M000001 solar export + how injection is paid? | `get_meter_daily_usage` + `search_knowledge_base` | no export (0 kWh, so the premise was wrong); paid at day-ahead price - 1.5 c/kWh |

## Notes (for later)

- **Agent = LLM + tools + loop.** The LLM only *says* which tool to call; LangGraph's `create_react_agent`
  calls it, feeds the result back, and stops at the final answer or after `MAX_STEPS` (12).
- **Routing** is driven by the tool descriptions and the system prompt. Bad descriptions = wrong tool.
- **Security:** every tool runs as the same Databricks identity (your CLI profile here). Unity Catalog grants are
  the real control; the SQL guard is defence in depth. In production run it as a service principal with SELECT on
  the allowed gold tables only, or on behalf of the end user.
- **Errors go back to the LLM** (`REJECTED:` / `SQL ERROR:` / `API ERROR`), so it can fix its call once.
- **Tracing:** set `MLFLOW_EXPERIMENT` in `.env` to log every run (prompts, tool calls, latency) as an MLflow trace.
- **Auth quirk (laptop and app):** MLflow 3.1, inside `ChatDatabricks` and the Vector Search client, only accepts
  host + token, not OAuth (CLI profile on the laptop, service principal in the app; in the app it failed with
  "Please specify either personal access token or service principal client ID and secret"). `refresh_token_env()`
  in `tools.py` hands them a short-lived OAuth token in memory; the app rebuilds the agent per question so the
  token never goes stale (they expire after about 1 hour). Newer databricks-langchain versions take a `WorkspaceClient` instead.
- **Python 3.9** on this Mac limits versions (databricks-langchain 0.3.0, langgraph 0.6.11); `create_react_agent`
  is the Databricks-documented API for these versions.
- **Next steps:** an evaluation set per route (did it pick the right tool?) scored with MLflow; serve the agent as a
  Model Serving endpoint or inside the Databricks App; Genie Conversation API instead of free-form SQL.
