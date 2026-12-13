"""LangGraph agent that answers smart-meter questions from three sources: SQL, RAG and the REST API.

    python agent.py "Which region used the most energy last week?"
    python agent.py                      # runs the demo questions

The LLM (a Databricks-hosted model) decides which tool to call; LangGraph runs the loop:
question -> LLM -> tool call -> tool result -> LLM -> ... -> final answer.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

# Settings (no secrets) come from agent/.env; see .env.example. Load them before importing the tools.
ENV_FILE = Path(__file__).with_name(".env")
if ENV_FILE.exists():
    for line in ENV_FILE.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())

from databricks_langchain import ChatDatabricks  # noqa: E402
from langchain_core.messages import AIMessage, ToolMessage  # noqa: E402
from langgraph.prebuilt import create_react_agent  # noqa: E402
from tools import all_tools, refresh_token_env  # noqa: E402, F401  (refresh_token_env: used by app.py)

logging.getLogger("mlflow").setLevel(logging.ERROR)   # databricks-langchain traces by default; hide its noise

LLM_ENDPOINT = os.getenv("LLM_ENDPOINT", "databricks-meta-llama-3-3-70b-instruct")
MAX_STEPS = 12   # LangGraph recursion limit: caps tool calls, so a confused agent cannot loop forever

SYSTEM_PROMPT = """You are an analyst for a Belgian electricity supplier with smart meters.
Answer only from tool results; never invent numbers. Pick tools like this:
- totals, averages, rankings, trends across meters, regions, tariffs, days or market prices -> query_gold
- how tariffs, bills, outages, solar injection or privacy work (explanations, policies) -> search_knowledge_base
- the usage of ONE specific meter (IDs look like M000123) -> get_meter_daily_usage
Use more than one tool when a question needs both data and an explanation.
If a tool returns REJECTED or ERROR, fix the call and try again once.
End with a short 'Sources:' line naming the tools and documents you used."""


def build_agent():
    llm = ChatDatabricks(endpoint=LLM_ENDPOINT, temperature=0)
    return create_react_agent(llm, tools=all_tools(), prompt=SYSTEM_PROMPT)


def enable_tracing() -> None:
    """Optional: log every run as an MLflow trace (set MLFLOW_EXPERIMENT in .env)."""
    experiment = os.getenv("MLFLOW_EXPERIMENT")
    if experiment:
        import mlflow
        mlflow.set_tracking_uri("databricks")
        mlflow.set_experiment(experiment)
        mlflow.langchain.autolog()


def ask(agent, question: str) -> str:
    print(f"\nQ: {question}")
    result = agent.invoke({"messages": [("user", question)]}, {"recursion_limit": MAX_STEPS})
    for msg in result["messages"]:
        if isinstance(msg, AIMessage) and msg.tool_calls:
            for call in msg.tool_calls:
                print(f"  -> {call['name']}({call['args']})")
        elif isinstance(msg, ToolMessage):
            print(f"  <- {msg.name}: {str(msg.content)[:160]}...")
    answer = result["messages"][-1].content
    print(f"A: {answer}")
    return answer


DEMO_QUESTIONS = [
    "Which region used the most electricity in total, and how much?",
    "What does the dynamic tariff mean for a customer?",
    "What was meter M000001's usage on its last 3 days of data?",
    "Meter M000001 has solar panels. How much did it export recently, and how is solar injection paid?",
]

if __name__ == "__main__":
    enable_tracing()
    agent = build_agent()
    for q in (sys.argv[1:] or DEMO_QUESTIONS):
        ask(agent, q)
