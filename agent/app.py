"""Chat UI for the LangGraph agent, run as a Databricks App (Streamlit).

    streamlit run app.py          # on a laptop (uses agent/.env), or deployed with app.yaml

Each answer shows which tools the agent called and what they returned, so you can see the routing.
"""

import json

import streamlit as st
from langchain_core.messages import AIMessage, ToolMessage

from agent import DEMO_QUESTIONS, MAX_STEPS, build_agent, refresh_token_env  # loads settings first

st.set_page_config(page_title="Smart Meter Assistant", page_icon="⚡")
st.title("⚡ Smart Meter Assistant")
st.caption("LangGraph agent with three tools: SQL on the gold layer, RAG on support docs, "
           "and the meter-api for a single meter.")


def get_agent():
    """Built per question (cheap): the LLM and Vector Search clients keep the token they were built with,
    and OAuth tokens expire after about an hour."""
    refresh_token_env()
    return build_agent()


def show_steps(steps: list) -> None:
    """Tool calls and results of one answer, folded away under an expander."""
    if not steps:
        return
    with st.expander(f"How I answered: {len(steps)} tool call(s)"):
        for name, args, result in steps:
            st.markdown(f"**{name}**")
            st.code(json.dumps(args, indent=1), language="json")
            st.text(result[:800] + ("..." if len(result) > 800 else ""))


if "history" not in st.session_state:
    st.session_state.history = []   # list of (role, text, steps)

for role, text, steps in st.session_state.history:
    with st.chat_message(role):
        st.markdown(text)
        show_steps(steps)

with st.sidebar:
    st.subheader("Try")
    for q in DEMO_QUESTIONS:
        if st.button(q):
            st.session_state.pending = q
    if st.button("Clear chat"):
        st.session_state.history = []
        st.rerun()

question = st.chat_input("Ask about usage, tariffs, bills or one meter (e.g. M000001)")
question = question or st.session_state.pop("pending", None)

if question:
    with st.chat_message("user"):
        st.markdown(question)
    # Send the conversation so far, so follow-ups like "and in Wallonia?" work.
    messages = [(role, text) for role, text, _ in st.session_state.history] + [("user", question)]
    with st.chat_message("assistant"), st.spinner("Thinking..."):
        try:
            result = get_agent().invoke({"messages": messages}, {"recursion_limit": MAX_STEPS})
            calls = {c["id"]: c for m in result["messages"] if isinstance(m, AIMessage) for c in m.tool_calls}
            steps = [(m.name, calls.get(m.tool_call_id, {}).get("args", {}), str(m.content))
                     for m in result["messages"][len(messages):] if isinstance(m, ToolMessage)]
            answer = result["messages"][-1].content
        except Exception as err:   # show the error instead of a blank page
            steps, answer = [], f"Sorry, something failed: `{str(err)[:300]}`"
        st.markdown(answer)
        show_steps(steps)
    st.session_state.history += [("user", question, []), ("assistant", answer, steps)]
