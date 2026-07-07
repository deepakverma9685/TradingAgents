"""FastAPI web server for TradingAgents — web UI backend.

Provides:
- ``GET  /``          — Serve the main web page
- ``POST /analyze``   — Start an analysis (returns analysis_id)
- ``GET  /stream/{analysis_id}`` — SSE stream of real-time progress
- ``GET  /result/{analysis_id}`` — Fetch the final report
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# ── TradingAgents imports ──────────────────────────────────────────────────
from tradingagents.agents.utils.agent_utils import resolve_instrument_identity
from tradingagents.dataflows.config import set_config
from tradingagents.default_config import DEFAULT_CONFIG
from tradingagents.graph.analyst_execution import (
    AnalystWallTimeTracker,
    build_analyst_execution_plan,
    get_initial_analyst_node,
)
from tradingagents.graph.trading_graph import TradingAgentsGraph

# ── Constants ───────────────────────────────────────────────────────────────

HERE = Path(__file__).parent.resolve()
# When installed via pip, __file__ is in site-packages; look for the source
# tree under /home/appuser/app (Docker) or cwd (local dev).
_SOURCE_ROOTS = [
    HERE,                                          # site-packages/web/
    HERE.parent.parent / "web",                    # repo root/web/ (local dev)
    Path("/home/appuser/app/web"),                 # Docker WORKDIR
    Path.cwd() / "web",                            # cwd/web/
]
STATIC_DIR = next((r / "static" for r in _SOURCE_ROOTS if (r / "static").exists()), HERE / "static")
TEMPLATES_DIR = next((r / "templates" for r in _SOURCE_ROOTS if (r / "templates").exists()), HERE / "templates")

# Reports directory — save every analysis result in a writable location
# Priority: env var → current working directory → home directory
_DEFAULT_REPORTS = str(
    Path(os.environ.get("TRADINGAGENTS_REPORTS_DIR", Path.cwd() / "reports"))
)
REPORTS_DIR = Path(_DEFAULT_REPORTS)
REPORTS_DIR.mkdir(parents=True, exist_ok=True)

# In-memory store for active analyses
# analysis_id -> { "status", "progress", "result", "error", "events" }
_analyses: dict[str, dict[str, Any]] = {}

# Event queues per analysis — one asyncio.Queue per connected client
_event_queues: dict[str, list[asyncio.Queue]] = {}

# Track background tasks so we can cancel them
_analysis_tasks: dict[str, asyncio.Task] = {}

# Flag to signal cancellation
_cancelled: set[str] = set()

ANALYST_ORDER = [
    "market",
    "social",
    "news",
    "fundamentals",
]

FIXED_AGENTS = {
    "Research Team": ["Bull Researcher", "Bear Researcher", "Research Manager"],
    "Trading Team": ["Trader"],
    "Risk Management": ["Aggressive Analyst", "Neutral Analyst", "Conservative Analyst"],
    "Portfolio Management": ["Portfolio Manager"],
}

ANALYST_MAPPING = {
    "market": "Market Analyst",
    "social": "Sentiment Analyst",
    "news": "News Analyst",
    "fundamentals": "Fundamentals Analyst",
}

# All 13 agents with their team and icon
ALL_AGENTS = [
    {"id": "Market Analyst", "team": "Analyst Team", "icon": "📊", "key": "market"},
    {"id": "Sentiment Analyst", "team": "Analyst Team", "icon": "💬", "key": "social"},
    {"id": "News Analyst", "team": "Analyst Team", "icon": "📰", "key": "news"},
    {"id": "Fundamentals Analyst", "team": "Analyst Team", "icon": "📈", "key": "fundamentals"},
    {"id": "Bull Researcher", "team": "Research Team", "icon": "🐂", "key": None},
    {"id": "Bear Researcher", "team": "Research Team", "icon": "🐻", "key": None},
    {"id": "Research Manager", "team": "Research Team", "icon": "👨‍💼", "key": None},
    {"id": "Trader", "team": "Trading Team", "icon": "💰", "key": None},
    {"id": "Aggressive Analyst", "team": "Risk Mgmt", "icon": "🔥", "key": None},
    {"id": "Neutral Analyst", "team": "Risk Mgmt", "icon": "⚖️", "key": None},
    {"id": "Conservative Analyst", "team": "Risk Mgmt", "icon": "🛡️", "key": None},
    {"id": "Portfolio Manager", "team": "Portfolio Mgmt", "icon": "🏦", "key": None},
]

# Agent IDs that are always required (non-analyst pipeline agents)
REQUIRED_AGENTS = {
    "Bull Researcher", "Bear Researcher", "Research Manager",
    "Trader",
    "Aggressive Analyst", "Neutral Analyst", "Conservative Analyst",
    "Portfolio Manager",
}


# ── Helpers ─────────────────────────────────────────────────────────────────

def _push_event(analysis_id: str, event: dict) -> None:
    """Push an event to all listening SSE clients for this analysis."""
    if analysis_id not in _event_queues:
        return
    # Remove disconnected queues
    _event_queues[analysis_id] = [q for q in _event_queues[analysis_id] if not q.full()]
    for q in _event_queues[analysis_id]:
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            pass


def _agent_status_event(agent: str, status: str) -> dict:
    return {"type": "agent_status", "agent": agent, "status": status}


def _report_section_event(section: str, content: str) -> dict:
    return {"type": "report_section", "section": section, "content": content}


def _message_event(msg_type: str, content: str) -> dict:
    return {"type": "message", "msg_type": msg_type, "content": content}


def _stats_event(stats: dict) -> dict:
    return {"type": "stats", **stats}


def _done_event(result: dict | None = None, error: str | None = None) -> dict:
    return {"type": "done", "result": result, "error": error}


def _save_report(
    analysis_id: str,
    req: AnalyzeRequest,
    final_state: dict | None,
    report_sections: dict[str, Any],
    agent_statuses: dict[str, str],
    error: str | None = None,
    status: str = "completed",
) -> Path:
    """Save a complete analysis report to disk as JSON.

    Returns the path to the saved report file.
    """
    # Build a clean report object
    report = {
        "analysis_id": analysis_id,
        "status": status,
        "timestamp": datetime.now().isoformat(),
        "parameters": {
            "ticker": req.ticker,
            "analysis_date": req.analysis_date,
            "analysts": req.analysts,
            "llm_provider": req.llm_provider,
            "model": req.deep_think_llm,
            "max_debate_rounds": req.max_debate_rounds,
            "max_risk_rounds": req.max_risk_rounds,
            "output_language": req.output_language,
        },
        "agent_statuses": dict(agent_statuses),
        "reports": {},
        "error": error,
    }

    # Extract report sections from final state
    section_titles = {
        "market_report": "Market Analysis",
        "sentiment_report": "Social Sentiment",
        "news_report": "News Analysis",
        "fundamentals_report": "Fundamentals Analysis",
        "investment_plan": "Research Team Decision",
        "trader_investment_plan": "Trading Team Plan",
        "final_trade_decision": "Portfolio Management Decision",
    }

    if final_state:
        for key, title in section_titles.items():
            content = report_sections.get(key) or final_state.get(key)
            if content:
                # Truncate very long content for readability
                content_str = str(content)
                report["reports"][title] = content_str

        # Also extract the final trade decision from risk_debate_state if available
        risk_state = final_state.get("risk_debate_state", {})
        if isinstance(risk_state, dict):
            judge_decision = risk_state.get("judge_decision")
            if judge_decision and "Portfolio Management Decision" not in report["reports"]:
                report["reports"]["Portfolio Management Decision"] = str(judge_decision)

        # Extract trader plan
        trader_plan = final_state.get("trader_investment_plan")
        if trader_plan and "Trading Team Plan" not in report["reports"]:
            report["reports"]["Trading Team Plan"] = str(trader_plan)

    # Build filename: ticker_date_analysisid.json
    safe_ticker = req.ticker.replace(".", "_").replace("/", "_")
    filename = f"{safe_ticker}_{req.analysis_date}_{analysis_id[:8]}.json"
    report_path = REPORTS_DIR / filename

    report_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return report_path


# ── Pydantic models ─────────────────────────────────────────────────────────

class AnalyzeRequest(BaseModel):
    ticker: str = Field(default="RELIANCE.NS", description="Stock ticker symbol")
    analysis_date: str = Field(default_factory=lambda: datetime.now().strftime("%Y-%m-%d"))
    analysts: list[str] = Field(
        default=["market", "social", "news", "fundamentals"],
        description="Analyst types to include",
    )
    selected_agents: list[str] = Field(
        default=[],
        description="Full list of selected agent IDs (all 13 agents)",
    )
    llm_provider: str = Field(default="deepseek")
    deep_think_llm: str = Field(default="deepseek-chat")
    quick_think_llm: str = Field(default="deepseek-chat")
    max_debate_rounds: int = Field(default=1, ge=0, le=10)
    max_risk_rounds: int = Field(default=1, ge=0, le=10)
    output_language: str = Field(default="English")


# Map analyst keys to their actual report keys in the graph state
KEY_TO_REPORT_KEY = {
    "market": "market_report",
    "social": "sentiment_report",
    "news": "news_report",
    "fundamentals": "fundamentals_report",
}


async def _process_graph_chunk(
    analysis_id: str,
    chunk: dict,
    selected_keys: list[str],
    agent_statuses: dict[str, str],
    report_sections: dict[str, Any],
    processed_msg_ids: set[str],
    start_time: float,
) -> None:
    """Process a single chunk from the graph stream and push SSE events."""
    # Process messages
    for message in chunk.get("messages", []):
        msg_id = getattr(message, "id", None)
        if msg_id is not None:
            if msg_id in processed_msg_ids:
                continue
            processed_msg_ids.add(msg_id)

        content = ""
        if hasattr(message, "content") and message.content:
            content = str(message.content)
        elif isinstance(message, dict) and message.get("content"):
            content = str(message["content"])

        if content.strip():
            msg_type = "Agent"
            if hasattr(message, "name") and message.name:
                msg_type = message.name
            elif isinstance(message, dict) and message.get("name"):
                msg_type = message["name"]
            _push_event(analysis_id, _message_event(msg_type, content[:500]))

        # Tool calls
        if hasattr(message, "tool_calls") and message.tool_calls:
            for tc in message.tool_calls:
                tc_name = tc["name"] if isinstance(tc, dict) else tc.name
                _push_event(analysis_id, _message_event("Tool", f"{tc_name}()"))

    # Update analyst statuses
    for key in selected_keys:
        agent_name = ANALYST_MAPPING.get(key, key.capitalize())
        report_key = KEY_TO_REPORT_KEY.get(key, f"{key}_report")
        if chunk.get(report_key) and agent_statuses.get(agent_name) != "completed":
            agent_statuses[agent_name] = "completed"
            _push_event(analysis_id, _agent_status_event(agent_name, "completed"))
            report_sections[report_key] = chunk[report_key]
            _push_event(analysis_id, _report_section_event(report_key, chunk[report_key]))

    # Research Team
    if chunk.get("investment_debate_state"):
        debate = chunk["investment_debate_state"]
        if debate.get("bull_history"):
            _push_event(analysis_id, _agent_status_event("Bull Researcher", "in_progress"))
        if debate.get("bear_history"):
            _push_event(analysis_id, _agent_status_event("Bear Researcher", "in_progress"))
        if debate.get("judge_decision"):
            _push_event(analysis_id, _agent_status_event("Bull Researcher", "completed"))
            _push_event(analysis_id, _agent_status_event("Bear Researcher", "completed"))
            _push_event(analysis_id, _agent_status_event("Research Manager", "completed"))
            _push_event(analysis_id, _agent_status_event("Trader", "in_progress"))
            report_sections["investment_plan"] = debate["judge_decision"]
            _push_event(analysis_id, _report_section_event("investment_plan", debate["judge_decision"]))

    # Trader
    if chunk.get("trader_investment_plan"):
        report_sections["trader_investment_plan"] = chunk["trader_investment_plan"]
        _push_event(analysis_id, _report_section_event("trader_investment_plan", chunk["trader_investment_plan"]))
        if agent_statuses.get("Trader") != "completed":
            agent_statuses["Trader"] = "completed"
            _push_event(analysis_id, _agent_status_event("Trader", "completed"))
            _push_event(analysis_id, _agent_status_event("Aggressive Analyst", "in_progress"))

    # Risk Management
    if chunk.get("risk_debate_state"):
        risk = chunk["risk_debate_state"]
        if risk.get("aggressive_history"):
            agent_statuses["Aggressive Analyst"] = "completed"
            _push_event(analysis_id, _agent_status_event("Aggressive Analyst", "completed"))
        if risk.get("conservative_history"):
            agent_statuses["Conservative Analyst"] = "completed"
            _push_event(analysis_id, _agent_status_event("Conservative Analyst", "completed"))
        if risk.get("neutral_history"):
            agent_statuses["Neutral Analyst"] = "completed"
            _push_event(analysis_id, _agent_status_event("Neutral Analyst", "completed"))
        if risk.get("judge_decision"):
            agent_statuses["Portfolio Manager"] = "completed"
            _push_event(analysis_id, _agent_status_event("Portfolio Manager", "completed"))
            report_sections["final_trade_decision"] = risk["judge_decision"]
            _push_event(analysis_id, _report_section_event("final_trade_decision", risk["judge_decision"]))

    # Stats
    elapsed = time.time() - start_time
    _push_event(analysis_id, _stats_event({
        "elapsed": f"{int(elapsed // 60):02d}:{int(elapsed % 60):02d}",
        "agents_completed": sum(1 for s in agent_statuses.values() if s == "completed"),
        "agents_total": len(agent_statuses),
    }))


async def _process_graph_chunk_v2(
    analysis_id: str,
    chunk: dict,
    selected_keys: list[str],
    agent_statuses: dict[str, str],
    report_sections: dict[str, Any],
    processed_msg_ids: set[str],
    start_time: float,
    agent_started: set[str],
) -> None:
    """Improved chunk processor with better progress tracking for all 13 agents.

    Detects agent activity from messages (name/type) and state keys, ensuring
    every agent gets proper pending → in_progress → completed transitions.
    """
    # ── 1. Detect agent activity from messages ────────────────────────────
    for message in chunk.get("messages", []):
        msg_id = getattr(message, "id", None)
        if msg_id is not None:
            if msg_id in processed_msg_ids:
                continue
            processed_msg_ids.add(msg_id)

        content = ""
        if hasattr(message, "content") and message.content:
            content = str(message.content)
        elif isinstance(message, dict) and message.get("content"):
            content = str(message["content"])

        if content.strip():
            msg_type = "Agent"
            msg_name = None
            if hasattr(message, "name") and message.name:
                msg_name = message.name
            elif isinstance(message, dict) and message.get("name"):
                msg_name = message["name"]

            if msg_name:
                msg_type = msg_name
                # Try to match message name to an agent
                for agent_id in agent_statuses:
                    if agent_id.lower().replace(" ", "") in msg_name.lower().replace(" ", "") or \
                       msg_name.lower().replace(" ", "") in agent_id.lower().replace(" ", ""):
                        if agent_statuses[agent_id] == "pending":
                            agent_statuses[agent_id] = "in_progress"
                            agent_started.add(agent_id)
                            _push_event(analysis_id, _agent_status_event(agent_id, "in_progress"))
                        break

            _push_event(analysis_id, _message_event(msg_type, content[:500]))

        # Tool calls
        if hasattr(message, "tool_calls") and message.tool_calls:
            for tc in message.tool_calls:
                tc_name = tc["name"] if isinstance(tc, dict) else tc.name
                _push_event(analysis_id, _message_event("Tool", f"{tc_name}()"))

    # ── 2. Update analyst statuses from report keys ───────────────────────
    for key in selected_keys:
        agent_name = ANALYST_MAPPING.get(key, key.capitalize())
        report_key = KEY_TO_REPORT_KEY.get(key, f"{key}_report")
        if chunk.get(report_key) and agent_statuses.get(agent_name) != "completed":
            # Mark as in_progress first if not already
            if agent_statuses.get(agent_name) == "pending":
                agent_statuses[agent_name] = "in_progress"
                agent_started.add(agent_name)
                _push_event(analysis_id, _agent_status_event(agent_name, "in_progress"))
            # Then completed
            agent_statuses[agent_name] = "completed"
            _push_event(analysis_id, _agent_status_event(agent_name, "completed"))
            report_sections[report_key] = chunk[report_key]
            _push_event(analysis_id, _report_section_event(report_key, chunk[report_key]))

    # ── 3. Detect which analyst is currently active from node key ─────────
    # The chunk keys tell us which node just ran
    for key in selected_keys:
        agent_name = ANALYST_MAPPING.get(key, key.capitalize())
        report_key = KEY_TO_REPORT_KEY.get(key, f"{key}_report")
        # If this node's key is in the chunk but report not yet ready, it's running
        if key in chunk and not chunk.get(report_key):
            if agent_statuses.get(agent_name) == "pending" and agent_name not in agent_started:
                agent_statuses[agent_name] = "in_progress"
                agent_started.add(agent_name)
                _push_event(analysis_id, _agent_status_event(agent_name, "in_progress"))

    # ── 4. Research Team ──────────────────────────────────────────────────
    if chunk.get("investment_debate_state"):
        debate = chunk["investment_debate_state"]
        # Bull researcher active
        if debate.get("bull_history") and "Bull Researcher" not in agent_started:
            agent_started.add("Bull Researcher")
            if agent_statuses.get("Bull Researcher") == "pending":
                agent_statuses["Bull Researcher"] = "in_progress"
                _push_event(analysis_id, _agent_status_event("Bull Researcher", "in_progress"))
        # Bear researcher active
        if debate.get("bear_history") and "Bear Researcher" not in agent_started:
            agent_started.add("Bear Researcher")
            if agent_statuses.get("Bear Researcher") == "pending":
                agent_statuses["Bear Researcher"] = "in_progress"
                _push_event(analysis_id, _agent_status_event("Bear Researcher", "in_progress"))
        # Research Manager active (when debate has history)
        if debate.get("history") and "Research Manager" not in agent_started:
            agent_started.add("Research Manager")
            if agent_statuses.get("Research Manager") == "pending":
                agent_statuses["Research Manager"] = "in_progress"
                _push_event(analysis_id, _agent_status_event("Research Manager", "in_progress"))
        # Judge decision = all research done, trader starts
        if debate.get("judge_decision"):
            for r_agent in ["Bull Researcher", "Bear Researcher", "Research Manager"]:
                if agent_statuses.get(r_agent) != "completed":
                    agent_statuses[r_agent] = "completed"
                    _push_event(analysis_id, _agent_status_event(r_agent, "completed"))
            # Signal trader
            if agent_statuses.get("Trader") == "pending":
                agent_statuses["Trader"] = "in_progress"
                agent_started.add("Trader")
                _push_event(analysis_id, _agent_status_event("Trader", "in_progress"))
            report_sections["investment_plan"] = debate["judge_decision"]
            _push_event(analysis_id, _report_section_event("investment_plan", debate["judge_decision"]))

    # ── 5. Trader ─────────────────────────────────────────────────────────
    if chunk.get("trader_investment_plan"):
        report_sections["trader_investment_plan"] = chunk["trader_investment_plan"]
        _push_event(analysis_id, _report_section_event("trader_investment_plan", chunk["trader_investment_plan"]))
        if agent_statuses.get("Trader") != "completed":
            agent_statuses["Trader"] = "completed"
            _push_event(analysis_id, _agent_status_event("Trader", "completed"))
            # Signal risk team
            for r_agent in ["Aggressive Analyst", "Neutral Analyst", "Conservative Analyst"]:
                if agent_statuses.get(r_agent) == "pending":
                    agent_statuses[r_agent] = "in_progress"
                    agent_started.add(r_agent)
                    _push_event(analysis_id, _agent_status_event(r_agent, "in_progress"))

    # ── 6. Risk Management ────────────────────────────────────────────────
    if chunk.get("risk_debate_state"):
        risk = chunk["risk_debate_state"]
        # Track each risk analyst's activity
        if risk.get("aggressive_history") and "Aggressive Analyst" not in agent_started:
            agent_started.add("Aggressive Analyst")
            if agent_statuses.get("Aggressive Analyst") == "pending":
                agent_statuses["Aggressive Analyst"] = "in_progress"
                _push_event(analysis_id, _agent_status_event("Aggressive Analyst", "in_progress"))
        if risk.get("conservative_history") and "Conservative Analyst" not in agent_started:
            agent_started.add("Conservative Analyst")
            if agent_statuses.get("Conservative Analyst") == "pending":
                agent_statuses["Conservative Analyst"] = "in_progress"
                _push_event(analysis_id, _agent_status_event("Conservative Analyst", "in_progress"))
        if risk.get("neutral_history") and "Neutral Analyst" not in agent_started:
            agent_started.add("Neutral Analyst")
            if agent_statuses.get("Neutral Analyst") == "pending":
                agent_statuses["Neutral Analyst"] = "in_progress"
                _push_event(analysis_id, _agent_status_event("Neutral Analyst", "in_progress"))

        # Mark completed when their history has content
        if risk.get("aggressive_history"):
            if agent_statuses.get("Aggressive Analyst") != "completed":
                agent_statuses["Aggressive Analyst"] = "completed"
                _push_event(analysis_id, _agent_status_event("Aggressive Analyst", "completed"))
        if risk.get("conservative_history"):
            if agent_statuses.get("Conservative Analyst") != "completed":
                agent_statuses["Conservative Analyst"] = "completed"
                _push_event(analysis_id, _agent_status_event("Conservative Analyst", "completed"))
        if risk.get("neutral_history"):
            if agent_statuses.get("Neutral Analyst") != "completed":
                agent_statuses["Neutral Analyst"] = "completed"
                _push_event(analysis_id, _agent_status_event("Neutral Analyst", "completed"))

        # Judge decision = Portfolio Manager completes
        if risk.get("judge_decision"):
            if agent_statuses.get("Portfolio Manager") != "completed":
                agent_statuses["Portfolio Manager"] = "completed"
                _push_event(analysis_id, _agent_status_event("Portfolio Manager", "completed"))
            report_sections["final_trade_decision"] = risk["judge_decision"]
            _push_event(analysis_id, _report_section_event("final_trade_decision", risk["judge_decision"]))

    # ── 7. Stats (every chunk) ────────────────────────────────────────────
    elapsed = time.time() - start_time
    _push_event(analysis_id, _stats_event({
        "elapsed": f"{int(elapsed // 60):02d}:{int(elapsed % 60):02d}",
        "agents_completed": sum(1 for s in agent_statuses.values() if s == "completed"),
        "agents_total": len(agent_statuses),
    }))


# ── Analysis runner (background task) ───────────────────────────────────────

async def run_analysis_task(analysis_id: str, req: AnalyzeRequest) -> None:
    """Run the full analysis pipeline in a background task, pushing SSE events."""
    analysis = _analyses[analysis_id]
    analysis["status"] = "running"

    try:
        config = DEFAULT_CONFIG.copy()
        config["llm_provider"] = req.llm_provider
        config["deep_think_llm"] = req.deep_think_llm
        config["quick_think_llm"] = req.quick_think_llm
        config["max_debate_rounds"] = req.max_debate_rounds
        config["max_risk_discuss_rounds"] = req.max_risk_rounds
        config["output_language"] = req.output_language

        set_config(config)

        # Determine which agents are selected
        selected_agent_set = set(req.selected_agents) if req.selected_agents else set()
        has_agent_selection = bool(selected_agent_set)

        # Normalise analyst keys from either analysts list or selected_agents
        if has_agent_selection:
            # Map agent IDs back to analyst keys
            analyst_keys = []
            for a in ALL_AGENTS:
                if a["key"] and a["id"] in selected_agent_set:
                    analyst_keys.append(a["key"])
            selected_keys = analyst_keys if analyst_keys else ["market", "social", "news", "fundamentals"]
        else:
            selected_set = {a.lower() for a in req.analysts}
            selected_keys = [a for a in ANALYST_ORDER if a in selected_set]
            if not selected_keys:
                selected_keys = ["market", "social", "news", "fundamentals"]

        # Build execution plan
        execution_plan = build_analyst_execution_plan(selected_keys)
        wall_time_tracker = AnalystWallTimeTracker(execution_plan)

        # Initialise graph
        graph = TradingAgentsGraph(
            selected_keys,
            config=config,
            debug=True,
            callbacks=None,
        )

        # Initialise agent statuses — only for selected agents
        agent_statuses: dict[str, str] = {}
        for a in ALL_AGENTS:
            agent_id = a["id"]
            # Always include non-analyst agents (they're part of the pipeline)
            if a["key"] is None:
                agent_statuses[agent_id] = "pending"
                _push_event(analysis_id, _agent_status_event(agent_id, "pending"))
            elif has_agent_selection:
                # Only include if user selected this analyst
                if agent_id in selected_agent_set:
                    agent_statuses[agent_id] = "pending"
                    _push_event(analysis_id, _agent_status_event(agent_id, "pending"))
            else:
                # Legacy mode: include based on analysts list
                if a["key"] in selected_keys:
                    agent_statuses[agent_id] = "pending"
                    _push_event(analysis_id, _agent_status_event(agent_id, "pending"))

        # Report sections
        report_sections = {
            "market_report": None,
            "sentiment_report": None,
            "news_report": None,
            "fundamentals_report": None,
            "investment_plan": None,
            "trader_investment_plan": None,
            "final_trade_decision": None,
        }

        _push_event(analysis_id, _message_event("System", f"Starting analysis for {req.ticker} on {req.analysis_date}"))
        _push_event(analysis_id, _message_event("System", f"Selected analysts: {', '.join(selected_keys)}"))

        # Resolve instrument
        instrument_context = graph.resolve_instrument_context(req.ticker, "stock")
        init_state = graph.propagator.create_initial_state(
            req.ticker,
            req.analysis_date,
            asset_type="stock",
            instrument_context=instrument_context,
        )
        args = graph.propagator.get_graph_args()

        # Set first analyst in_progress
        first_analyst = get_initial_analyst_node(execution_plan)
        first_agent_name = ANALYST_MAPPING.get(first_analyst, first_analyst.capitalize())
        if first_agent_name in agent_statuses:
            agent_statuses[first_agent_name] = "in_progress"
            _push_event(analysis_id, _agent_status_event(first_agent_name, "in_progress"))
        wall_time_tracker.mark_started(selected_keys[0])

        # Stream the graph in a thread to avoid blocking the asyncio event loop
        trace = []
        processed_msg_ids: set[str] = set()
        start_time = time.time()
        loop = asyncio.get_running_loop()

        # Track which agents have been marked in_progress to avoid missing transitions
        _agent_started: set[str] = set()

        def stream_graph():
            """Run the synchronous graph stream and push events."""
            nonlocal start_time
            local_trace = []
            for chunk in graph.graph.stream(init_state, **args):
                # Check for cancellation
                if analysis_id in _cancelled:
                    _cancelled.discard(analysis_id)
                    break
                local_trace.append(chunk)
                # Schedule event processing in the asyncio loop
                fut = asyncio.run_coroutine_threadsafe(
                    _process_graph_chunk_v2(
                        analysis_id, chunk, selected_keys, agent_statuses,
                        report_sections, processed_msg_ids, start_time, _agent_started,
                    ),
                    loop,
                )
                fut.result()  # Wait for processing to complete
            return local_trace

        trace = await loop.run_in_executor(None, stream_graph)

        # ── Check if cancelled (stream_graph broke early) ──────────────
        if analysis_id in _cancelled:
            _cancelled.discard(analysis_id)
            analysis["status"] = "cancelled"
            _push_event(analysis_id, _message_event("System", "Analysis cancelled by user."))
            _push_event(analysis_id, _done_event(result=None, error="Cancelled by user"))
            await asyncio.sleep(0.3)
            _push_event(analysis_id, {"type": "closed"})
            return

        # Merge final state
        final_state = {}
        for chunk in trace:
            final_state.update(chunk)

        # Mark all remaining agents as completed
        for agent in agent_statuses:
            if agent_statuses[agent] != "completed":
                agent_statuses[agent] = "completed"
                _push_event(analysis_id, _agent_status_event(agent, "completed"))

        _push_event(analysis_id, _message_event("System", "Analysis complete!"))

        analysis["status"] = "completed"
        analysis["result"] = final_state

        # Extra guard: don't save if cancelled raced in after stream_graph returned
        if analysis_id in _cancelled:
            _cancelled.discard(analysis_id)
            analysis["status"] = "cancelled"
            _push_event(analysis_id, _message_event("System", "Analysis cancelled."))
            _push_event(analysis_id, _done_event(result=None, error="Cancelled by user"))
            await asyncio.sleep(0.3)
            _push_event(analysis_id, {"type": "closed"})
            return

        # Save report to disk
        report_path = _save_report(
            analysis_id, req, final_state, report_sections, agent_statuses,
            status="completed",
        )
        _push_event(analysis_id, _message_event("System", f"Report saved: {report_path.name}"))

        _push_event(analysis_id, _done_event(result=final_state))
        # Small delay so the client can process the done event before stream closes
        await asyncio.sleep(0.5)
        _push_event(analysis_id, {"type": "closed"})

    except asyncio.CancelledError:
        analysis["status"] = "cancelled"
        # Do NOT save report on cancellation — user stopped it mid-way
        _push_event(analysis_id, _message_event("System", "Analysis cancelled by user."))
        _push_event(analysis_id, _done_event(result=None, error="Cancelled by user"))
        await asyncio.sleep(0.3)
        _push_event(analysis_id, {"type": "closed"})

    except Exception as e:
        analysis["status"] = "error"
        analysis["error"] = str(e)
        # Do NOT save report on error — only completed analyses are saved
        _push_event(analysis_id, _done_event(error=str(e)))
        await asyncio.sleep(0.3)
        _push_event(analysis_id, {"type": "closed"})
        import traceback
        traceback.print_exc()


# ── FastAPI app ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    yield
    # Shutdown — clean up
    _analyses.clear()
    _event_queues.clear()


app = FastAPI(
    title="TradingAgents Web UI",
    description="Multi-Agent LLM Financial Trading Framework — Web Interface",
    version="1.0.0",
    lifespan=lifespan,
)

# Mount static files
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", response_class=HTMLResponse)
async def index():
    """Serve the main web page."""
    html_path = TEMPLATES_DIR / "index.html"
    if not html_path.exists():
        return HTMLResponse("<h1>Template not found</h1>", status_code=500)
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


@app.post("/analyze")
async def start_analysis(req: AnalyzeRequest):
    """Start a new analysis and return an analysis_id for tracking."""
    analysis_id = str(uuid.uuid4())
    _analyses[analysis_id] = {"status": "queued", "progress": {}, "result": None, "error": None}
    _event_queues[analysis_id] = []

    # Launch background task
    task = asyncio.create_task(run_analysis_task(analysis_id, req))
    _analysis_tasks[analysis_id] = task

    return {"analysis_id": analysis_id, "status": "queued"}


@app.post("/cancel/{analysis_id}")
async def cancel_analysis(analysis_id: str):
    """Cancel a running analysis."""
    if analysis_id not in _analyses:
        raise HTTPException(status_code=404, detail="Analysis not found")

    analysis = _analyses[analysis_id]
    if analysis["status"] not in ("queued", "running"):
        return {"status": analysis["status"], "message": "Analysis already finished"}

    # Mark as cancelled — do NOT save report
    _cancelled.add(analysis_id)
    analysis["status"] = "cancelled"

    # Cancel the background task — this will raise CancelledError in
    # run_analysis_task, which will push the done/closed SSE events.
    # The _cancelled flag also serves as a faster signal for the
    # stream_graph() loop to break early.
    if analysis_id in _analysis_tasks:
        _analysis_tasks[analysis_id].cancel()
        # Do NOT delete from _analysis_tasks — the task needs to
        # clean itself up in its CancelledError handler.
        # Do NOT push events here — the CancelledError handler does it.

    return {"status": "cancelled", "message": "Analysis cancelled"}


@app.get("/stream/{analysis_id}")
async def stream_analysis(analysis_id: str):
    """SSE endpoint that streams real-time progress for an analysis."""
    if analysis_id not in _analyses:
        raise HTTPException(status_code=404, detail="Analysis not found")

    queue: asyncio.Queue = asyncio.Queue(maxsize=256)
    _event_queues.setdefault(analysis_id, []).append(queue)

    async def event_generator():
        try:
            # Send initial connection event
            yield f"data: {json.dumps({'type': 'connected'})}\n\n"

            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=30.0)
                    yield f"data: {json.dumps(event)}\n\n"
                    if event.get("type") in ("done", "closed"):
                        break
                except asyncio.TimeoutError:
                    # Send keepalive
                    yield f"data: {json.dumps({'type': 'keepalive'})}\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            # Clean up queue
            if analysis_id in _event_queues:
                try:
                    _event_queues[analysis_id].remove(queue)
                except ValueError:
                    pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/result/{analysis_id}")
async def get_result(analysis_id: str):
    """Fetch the final result of a completed analysis."""
    if analysis_id not in _analyses:
        raise HTTPException(status_code=404, detail="Analysis not found")
    analysis = _analyses[analysis_id]
    return {
        "status": analysis["status"],
        "result": analysis.get("result"),
        "error": analysis.get("error"),
    }


@app.get("/reports")
async def list_reports():
    """List all saved analysis reports, newest first."""
    if not REPORTS_DIR.exists():
        return {"reports": []}
    files = sorted(REPORTS_DIR.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)
    reports = []
    for f in files:
        if f.suffix == ".json":
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
                reports.append({
                    "filename": f.name,
                    "ticker": data.get("parameters", {}).get("ticker", "?"),
                    "date": data.get("parameters", {}).get("analysis_date", "?"),
                    "status": data.get("status", "?"),
                    "timestamp": data.get("timestamp", "?"),
                    "error": data.get("error"),
                })
            except Exception:
                pass
    return {"reports": reports}


@app.get("/report/{filename:path}")
async def get_report(filename: str):
    """Get a specific saved report by filename."""
    # Prevent path traversal
    safe_path = REPORTS_DIR / filename
    safe_path = safe_path.resolve()
    if not str(safe_path).startswith(str(REPORTS_DIR.resolve())):
        raise HTTPException(status_code=403, detail="Invalid path")
    if not safe_path.exists() or not safe_path.is_file():
        raise HTTPException(status_code=404, detail="Report not found")
    try:
        data = json.loads(safe_path.read_text(encoding="utf-8"))
        return data
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read report: {e}")


@app.get("/health")
async def health():
    return {"status": "ok"}


# ── Main entry point ────────────────────────────────────────────────────────

def main():
    import uvicorn
    # Ensure reports directory exists
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    port = int(os.environ.get("TRADINGAGENTS_WEB_PORT", "8080"))
    host = os.environ.get("TRADINGAGENTS_WEB_HOST", "0.0.0.0")
    uvicorn.run("web.server:app", host=host, port=port, reload=False)


if __name__ == "__main__":
    main()
