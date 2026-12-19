"""
recommendation-service: LangGraph agent loop that reads miss patterns from
analysis-engine, generates actionable BUILD file patches, scores impact,
and optionally files GitHub Issues.

State machine:
  FETCH_PATTERNS → CLASSIFY_SEVERITY → GENERATE_PATCHES → SCORE_IMPACT
       → [HUMAN_REVIEW gate] → FILE_ISSUES → DONE
"""

import json
import os
from typing import Annotated, TypedDict

import httpx
from fastapi import FastAPI, BackgroundTasks
from fastapi.responses import JSONResponse
from langchain_anthropic import ChatAnthropic
from langchain_core.messages import HumanMessage, SystemMessage
from langgraph.graph import StateGraph, END
from langgraph.graph.message import add_messages
import uvicorn


# ── Config ────────────────────────────────────────────────────────────────────

ANALYSIS_ENGINE_URL = os.getenv("ANALYSIS_ENGINE_URL", "http://analysis-engine:8081")
ANTHROPIC_API_KEY   = os.getenv("ANTHROPIC_API_KEY", "")
GITHUB_TOKEN        = os.getenv("GITHUB_TOKEN", "")
GITHUB_REPO         = os.getenv("GITHUB_REPO", "")  # "owner/repo"
HUMAN_REVIEW_MODE   = os.getenv("HUMAN_REVIEW_MODE", "false").lower() == "true"


# ── Agent State ───────────────────────────────────────────────────────────────

class AgentState(TypedDict):
    patterns: list[dict]
    high_priority: list[dict]
    patches: list[dict]
    scored_patches: list[dict]
    github_issues: list[dict]
    messages: Annotated[list, add_messages]
    approved: bool


# ── LLM ──────────────────────────────────────────────────────────────────────

llm = ChatAnthropic(
    model="claude-sonnet-4-20250514",
    api_key=ANTHROPIC_API_KEY,
    max_tokens=2048,
)

PATCH_SYSTEM_PROMPT = """You are a Bazel/Gradle build cache expert with deep knowledge of
Develocity build scans and cache miss root causes. Given a list of cache miss patterns,
generate concrete, minimal BUILD file patches or .bazelrc / gradle.properties changes
that will fix each pattern.

For each fix, return JSON in this exact schema:
{
  "pattern_category": "...",
  "fix_title": "...",
  "fix_type": "BUILD_FILE" | "BAZELRC" | "GRADLE_PROPERTIES" | "WORKFLOW",
  "estimated_hit_rate_delta": 0.0-1.0,
  "before": "...",
  "after": "...",
  "explanation": "...",
  "affected_targets": ["..."]
}

Return a JSON array. No markdown, no prose outside the array."""


# ── Agent Nodes ───────────────────────────────────────────────────────────────

async def fetch_patterns(state: AgentState) -> AgentState:
    """Pull current miss patterns from analysis-engine."""
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{ANALYSIS_ENGINE_URL}/patterns")
        resp.raise_for_status()
        data = resp.json()
    return {**state, "patterns": data.get("patterns", [])}


def classify_severity(state: AgentState) -> AgentState:
    """Filter to patterns that warrant action (impact > 5% or severity=critical)."""
    high_priority = [
        p for p in state["patterns"]
        if p.get("avg_impact", 0) > 0.05 or p.get("severity") == "critical"
    ]
    return {**state, "high_priority": high_priority}


async def generate_patches(state: AgentState) -> AgentState:
    """LLM generates before/after BUILD patches for each high-priority pattern."""
    if not state["high_priority"]:
        return {**state, "patches": []}

    patterns_json = json.dumps(state["high_priority"], indent=2)
    response = await llm.ainvoke([
        SystemMessage(content=PATCH_SYSTEM_PROMPT),
        HumanMessage(content=f"Generate patches for these miss patterns:\n{patterns_json}"),
    ])

    try:
        patches = json.loads(response.content)
    except json.JSONDecodeError:
        # Graceful degradation: return raw text as a single patch entry
        patches = [{"fix_title": "Manual review required", "raw_response": response.content}]

    return {**state, "patches": patches}


def score_impact(state: AgentState) -> AgentState:
    """Rank patches by estimated cache hit rate delta × affected target count."""
    scored = sorted(
        state["patches"],
        key=lambda p: float(p.get("estimated_hit_rate_delta", 0)) * len(p.get("affected_targets", [1])),
        reverse=True,
    )
    # Tag each with a priority label
    for i, patch in enumerate(scored):
        patch["rank"] = i + 1
        patch["priority"] = "critical" if i < 2 else "warn" if i < 5 else "info"
    return {**state, "scored_patches": scored}


def human_review_gate(state: AgentState) -> str:
    """Conditional edge: route to file_issues or await_approval based on config."""
    if HUMAN_REVIEW_MODE and not state.get("approved"):
        return "await_approval"
    return "file_issues"


async def file_github_issues(state: AgentState) -> AgentState:
    """For each critical patch, open a GitHub Issue with the full diff."""
    if not GITHUB_TOKEN or not GITHUB_REPO:
        return {**state, "github_issues": []}

    issues_filed = []
    critical = [p for p in state["scored_patches"] if p.get("priority") == "critical"]

    async with httpx.AsyncClient() as client:
        for patch in critical[:3]:  # cap at 3 issues per run
            body = _format_issue_body(patch)
            resp = await client.post(
                f"https://api.github.com/repos/{GITHUB_REPO}/issues",
                headers={
                    "Authorization": f"Bearer {GITHUB_TOKEN}",
                    "Accept": "application/vnd.github+json",
                },
                json={
                    "title": f"[build-cache] {patch.get('fix_title', 'Cache miss fix')}",
                    "body": body,
                    "labels": ["build-cache", "performance", patch.get("priority", "info")],
                },
            )
            if resp.status_code == 201:
                issues_filed.append(resp.json().get("html_url"))

    return {**state, "github_issues": issues_filed}


def _format_issue_body(patch: dict) -> str:
    return f"""## Cache Miss Fix: {patch.get('fix_title', '')}

**Estimated cache hit rate improvement:** +{patch.get('estimated_hit_rate_delta', 0)*100:.0f}%
**Affected targets:** {', '.join(patch.get('affected_targets', [])[:5])}

### Problem
{patch.get('explanation', '')}

### Before
```
{patch.get('before', '')}
```

### After
```
{patch.get('after', '')}
```

---
_Generated by build-cache-advisor recommendation-service_
"""


# ── Graph Construction ────────────────────────────────────────────────────────

def build_graph() -> StateGraph:
    g = StateGraph(AgentState)

    g.add_node("fetch_patterns",    fetch_patterns)
    g.add_node("classify_severity", classify_severity)
    g.add_node("generate_patches",  generate_patches)
    g.add_node("score_impact",      score_impact)
    g.add_node("file_issues",       file_github_issues)

    g.set_entry_point("fetch_patterns")
    g.add_edge("fetch_patterns",    "classify_severity")
    g.add_edge("classify_severity", "generate_patches")
    g.add_edge("generate_patches",  "score_impact")
    g.add_conditional_edges("score_impact", human_review_gate, {
        "file_issues":      "file_issues",
        "await_approval":   END,   # halts; POST /approve re-invokes with approved=True
    })
    g.add_edge("file_issues", END)

    return g.compile()


graph = build_graph()


# ── FastAPI app ───────────────────────────────────────────────────────────────

app = FastAPI(title="recommendation-service")

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.post("/run")
async def run_agent(background_tasks: BackgroundTasks):
    """Kick off the recommendation agent asynchronously."""
    background_tasks.add_task(_run_graph)
    return {"status": "started"}

@app.post("/run/sync")
async def run_agent_sync():
    """Synchronous run — returns recommendations directly (for dev/testing)."""
    initial_state: AgentState = {
        "patterns": [], "high_priority": [], "patches": [],
        "scored_patches": [], "github_issues": [], "messages": [], "approved": False,
    }
    result = await graph.ainvoke(initial_state)
    return {
        "recommendations": result["scored_patches"],
        "issues_filed": result["github_issues"],
    }

@app.post("/approve")
async def approve_and_continue(background_tasks: BackgroundTasks):
    """Human-review gate: approve pending recommendations and continue graph."""
    background_tasks.add_task(_run_graph, approved=True)
    return {"status": "approved, continuing graph"}


async def _run_graph(approved: bool = False):
    initial_state: AgentState = {
        "patterns": [], "high_priority": [], "patches": [],
        "scored_patches": [], "github_issues": [], "messages": [], "approved": approved,
    }
    await graph.ainvoke(initial_state)


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8082, reload=False)
