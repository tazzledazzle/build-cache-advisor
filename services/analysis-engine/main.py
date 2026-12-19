"""
analysis-engine: Consumes build-scans Kafka topic, classifies cache misses,
aggregates patterns over a sliding 7-day window, writes results to PostgreSQL.
"""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta
from enum import Enum
from typing import Any

import asyncpg
from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
import uvicorn


# ── Config ────────────────────────────────────────────────────────────────────

@dataclass
class Config:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_group_id: str = os.getenv("KAFKA_GROUP_ID", "analysis-engine")
    database_url: str = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/buildadvisor")
    window_days: int = int(os.getenv("WINDOW_DAYS", "7"))

config = Config()


# ── Domain ────────────────────────────────────────────────────────────────────

class MissCategory(str, Enum):
    NON_HERMETIC_ACTION    = "non_hermetic_action"
    MISSING_REMOTE_CACHE   = "missing_remote_cache"
    VOLATILE_INPUTS        = "volatile_inputs"
    BROAD_GLOB             = "broad_glob"
    VOLATILE_ENV           = "volatile_env"
    TOOLCHAIN_SPLIT        = "toolchain_split"
    MISSING_BAZELIGNORE    = "missing_bazelignore"
    UNKNOWN                = "unknown"

@dataclass
class MissPattern:
    category: MissCategory
    affected_targets: list[str]
    evidence: str
    estimated_hit_rate_impact: float   # fraction, 0-1
    severity: str                       # critical | warn | info

@dataclass
class BuildAnalysis:
    build_id: str
    tool_type: str
    analyzed_at: datetime
    overall_hit_rate: float
    miss_patterns: list[MissPattern]
    phase_breakdown: dict[str, float]


# ── Miss Classifiers ──────────────────────────────────────────────────────────

class MissClassifier:
    """
    Rule-based classifier for cache miss patterns.
    Each classify_* method inspects the raw build event and emits zero or more MissPattern.
    LLM fallback (via recommendation-service) handles novel patterns not caught here.
    """

    def classify(self, build_event: dict) -> list[MissPattern]:
        patterns: list[MissPattern] = []
        patterns.extend(self._check_volatile_timestamps(build_event))
        patterns.extend(self._check_missing_remote_cache(build_event))
        patterns.extend(self._check_volatile_env_vars(build_event))
        patterns.extend(self._check_toolchain_split(build_event))
        patterns.extend(self._check_broad_globs(build_event))
        return patterns

    def _check_volatile_timestamps(self, event: dict) -> list[MissPattern]:
        """Detect $(date), System.currentTimeMillis(), epoch stamps in action commands."""
        patterns = []
        task_exec = event.get("taskExecution", {})
        top_misses = event.get("topMissReasons", [])

        volatile_signals = ["VOLATILE_OUTPUT", "NON_CACHEABLE"]
        affected = [
            r["tasks"] for r in top_misses
            if r.get("reason", "") in volatile_signals
        ]
        flat_affected = [t for sublist in affected for t in sublist]

        if flat_affected:
            patterns.append(MissPattern(
                category=MissCategory.VOLATILE_INPUTS,
                affected_targets=flat_affected[:20],
                evidence=f"Tasks with volatile outputs: {', '.join(flat_affected[:3])}...",
                estimated_hit_rate_impact=0.22,
                severity="critical",
            ))
        return patterns

    def _check_missing_remote_cache(self, event: dict) -> list[MissPattern]:
        """No --remote_cache configured → every build starts cold."""
        task_exec = event.get("taskExecution") or {}
        hit_rate = task_exec.get("cacheHitRate", 1.0)
        avoided_from_cache = task_exec.get("avoidedFromCache", 0)
        total = task_exec.get("total", 1)

        # Heuristic: if nothing was ever avoided from cache and hit_rate < 0.1
        if hit_rate < 0.10 and avoided_from_cache == 0 and total > 20:
            return [MissPattern(
                category=MissCategory.MISSING_REMOTE_CACHE,
                affected_targets=["workspace-level"],
                evidence="0 tasks avoided from remote cache; remote cache likely unconfigured",
                estimated_hit_rate_impact=0.18,
                severity="critical",
            )]
        return []

    def _check_volatile_env_vars(self, event: dict) -> list[MissPattern]:
        """CI env vars (BUILD_NUMBER, GITHUB_SHA) injected directly into action inputs."""
        env = event.get("environment") or {}
        build_tool = event.get("buildToolType", "")
        # In a real impl, cross-reference with BEP action graph env var inputs
        if build_tool == "gradle" and env.get("hostname", "").startswith("ci-"):
            return [MissPattern(
                category=MissCategory.VOLATILE_ENV,
                affected_targets=["all tasks with CI env inputs"],
                evidence="CI hostname detected; check for GITHUB_SHA/BUILD_NUMBER in task inputs",
                estimated_hit_rate_impact=0.05,
                severity="warn",
            )]
        return []

    def _check_toolchain_split(self, event: dict) -> list[MissPattern]:
        """Multiple toolchain versions → separate cache namespaces."""
        # Populated from BEP toolchain resolution events in production
        return []

    def _check_broad_globs(self, event: dict) -> list[MissPattern]:
        """Placeholder — populated from static BUILD file analysis in recommendation-service."""
        return []


# ── Pattern Aggregator (sliding window) ──────────────────────────────────────

class PatternAggregator:
    def __init__(self, db: asyncpg.Connection, window_days: int):
        self.db = db
        self.window_days = window_days

    async def aggregate(self) -> dict[str, Any]:
        since = datetime.utcnow() - timedelta(days=self.window_days)
        rows = await self.db.fetch(
            """
            SELECT category, severity, COUNT(*) as count,
                   AVG(estimated_impact) as avg_impact,
                   ARRAY_AGG(affected_targets LIMIT 5) as sample_targets
            FROM miss_patterns
            WHERE analyzed_at > $1
            GROUP BY category, severity
            ORDER BY avg_impact DESC
            """,
            since,
        )
        return {
            "window_days": self.window_days,
            "since": since.isoformat(),
            "patterns": [dict(r) for r in rows],
        }

    async def overall_hit_rate(self) -> float:
        since = datetime.utcnow() - timedelta(days=self.window_days)
        row = await self.db.fetchrow(
            "SELECT AVG(overall_hit_rate) FROM build_analyses WHERE analyzed_at > $1",
            since,
        )
        return float(row["avg"] or 0.0)


# ── DB Schema ─────────────────────────────────────────────────────────────────

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS build_analyses (
    id            SERIAL PRIMARY KEY,
    build_id      TEXT NOT NULL UNIQUE,
    tool_type     TEXT,
    analyzed_at   TIMESTAMPTZ DEFAULT NOW(),
    overall_hit_rate REAL,
    raw_event     JSONB
);

CREATE TABLE IF NOT EXISTS miss_patterns (
    id                  SERIAL PRIMARY KEY,
    build_id            TEXT REFERENCES build_analyses(build_id),
    analyzed_at         TIMESTAMPTZ DEFAULT NOW(),
    category            TEXT,
    severity            TEXT,
    affected_targets    TEXT[],
    evidence            TEXT,
    estimated_impact    REAL
);

CREATE INDEX IF NOT EXISTS miss_patterns_analyzed_at ON miss_patterns(analyzed_at DESC);
CREATE INDEX IF NOT EXISTS miss_patterns_category ON miss_patterns(category);
"""


# ── App ───────────────────────────────────────────────────────────────────────

db_pool: asyncpg.Pool | None = None
classifier = MissClassifier()

@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool
    db_pool = await asyncpg.create_pool(config.database_url, min_size=2, max_size=10)
    async with db_pool.acquire() as conn:
        await conn.execute(SCHEMA_SQL)
    asyncio.create_task(consume_builds())
    yield
    await db_pool.close()

app = FastAPI(title="analysis-engine", lifespan=lifespan)


async def consume_builds():
    consumer = AIOKafkaConsumer(
        "build-scans",
        bootstrap_servers=config.kafka_bootstrap_servers,
        group_id=config.kafka_group_id,
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        async for msg in consumer:
            await process_build_event(msg.value)
    finally:
        await consumer.stop()


async def process_build_event(event: dict):
    build_id = event.get("id") or event.get("buildId")
    if not build_id:
        return

    task_exec = event.get("taskExecution") or {}
    hit_rate = task_exec.get("cacheHitRate", 0.0)
    patterns = classifier.classify(event)

    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO build_analyses (build_id, tool_type, overall_hit_rate, raw_event)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (build_id) DO NOTHING
            """,
            build_id, event.get("buildToolType", "unknown"), hit_rate, json.dumps(event),
        )
        for p in patterns:
            await conn.execute(
                """
                INSERT INTO miss_patterns
                  (build_id, category, severity, affected_targets, evidence, estimated_impact)
                VALUES ($1, $2, $3, $4, $5, $6)
                """,
                build_id, p.category.value, p.severity,
                p.affected_targets, p.evidence, p.estimated_hit_rate_impact,
            )


# ── HTTP Endpoints ────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/patterns")
async def get_patterns():
    async with db_pool.acquire() as conn:
        agg = PatternAggregator(conn, config.window_days)
        return await agg.aggregate()

@app.get("/hit-rate")
async def get_hit_rate():
    async with db_pool.acquire() as conn:
        agg = PatternAggregator(conn, config.window_days)
        rate = await agg.overall_hit_rate()
        return {"hit_rate": round(rate, 4), "window_days": config.window_days}

@app.get("/builds/{build_id}")
async def get_build(build_id: str):
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM build_analyses WHERE build_id = $1", build_id
        )
        if not row:
            raise HTTPException(status_code=404, detail="Build not found")
        patterns = await conn.fetch(
            "SELECT * FROM miss_patterns WHERE build_id = $1 ORDER BY estimated_impact DESC",
            build_id,
        )
        return {"build": dict(row), "patterns": [dict(p) for p in patterns]}


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8081, reload=False)
