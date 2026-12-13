import asyncio
import json
import os
import time
from contextlib import asynccontextmanager

import asyncpg
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from redis.exceptions import ResponseError

from shared.schemas import EventBatch, TelemetryEvent

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://pipeline:pipeline@postgres:5432/pipeline")
STREAM_KEY = os.getenv("STREAM_KEY", "telemetry:stream")
DLQ_KEY = os.getenv("DLQ_KEY", "telemetry:dlq")
ALERTS_CHANNEL = os.getenv("ALERTS_CHANNEL", "alerts:live")
GROUP_NAME = os.getenv("GROUP_NAME", "anomaly-workers")
STREAM_MAXLEN = int(os.getenv("STREAM_MAXLEN", "100000"))

EVENTS_INGESTED = Counter("pipeline_events_ingested_total", "Total events accepted by ingestion API")
EVENTS_STORED = Gauge("pipeline_events_stored_total", "Total idempotent events persisted in PostgreSQL")
ANOMALIES_TOTAL = Gauge("pipeline_anomalies_total", "Total anomalies persisted in PostgreSQL")
STREAM_LENGTH = Gauge("pipeline_stream_length", "Current length of Redis telemetry stream")
CONSUMER_LAG_PEL = Gauge("pipeline_consumer_lag_pel", "Unacknowledged pending messages in consumer group PEL")
DLQ_LENGTH = Gauge("pipeline_dlq_length", "Current message count in dead-letter queue")

redis_client: aioredis.Redis | None = None
db_pool: asyncpg.Pool | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, db_pool
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    async with db_pool.acquire() as conn:
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_events_ts ON events (ts DESC);")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_anomalies_ts ON anomalies (ts DESC);")
    yield
    await db_pool.close()
    await redis_client.aclose()


app = FastAPI(title="Event Pipeline API & WebSocket Gateway", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    try:
        await redis_client.ping()
        async with db_pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ok", "stream": STREAM_KEY}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Dependency unavailable: {exc}")


@app.post("/v1/events", status_code=202)
async def ingest_event(event: TelemetryEvent):
    stream_id = await redis_client.xadd(
        STREAM_KEY,
        {
            "event_id": event.event_id,
            "device_id": event.device_id,
            "payload": event.model_dump_json(),
        },
        maxlen=STREAM_MAXLEN,
        approximate=True,
    )
    EVENTS_INGESTED.inc()
    return {"accepted": 1, "event_id": event.event_id, "stream_id": stream_id}


@app.post("/v1/events/batch", status_code=202)
async def ingest_batch(batch: EventBatch):
    async with redis_client.pipeline(transaction=False) as pipe:
        for ev in batch.events:
            pipe.xadd(
                STREAM_KEY,
                {
                    "event_id": ev.event_id,
                    "device_id": ev.device_id,
                    "payload": ev.model_dump_json(),
                },
                maxlen=STREAM_MAXLEN,
                approximate=True,
            )
        stream_ids = await pipe.execute()
    EVENTS_INGESTED.inc(len(stream_ids))
    return {"accepted": len(stream_ids), "first_id": stream_ids[0], "last_id": stream_ids[-1]}


@app.get("/api/summary")
async def get_summary():
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT
                (SELECT COUNT(*) FROM events) AS total_events,
                (SELECT COUNT(*) FROM anomalies) AS total_anomalies,
                (SELECT COUNT(*) FROM events WHERE ts >= NOW() - INTERVAL '10 seconds') AS recent_events,
                (SELECT COUNT(*) FROM anomalies WHERE detected_at >= NOW() - INTERVAL '60 seconds') AS recent_anomalies
            """
        )

    stream_len = await redis_client.xlen(STREAM_KEY)
    dlq_len = await redis_client.xlen(DLQ_KEY)

    pending = 0
    consumers = []
    try:
        pend_info = await redis_client.xpending(STREAM_KEY, GROUP_NAME)
        if isinstance(pend_info, dict):
            pending = int(pend_info.get("pending", 0))
        elif isinstance(pend_info, (list, tuple)) and pend_info:
            pending = int(pend_info[0])

        raw_consumers = await redis_client.xinfo_consumers(STREAM_KEY, GROUP_NAME)
        for c in raw_consumers:
            consumers.append({
                "name": c.get("name"),
                "pending": int(c.get("pending", 0)),
                "idle_ms": int(c.get("idle", 0)),
                "active": int(c.get("idle", 0)) < 5000,
            })
    except ResponseError:
        pass

    return {
        "total_events": int(row["total_events"]),
        "total_anomalies": int(row["total_anomalies"]),
        "events_per_sec": round(int(row["recent_events"]) / 10.0, 1),
        "recent_anomalies_1m": int(row["recent_anomalies"]),
        "stream_len": int(stream_len),
        "pending_pel": pending,
        "dlq_len": int(dlq_len),
        "consumers": consumers,
    }


@app.get("/metrics")
async def prometheus_metrics():
    summary = await get_summary()
    EVENTS_STORED.set(summary["total_events"])
    ANOMALIES_TOTAL.set(summary["total_anomalies"])
    STREAM_LENGTH.set(summary["stream_len"])
    CONSUMER_LAG_PEL.set(summary["pending_pel"])
    DLQ_LENGTH.set(summary["dlq_len"])
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/timeseries")
async def get_timeseries(seconds: int = Query(120, ge=30, le=600)):
    async with db_pool.acquire() as conn:
        ev_rows = await conn.fetch(
            """
            SELECT
                to_timestamp(floor(extract(epoch FROM ts) / 2) * 2) AT TIME ZONE 'UTC' AS bucket,
                COUNT(*)::int AS event_count,
                ROUND((COUNT(*) / 2.0)::numeric, 1)::float AS eps,
                ROUND(AVG(cpu_pct)::numeric, 1)::float AS avg_cpu,
                ROUND(AVG(latency_ms)::numeric, 1)::float AS avg_latency
            FROM events
            WHERE ts >= NOW() - ($1::int * INTERVAL '1 second')
            GROUP BY 1
            ORDER BY 1 ASC
            """,
            seconds,
        )
        an_rows = await conn.fetch(
            """
            SELECT
                to_timestamp(floor(extract(epoch FROM ts) / 2) * 2) AT TIME ZONE 'UTC' AS bucket,
                COUNT(*)::int AS anomaly_count
            FROM anomalies
            WHERE ts >= NOW() - ($1::int * INTERVAL '1 second')
            GROUP BY 1
            ORDER BY 1 ASC
            """,
            seconds,
        )

    an_map = {r["bucket"].strftime("%H:%M:%S"): int(r["anomaly_count"]) for r in an_rows}
    points = []
    for r in ev_rows:
        label = r["bucket"].strftime("%H:%M:%S")
        points.append({
            "time": label,
            "eps": float(r["eps"]),
            "avg_cpu": float(r["avg_cpu"]),
            "avg_latency": float(r["avg_latency"]),
            "anomalies": an_map.get(label, 0),
        })
    return {"points": points}


@app.get("/api/anomalies")
async def get_anomalies(limit: int = Query(30, ge=1, le=200)):
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, event_id, device_id, ts, detector, score, reason, payload
            FROM anomalies
            ORDER BY id DESC
            LIMIT $1
            """,
            limit,
        )
    items = []
    for r in rows:
        payload = json.loads(r["payload"]) if isinstance(r["payload"], str) else dict(r["payload"])
        items.append({
            "id": int(r["id"]),
            "event_id": r["event_id"],
            "device_id": r["device_id"],
            "ts": r["ts"].isoformat(),
            "detector": r["detector"],
            "score": float(r["score"]),
            "reason": r["reason"],
            "cpu_pct": payload.get("cpu_pct"),
            "memory_pct": payload.get("memory_pct"),
            "latency_ms": payload.get("latency_ms"),
            "error_rate": payload.get("error_rate"),
        })
    return {"anomalies": items}


@app.websocket("/ws/alerts")
async def alerts_websocket(websocket: WebSocket):
    await websocket.accept()
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(ALERTS_CHANNEL)
    last_ping = time.monotonic()

    try:
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if msg and msg.get("type") == "message":
                await websocket.send_text(msg["data"])
            elif time.monotonic() - last_ping >= 15.0:
                await websocket.send_text(json.dumps({"type": "heartbeat"}))
                last_ping = time.monotonic()
            await asyncio.sleep(0.02)
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe(ALERTS_CHANNEL)
        await pubsub.aclose()