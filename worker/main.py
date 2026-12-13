import asyncio
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import asyncpg
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from shared.schemas import TelemetryEvent
from worker.detector import HybridAnomalyDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://pipeline:pipeline@postgres:5432/pipeline")
STREAM_KEY = os.getenv("STREAM_KEY", "telemetry:stream")
DLQ_KEY = os.getenv("DLQ_KEY", "telemetry:dlq")
ALERTS_CHANNEL = os.getenv("ALERTS_CHANNEL", "alerts:live")
GROUP_NAME = os.getenv("GROUP_NAME", "anomaly-workers")
CONSUMER_NAME = os.getenv("CONSUMER_NAME", f"worker-{os.getpid()}")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "3000"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))

logger = logging.getLogger(CONSUMER_NAME)

INSERT_EVENT_SQL = """
INSERT INTO events (
    event_id, device_id, ts, cpu_pct, memory_pct, latency_ms, error_rate, tx_volume
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id
"""

INSERT_ANOMALY_SQL = """
INSERT INTO anomalies (
    event_id, device_id, ts, detector, score, reason, payload
)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
ON CONFLICT (event_id) DO NOTHING
RETURNING id
"""


async def ensure_group(r: aioredis.Redis) -> None:
    try:
        await r.xgroup_create(STREAM_KEY, GROUP_NAME, id="0", mkstream=True)
        logger.info("Created consumer group '%s' on '%s'", GROUP_NAME, STREAM_KEY)
    except ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            logger.info("Consumer group '%s' already exists", GROUP_NAME)
        else:
            raise


async def handle_failure(
    r: aioredis.Redis,
    msg_id: str,
    fields: dict[str, str],
    exc: Exception,
) -> None:
    retry_key = f"telemetry:retries:{msg_id}"
    attempts = await r.incr(retry_key)
    await r.expire(retry_key, 3600)

    if attempts >= MAX_RETRIES:
        await r.xadd(
            DLQ_KEY,
            {
                "original_id": msg_id,
                "consumer": CONSUMER_NAME,
                "attempts": str(attempts),
                "error": str(exc)[:500],
                "raw_fields": json.dumps(fields),
                "failed_at": datetime.now(timezone.utc).isoformat(),
            },
            maxlen=10000,
            approximate=True,
        )
        await r.xack(STREAM_KEY, GROUP_NAME, msg_id)
        await r.delete(retry_key)
        logger.error("Moved msg_id=%s to DLQ after %d attempts: %s", msg_id, attempts, exc)
    else:
        logger.warning(
            "Processing failed for msg_id=%s (attempt %d/%d), leaving in PEL for reclaim: %s",
            msg_id,
            attempts,
            MAX_RETRIES,
            exc,
        )


async def process_batch(
    r: aioredis.Redis,
    pool: asyncpg.Pool,
    detector: HybridAnomalyDetector,
    messages: list[tuple[str, dict[str, str]]],
) -> None:
    parsed: list[tuple[str, dict[str, str], TelemetryEvent]] = []
    for msg_id, fields in messages:
        try:
            raw_payload = fields.get("payload")
            if not raw_payload:
                raise ValueError("Missing 'payload' field in stream message")
            event = TelemetryEvent.model_validate_json(raw_payload)
            parsed.append((msg_id, fields, event))
        except Exception as exc:
            await handle_failure(r, msg_id, fields, exc)

    if not parsed:
        return

    new_items: list[tuple[str, TelemetryEvent]] = []
    ack_ids: list[str] = []

    async with pool.acquire() as conn:
        for msg_id, fields, event in parsed:
            try:
                inserted_id = await conn.fetchval(
                    INSERT_EVENT_SQL,
                    event.event_id,
                    event.device_id,
                    event.ts,
                    event.cpu_pct,
                    event.memory_pct,
                    event.latency_ms,
                    event.error_rate,
                    event.tx_volume,
                )
                if inserted_id is None:
                    logger.info("Duplicate event skipped (idempotent): event_id=%s", event.event_id)
                    ack_ids.append(msg_id)
                else:
                    new_items.append((msg_id, event))
            except Exception as exc:
                await handle_failure(r, msg_id, fields, exc)

        if new_items:
            events_to_score = [ev for _, ev in new_items]
            results = detector.score_batch(events_to_score)

            for (msg_id, ev), res in zip(new_items, results):
                if res.is_anomaly:
                    payload_json = ev.model_dump_json()
                    anomaly_id = await conn.fetchval(
                        INSERT_ANOMALY_SQL,
                        ev.event_id,
                        ev.device_id,
                        ev.ts,
                        res.detector,
                        res.score,
                        res.reason,
                        payload_json,
                    )
                    if anomaly_id is not None:
                        alert_msg = json.dumps({
                            "id": anomaly_id,
                            "event_id": ev.event_id,
                            "device_id": ev.device_id,
                            "ts": ev.ts.isoformat(),
                            "detector": res.detector,
                            "score": res.score,
                            "reason": res.reason,
                            "cpu_pct": ev.cpu_pct,
                            "memory_pct": ev.memory_pct,
                            "latency_ms": ev.latency_ms,
                            "error_rate": ev.error_rate,
                            "worker": CONSUMER_NAME,
                        })
                        await r.publish(ALERTS_CHANNEL, alert_msg)
                        logger.warning(
                            "ANOMALY [%s] device=%s event_id=%s reason=%s",
                            res.detector,
                            ev.device_id,
                            ev.event_id,
                            res.reason,
                        )
                ack_ids.append(msg_id)

    if ack_ids:
        async with r.pipeline(transaction=False) as pipe:
            pipe.xack(STREAM_KEY, GROUP_NAME, *ack_ids)
            for mid in ack_ids:
                pipe.delete(f"telemetry:retries:{mid}")
            pipe.incrby("pipeline:stats:processed", len(new_items))
            await pipe.execute()


async def reclaim_stale(
    r: aioredis.Redis,
    pool: asyncpg.Pool,
    detector: HybridAnomalyDetector,
) -> int:
    _, messages, _ = await r.xautoclaim(
        STREAM_KEY,
        GROUP_NAME,
        CONSUMER_NAME,
        min_idle_time=CLAIM_IDLE_MS,
        start_id="0-0",
        count=BATCH_SIZE,
    )
    if messages:
        logger.info("Reclaimed %d stale message(s) via XAUTOCLAIM", len(messages))
        await process_batch(r, pool, detector, messages)
    return len(messages)


async def run_worker() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    detector = HybridAnomalyDetector()

    try:
        await ensure_group(r)
        logger.info("Worker '%s' ready (IsolationForest + Rolling Z-Score loaded)", CONSUMER_NAME)
        last_claim = 0.0

        while not stop_event.is_set():
            now = time.monotonic()
            if (now - last_claim) * 1000 >= max(1000, CLAIM_IDLE_MS // 2):
                await reclaim_stale(r, pool, detector)
                last_claim = now

            entries = await r.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={STREAM_KEY: ">"},
                count=BATCH_SIZE,
                block=1500,
            )
            if not entries:
                continue

            for _, messages in entries:
                await process_batch(r, pool, detector, messages)
    finally:
        await pool.close()
        await r.aclose()
        logger.info("Worker '%s' shut down cleanly", CONSUMER_NAME)


if __name__ == "__main__":
    asyncio.run(run_worker())