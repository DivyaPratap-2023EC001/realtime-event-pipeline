import os
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
import redis.asyncio as aioredis

from shared.schemas import EventBatch, TelemetryEvent

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_KEY = os.getenv("STREAM_KEY", "telemetry:stream")
STREAM_MAXLEN = int(os.getenv("STREAM_MAXLEN", "100000"))

redis_client: aioredis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    yield
    await redis_client.aclose()


app = FastAPI(title="Event Ingestion API", lifespan=lifespan)


@app.get("/health")
async def health():
    try:
        await redis_client.ping()
        return {"status": "ok", "stream": STREAM_KEY}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}")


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
    return {"accepted": len(stream_ids), "first_id": stream_ids[0], "last_id": stream_ids[-1]}