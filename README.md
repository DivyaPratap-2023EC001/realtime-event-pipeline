# Real-Time Event Pipeline with Anomaly Detection

High-throughput, fault-tolerant telemetry ingestion and anomaly detection pipeline built with **FastAPI**, **Redis Streams** (consumer groups, `XAUTOCLAIM`, Pub/Sub), **PostgreSQL**, CPU-optimized **scikit-learn (`IsolationForest`) + per-device rolling Z-score**, and a live **React + Recharts** WebSocket dashboard.

![Live Dashboard](docs/dashboard-live.png)

## Architecture

```text
Async Telemetry Simulator (1,000+ simulated nodes, fault injection)
       |  POST /v1/events/batch (Pydantic v2 validation)
       v
Ingestion API & WebSocket Gateway (FastAPI + Uvicorn + Prometheus /metrics)
       |  XADD telemetry:stream * (MAXLEN ~ 100000)
       v
Redis Streams (Consumer Group: "anomaly-workers")
       ├──► worker-1 ──┐
       └──► worker-2 ──┼──► Idempotent Postgres Writes (ON CONFLICT DO NOTHING)
                       ├──► CPU Hybrid Detector (Rolling Z-Score + Batched IsolationForest)
                       ├──► Redis Pub/Sub ("alerts:live") ──► /ws/alerts ──► React Dashboard
                       └──► XACK (or XAUTOCLAIM retry x3 ──► telemetry:dlq)
```

## Key Engineering Highlights

* **At-Least-Once Delivery + Idempotent Storage:** Workers consume from Redis Streams via `XREADGROUP`, persist events into PostgreSQL with `INSERT ... ON CONFLICT (event_id) DO NOTHING`, and only `XACK` after durable persistence—preventing duplicate rows or duplicate alerts during redeliveries.
* **Crash Recovery (`XAUTOCLAIM`) & 3-Strike DLQ:** Stale unacknowledged messages in the Pending Entries List (PEL) are automatically reclaimed by healthy workers after `CLAIM_IDLE_MS` (3s). Poison/malformed messages retry up to 3 times before routing to `telemetry:dlq` with full error metadata.
* **Dual CPU Anomaly Detection:** Combines a per-device sliding-window Z-score (catching localized drift without polluting baselines with anomalies) with vectorized `IsolationForest` batch inference and periodic background refitting on clean traffic.
* **Live Observability & WebSocket Alerts:** Nginx-served React + Recharts dashboard displays rolling throughput, fleet CPU/latency, consumer lag (`XPENDING`), DLQ depth, worker liveness, and sub-second WebSocket anomaly alerts from Redis Pub/Sub, alongside a Prometheus `/metrics` endpoint.

## Verified Chaos Test & Benchmark Results

Automated chaos test (`tests/chaos_test.ps1`) streams **4,000 events across 1,000 simulated devices at ~777 ev/s** and executes `docker compose kill -s SIGKILL worker-1` mid-flight:

| Metric | Observed Result |
| :--- | :--- |
| Simulated Fleet Size | 1,000 devices |
| Sustained Ingestion Rate (Chaos Burst) | ~777 events/sec (`5.15s` for 4,000 events) |
| Fault Injected | `SIGKILL` (`Exit 137`) on `worker-1` mid-stream |
| Events Sent vs. Persisted | `4,000 / 4,000` (**0 events lost**) |
| Pending Entries List (PEL) After Drain | `0` |
| Duplicate Redelivery Handling | `ON CONFLICT (event_id) DO NOTHING` (verified) |
| Poison Payload Handling | Routed to `telemetry:dlq` after 3 `XAUTOCLAIM` retries |

## Quickstart

### 1. Start the Full Stack
```bash
docker compose up -d --build
```
* **Live Dashboard:** `http://localhost:3000`
* **Ingestion API Docs:** `http://localhost:8000/docs`
* **Prometheus Metrics:** `http://localhost:8000/metrics`

### 2. Stream Continuous Live Telemetry (1,000 Devices)
```bash
docker compose --profile load build generator
docker compose run --rm --no-deps generator \
  --url http://ingestion:8000/v1/events/batch \
  --devices 1000 --total 0 --rate 150 --batch-size 25 --anomaly-rate 0.03
```

### 3. Run the Automated Chaos Test (`SIGKILL` Zero-Loss Proof)
```powershell
.\tests\chaos_test.ps1
```

### 4. Run Unit Tests
```bash
PYTHONPATH=. pytest -v
```

## API Endpoints

| Endpoint | Description |
| :--- | :--- |
| `POST /v1/events` | Ingest a single validated telemetry event into `telemetry:stream` |
| `POST /v1/events/batch` | Pipelined Redis `XADD` batch ingestion (up to 500 events/request) |
| `GET /api/summary` | Live throughput, totals, PEL lag, DLQ depth, and worker liveness |
| `GET /api/timeseries` | 2-second bucketed throughput, anomaly count, avg CPU, and latency |
| `GET /api/anomalies` | Recent flagged anomalies with detector type, score, and reason |
| `WS /ws/alerts` | Real-time WebSocket stream bridged from Redis Pub/Sub `alerts:live` |
| `GET /metrics` | Prometheus text exposition metrics |