import argparse
import asyncio
import random
import time
from datetime import datetime, timezone

import httpx


def build_device_profiles(num_devices: int) -> list[dict]:
    rng = random.Random(42)
    profiles = []
    for i in range(1, num_devices + 1):
        profiles.append({
            "device_id": f"node-{i:04d}",
            "cpu_base": rng.uniform(25.0, 52.0),
            "mem_base": rng.uniform(40.0, 64.0),
            "lat_base": rng.uniform(18.0, 42.0),
            "err_base": rng.uniform(0.004, 0.018),
            "tx_base": rng.randint(90, 210),
        })
    return profiles


def make_event(profile: dict, event_id: str, anomaly_rate: float) -> tuple[dict, bool]:
    is_anomaly = random.random() < anomaly_rate
    if is_anomaly:
        kind = random.choice(("cpu_meltdown", "latency_spike", "error_storm"))
        if kind == "cpu_meltdown":
            cpu = round(random.uniform(92.0, 99.9), 2)
            mem = round(random.uniform(86.0, 98.0), 2)
            lat = round(random.uniform(350.0, 900.0), 2)
            err = round(random.uniform(0.18, 0.48), 4)
            tx = random.randint(5, 35)
        elif kind == "latency_spike":
            cpu = round(min(100.0, max(5.0, random.gauss(profile["cpu_base"], 4.0))), 2)
            mem = round(min(100.0, max(10.0, random.gauss(profile["mem_base"], 3.0))), 2)
            lat = round(random.uniform(600.0, 1400.0), 2)
            err = round(random.uniform(0.15, 0.35), 4)
            tx = max(1, int(random.gauss(profile["tx_base"], 20)))
        else:
            cpu = round(random.uniform(82.0, 96.0), 2)
            mem = round(random.uniform(75.0, 92.0), 2)
            lat = round(random.uniform(250.0, 700.0), 2)
            err = round(random.uniform(0.35, 0.85), 4)
            tx = random.randint(10, 60)
    else:
        cpu = round(min(74.0, max(5.0, random.gauss(profile["cpu_base"], 4.5))), 2)
        mem = round(min(79.0, max(15.0, random.gauss(profile["mem_base"], 3.5))), 2)
        lat = round(min(80.0, max(5.0, random.gauss(profile["lat_base"], 5.0))), 2)
        err = round(min(0.045, max(0.0, random.gauss(profile["err_base"], 0.004))), 4)
        tx = max(20, int(random.gauss(profile["tx_base"], 18)))

    event = {
        "event_id": event_id,
        "device_id": profile["device_id"],
        "ts": datetime.now(timezone.utc).isoformat(),
        "cpu_pct": cpu,
        "memory_pct": mem,
        "latency_ms": lat,
        "error_rate": err,
        "tx_volume": tx,
    }
    return event, is_anomaly


async def run_generator(args: argparse.Namespace) -> None:
    profiles = build_device_profiles(args.devices)
    total_target = args.total  # 0 = infinite continuous stream
    batch_size = args.batch_size
    interval = batch_size / max(1.0, float(args.rate))

    sent = 0
    anomalies_injected = 0
    seq = 0
    start = time.monotonic()

    limits = httpx.Limits(max_keepalive_connections=20, max_connections=40)
    async with httpx.AsyncClient(timeout=15.0, limits=limits) as client:
        while total_target == 0 or sent < total_target:
            loop_start = time.monotonic()
            count = batch_size if total_target == 0 else min(batch_size, total_target - sent)
            batch = []
            for _ in range(count):
                seq += 1
                prof = profiles[random.randrange(len(profiles))]
                ev_id = f"{args.run_id}-{seq:07d}"
                ev, is_anom = make_event(prof, ev_id, args.anomaly_rate)
                if is_anom:
                    anomalies_injected += 1
                batch.append(ev)

            resp = await client.post(args.url, json={"events": batch})
            resp.raise_for_status()
            sent += count

            if sent % max(batch_size * 10, 500) == 0 or (total_target > 0 and sent == total_target):
                elapsed = max(0.001, time.monotonic() - start)
                print(
                    f"[generator] run={args.run_id} sent={sent}"
                    f"{f'/{total_target}' if total_target else ''} "
                    f"injected_anomalies={anomalies_injected} rate={sent/elapsed:.0f} ev/s",
                    flush=True,
                )

            sleep_for = interval - (time.monotonic() - loop_start)
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)

    elapsed = max(0.001, time.monotonic() - start)
    print(
        f"[generator] DONE run={args.run_id} sent={sent} "
        f"injected_anomalies={anomalies_injected} elapsed={elapsed:.2f}s avg_rate={sent/elapsed:.0f} ev/s",
        flush=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="High-throughput telemetry event simulator")
    parser.add_argument("--url", default="http://ingestion:8000/v1/events/batch")
    parser.add_argument("--devices", type=int, default=1000)
    parser.add_argument("--total", type=int, default=4000, help="Total events to send (0 = continuous)")
    parser.add_argument("--rate", type=int, default=800, help="Target events per second")
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--anomaly-rate", type=float, default=0.02)
    parser.add_argument("--run-id", default=f"sim-{int(time.time())}")
    args = parser.parse_args()
    asyncio.run(run_generator(args))


if __name__ == "__main__":
    main()