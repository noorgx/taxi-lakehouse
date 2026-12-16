"""Replays real app-based trips as live events on Kafka (Redpanda locally, Event Hubs Kafka on Azure).

Takes one day of the latest high-volume month, shifts pickup times to "now" and sends them at a
speed-up factor. On purpose: ~1% duplicates (at-least-once producers do this) and ~2% events sent
3 minutes late, so the stream job's dedupe and watermark are exercised."""

import json
import os
import random
import sys
import time
import uuid
from datetime import UTC, datetime

import pyarrow.compute as pc
import pyarrow.parquet as pq
from confluent_kafka import Producer

from . import config


def load_day(path: str, day: str):
    t = pq.read_table(
        path,
        columns=[
            "hvfhs_license_num",
            "pickup_datetime",
            "PULocationID",
            "DOLocationID",
            "trip_miles",
            "base_passenger_fare",
        ],
    )
    start = pc.strptime(pc.scalar(day), format="%Y-%m-%d", unit="us")
    t = t.filter(
        pc.and_(
            pc.greater_equal(t["pickup_datetime"], start),
            pc.less(t["pickup_datetime"], pc.add(start, pc.scalar(86_400_000_000).cast("duration[us]"))),
        )
    )
    return t.sort_by("pickup_datetime").to_pylist()


def main(speed: float = 60.0, seconds: int = 120, rate_cap: int = 5000):
    folder = f"{config.LANDING}/fhvhv"
    latest = max(f for f in os.listdir(folder) if f.endswith(".parquet"))
    day = latest.split("_")[-1][:7] + "-15"
    trips = load_day(f"{folder}/{latest}", day)
    p = Producer({"bootstrap.servers": config.KAFKA, "linger.ms": 20, "compression.type": "lz4", "acks": "all"})
    t0_real, t0_data = time.time(), trips[0]["pickup_datetime"].timestamp()
    sent, late, dup = 0, [], 0
    for trip in trips:
        due = t0_real + (trip["pickup_datetime"].timestamp() - t0_data) / speed
        if due - t0_real > seconds:
            break
        while time.time() < due:
            time.sleep(0.001)
        now = datetime.now(UTC)
        ev = {
            "event_id": uuid.uuid4().hex,
            "service": config.SERVICES.get(trip["hvfhs_license_num"], "other_app"),
            "pickup_ts": now.isoformat(),
            "pu_zone": trip["PULocationID"],
            "do_zone": trip["DOLocationID"],
            "miles": trip["trip_miles"],
            "fare": trip["base_passenger_fare"],
            "produced_at": now.isoformat(),
        }
        if random.random() < 0.02:
            late.append((time.time() + 180 / speed, ev))  # sent 3 data-minutes late
        else:
            p.produce(config.TOPIC, key=str(ev["pu_zone"]), value=json.dumps(ev))
            sent += 1
            if random.random() < 0.01:
                p.produce(config.TOPIC, key=str(ev["pu_zone"]), value=json.dumps(ev))
                dup += 1
        while late and late[0][0] <= time.time():
            _, lev = late.pop(0)
            lev["produced_at"] = datetime.now(UTC).isoformat()
            p.produce(config.TOPIC, key=str(lev["pu_zone"]), value=json.dumps(lev))
            sent += 1
        p.poll(0)
    for _, lev in late:
        p.produce(config.TOPIC, key=str(lev["pu_zone"]), value=json.dumps(lev))
        sent += 1
    p.flush(30)
    elapsed = time.time() - t0_real
    print(
        json.dumps(
            {
                "events": sent,
                "duplicates": dup,
                "late": len(late),
                "seconds": round(elapsed, 1),
                "events_per_s": round((sent + dup) / elapsed, 1),
                "day_replayed": day,
            }
        )
    )


if __name__ == "__main__":
    main(*(float(a) for a in sys.argv[1:3]))
