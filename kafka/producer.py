#!/usr/bin/env python3
"""EcoStream Kafka producer: streams simulator output to Kafka topics."""
import argparse
import json
import os
import sys
import time
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "data-generator"))
load_dotenv(ROOT / ".env")

from simulator import build_from_env  # noqa: E402

TOPIC_ENERGY = "energy_readings"
TOPIC_SOLAR = "solar_readings"
TOPIC_WEATHER = "weather_readings"

stats = {"delivered": 0, "failed": 0, "dropped": 0}
_last_err_print = 0.0


def on_delivery(err, msg):
    if err is not None:
        stats["failed"] += 1
        if stats["failed"] <= 3:
            print(f"  ! delivery failed ({msg.topic()}): {err}")
    else:
        stats["delivered"] += 1


def on_error(err):
    """Broker-level errors (e.g. Kafka is down). Rate-limited to one print / 5s."""
    global _last_err_print
    now = time.time()
    if now - _last_err_print > 5:
        _last_err_print = now
        print(f"  ! kafka error: {err}")


def make_producer():
    return Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "client.id": "ecostream-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "message.timeout.ms": 120000,
        "error_cb": on_error,
    })


def send(producer, topic, key, payload):
    """Serialize and enqueue one message, with buffer-full handling."""
    try:
        value = json.dumps(payload).encode("utf-8")
    except (TypeError, ValueError) as exc:
        stats["dropped"] += 1
        print(f"  ! serialization error: {exc}")
        return
    for attempt in (1, 2):
        try:
            producer.produce(topic, key=key.encode("utf-8"), value=value,
                             on_delivery=on_delivery)
            return
        except BufferError:
            producer.poll(1.0)          # local queue full: wait for deliveries
        except KafkaException as exc:
            print(f"  ! produce error: {exc}")
            break
    stats["dropped"] += 1


def main():
    ap = argparse.ArgumentParser(description="EcoStream Kafka producer")
    ap.add_argument("--ticks", type=int, default=0, help="stop after N ticks (0 = forever)")
    ap.add_argument("--start-hour", type=float, default=6, help="local start hour")
    ap.add_argument("--fast", action="store_true", help="no sleep between ticks")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    sim = build_from_env(start_hour=args.start_hour, seed=args.seed)
    tick_s = float(os.getenv("TICK_SECONDS", "2"))
    producer = make_producer()
    print(f"Streaming to {os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')} "
          f"(start hour {args.start_hour}, tick {tick_s}s). Ctrl+C to stop.")

    n = 0
    try:
        while args.ticks == 0 or n < args.ticks:
            out = sim.tick()
            for e in out["energy"]:
                send(producer, TOPIC_ENERGY, e["meter_id"], e)
            send(producer, TOPIC_SOLAR, out["solar"]["facility_id"], out["solar"])
            send(producer, TOPIC_WEATHER, out["weather"]["facility_id"], out["weather"])
            producer.poll(0)
            n += 1
            if n % 5 == 0:
                hvac = out["energy"][0]["power_kw"]
                ts = out["energy"][0]["timestamp"][11:16]
                print(f"tick {n:5d}  {ts}Z  HVAC={hvac:6.1f} kW  "
                      f"anomalies={out['active'] or '-'}  "
                      f"delivered={stats['delivered']} failed={stats['failed']} "
                      f"queued={len(producer)}")
            if not args.fast:
                time.sleep(tick_s)
    except KeyboardInterrupt:
        print("\nstopping...")
    finally:
        remaining = producer.flush(10)
        print(f"done. delivered={stats['delivered']} failed={stats['failed']} "
              f"dropped={stats['dropped']} unflushed={remaining}")


if __name__ == "__main__":
    main()
