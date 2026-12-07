#!/usr/bin/env python3
"""EcoStream stream processor: Kafka -> validate -> Bronze/Silver/Gold -> anomaly alerts."""
import argparse
import json
import math
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aggregator import GoldAggregator  # noqa: E402
from detectors import Detectors, parse_ts  # noqa: E402
from settings import DB_PATH, load_yaml  # noqa: E402
from storage import Store  # noqa: E402

T_ENERGY, T_SOLAR, T_WEATHER, T_ALERTS = (
    "energy_readings", "solar_readings", "weather_readings", "anomaly_alerts")


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------- validation ----------------------------
def _num(v, rng, name):
    if v is None:
        raise ValueError(f"missing field: {name}")
    if isinstance(v, bool):
        raise ValueError(f"non-numeric {name}")
    try:
        x = float(v)
    except (TypeError, ValueError):
        raise ValueError(f"non-numeric {name}")
    if not math.isfinite(x):
        raise ValueError(f"non-finite {name}")
    if not rng[0] <= x <= rng[1]:
        raise ValueError(f"{name} out of range ({x})")
    return x


def _str(r, k):
    v = r.get(k)
    if not v or not isinstance(v, str):
        raise ValueError(f"missing field: {k}")
    return v


def clean_energy(r, rng, zones):
    try:
        out = {k: _str(r, k) for k in ("event_id", "timestamp", "facility_id", "meter_id", "zone")}
        parse_ts(out["timestamp"])
        if out["zone"] not in zones:
            raise ValueError(f"unknown zone: {out['zone']}")
        for k in ("power_kw", "energy_kwh", "voltage", "current", "temperature"):
            out[k] = _num(r.get(k), rng[k], k)
        s = r.get("solar_generation_kw")
        out["solar_generation_kw"] = 0.0 if s is None else _num(s, rng["solar_generation_kw"], "solar_generation_kw")
        return out, None
    except ValueError as exc:
        return None, str(exc)


def clean_solar(r, rng):
    try:
        out = {k: _str(r, k) for k in ("timestamp", "facility_id", "inverter_id")}
        parse_ts(out["timestamp"])
        out["generation_kw"] = _num(r.get("generation_kw"), rng["generation_kw"], "generation_kw")
        out["energy_kwh"] = _num(r.get("energy_kwh"), rng["energy_kwh"], "energy_kwh")
        return out, None
    except ValueError as exc:
        return None, str(exc)


def clean_weather(r, rng):
    try:
        out = {k: _str(r, k) for k in ("timestamp", "facility_id")}
        parse_ts(out["timestamp"])
        out["temperature"] = _num(r.get("temperature"), rng["temperature"], "temperature")
        out["humidity"] = _num(r.get("humidity"), rng["humidity"], "humidity")
        return out, None
    except ValueError as exc:
        return None, str(exc)


# ---------------------------- processor ----------------------------
class Processor:
    def __init__(self, reset, earliest):
        energy_cfg, anomaly_cfg = load_yaml("energy_config.yaml"), load_yaml("anomaly_config.yaml")
        self.rng, self.zones = anomaly_cfg["validation"], anomaly_cfg["zones"]
        self.tariff = energy_cfg["tariff"]["energy_cost_per_kwh"]
        self.currency = energy_cfg["tariff"]["currency"]
        self.store = Store(DB_PATH, reset=reset)
        self.det = Detectors(energy_cfg, anomaly_cfg)
        self.gold = GoldAggregator(self.store, self.tariff, energy_cfg["emissions"]["grid_kg_co2_per_kwh"],
                                   energy_cfg["gold"]["window_minutes"])
        servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        group = "ecostream-processor" + (f"-{int(time.time())}" if reset else "")
        self.consumer = Consumer({
            "bootstrap.servers": servers, "group.id": group, "client.id": "ecostream-processor",
            "auto.offset.reset": "earliest" if (earliest or not reset) else "latest",
            "enable.auto.commit": False, "session.timeout.ms": 10000})
        self.alert_producer = Producer({"bootstrap.servers": servers, "client.id": "ecostream-alerts",
                                        "acks": "all", "enable.idempotence": True})
        self.stats = {"consumed": 0, "rejected": 0, "duplicates": 0, "alerts_published": 0}
        self.running = True
        print(f"processor ready | db={DB_PATH} | group={group} | kafka={servers}")

    # ---- helpers ----
    def reject(self, topic, reason, raw):
        self.stats["rejected"] += 1
        self.store.insert_rejected(now_iso(), topic, reason, raw)

    def emit(self, events):
        for kind, inc in events:
            self.store.upsert_alert(inc)
            if kind == "updated":
                continue
            payload = {"event": kind, "emitted_at": now_iso(), **inc}
            try:
                self.alert_producer.produce(T_ALERTS, key=inc["zone"].encode(),
                                            value=json.dumps(payload).encode())
                self.stats["alerts_published"] += 1
            except (BufferError, KafkaException) as exc:
                print(f"  ! could not publish alert: {exc}")
            tag = {"opened": "ALERT OPENED", "escalated": "ALERT ESCALATED", "closed": "ALERT CLOSED"}[kind]
            print(f"[{tag}] {inc['severity'].upper():6s} {inc['alert_type']} / {inc['zone']}  "
                  f"waste={inc['waste_kwh']:.1f} kWh  cost={inc['cost']:.2f} {self.currency}\n"
                  f"             {inc['explanation']}")

    # ---- one message ----
    def handle(self, m):
        topic, raw = m.topic(), m.value().decode("utf-8", errors="replace")
        src = (topic, m.partition(), m.offset())
        if not self.store.insert_bronze(topic, m.partition(), m.offset(), m.timestamp()[1], now_iso(), raw):
            self.stats["duplicates"] += 1       # replayed message: already fully processed
            return
        self.stats["consumed"] += 1
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return self.reject(topic, "invalid JSON", raw)
        if not isinstance(payload, dict):
            return self.reject(topic, "payload is not a JSON object", raw)

        if topic == T_ENERGY:
            r, why = clean_energy(payload, self.rng, self.zones)
            if why:
                return self.reject(topic, why, raw)
            dt = parse_ts(r["timestamp"])
            self.store.insert_silver_energy(r, r["energy_kwh"] * self.tariff,
                                            int(not self.det.is_operating(dt)), src)
            self.gold.add_energy(r, dt)
            self.emit(self.det.process_energy(r))
        elif topic == T_SOLAR:
            r, why = clean_solar(payload, self.rng)
            if why:
                return self.reject(topic, why, raw)
            self.store.insert_silver_solar(r, src)
            self.gold.add_solar(r, parse_ts(r["timestamp"]))
            self.emit(self.det.process_solar(r))
        elif topic == T_WEATHER:
            r, why = clean_weather(payload, self.rng)
            if why:
                return self.reject(topic, why, raw)
            self.store.insert_silver_weather(r, src)

    def run(self):
        self.consumer.subscribe([T_ENERGY, T_SOLAR, T_WEATHER])
        last_stats = time.time()
        while self.running:
            msgs = self.consumer.consume(num_messages=200, timeout=1.0)
            if msgs:
                for m in msgs:
                    if m.error():
                        if m.error().code() != KafkaError._PARTITION_EOF:
                            print(f"  ! consumer error: {m.error()}")
                        continue
                    self.handle(m)
                self.gold.flush()
                self.store.commit()                 # data first ...
                try:
                    self.consumer.commit(asynchronous=False)   # ... offsets second
                except KafkaException as exc:
                    print(f"  ! offset commit failed: {exc}")
            self.alert_producer.poll(0)
            if time.time() - last_stats > 5:
                last_stats = time.time()
                s = self.stats
                print(f"[stats] consumed={s['consumed']} rejected={s['rejected']} "
                      f"dup={s['duplicates']} open_alerts={self.det.tracker.open_count()} "
                      f"alerts_published={s['alerts_published']}")

    def shutdown(self):
        print("\nshutting down...")
        try:
            self.gold.flush()
            self.store.commit()
            self.consumer.commit(asynchronous=False)
        except Exception:
            pass
        self.alert_producer.flush(10)
        self.consumer.close()
        self.store.close()


def main():
    ap = argparse.ArgumentParser(description="EcoStream stream processor")
    ap.add_argument("--reset", action="store_true",
                    help="wipe the database, use a fresh consumer group, start from latest")
    ap.add_argument("--earliest", action="store_true", help="with --reset: read topics from the beginning")
    args = ap.parse_args()
    proc = Processor(args.reset, args.earliest)
    signal.signal(signal.SIGINT, lambda *_: setattr(proc, "running", False))
    signal.signal(signal.SIGTERM, lambda *_: setattr(proc, "running", False))
    try:
        proc.run()
    finally:
        proc.shutdown()


if __name__ == "__main__":
    main()
