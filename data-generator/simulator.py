#!/usr/bin/env python3
"""EcoStream building simulator: energy, solar and weather telemetry."""
import argparse
import json
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
CONTROL_FILE = ROOT / "config" / "anomaly_control.json"
load_dotenv(ROOT / ".env")

LOCAL_UTC_OFFSET_H = 2          # building-local time = UTC + 2
OPEN_HOUR, CLOSE_HOUR = 8, 18   # operating hours (local)
SOLAR_PEAK_KW = 60.0

ZONES = {
    "HVAC": "MTR-001",
    "Lighting": "MTR-002",
    "Elevators": "MTR-003",
    "Server Room": "MTR-004",
}
ANOMALIES = [
    "off_hours_hvac",
    "power_spike",
    "equipment_inefficiency",
    "solar_failure",
    "abnormal_baseline",
]


def read_active_anomalies():
    try:
        data = json.loads(CONTROL_FILE.read_text())
        return [a for a in data.get("active", []) if a in ANOMALIES]
    except (FileNotFoundError, json.JSONDecodeError):
        return []


class BuildingSimulator:
    def __init__(self, facility_id, tick_seconds, accel, start_hour=6, seed=None):
        self.facility_id = facility_id
        self.rng = random.Random(seed)
        self.step = timedelta(seconds=tick_seconds * accel)
        self.interval_h = self.step.total_seconds() / 3600
        today = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        self.sim_time = today.replace(hour=0) + timedelta(hours=start_hour - LOCAL_UTC_OFFSET_H)
        self.counter = 0
        self.cloud = 0.95
        self.ineff_ticks = 0

    # ---- helpers -------------------------------------------------
    def local_hour(self):
        t = self.sim_time + timedelta(hours=LOCAL_UTC_OFFSET_H)
        return t.hour + t.minute / 60

    def is_operating(self):
        return OPEN_HOUR <= self.local_hour() < CLOSE_HOUR

    def temperature(self):
        h = self.local_hour()
        return 28 + 7 * math.sin(2 * math.pi * (h - 9) / 24) + self.rng.gauss(0, 0.3)

    def solar_kw(self, active):
        h = self.local_hour()
        if not 6 <= h <= 18:
            return 0.0
        self.cloud = min(1.0, max(0.7, self.cloud + self.rng.gauss(0, 0.02)))
        kw = SOLAR_PEAK_KW * math.sin(math.pi * (h - 6) / 12) * self.cloud
        if "solar_failure" in active:
            kw *= 0.08
        return max(0.0, kw)

    def zone_power(self, zone, temp, active):
        op = self.is_operating()
        h = self.local_hour()
        if zone == "HVAC":
            day = 55 + 4 * max(0.0, temp - 24)
            if op:
                p = day
            elif "off_hours_hvac" in active:
                p = day * 0.7           # HVAC left running overnight
            else:
                p = 12
            if "equipment_inefficiency" in active:
                p *= min(1.6, 1 + 0.004 * self.ineff_ticks)
        elif zone == "Lighting":
            p = 38 if op else 6
            if "abnormal_baseline" in active:
                p *= 1.4
        elif zone == "Elevators":
            p = 22 * (1 + 0.5 * math.sin(h * 2.1)) if op else 2
        else:  # Server Room
            p = 45
        p *= 1 + self.rng.gauss(0, 0.03)
        if "power_spike" in active and self.rng.random() < 0.08:
            p *= self.rng.uniform(1.8, 2.2)
        return max(0.0, p)

    # ---- one tick ------------------------------------------------
    def tick(self, forced_active=None):
        active = forced_active if forced_active is not None else read_active_anomalies()
        self.ineff_ticks = self.ineff_ticks + 1 if "equipment_inefficiency" in active else 0
        ts = self.sim_time.isoformat().replace("+00:00", "Z")
        temp = round(self.temperature(), 1)
        solar = round(self.solar_kw(active), 1)

        energy = []
        for zone, meter in ZONES.items():
            self.counter += 1
            p = self.zone_power(zone, temp, active)
            voltage = round(230 + self.rng.gauss(0, 1.5), 1)
            energy.append({
                "event_id": f"E{self.counter:06d}",
                "timestamp": ts,
                "facility_id": self.facility_id,
                "meter_id": meter,
                "zone": zone,
                "power_kw": round(p, 2),
                "energy_kwh": round(p * self.interval_h, 4),
                "voltage": voltage,
                "current": round(p * 1000 / (3 * voltage * 0.92), 1),
                "temperature": temp,
                "solar_generation_kw": solar,
            })
        solar_evt = {"timestamp": ts, "facility_id": self.facility_id,
                     "inverter_id": "INV-001", "generation_kw": solar,
                     "energy_kwh": round(solar * self.interval_h, 4)}
        weather_evt = {"timestamp": ts, "facility_id": self.facility_id,
                       "temperature": temp,
                       "humidity": round(45 + self.rng.gauss(0, 3), 1)}
        self.sim_time += self.step
        return {"energy": energy, "solar": solar_evt, "weather": weather_evt, "active": active}


def build_from_env(**overrides):
    return BuildingSimulator(
        facility_id=os.getenv("FACILITY_ID", "FAC-001"),
        tick_seconds=float(os.getenv("TICK_SECONDS", "2")),
        accel=float(os.getenv("TIME_ACCELERATION", "60")),
        **overrides,
    )


def main():
    ap = argparse.ArgumentParser(description="EcoStream building simulator")
    ap.add_argument("--ticks", type=int, default=0, help="stop after N ticks (0 = forever)")
    ap.add_argument("--fast", action="store_true", help="do not sleep between ticks")
    ap.add_argument("--start-hour", type=float, default=6, help="local start hour")
    ap.add_argument("--anomalies", default=None, help="comma list, overrides control file")
    ap.add_argument("--json", action="store_true", help="print full JSON events")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    forced = None
    if args.anomalies is not None:
        forced = [a for a in args.anomalies.split(",") if a in ANOMALIES]

    sim = build_from_env(start_hour=args.start_hour, seed=args.seed)
    tick_s = float(os.getenv("TICK_SECONDS", "2"))
    n = 0
    try:
        while args.ticks == 0 or n < args.ticks:
            out = sim.tick(forced)
            if args.json:
                for e in out["energy"]:
                    print(json.dumps(e))
            else:
                z = {e["zone"]: e["power_kw"] for e in out["energy"]}
                ts = out["energy"][0]["timestamp"][11:16]
                print(f"{ts}Z  HVAC={z['HVAC']:6.1f}  Light={z['Lighting']:5.1f}  "
                      f"Elev={z['Elevators']:5.1f}  Srv={z['Server Room']:5.1f}  "
                      f"Solar={out['solar']['generation_kw']:5.1f}  "
                      f"T={out['weather']['temperature']:4.1f}C  "
                      f"anomalies={out['active'] or '-'}")
            n += 1
            if not args.fast:
                time.sleep(tick_s)
    except KeyboardInterrupt:
        print("\nstopped")


if __name__ == "__main__":
    main()
