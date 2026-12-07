#!/usr/bin/env python3
"""Usage: anomaly_ctl.py on <name> | off <name> | clear | status"""
import json
import sys
from pathlib import Path

F = Path(__file__).resolve().parent.parent / "config" / "anomaly_control.json"
ALL = ["off_hours_hvac", "power_spike", "equipment_inefficiency",
       "solar_failure", "abnormal_baseline"]


def load():
    try:
        return json.loads(F.read_text()).get("active", [])
    except (FileNotFoundError, json.JSONDecodeError):
        return []


def save(active):
    F.write_text(json.dumps({"active": sorted(set(active))}, indent=2))
    print("active anomalies:", sorted(set(active)) or "none")


cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
name = sys.argv[2] if len(sys.argv) > 2 else None
if cmd in ("on", "off") and name not in ALL:
    sys.exit(f"unknown anomaly. choose from: {ALL}")
cur = load()
if cmd == "on":
    save(cur + [name])
elif cmd == "off":
    save([a for a in cur if a != name])
elif cmd == "clear":
    save([])
else:
    print("active anomalies:", cur or "none")
