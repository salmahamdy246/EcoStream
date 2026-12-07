#!/usr/bin/env python3
import os
import sqlite3
from pathlib import Path

DB = os.getenv("ECOSTREAM_DB", str(Path(__file__).resolve().parent.parent / "storage" / "ecostream.db"))
con = sqlite3.connect(DB)
q = lambda s: con.execute(s).fetchall()

print("== row counts ==")
for t in ("bronze_events", "rejected_events", "silver_energy", "silver_solar", "silver_weather",
          "gold_zone_window", "gold_facility_window", "alerts"):
    print(f"{t:22s}{q(f'select count(*) from {t}')[0][0]}")
print("\n== rejected reasons ==")
for r in q("select reason, count(*) from rejected_events group by reason"):
    print(r)
print("\n== latest alerts ==")
for r in q("select alert_type, zone, severity, status, round(waste_kwh,1), round(cost,2), "
           "started_at from alerts order by started_at desc limit 10"):
    print(r)
print("\n== latest facility windows (window, kWh, solar kWh, grid kWh, peak kW, cost, CO2 kg, solar %) ==")
for r in q("select window_start, round(consumption_kwh,1), round(solar_kwh,1), round(grid_kwh,1), "
           "peak_demand_kw, round(cost,1), round(co2_kg,1), solar_contribution_pct "
           "from gold_facility_window order by window_start desc limit 5"):
    print(r)
