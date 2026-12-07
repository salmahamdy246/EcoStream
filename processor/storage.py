"""SQLite storage: Bronze (raw) / Silver (validated) / Gold (business-ready)."""
import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS bronze_events (
  topic TEXT NOT NULL, kafka_partition INTEGER NOT NULL, kafka_offset INTEGER NOT NULL,
  kafka_ts_ms INTEGER, ingested_at TEXT NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY (topic, kafka_partition, kafka_offset)
);
CREATE TABLE IF NOT EXISTS rejected_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, rejected_at TEXT, topic TEXT, reason TEXT, payload TEXT
);
CREATE TABLE IF NOT EXISTS silver_energy (
  event_id TEXT, ts TEXT NOT NULL, facility_id TEXT, meter_id TEXT, zone TEXT,
  power_kw REAL, energy_kwh REAL, voltage REAL, current_a REAL, temperature REAL,
  solar_generation_kw REAL, cost REAL, is_off_hours INTEGER,
  src_topic TEXT, src_partition INTEGER, src_offset INTEGER
);
CREATE INDEX IF NOT EXISTS ix_se_ts ON silver_energy(ts);
CREATE INDEX IF NOT EXISTS ix_se_zone_ts ON silver_energy(zone, ts);
CREATE TABLE IF NOT EXISTS silver_solar (
  ts TEXT NOT NULL, facility_id TEXT, inverter_id TEXT, generation_kw REAL, energy_kwh REAL,
  src_topic TEXT, src_partition INTEGER, src_offset INTEGER
);
CREATE INDEX IF NOT EXISTS ix_ss_ts ON silver_solar(ts);
CREATE TABLE IF NOT EXISTS silver_weather (
  ts TEXT NOT NULL, facility_id TEXT, temperature REAL, humidity REAL,
  src_topic TEXT, src_partition INTEGER, src_offset INTEGER
);
CREATE INDEX IF NOT EXISTS ix_sw_ts ON silver_weather(ts);
CREATE TABLE IF NOT EXISTS gold_zone_window (
  facility_id TEXT, zone TEXT, window_start TEXT,
  energy_kwh REAL, avg_power_kw REAL, peak_power_kw REAL, readings INTEGER, cost REAL,
  PRIMARY KEY (facility_id, zone, window_start)
);
CREATE TABLE IF NOT EXISTS gold_facility_window (
  facility_id TEXT, window_start TEXT,
  consumption_kwh REAL, solar_kwh REAL, solar_used_kwh REAL, grid_kwh REAL,
  peak_demand_kw REAL, cost REAL, co2_kg REAL, solar_contribution_pct REAL,
  PRIMARY KEY (facility_id, window_start)
);
CREATE TABLE IF NOT EXISTS alerts (
  alert_id TEXT PRIMARY KEY, alert_type TEXT, zone TEXT, meter_id TEXT, severity TEXT,
  status TEXT, started_at TEXT, last_seen_at TEXT, ended_at TEXT,
  peak_power_kw REAL, peak_excess_kw REAL, waste_kwh REAL, cost REAL, co2_kg REAL,
  readings INTEGER, explanation TEXT
);
"""


class Store:
    def __init__(self, path, reset=False):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if reset:
            for suffix in ("", "-wal", "-shm"):
                p = Path(str(path) + suffix)
                if p.exists():
                    p.unlink()
        self.conn = sqlite3.connect(path, timeout=30)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def commit(self):
        self.conn.commit()

    def close(self):
        self.conn.close()

    # ---- bronze / rejects ----
    def insert_bronze(self, topic, partition, offset, kafka_ts_ms, ingested_at, payload):
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO bronze_events VALUES (?,?,?,?,?,?)",
            (topic, partition, offset, kafka_ts_ms, ingested_at, payload))
        return cur.rowcount == 1

    def insert_rejected(self, rejected_at, topic, reason, payload):
        self.conn.execute(
            "INSERT INTO rejected_events (rejected_at, topic, reason, payload) VALUES (?,?,?,?)",
            (rejected_at, topic, reason, payload))

    # ---- silver ----
    def insert_silver_energy(self, r, cost, off_hours, src):
        self.conn.execute(
            "INSERT INTO silver_energy VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (r["event_id"], r["timestamp"], r["facility_id"], r["meter_id"], r["zone"],
             r["power_kw"], r["energy_kwh"], r["voltage"], r["current"], r["temperature"],
             r["solar_generation_kw"], cost, off_hours, *src))

    def insert_silver_solar(self, r, src):
        self.conn.execute("INSERT INTO silver_solar VALUES (?,?,?,?,?,?,?,?)",
                          (r["timestamp"], r["facility_id"], r["inverter_id"],
                           r["generation_kw"], r["energy_kwh"], *src))

    def insert_silver_weather(self, r, src):
        self.conn.execute("INSERT INTO silver_weather VALUES (?,?,?,?,?,?,?)",
                          (r["timestamp"], r["facility_id"], r["temperature"], r["humidity"], *src))

    # ---- gold ----
    def get_zone_window(self, fac, zone, ws):
        return self.conn.execute(
            "SELECT energy_kwh, avg_power_kw, readings, peak_power_kw FROM gold_zone_window "
            "WHERE facility_id=? AND zone=? AND window_start=?", (fac, zone, ws)).fetchone()

    def upsert_zone_window(self, fac, zone, ws, energy, avg, peak, readings, cost):
        self.conn.execute("INSERT OR REPLACE INTO gold_zone_window VALUES (?,?,?,?,?,?,?,?)",
                          (fac, zone, ws, round(energy, 4), round(avg, 4), round(peak, 3),
                           readings, round(cost, 4)))

    def get_facility_window(self, fac, ws):
        return self.conn.execute(
            "SELECT consumption_kwh, solar_kwh, peak_demand_kw FROM gold_facility_window "
            "WHERE facility_id=? AND window_start=?", (fac, ws)).fetchone()

    def upsert_facility_window(self, fac, ws, cons, solar, used, grid, peak, cost, co2, contrib):
        self.conn.execute("INSERT OR REPLACE INTO gold_facility_window VALUES (?,?,?,?,?,?,?,?,?,?)",
                          (fac, ws, round(cons, 4), round(solar, 4), round(used, 4), round(grid, 4),
                           round(peak, 3), round(cost, 4), round(co2, 4), round(contrib, 2)))

    # ---- alerts ----
    def upsert_alert(self, inc):
        self.conn.execute(
            "INSERT OR REPLACE INTO alerts VALUES (:alert_id,:alert_type,:zone,:meter_id,:severity,"
            ":status,:started_at,:last_seen_at,:ended_at,:peak_power_kw,:peak_excess_kw,:waste_kwh,"
            ":cost,:co2_kg,:readings,:explanation)", inc)
