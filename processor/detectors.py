"""Explainable anomaly rules + incident lifecycle (open / escalate / close)."""
import math
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from statistics import mean, pstdev

RANK = {"low": 0, "medium": 1, "high": 2}


def parse_ts(ts):
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


class IncidentTracker:
    """Turns per-reading conditions into incidents with accumulated waste."""

    def __init__(self, rules, tariff, ef, sev):
        self.rules, self.tariff, self.ef, self.sev = rules, tariff, ef, sev
        self.state = {}

    def severity(self, kw):
        if kw >= self.sev["high_kw"]:
            return "high"
        return "medium" if kw >= self.sev["medium_kw"] else "low"

    def open_count(self):
        return sum(1 for s in self.state.values() if s["inc"] is not None)

    def _finance(self, inc):
        inc["cost"] = inc["waste_kwh"] * self.tariff
        inc["co2_kg"] = inc["waste_kwh"] * self.ef

    @staticmethod
    def _snap(inc):
        s = dict(inc)
        for k, nd in (("peak_power_kw", 2), ("peak_excess_kw", 2), ("waste_kwh", 3),
                      ("cost", 2), ("co2_kg", 3)):
            s[k] = round(s[k], nd)
        return s

    def update(self, atype, zone, meter_id, active, ts, power_kw=0.0,
               excess_kw=0.0, excess_kwh=0.0, explanation=""):
        rule = self.rules[atype]
        st = self.state.setdefault((atype, zone), {
            "streak": 0, "quiet": 0, "kwh": 0.0, "kw": 0.0, "peak": 0.0, "start": None, "inc": None})
        inc, events = st["inc"], []
        if active:
            st["quiet"] = 0
            if inc is None:
                if st["streak"] == 0:
                    st.update(start=ts, kwh=0.0, kw=0.0, peak=0.0)
                st["streak"] += 1
                st["kwh"] += excess_kwh
                st["kw"] = max(st["kw"], excess_kw)
                st["peak"] = max(st["peak"], power_kw)
                if st["streak"] >= rule["open_after"]:
                    inc = {"alert_id": uuid.uuid4().hex[:10], "alert_type": atype, "zone": zone,
                           "meter_id": meter_id, "severity": self.severity(st["kw"]),
                           "status": "open", "started_at": st["start"], "last_seen_at": ts,
                           "ended_at": None, "peak_power_kw": st["peak"],
                           "peak_excess_kw": st["kw"], "waste_kwh": st["kwh"],
                           "readings": st["streak"], "explanation": explanation}
                    self._finance(inc)
                    st["inc"] = inc
                    events.append(("opened", self._snap(inc)))
            else:
                inc["last_seen_at"] = ts
                inc["readings"] += 1
                inc["waste_kwh"] += excess_kwh
                inc["peak_power_kw"] = max(inc["peak_power_kw"], power_kw)
                inc["peak_excess_kw"] = max(inc["peak_excess_kw"], excess_kw)
                self._finance(inc)
                new_sev = self.severity(inc["peak_excess_kw"])
                if RANK[new_sev] > RANK[inc["severity"]]:
                    inc["severity"] = new_sev
                    events.append(("escalated", self._snap(inc)))
                else:
                    events.append(("updated", self._snap(inc)))
        else:
            if inc is None:
                st["streak"] = 0
            else:
                st["quiet"] += 1
                if st["quiet"] >= rule["close_after"]:
                    inc["status"], inc["ended_at"] = "closed", ts
                    events.append(("closed", self._snap(inc)))
                    st.update(inc=None, quiet=0, streak=0)
        return events


class MeterState:
    def __init__(self, maxlen):
        self.operating = None
        self.window = deque(maxlen=maxlen)
        self.elev_run = 0
        self.pending = None
        self.ema = None
        self.ema_n = 0


class Detectors:
    def __init__(self, energy_cfg, anomaly_cfg):
        self.a = anomaly_cfg
        self.tariff = energy_cfg["tariff"]["energy_cost_per_kwh"]
        self.ef = energy_cfg["emissions"]["grid_kg_co2_per_kwh"]
        self.zones = anomaly_cfg["zones"]
        self.spike = anomaly_cfg["spike"]
        self.offset = timedelta(hours=anomaly_cfg["utc_offset_hours"])
        self.open_h = anomaly_cfg["operating_hours"]["open"]
        self.close_h = anomaly_cfg["operating_hours"]["close"]
        self.tracker = IncidentTracker(anomaly_cfg["incident_rules"], self.tariff, self.ef,
                                       anomaly_cfg["severity"])
        self.meters = {}
        self.last_solar_dt = None

    def local_hour(self, dt):
        t = dt + self.offset
        return t.hour + t.minute / 60 + t.second / 3600

    def is_operating(self, dt):
        return self.open_h <= self.local_hour(dt) < self.close_h

    def expected_kw(self, zone, operating, temp):
        z = self.zones[zone]
        if not operating:
            return z["off_hours_kw"]
        base = z["operating_kw"]
        if "temp_sensitivity_kw_per_c" in z:
            base += z["temp_sensitivity_kw_per_c"] * max(0.0, temp - z["temp_ref_c"])
        return base

    # ------------------------------------------------------------------
    def process_energy(self, r):
        dt = parse_ts(r["timestamp"])
        op = self.is_operating(dt)
        zone, meter, ts = r["zone"], r["meter_id"], r["timestamp"]
        p, kwh = r["power_kw"], r["energy_kwh"]
        cfg, sp = self.zones[zone], self.spike
        st = self.meters.setdefault(meter, MeterState(sp["window"]))
        expected = self.expected_kw(zone, op, r["temperature"])
        events = []

        def kwh_of(excess_kw):
            return kwh * excess_kw / p if p > 0 else 0.0

        if st.operating != op:   # new regime: forget the old baseline
            st.operating, st.elev_run, st.pending, st.ema, st.ema_n = op, 0, None, None, 0
            st.window.clear()

        # 1) power spike: one elevated reading, confirmed when the next is normal
        m = mean(st.window) if len(st.window) >= sp["min_history"] else None
        elevated = False
        if m is not None and m > 0:
            z = (p - m) / max(pstdev(st.window), sp["min_std_fraction"] * m)
            elevated = p > sp["ratio"] * m and z > sp["z_score"]
        spike_now, info = False, None
        if elevated:
            st.elev_run += 1
            st.pending = ({"power": p, "mean": m, "kw": p - m, "kwh": kwh_of(p - m)}
                          if st.elev_run == 1 else None)
            if st.elev_run >= sp["rebaseline_after"]:   # sustained: accept as new normal
                st.window.clear()
                st.window.append(p)
                st.elev_run, st.pending = 0, None
        else:
            if st.elev_run == 1 and st.pending:
                spike_now, info = True, st.pending
            st.elev_run, st.pending = 0, None
            st.window.append(p)
        if spike_now:
            events += self.tracker.update(
                "power_spike", zone, meter, True, ts, info["power"], info["kw"], info["kwh"],
                f"{zone} spiked to {info['power']:.1f} kW against a recent average of "
                f"{info['mean']:.1f} kW.")
        else:
            events += self.tracker.update("power_spike", zone, meter, False, ts)

        # 2) off-hours waste (HVAC)
        if "off_hours_alert_kw" in cfg:
            active = (not op) and p > cfg["off_hours_alert_kw"]
            ex = max(0.0, p - expected)
            events += self.tracker.update(
                "off_hours_hvac", zone, meter, active, ts, p, ex if active else 0.0,
                kwh_of(ex) if active else 0.0,
                f"{zone} is drawing {p:.1f} kW outside operating hours "
                f"({self.open_h:02d}:00-{self.close_h:02d}:00 local); expected about {expected:.1f} kW.")

        # 3) abnormal baseline (sustained over expected load for the period)
        if "tolerance" in cfg:
            active = p > expected * cfg["tolerance"]
            ex = max(0.0, p - expected)
            events += self.tracker.update(
                "abnormal_baseline", zone, meter, active, ts, p, ex if active else 0.0,
                kwh_of(ex) if active else 0.0,
                f"{zone} is drawing {p:.1f} kW, {100 * (p / expected - 1):.0f}% above its "
                f"expected {expected:.1f} kW for this period." if expected > 0 else "")

        # 4) weather-normalised HVAC efficiency
        if "efficiency_ratio_alert" in cfg:
            active, ex = False, 0.0
            if op and expected > 0:
                ratio = min(p / expected, cfg["efficiency_ratio_clamp"])
                a = cfg["efficiency_ema_alpha"]
                st.ema = ratio if st.ema is None else a * ratio + (1 - a) * st.ema
                st.ema_n += 1
                active = st.ema_n >= 10 and st.ema > cfg["efficiency_ratio_alert"]
                ex = max(0.0, p - expected)
            events += self.tracker.update(
                "equipment_inefficiency", zone, meter, active, ts, p, ex if active else 0.0,
                kwh_of(ex) if active else 0.0,
                f"{zone} is using about {100 * ((st.ema or 1) - 1):.0f}% more power than expected "
                f"for {r['temperature']:.1f} C outdoors (now {p:.1f} kW vs {expected:.1f} kW expected).")
        return events

    # ------------------------------------------------------------------
    def process_solar(self, r):
        dt = parse_ts(r["timestamp"])
        sc, h = self.a["solar"], self.local_hour(dt)
        interval_h = 0.0
        if self.last_solar_dt is not None:
            interval_h = min(1.0, max(0.0, (dt - self.last_solar_dt).total_seconds() / 3600))
        self.last_solar_dt = dt
        clear_sky = sc["peak_kw"] * math.sin(math.pi * (h - 6) / 12) if 6 <= h <= 18 else 0.0
        typical = clear_sky * sc["typical_cloud_factor"]
        gen = r["generation_kw"]
        active = clear_sky >= sc["min_expected_kw"] and gen < sc["failure_fraction"] * clear_sky
        lost = max(0.0, typical - gen) if active else 0.0
        return self.tracker.update(
            "solar_failure", "Solar", r["inverter_id"], active, r["timestamp"], gen, lost,
            lost * interval_h,
            f"Solar output is {gen:.1f} kW but about {typical:.1f} kW is expected at this time of day.")
