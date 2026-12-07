"""Tumbling-window Gold aggregation (event time), restart-safe via DB reload."""
from datetime import datetime, timezone


class GoldAggregator:
    def __init__(self, store, tariff, ef, window_minutes):
        self.store, self.tariff, self.ef = store, tariff, ef
        self.wsec = int(window_minutes * 60)
        self.zone, self.fac, self.ts_power = {}, {}, {}
        self.dirty_zone, self.dirty_fac = set(), set()

    def _wstart(self, dt):
        e = int(dt.timestamp())
        return datetime.fromtimestamp(e - e % self.wsec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _z(self, key):
        z = self.zone.get(key)
        if z is None:
            row = self.store.get_zone_window(*key)
            z = ({"energy_kwh": row[0], "sum_power": row[1] * row[2], "readings": row[2], "peak": row[3]}
                 if row else {"energy_kwh": 0.0, "sum_power": 0.0, "readings": 0, "peak": 0.0})
            self.zone[key] = z
        return z

    def _f(self, key):
        f = self.fac.get(key)
        if f is None:
            row = self.store.get_facility_window(*key)
            f = ({"cons": row[0], "solar": row[1], "peak": row[2]}
                 if row else {"cons": 0.0, "solar": 0.0, "peak": 0.0})
            self.fac[key] = f
        return f

    def add_energy(self, r, dt):
        ws, fac = self._wstart(dt), r["facility_id"]
        zk, fk = (fac, r["zone"], ws), (fac, ws)
        z, f = self._z(zk), self._f(fk)
        z["energy_kwh"] += r["energy_kwh"]
        z["sum_power"] += r["power_kw"]
        z["readings"] += 1
        z["peak"] = max(z["peak"], r["power_kw"])
        f["cons"] += r["energy_kwh"]
        tk = (fac, int(dt.timestamp()))
        self.ts_power[tk] = self.ts_power.get(tk, 0.0) + r["power_kw"]   # running facility demand
        f["peak"] = max(f["peak"], self.ts_power[tk])
        self.dirty_zone.add(zk)
        self.dirty_fac.add(fk)

    def add_solar(self, r, dt):
        fk = (r["facility_id"], self._wstart(dt))
        self._f(fk)["solar"] += r["energy_kwh"]
        self.dirty_fac.add(fk)

    def flush(self):
        for key in self.dirty_zone:
            z = self.zone[key]
            avg = z["sum_power"] / z["readings"] if z["readings"] else 0.0
            self.store.upsert_zone_window(*key, z["energy_kwh"], avg, z["peak"], z["readings"],
                                          z["energy_kwh"] * self.tariff)
        for key in self.dirty_fac:
            f = self.fac[key]
            used = min(f["cons"], f["solar"])
            grid = f["cons"] - used
            contrib = 100 * used / f["cons"] if f["cons"] > 0 else 0.0
            self.store.upsert_facility_window(*key, f["cons"], f["solar"], used, grid, f["peak"],
                                              grid * self.tariff, grid * self.ef, contrib)
        self.dirty_zone.clear()
        self.dirty_fac.clear()
        if len(self.zone) > 200:
            for k in sorted(self.zone, key=lambda k: k[2])[:100]:
                del self.zone[k]
        if len(self.fac) > 100:
            for k in sorted(self.fac, key=lambda k: k[1])[:50]:
                del self.fac[k]
        if len(self.ts_power) > 400:
            for k in sorted(self.ts_power, key=lambda k: k[1])[:-100]:
                del self.ts_power[k]
