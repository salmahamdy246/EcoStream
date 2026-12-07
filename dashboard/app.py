#!/usr/bin/env python3
"""EcoStream dashboard: live energy intelligence from the Gold/Silver tables."""
import json
import os
import sqlite3
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import yaml
from plotly.subplots import make_subplots

ROOT = Path(__file__).resolve().parent.parent
DB = Path(os.getenv("ECOSTREAM_DB", ROOT / "storage" / "ecostream.db"))
CONTROL = ROOT / "config" / "anomaly_control.json"
ENERGY = yaml.safe_load((ROOT / "config" / "energy_config.yaml").read_text())
ANOM = yaml.safe_load((ROOT / "config" / "anomaly_config.yaml").read_text())

TARIFF = ENERGY["tariff"]["energy_cost_per_kwh"]
CUR = ENERGY["tariff"]["currency"]
EF = ENERGY["emissions"]["grid_kg_co2_per_kwh"]
AREA = ENERGY["facility"]["floor_area_m2"]
OFFSET = pd.Timedelta(hours=ANOM["utc_offset_hours"])
HV = ANOM["zones"]["HVAC"]

ANOMALIES = ["off_hours_hvac", "power_spike", "equipment_inefficiency",
             "solar_failure", "abnormal_baseline"]
NAMES = {"off_hours_hvac": "Off-hours HVAC waste", "power_spike": "Power spike",
         "equipment_inefficiency": "Equipment inefficiency", "solar_failure": "Solar failure",
         "abnormal_baseline": "Abnormal baseline"}
SEV = {"high": "🔴 High", "medium": "🟠 Medium", "low": "🟡 Low"}

st.set_page_config(page_title="EcoStream", page_icon="⚡", layout="wide")


# ------------------------------ data access ------------------------------
def q(sql, params=()):
    if not DB.exists():
        return pd.DataFrame()
    try:
        con = sqlite3.connect(DB, timeout=5)
        try:
            return pd.read_sql_query(sql, con, params=params)
        finally:
            con.close()
    except Exception:
        return pd.DataFrame()


def to_local(s):
    return pd.to_datetime(s, utc=True).dt.tz_localize(None) + OFFSET


def load():
    return {
        "energy": q("SELECT ts, zone, power_kw, energy_kwh, temperature, is_off_hours FROM "
                    "(SELECT * FROM silver_energy ORDER BY ts DESC LIMIT 4000) ORDER BY ts"),
        "solar": q("SELECT ts, generation_kw FROM "
                   "(SELECT * FROM silver_solar ORDER BY ts DESC LIMIT 1000) ORDER BY ts"),
        "fac": q("SELECT * FROM gold_facility_window ORDER BY window_start"),
        "zones": q("SELECT zone, SUM(energy_kwh) AS kwh, SUM(cost) AS cost "
                   "FROM gold_zone_window GROUP BY zone"),
        "alerts": q("SELECT * FROM alerts ORDER BY started_at DESC"),
    }


def read_active():
    try:
        return [a for a in json.loads(CONTROL.read_text()).get("active", []) if a in ANOMALIES]
    except (FileNotFoundError, json.JSONDecodeError):
        return []


def open_alerts(al):
    return al[al.status == "open"] if len(al) else al


# ------------------------------ pages ------------------------------
def page_overview(d):
    e, fac, al = d["energy"], d["fac"], d["alerts"]
    latest = e.ts.max()
    now_kw = e.loc[e.ts == latest, "power_kw"].sum()
    total = fac.consumption_kwh.sum() if len(fac) else 0
    peak = fac.peak_demand_kw.max() if len(fac) else 0
    used = fac.solar_used_kwh.sum() if len(fac) else 0
    grid_cost = fac.cost.sum() if len(fac) else 0
    co2 = fac.co2_kg.sum() if len(fac) else 0

    c = st.columns(4)
    c[0].metric("Total energy", f"{total:,.0f} kWh")
    c[1].metric("Current demand", f"{now_kw:,.0f} kW")
    c[2].metric("Peak demand", f"{peak:,.0f} kW")
    c[3].metric(f"Grid energy cost ({CUR})", f"{grid_cost:,.0f}")
    c = st.columns(4)
    c[0].metric("CO₂ emissions", f"{co2:,.0f} kg")
    c[1].metric("Open alerts", f"{len(open_alerts(al))}")
    c[2].metric("Solar contribution", f"{100 * used / total:.1f} %" if total else "0 %")
    c[3].metric("Energy intensity", f"{total / AREA:.3f} kWh/m²")

    for _, a in open_alerts(al).iterrows():
        box = st.error if a.severity == "high" else st.warning
        box(f"**{NAMES.get(a.alert_type, a.alert_type)} · {a.zone}** — {a.explanation}")

    fig = px.area(e, x="time", y="power_kw", color="zone",
                  labels={"power_kw": "Power (kW)", "time": "Building time"},
                  title="Facility demand by zone")
    st.plotly_chart(fig, width="stretch")


def page_live(d):
    e, zones = d["energy"], d["zones"]
    st.plotly_chart(px.line(e, x="time", y="power_kw", color="zone",
                            labels={"power_kw": "Power (kW)", "time": "Building time"},
                            title="Power by zone"), width="stretch")
    c1, c2 = st.columns(2)
    now = e[e.ts == e.ts.max()]
    c1.plotly_chart(px.bar(now, x="zone", y="power_kw", color="zone", text_auto=".1f",
                           title="Current power by zone (kW)"), width="stretch")
    if len(zones):
        c2.plotly_chart(px.pie(zones, names="zone", values="kwh", hole=0.45,
                               title="Share of energy consumed"), width="stretch")


def page_waste(d):
    al = d["alerts"]
    if al.empty:
        st.success("No anomalies detected so far.")
        return
    c = st.columns(3)
    c[0].metric("Anomalies detected", len(al))
    c[1].metric("Currently open", len(open_alerts(al)))
    c[2].metric("High severity", int((al.severity == "high").sum()))
    for _, a in open_alerts(al).iterrows():
        box = st.error if a.severity == "high" else st.warning
        box(f"**{NAMES.get(a.alert_type, a.alert_type)} · {a.zone}** ({a.severity})\n\n"
            f"{a.explanation}\n\n"
            f"Waste so far: **{a.waste_kwh:.1f} kWh** ≈ **{a.cost:.0f} {CUR}** · {a.co2_kg:.1f} kg CO₂")
    t = pd.DataFrame({
        "Severity": al.severity.map(SEV),
        "Anomaly": al.alert_type.map(NAMES),
        "Zone": al.zone,
        "Started": to_local(al.started_at).dt.strftime("%d %b %H:%M"),
        "Status": al.status,
        "Waste (kWh)": al.waste_kwh.round(1),
        f"Cost ({CUR})": al.cost.round(0),
        "CO₂ (kg)": al.co2_kg.round(1),
        "Why": al.explanation,
    })
    st.subheader("Alert history")
    st.dataframe(t, hide_index=True, width="stretch")


def page_weather(d):
    hv = d["energy"][d["energy"].zone == "HVAC"].copy()
    hv["expected_kw"] = hv.apply(
        lambda r: HV["off_hours_kw"] if r.is_off_hours else
        HV["operating_kw"] + HV["temp_sensitivity_kw_per_c"] * max(0.0, r.temperature - HV["temp_ref_c"]),
        axis=1)
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(go.Scatter(x=hv.time, y=hv.power_kw, name="HVAC actual (kW)"), secondary_y=False)
    fig.add_trace(go.Scatter(x=hv.time, y=hv.expected_kw, name="Weather-expected (kW)",
                             line=dict(dash="dash")), secondary_y=False)
    fig.add_trace(go.Scatter(x=hv.time, y=hv.temperature, name="Outdoor temp (°C)",
                             line=dict(color="gray", width=1)), secondary_y=True)
    fig.update_layout(title="HVAC: actual vs weather-expected power")
    fig.update_yaxes(title_text="Power (kW)", secondary_y=False)
    fig.update_yaxes(title_text="Temperature (°C)", secondary_y=True)
    st.plotly_chart(fig, width="stretch")
    hv["Period"] = hv.is_off_hours.map({0: "Operating hours", 1: "Off hours"})
    st.plotly_chart(px.scatter(hv, x="temperature", y="power_kw", color="Period",
                               labels={"temperature": "Outdoor temperature (°C)", "power_kw": "HVAC power (kW)"},
                               title="HVAC power vs outdoor temperature"), width="stretch")
    st.caption("Gap between the dashed line and actual HVAC power = consumption the weather and schedule do not explain.")


def page_solar(d):
    e, s, fac = d["energy"], d["solar"], d["fac"]
    total = fac.consumption_kwh.sum() if len(fac) else 0
    used = fac.solar_used_kwh.sum() if len(fac) else 0
    grid = fac.grid_kwh.sum() if len(fac) else 0
    c = st.columns(4)
    c[0].metric("Solar generated", f"{fac.solar_kwh.sum() if len(fac) else 0:,.0f} kWh")
    c[1].metric("Solar contribution", f"{100 * used / total:.1f} %" if total else "0 %")
    c[2].metric("Grid dependency", f"{100 * grid / total:.1f} %" if total else "0 %")
    c[3].metric("CO₂ avoided by solar", f"{used * EF:,.1f} kg")
    dem = e.groupby("time", as_index=False).power_kw.sum()
    s = s.copy()
    s["time"] = to_local(s.ts)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=dem.time, y=dem.power_kw, name="Building demand (kW)"))
    fig.add_trace(go.Scatter(x=s.time, y=s.generation_kw, name="Solar generation (kW)", fill="tozeroy"))
    fig.update_layout(title="Solar generation vs building demand", yaxis_title="Power (kW)")
    st.plotly_chart(fig, width="stretch")


def page_business(d):
    al, fac = d["alerts"], d["fac"]
    total = fac.consumption_kwh.sum() if len(fac) else 0
    grid_cost = fac.cost.sum() if len(fac) else 0
    st.subheader("Measured")
    c = st.columns(3)
    c[0].metric("Energy consumed", f"{total:,.0f} kWh")
    c[1].metric(f"Grid cost ({CUR})", f"{grid_cost:,.0f}")
    c[2].metric("Grid CO₂", f"{fac.co2_kg.sum() if len(fac) else 0:,.0f} kg")
    st.subheader("Estimated potential savings (not measured)")
    if al.empty:
        st.success("No avoidable waste identified so far.")
        return
    w_kwh, w_cost, w_co2 = al.waste_kwh.sum(), al.cost.sum(), al.co2_kg.sum()
    c = st.columns(4)
    c[0].metric("Avoidable energy", f"{w_kwh:,.1f} kWh")
    c[1].metric(f"Avoidable cost ({CUR})", f"{w_cost:,.0f}")
    c[2].metric("Avoidable CO₂", f"{w_co2:,.1f} kg")
    c[3].metric("Share of total use", f"{100 * w_kwh / total:.1f} %" if total else "0 %")
    by = al.assign(Anomaly=al.alert_type.map(NAMES)).groupby("Anomaly", as_index=False).cost.sum()
    st.plotly_chart(px.bar(by, x="Anomaly", y="cost", text_auto=".0f", color="Anomaly",
                           labels={"cost": f"Avoidable cost ({CUR})"},
                           title="Where the avoidable cost comes from"), width="stretch")
    st.caption(f"Estimates use assumed values: tariff {TARIFF} {CUR}/kWh and grid factor {EF} kg CO₂/kWh "
               "(configurable in config/energy_config.yaml). Waste = measured consumption above the "
               "expected baseline while an alert was active.")


PAGES = {"Executive Overview": page_overview, "Live Monitoring": page_live,
         "Waste Detection": page_waste, "Weather Intelligence": page_weather,
         "Solar Optimization": page_solar, "Business Impact": page_business}


# ------------------------------ layout ------------------------------
st.sidebar.title("⚡ EcoStream")
st.sidebar.caption("Real-time energy intelligence")
page = st.sidebar.radio("Page", list(PAGES), label_visibility="collapsed")

with st.sidebar.expander("Demo controls", expanded=True):
    chosen = st.multiselect("Simulated anomalies", ANOMALIES, default=read_active(),
                            format_func=lambda a: NAMES[a])
    if st.button("Apply"):
        CONTROL.write_text(json.dumps({"active": sorted(chosen)}, indent=2))
        st.toast(f"Active: {', '.join(chosen) or 'none'}")

st.sidebar.info(f"Assumptions\n\nTariff: {TARIFF} {CUR}/kWh  \nGrid factor: {EF} kg CO₂/kWh  \n"
                "Data is simulated; the simulator clock runs accelerated.")


@st.fragment(run_every=2)
def live(selected):
    d = load()
    if d["energy"].empty:
        st.info("Waiting for data. Start the processor and the producer.")
        return
    d["energy"]["time"] = to_local(d["energy"].ts)
    st.title(selected)
    st.caption(f"Simulated building time: {d['energy'].time.max():%a %d %b, %H:%M} · refreshes every 2 s")
    PAGES[selected](d)


live(page)
