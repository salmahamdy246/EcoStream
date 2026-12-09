# EcoStream
Real-time energy intelligence for commercial buildings: monitor, detect waste, analyze, optimize.

## What it does
EcoStream watches every meter in a building, detects abnormal energy use as it happens, explains it in plain language, and prices the waste in cost (EGP) and CO2.

**Pipeline:** Python simulator -> Kafka -> stream processor (validate, window, detect) ->
Bronze/Silver/Gold tables -> alerts and Streamlit dashboard.

## Quick start
Requirements: Docker Desktop (running), Python 3.12+, and a Linux shell
(Windows 11 users: WSL2 Ubuntu with Docker Desktop WSL integration).

    git clone https://github.com/salmahamdy246/EcoStream.git
    cd EcoStream
    python3 -m venv .venv && source .venv/bin/activate
    pip install -r requirements.txt
    cp .env.example .env
    chmod +x scripts/*.sh kafka/*.sh
    ./scripts/start_demo.sh

When it finishes, open the dashboard on your own machine at http://localhost:8501
(Kafka UI: http://localhost:8081). Stop everything with `./scripts/stop_demo.sh`.

## Demo script 
1. Open Executive Overview: live demand, cost, CO2, solar.
2. Wait until building time passes 18:00 (about 2 minutes), or start later with
   `START_HOUR=19 ./scripts/start_demo.sh`.
3. Sidebar > Demo controls > "Off-hours HVAC waste" > Apply.
4. Within about 10 seconds an alert appears with its reason. Then show:
   Waste Detection (reason, kWh, cost), Weather Intelligence (HVAC vs expected),
   Business Impact (avoidable cost and CO2).
5. Clear the anomaly > Apply; the alert closes.

## Detection rules
Each rule is explainable and each alert says why it fired.

| Rule | What it checks | Threshold |
|---|---|---|
| Off-hours HVAC | HVAC power while the building is closed (08:00-18:00 open) | Above 25 kW (normal is about 12 kW) |
| Power spike | One reading far above the recent average | More than 1.5x the rolling mean and z-score above 4 |
| Abnormal baseline | A zone using more than expected for the period | Above 1.25x expected (Elevators 1.8x) |
| Equipment inefficiency | HVAC using more than the weather explains | Smoothed actual/expected ratio above 1.12 |
| Solar failure | Solar output far below the clear-sky curve | Below 40% of expected output |

An alert opens after 3 consecutive abnormal readings (spikes after 1) and closes after
5 normal ones, so a single noisy reading does not raise an alarm. Thresholds are in
`config/anomaly_config.yaml`. They are tuned to the simulated building and would be
tuned per building with real meters.

## Project structure
    config/          tariff, CO2 factor, thresholds, anomaly switch file
    data-generator/  simulator.py (simulated meters), anomaly_ctl.py
    kafka/           producer.py, create_topics.sh
    processor/       main.py (pipeline), detectors.py (rules), aggregator.py (Gold), storage.py
    dashboard/       app.py (Streamlit, 6 pages)
    scripts/         start_demo.sh, stop_demo.sh
    docs/            screenshots

To add a rule: add a block in `processor/detectors.py`, its thresholds in
`config/anomaly_config.yaml`, and a display name in `dashboard/app.py`.

## Data layers
- **Bronze:** raw Kafka messages (duplicate-safe, keyed by topic/partition/offset).
- **Silver:** validated readings with cost added. Invalid records go to `rejected_events`.
- **Gold:** 15-minute zone and facility summaries (energy, peak demand, cost, CO2, solar share).

Inspect the database with `python processor/peek.py`.

## Assumptions and limitations
- Data is simulated; the simulator clock is accelerated (1 real minute = 1 building hour).
- Tariff (2.79 EGP/kWh, Egypt commercial top tier, 2026) and grid factor (0.447 kg CO2/kWh)
  are assumed values in `config/energy_config.yaml`; verify before real use.
- Estimated savings are potential savings, not measured savings.
- The processor is Python, built with the same stages Flink would run. It has been tested
  with 4 simulated meters and has not been load-tested.

## Roadmap
Real smart-meter integration, Flink and Spark on an Iceberg lakehouse, time-of-use tariffs,
forecasting, and a pilot in one real building.

## Troubleshooting
- "Connection refused" on port 9092: start Docker Desktop, then `docker compose up -d`.
- Port 8501 or 8081 busy: change the port in the run command or `docker-compose.yml`.
- Permission denied on scripts: `chmod +x scripts/*.sh kafka/*.sh`.
- Logs: `logs/processor.log`, `logs/producer.log`, `logs/dashboard.log`.
