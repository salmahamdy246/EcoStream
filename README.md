# EcoStream
Real-time energy intelligence for commercial buildings: monitor, detect waste, analyze, optimize.

**Pipeline:** Python simulator -> Kafka -> stream processor (validate, window, detect) ->
Bronze/Silver/Gold tables -> Streamlit dashboard.

## Requirements
Windows 11 + WSL2 (Ubuntu), Docker Desktop with WSL integration, Python 3.12+.

## Setup (once)
    cd ~/projects/EcoStream
    python3 -m venv .venv && source .venv/bin/activate
    pip install -r requirements.txt
    cp .env.example .env

## Run the demo
    ./scripts/start_demo.sh        # start everything
    # dashboard: http://localhost:8501   Kafka UI: http://localhost:8081
    ./scripts/stop_demo.sh         # stop

## Demo script
1. Open Executive Overview: live demand, cost, CO2, solar.
2. Wait until building time passes 18:00 (about 2 minutes).
3. Sidebar > Demo controls > "Off-hours HVAC waste" > Apply.
4. Show the alert (Overview, Waste Detection), HVAC vs weather-expected (Weather Intelligence),
   avoidable cost (Business Impact).
5. Clear the anomaly > Apply; the alert closes.

## Anomalies detected
off-hours HVAC, power spike, equipment inefficiency, solar failure, abnormal baseline.

## Assumptions
Data is simulated; the simulator clock is accelerated (1 real minute = 1 building hour).
Tariff and grid CO2 factor are assumed values in `config/energy_config.yaml`.
Estimated savings are potential, not measured.

## Troubleshooting
- "Connection refused" on 9092: Docker Desktop not running, or `docker compose up -d`.
- Port 8501/8081 busy: change the port in the run command / docker-compose.yml.
- Logs: `logs/processor.log`, `logs/producer.log`, `logs/dashboard.log`.
