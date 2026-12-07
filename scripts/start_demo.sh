#!/usr/bin/env bash
# Usage: ./scripts/start_demo.sh            (clean demo, building clock starts 16:00)
#        START_HOUR=9 ./scripts/start_demo.sh
set -u
cd "$(dirname "$0")/.."
START_HOUR="${START_HOUR:-16}"
mkdir -p logs .run
source .venv/bin/activate

./scripts/stop_demo.sh >/dev/null
sleep 1

echo "1/5 Starting Kafka..."
if ! docker info >/dev/null 2>&1; then
  echo "Docker is not running. Start Docker Desktop and try again."; exit 1
fi
docker compose up -d >/dev/null
for i in $(seq 1 60); do
  if docker exec ecostream-kafka /opt/kafka/bin/kafka-topics.sh \
       --bootstrap-server kafka:29092 --list >/dev/null 2>&1; then break; fi
  sleep 2
  if [ "$i" = "60" ]; then echo "Kafka did not become ready. Run: docker compose logs kafka"; exit 1; fi
done

echo "2/5 Creating topics..."
./kafka/create_topics.sh >/dev/null

echo "3/5 Resetting demo state..."
echo '{"active": []}' > config/anomaly_control.json

echo "4/5 Starting processor..."
setsid nohup python processor/main.py --reset > logs/processor.log 2>&1 &
echo $! > .run/processor.pid
for i in $(seq 1 30); do
  grep -q "processor ready" logs/processor.log 2>/dev/null && break
  sleep 1
done
sleep 8    # let the consumer finish joining its group before data flows

echo "5/5 Starting producer (building clock starts at ${START_HOUR}:00) and dashboard..."
setsid nohup python kafka/producer.py --start-hour "$START_HOUR" > logs/producer.log 2>&1 &
echo $! > .run/producer.pid
setsid nohup streamlit run dashboard/app.py --server.headless true > logs/dashboard.log 2>&1 &
echo $! > .run/dashboard.pid

sleep 5
echo
echo "EcoStream is running."
echo "  Dashboard:  http://localhost:8501"
echo "  Kafka UI:   http://localhost:8081"
echo "  Logs:       tail -f logs/processor.log   (alerts appear here)"
echo "  Stop:       ./scripts/stop_demo.sh"
