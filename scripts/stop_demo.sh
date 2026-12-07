#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for name in producer processor dashboard; do
  if [ -f ".run/$name.pid" ]; then
    kill "$(cat .run/$name.pid)" 2>/dev/null || true
    rm -f ".run/$name.pid"
  fi
done
pkill -f "kafka/producer.py" 2>/dev/null || true
pkill -f "processor/main.py" 2>/dev/null || true
pkill -f "streamlit run dashboard/app.py" 2>/dev/null || true
echo "EcoStream processes stopped (Kafka containers left running)."
