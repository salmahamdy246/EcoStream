#!/usr/bin/env bash
set -e
for topic in energy_readings solar_readings weather_readings anomaly_alerts; do
  docker exec ecostream-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 \
    --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1
done
echo "--- Topics ---"
docker exec ecostream-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --list
