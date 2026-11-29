#!/usr/bin/env bash
set -euo pipefail

TOPIC="${1:-quake3-deaths}"
EXTRA_ARGS=("${@:2}")

echo "Consuming Quake 3 death events from Kafka topic '$TOPIC' (Ctrl+C to stop)..."
docker exec -i quake3-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic "$TOPIC" \
    --property print.key=true \
    --property print.timestamp=true \
    "${EXTRA_ARGS[@]}"
