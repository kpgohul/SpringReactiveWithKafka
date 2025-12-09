#!/usr/bin/env bash
set -e

# Use environment variable or generate a random cluster ID
clusterId=${KAFKA_CLUSTER_ID:-$(kafka-storage.sh random-uuid)}
echo "Kafka Cluster ID: ${clusterId}"

echo "Formatting storage (if not already formatted)..."
kafka-storage.sh format -t "$clusterId" -c /kafka/config/kraft/server.properties || true

echo "Starting Kafka server..."
exec kafka-server-start.sh /kafka/config/kraft/server.properties
