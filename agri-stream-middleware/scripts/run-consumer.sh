#!/usr/bin/env bash
set -euo pipefail
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
export KAFKA_TOPIC="${KAFKA_TOPIC:-agri-sensor-data}"
export HUMIDITY_THRESHOLD="${HUMIDITY_THRESHOLD:-30}"
java -jar agri-irrigation-consumer/target/agri-irrigation-consumer.jar
