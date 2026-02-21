#!/usr/bin/env bash
set -euo pipefail
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
export KAFKA_TOPIC="${KAFKA_TOPIC:-agri-sensor-data}"
export SENSOR_ID="${SENSOR_ID:-SENSOR-A1}"
java -jar agri-sensor-producer/target/agri-sensor-producer.jar
