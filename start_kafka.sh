#!/usr/bin/env bash
# Kafka helper for the kafka_demo project.
#
#   bash start_kafka.sh            start Kafka (run this after a reboot)
#   bash start_kafka.sh brokers    list the broker
#   bash start_kafka.sh topics     list topics
#   bash start_kafka.sh produce    type messages into the topic (terminal producer)
#   bash start_kafka.sh consume    read messages from the topic (terminal consumer)
#
# Run it from the project folder. Docker Desktop must be installed.

set -e

# Stop Git Bash from rewriting /opt/... paths into Windows paths for docker exec
export MSYS_NO_PATHCONV=1

CONTAINER="kafka"
BOOTSTRAP="localhost:9092"
TOPIC="demo-events"
BIN="/opt/kafka/bin"

start_kafka() {
    if ! docker info >/dev/null 2>&1; then
        echo "Docker is not running. Start Docker Desktop, wait until it says 'running', then run this again."
        exit 1
    fi

    echo "Starting Kafka container..."
    docker compose up -d

    echo "Waiting for the broker to accept connections..."
    for i in $(seq 1 30); do
        if docker exec "$CONTAINER" "$BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1; then
            echo "Kafka is ready on $BOOTSTRAP"
            list_brokers
            return 0
        fi
        sleep 2
    done
    echo "Kafka did not become ready. Check: docker compose logs kafka"
    exit 1
}

list_brokers() {
    echo "--- Brokers ---"
    docker exec "$CONTAINER" "$BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" | head -n 1
}

list_topics() {
    echo "--- Topics ---"
    docker exec "$CONTAINER" "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
}

produce() {
    echo "Type a message and press Enter to send it to '$TOPIC'. Press Ctrl+C to stop."
    docker exec -i "$CONTAINER" "$BIN/kafka-console-producer.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC"
}

consume() {
    echo "Reading '$TOPIC' from the beginning. Press Ctrl+C to stop."
    docker exec -i "$CONTAINER" "$BIN/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --from-beginning
}

case "${1:-start}" in
    start)    start_kafka ;;
    brokers)  list_brokers ;;
    topics)   list_topics ;;
    produce)  produce ;;
    consume)  consume ;;
    *)        echo "Usage: bash start_kafka.sh [start|brokers|topics|produce|consume]"; exit 1 ;;
esac
