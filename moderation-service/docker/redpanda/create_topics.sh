#!/bin/sh
set -eu
create_topic() {
    if ! docker compose exec -T redpanda rpk topic describe "$1" -X brokers=localhost:9092 >/dev/null 2>&1; then
        docker compose exec -T redpanda rpk topic create "$1" -p "$2" -X brokers=localhost:9092
    fi
}
create_topic "${MODERATION_TOPIC:-moderation.requests}" 3
create_topic "${MODERATION_DLQ_TOPIC:-moderation.requests.dlq}" 1
docker compose exec -T redpanda rpk topic list -X brokers=localhost:9092
