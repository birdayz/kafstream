#!/usr/bin/env bash
# Starts the schema registries of Redpanda and Confluent, and runs the tests in crates/schema-registry and an application
# with each of them.
# With `keep`, they go on running afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."

stop() { docker rm -f kstreams-sr-redpanda kstreams-sr-confluent >/dev/null 2>&1 || true; }
[ "${1:-}" = keep ] || trap stop EXIT
stop

docker run -d --name kstreams-sr-redpanda -p 127.0.0.1:28081:8081 -p 127.0.0.1:28082:18081 -p 127.0.0.1:28092:28092 \
    redpandadata/redpanda:v26.3.2 redpanda start --mode=dev-container --smp=1 --memory=1G \
    --schema-registry-addr=0.0.0.0:8081 --kafka-addr=internal://0.0.0.0:9092,external://0.0.0.0:28092 \
    --advertise-kafka-addr=internal://127.0.0.1:9092,external://127.0.0.1:28092 >/dev/null
for _ in $(seq 40); do curl -sf http://127.0.0.1:28081/subjects >/dev/null && break; sleep 1; done
docker run -d --name kstreams-sr-confluent --network container:kstreams-sr-redpanda \
    -e SCHEMA_REGISTRY_HOST_NAME=localhost -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:18081 \
    -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://127.0.0.1:9092 \
    -e SCHEMA_REGISTRY_KAFKASTORE_TOPIC=_confluent_schemas confluentinc/cp-schema-registry:8.1.0 >/dev/null
for _ in $(seq 60); do curl -sf http://127.0.0.1:28082/subjects >/dev/null && break; sleep 1; done

result=0
for port in 28081 28082; do
    [ $port = 28081 ] && echo "== Redpanda" || echo "== Confluent"
    SCHEMA_REGISTRY_URL=http://127.0.0.1:$port cargo test -q -p schema-registry --test registries -- --ignored || result=1
    SCHEMA_REGISTRY_URL=http://127.0.0.1:$port KAFKA_BROKERS=127.0.0.1:28092 \
        cargo test -q -p kafstream --test registry_app -- --ignored || result=1
done
exit $result
