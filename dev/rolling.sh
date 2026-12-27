#!/usr/bin/env bash
# Restarts three real Kafka brokers one after the other while the application runs, and checks its output. Prints how
# often a task has restarted: a leader that moves is no reason for that (K-8). Needs nothing but docker and a release build.
#   dev/rolling.sh [path of the orders binary]
set -euo pipefail
cd "$(dirname "$0")/.."
orders=${1:-target/release/orders}
image=apache/kafka:4.1.1
. dev/env.sh
export KAFKA_BROKERS=127.0.0.1:29091,127.0.0.1:29092,127.0.0.1:29093
name=rolling-$(date +%s)
log=$(mktemp)

stop() {
    kill "${app:-}" 2>/dev/null || true
    docker rm -f kstreams-roll-1 kstreams-roll-2 kstreams-roll-3 >/dev/null 2>&1 || true
}
trap stop EXIT
stop

docker compose -f dev/compose.yaml up -d s3 buckets >/dev/null 2>&1
for i in 1 2 3; do
    docker run -d --name kstreams-roll-$i --network host \
        -e CLUSTER_ID=5L6g3nShT-eMCtK--X86sw \
        -e KAFKA_NODE_ID=$i -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS=PLAINTEXT://127.0.0.1:2909$i,CONTROLLER://127.0.0.1:2919$i \
        -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:2909$i \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:29191,2@127.0.0.1:29192,3@127.0.0.1:29193 \
        -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 -e KAFKA_MIN_INSYNC_REPLICAS=2 \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
        $image >/dev/null
done
sleep 15
# With one replica, no leader could move.
for topic in in out; do
    docker exec kstreams-roll-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:29091 \
        --create --topic $name-$topic --partitions 16 --replication-factor 3 >/dev/null
done

$orders gen --topic $name-in --partitions 16 --records 6000000 --customers 20000 --rate 50000 >/dev/null 2>&1 &
gen=$!
sleep 3
RUST_LOG=kstreams=info $orders run --topic $name-in --output $name-out --app $name --interval 2000 >"$log" 2>&1 &
app=$!
sleep 10
for i in 1 2 3 1 2 3; do
    echo "broker $i restarts"
    docker restart -t 20 kstreams-roll-$i >/dev/null
    sleep 10
done
wait $gen || echo "the generator has failed"
sleep 10
echo "restarts of tasks: $(grep -c 'restarting after' "$log" || true)"
grep 'restarting after' "$log" | sed 's/.*restarting after/  after/' | sort | uniq -c || true
kill -INT $app
wait $app || true
$orders check --topic $name-in --output $name-out --records 6000000 --customers 20000
