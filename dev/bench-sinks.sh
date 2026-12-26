#!/bin/bash
# Time from an order until its result can be seen in a topic, in Postgres and in an Iceberg table: 50,000 orders
# per second on 32 partitions, one row per order, and 60 ms more for each write to S3.
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
orders=target/release/orders
pg=postgres://postgres:postgres@127.0.0.1:15432/postgres
dev/slow-s3.py 19005 60 &
proxy=$!
trap 'kill $proxy' EXIT
sleep 1
curl -s -X POST http://127.0.0.1:18181/management/v1/warehouse -H 'Content-Type: application/json' -d '{
  "warehouse-name": "slow",
  "storage-profile": {"type": "s3", "bucket": "warehouse", "key-prefix": "slow",
    "endpoint": "http://127.0.0.1:19005", "sts-endpoint": "http://127.0.0.1:19000",
    "region": "us-east-1", "path-style-access": true, "flavor": "s3-compat", "sts-enabled": true},
  "storage-credential": {"type": "s3", "credential-type": "access-key",
    "access-key-id": "kstreams", "secret-access-key": "kstreams-secret"}}' >/dev/null
export ICEBERG_WAREHOUSE=slow
for interval in 250 1000; do
  for sink in topic postgres iceberg; do
    name=sinks$(date +%s)
    case $sink in
      topic) run=() seen=(--output "$name-out") ;;
      postgres) run=(--postgres "$pg" --postgres-table "$name") seen=(--app "$name" "${run[@]}") ;;
      iceberg) run=(--iceberg "test.$name" --iceberg-interval 1) seen=(--app "$name" --iceberg "test.$name") ;;
    esac
    echo "== $sink, checkpoint every $interval ms, load $(cut -d' ' -f1 /proc/loadavg)"
    $orders gen --topic $name --records 3000000 --customers 100000 --partitions 32 --rate 50000 >/dev/null &
    gen=$!
    sleep 2
    $orders run --topic $name --output $name-out --app $name --emit every --interval $interval --seconds 55 \
      --read-latency 20 --write-latency 60 "${run[@]}" | grep -E '^(input|cpu)' &
    app=$!
    sleep 15
    status=0
    $orders latency --seconds 30 "${seen[@]}" || status=$?
    wait "$gen" || status=$?
    wait "$app" || status=$?
    $orders drop $name $name-out
    if ((status)); then exit "$status"; fi
  done
done
