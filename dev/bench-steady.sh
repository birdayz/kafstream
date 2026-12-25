#!/bin/bash
# Steady load of 50,000 orders per second on 32 partitions: latency and object storage requests, with the
# latency of S3 added (20 ms reads, 60 ms writes).
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
orders=target/release/orders
T=steady$(date +%s)
for interval in 100 1000 10000; do
  topic=$T-$interval
  echo "== checkpoint every $interval ms"
  $orders gen --topic $topic --records 4000000 --customers 100000 --partitions 32 --rate 50000 >/dev/null &
  sleep 2
  $orders run --topic $topic --output $topic-out --app $topic --emit every --interval $interval --seconds 72 \
    --read-latency 20 --write-latency 60 | grep -E '^(input|cpu|memory|state durable|checkpoint|object)' &
  sleep 10
  $orders latency --output $topic-out --seconds 50
  wait
  $orders drop $topic $topic-out
done
