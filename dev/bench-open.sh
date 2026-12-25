#!/bin/bash
# What does it cost to take over a large state (17.3M keys)? S3 latency is added: 20 ms per read, 60 ms per
# write. Each case starts a new instance and gives it 1M orders that no case before had.
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
orders=target/release/orders
T=open$(date +%s)
n=100
gen() { # customers
  n=$((n + 1))
  $orders gen --topic $T --records 1000000 --first ${n}000000 --customers "$1" --partitions 32 >/dev/null
}
run() { # name, arguments
  echo "== $1"
  shift
  $orders run --topic $T --output $T-out --app $T --read-latency 20 --write-latency 60 "$@" |
    grep -E '^(input|cpu|memory|state  |task start|object)'
}
$orders --threads 8 gen --topic $T --records 40000000 --customers 20000000 --partitions 32
run "build" --until-end
run "open only, right after the build" --preload 0 --seconds 90
run "open only, compacted" --preload 0 --seconds 10
gen 20000000 && run "lazy, orders from all 20M customers" --preload 0 --until-end
gen 200000 && run "lazy, orders from 200k active customers" --preload 0 --until-end
gen 20000000 && run "preload everything, orders from all customers" --until-end
gen 200000 && run "preload everything, orders from 200k active customers" --until-end
gen 20000000 && run "preload 100k per task, orders from all customers" --cached 100000 --preload 100000 --until-end
$orders drop $T $T-out
echo finished
