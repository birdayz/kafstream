#!/bin/bash
# Two instances of one application write to the same table. There must be no gaps or duplicates.
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
export RUST_LOG=warn,kafstream_iceberg=info
orders=target/release/orders
T=two$(date +%s)
$orders gen --topic $T --records 3000000 --customers 20000 --partitions 16 --rate 150000 &
pids=($!)
sleep 1
$orders run --topic $T --output $T-out --app $T --emit every --interval 300 --seconds 28 >/dev/null &
pids+=($!)
sleep 1
for i in 1 2; do
  $orders sink --topic $T-out --app $T-sink --iceberg shop.$T --iceberg-interval 2 --seconds 28 2>&1 |
    sed -E "s/^[^ ]+ +([A-Z]+) [^:]+: /writer $i: \1 /; s/iceberg-shop[^:]*: //" | cut -c1-150 &
  pids+=($!)
done
for pid in "${pids[@]}"; do wait "$pid"; done
$orders check-table --iceberg shop.$T --records 3000000 --customers 20000
uv run -q --with duckdb dev/iceberg-check.py shop.$T | tail -9
$orders drop $T $T-out
