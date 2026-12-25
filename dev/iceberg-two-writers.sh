#!/bin/bash
# Two applications write the same topic to the same Iceberg table at the same time, which can happen for
# a moment when an instance hangs and another one takes over. There must be no duplicates.
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
export RUST_LOG=warn,kstreams_iceberg=info
orders=target/release/orders
T=two$(date +%s)
$orders gen --topic $T --records 3000000 --customers 20000 --partitions 16 --rate 150000 &
sleep 1
$orders run --topic $T --output $T-out --app $T --emit every --interval 300 --seconds 28 >/dev/null &
sleep 1
for i in 1 2; do
  $orders sink --topic $T-out --app $T-sink$i --iceberg shop.$T --iceberg-interval 2 --seconds 28 2>&1 |
    sed -E "s/^[^ ]+ +([A-Z]+) [^:]+: /writer $i: \1 /; s/iceberg-shop[^:]*: //" | cut -c1-150 &
done
wait
uv run -q --with 'duckdb==1.4.*' dev/iceberg-check.py shop.$T | tail -9
$orders drop $T $T-out
