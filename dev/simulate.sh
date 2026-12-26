#!/bin/sh
# Many simulated runs with new seeds, and a check that the simulation still finds the rarest known bug.
#   dev/simulate.sh [COUNT] [FIRST SEED]
set -eu
cd "$(dirname "$0")/.."
# A run that ends in the middle of a read from storage keeps its runtime, and its two open files.
ulimit -n "$(ulimit -Hn)"
count=${1:-20000}
seed=${2:-$(date +%s)}
cargo test --profile sim -p simulation --test sim --test iceberg -- --ignored
cargo run --profile sim -p simulation -- --seed "$seed" --count "$count" --threads "$(nproc)"
exec cargo run --profile sim -p simulation -- --iceberg --seed "$seed" --count "$((count / 4))" --threads "$(nproc)"
