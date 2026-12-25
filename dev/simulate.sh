#!/bin/sh
# Many simulated runs with new seeds, and a check that the simulation still finds the rarest known bug.
#   dev/simulate.sh [COUNT] [FIRST SEED]
set -eu
cd "$(dirname "$0")/.."
count=${1:-20000}
seed=${2:-$(date +%s)}
cargo test --profile sim -p simulation --test sim -- --ignored
exec cargo run --profile sim -p simulation -- --seed "$seed" --count "$count" --threads "$(nproc)"
