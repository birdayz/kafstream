#!/bin/bash
# How long does it take a new machine to take over a large state? Builds the state, adds 1M orders, and
# starts again without anything local.
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
export JAVA_ARGS="${JAVA_ARGS:--Xmx8g -XX:+UseParallelGC -XX:ParallelGCThreads=4}"
T=recovery$(date +%s)
orders=target/release/orders
$orders --threads 8 gen --topic $T --records 40000000 --customers 20000000 --partitions 32
echo "== build the state"
$orders run --topic $T --output $T-r --app $T-r --until-end | grep -E '^(input|state  |memory)'
dev/java/run.sh $T $T-j $T-j 1024 1000 2>&1 | grep -E '^(input|memory)'
du -sm dev/java/build/state/$T-j | awk '{print "java local state   " $1 " MiB"}'
rm -rf dev/java/build/state/$T-j
$orders gen --topic $T --records 1000000 --customers 20000000 --partitions 32
echo "== rust, new machine, S3 latency 20/60 ms"
$orders run --topic $T --output $T-r --app $T-r --until-end --read-latency 20 --write-latency 60 --progress 2>&1
echo "== java, new machine"
dev/java/run.sh $T $T-j $T-j 1024 1000 2>&1 | grep -v SLF4J
rm -rf dev/java/build/state/$T-j
$orders drop $T-j $T-j-customers-changelog
echo "rust app and topics are kept: $T-r"
