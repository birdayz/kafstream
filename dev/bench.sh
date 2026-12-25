#!/bin/bash
# One run over an existing topic, from an empty state:
#   bench.sh rust TOPIC [more arguments for `orders run`]
#   bench.sh java TOPIC CACHE_MIB
set -euo pipefail
cd "$(dirname "$0")/.."
. dev/env.sh
kind=$1 topic=$2
shift 2
app=$topic-$kind-$(date +%s)
echo "== $kind $topic $*"
if [ "$kind" = rust ]; then
  target/release/orders run --topic "$topic" --output "$app-out" --app "$app" --until-end "$@"
  target/release/orders drop "$app-out"
else
  dev/java/run.sh "$topic" "$app-out" "$app" "$1" 1000 2>&1 | grep -v SLF4J
  du -sm "dev/java/build/state/$app" | awk '{print "local state        " $1 " MiB"}'
  rm -rf "dev/java/build/state/$app"
  target/release/orders drop "$app-out" "$app-customers-changelog"
fi
