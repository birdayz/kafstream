#!/bin/sh
# Gets the source of the Java client, which is our reference (K-19), into .reference/kafka. Git ignores it.
set -e
version=4.1.1
cd "$(dirname "$0")/.."
if [ ! -d .reference/kafka ]; then
    git clone -q --depth 1 --filter=blob:none --sparse -b $version https://github.com/apache/kafka.git .reference/kafka
    # Next to the client: how a broker answers it.
    git -C .reference/kafka sparse-checkout set clients group-coordinator transaction-coordinator server-common core/src/main
fi
git -C .reference/kafka describe --tags
