#!/bin/sh
# Gets the source of the Java client, which is our reference (K-19), into a versioned directory. Git ignores it.
set -e
cd "$(dirname "$0")/.."
version=$(cat dev/java-version)
checkout=.reference/kafka-$version
if [ ! -d "$checkout" ]; then
    git clone -q --depth 1 --filter=blob:none --sparse -b $version https://github.com/apache/kafka.git "$checkout"
    # Next to the client: how a broker answers it.
    git -C "$checkout" sparse-checkout set clients group-coordinator transaction-coordinator server-common core/src/main storage/src/main
fi
# Never compare to a different release or silently reset a developer's checkout.
cd "$checkout"
if [ "$(git rev-parse HEAD)" != "$(git rev-parse --verify "refs/tags/$version^{commit}")" ] ||
    [ -n "$(git status --porcelain -- clients)" ] ||
    [ ! -f clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java ] ||
    [ ! -f clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java ]; then
    echo "Expected an unchanged Kafka $version client in $checkout" >&2
    exit 1
fi
echo "$version"
