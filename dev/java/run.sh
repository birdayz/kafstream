#!/bin/bash
# Kafka Streams version of the `orders` example, for comparison.
#   run.sh build
#   run.sh TOPIC OUTPUT APP CACHE_MIB COMMIT_MS
set -euo pipefail
cd "$(dirname "$0")"
IMAGE=eclipse-temurin:21-jdk
KAFKA=4.4.0

jar() { # group artifact version
  local f=build/lib/$2-$3.jar
  [ -s "$f" ] || curl -sfL -o "$f" "https://repo1.maven.org/maven2/${1//.//}/$2/$3/$2-$3.jar"
}
dep() { # versions of the dependencies come from the published build files
  curl -sf "https://repo1.maven.org/maven2/org/apache/kafka/$1/$KAFKA/$1-$KAFKA.pom" | tr -d ' \n' |
    grep -oP "<artifactId>$2</artifactId><version>\K[^<]+"
}
java() {
  docker run --rm -i --network host --user "$(id -u)" -v "$PWD:$PWD" -w "$PWD" -e KAFKA_BROKERS "$IMAGE" "$@"
}

if [ "$1" = build ]; then
  mkdir -p build/lib build/gen build/classes
  jar org.apache.kafka kafka-streams $KAFKA
  jar org.apache.kafka kafka-clients $KAFKA
  jar org.rocksdb rocksdbjni "$(dep kafka-streams rocksdbjni)"
  jar org.slf4j slf4j-api "$(dep kafka-clients slf4j-api)"
  LZ4=$(dep kafka-clients lz4-java)
  jar at.yawk.lz4 lz4-java "$LZ4" || jar org.lz4 lz4-java "$LZ4"
  JACKSON=$(dep kafka-streams jackson-databind)
  jar com.fasterxml.jackson.core jackson-databind "$JACKSON"
  jar com.fasterxml.jackson.core jackson-core "$JACKSON"
  jar com.fasterxml.jackson.core jackson-annotations "$JACKSON" || jar com.fasterxml.jackson.core jackson-annotations "${JACKSON%.*}"
  # Has to match the installed protoc.
  jar com.google.protobuf protobuf-java "4.$(protoc --version | grep -oP '[0-9]+\.[0-9.]+')"
  protoc -I ../../crates/orders/proto --java_out=build/gen shop.proto
  java javac -d build/classes -cp 'build/lib/*' src/OrderTotals.java build/gen/shop/v1/*.java
  exit
fi
mkdir -p "build/state"
java java ${JAVA_ARGS:--Xmx4g} -cp 'build/lib/*:build/classes' OrderTotals "$1" "$2" "$3" "$PWD/build/state" "$4" "$5"
