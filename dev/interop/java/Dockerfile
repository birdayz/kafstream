# The other side of tests/interop.rs: the Java client of Apache Kafka, and its command line tools.
FROM apache/kafka:4.4.0 AS kafka

FROM eclipse-temurin:21-jdk
COPY --from=kafka /opt/kafka/libs /libs
COPY Interop.java /app/
RUN javac -cp '/libs/*' -d /app /app/Interop.java
ENTRYPOINT ["java", "-XX:TieredStopAtLevel=1", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", "/libs/*:/app"]
