# Local Kafka Connect worker that matches the managed runtime: Apache Kafka 3.9 on Java 17
# (the stock apache/kafka image runs Java 21).
FROM apache/kafka:3.9.0 AS kafka

FROM mcr.microsoft.com/openjdk/jdk:17-ubuntu
COPY --from=kafka /opt/kafka /opt/kafka
ENV PATH=/opt/kafka/bin:$PATH
WORKDIR /opt/kafka
