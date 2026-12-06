# syntax=docker/dockerfile:1

FROM maven:3.9-eclipse-temurin-25 AS builder
WORKDIR /workspace

# Install the local spring-kafka-starter modules into the container's Maven repository
COPY pom.xml ./
COPY spring-kafka-core/pom.xml spring-kafka-core/
COPY spring-kafka-producer/pom.xml spring-kafka-producer/
COPY spring-kafka-consumer/pom.xml spring-kafka-consumer/
COPY spring-kafka-autoconfigure/pom.xml spring-kafka-autoconfigure/
COPY spring-kafka-starter/pom.xml spring-kafka-starter/

COPY spring-kafka-core/src spring-kafka-core/src
COPY spring-kafka-producer/src spring-kafka-producer/src
COPY spring-kafka-consumer/src spring-kafka-consumer/src
COPY spring-kafka-autoconfigure/src spring-kafka-autoconfigure/src
COPY spring-kafka-starter/src spring-kafka-starter/src

RUN mvn -B -DskipTests install

# Build producer-service
COPY examples/producer-service/pom.xml examples/producer-service/
COPY examples/producer-service/src examples/producer-service/src

RUN mvn -B -f examples/producer-service/pom.xml -DskipTests package

FROM eclipse-temurin:25-jre
WORKDIR /app

RUN groupadd --system appgroup && useradd --system --gid appgroup appuser

COPY --from=builder /workspace/examples/producer-service/target/producer-service-*.jar app.jar

USER appuser
EXPOSE 8081

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
