# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f identity/Dockerfile .
# The contracts jar and the messaging library are built first (ADR-0041).
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY contracts/proto contracts/proto
COPY contracts/java contracts/java
COPY libs/java/messaging libs/java/messaging
COPY identity identity
RUN --mount=type=cache,target=/root/.m2 \
    (cd contracts/java && ./mvnw -B -q install -DskipTests) \
 && (cd libs/java/messaging && ./mvnw -B -q install -DskipTests) \
 && (cd identity && ./mvnw -B -q package -DskipTests)

FROM eclipse-temurin:25-jre
RUN useradd --system --no-create-home app
COPY --from=build /src/identity/target/identity.jar /app/identity.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/identity.jar"]
