# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f video/Dockerfile .
# The contracts jar and the messaging library are built first (ADR-0041).
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY contracts/proto contracts/proto
COPY contracts/java contracts/java
COPY libs/java/messaging libs/java/messaging
COPY video video
RUN --mount=type=cache,target=/root/.m2 \
    (cd contracts/java && ./mvnw -B -q install -DskipTests) \
 && (cd libs/java/messaging && ./mvnw -B -q install -DskipTests) \
 && (cd video && ./mvnw -B -q package -DskipTests)

FROM eclipse-temurin:25-jre
# The base image already has a "video" group, so the user is named "app".
RUN useradd --system --no-create-home app
COPY --from=build /src/video/target/video.jar /app/video.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/video.jar"]
