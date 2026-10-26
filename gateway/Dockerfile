# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f gateway/Dockerfile .
# The gateway uses neither the contracts nor the messaging library, so only gateway/ is copied.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY gateway gateway
RUN --mount=type=cache,target=/root/.m2 \
    cd gateway && ./mvnw -B -q package -DskipTests

FROM eclipse-temurin:25-jre
RUN useradd --system --no-create-home app
COPY --from=build /src/gateway/target/gateway.jar /app/gateway.jar
USER app
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/gateway.jar"]
