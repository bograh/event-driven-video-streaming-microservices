# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f media-processing/Dockerfile .
# One image holds both binaries and ffmpeg (ADR-0105); each container picks its command.
FROM golang:1.26-trixie AS build
WORKDIR /src
COPY contracts/go contracts/go
COPY libs/go/messaging libs/go/messaging
COPY media-processing media-processing
WORKDIR /src/media-processing
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/transcoder ./cmd/transcoder \
 && CGO_ENABLED=0 go build -trimpath -o /out/thumbnailer ./cmd/thumbnailer

FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --no-create-home app
COPY --from=build /out/transcoder /out/thumbnailer /usr/local/bin/
USER app
ENV WORK_DIR=/tmp
EXPOSE 8080
CMD ["transcoder"]
