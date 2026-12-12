# Event-Driven Video Streaming Microservices

A video streaming backend built as event-driven microservices on Apache Kafka, made as a learning and portfolio project for developers who want to see event-driven patterns at work in a running system.

## What it can do

* Upload a video through a single gateway at `http://localhost:8081`
* Transcode uploads to an HLS (fMP4) bitrate ladder and generate a thumbnail, asynchronously over Kafka
* Track each video's status from upload to `READY`, or to `FAILED` with a reason such as `INVALID_INPUT`
* Stream playlists, segments and thumbnails through the gateway, with range and cache headers
* Delete a video and clean up every stored file for it
* Sign users up and in with OAuth2/OIDC: browser sessions at `/login`, or the device flow for CLI clients
* Let users delete their own account
* Show traces, metrics and logs in Grafana, and decode Kafka events in Kafbat UI

## Learn more

* Architecture: [`docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md`](docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md)
* Decisions: [`docs/adr/`](docs/adr/README.md)
* Ports and credentials of the local stack: [`deploy/compose/README.md`](deploy/compose/README.md)

## Requirements

| Tool | Version | Needed for |
|---|---|---|
| Java | 25 | the Java services |
| Go | 1.26 or later | media processing |
| Docker Compose | v2 | the local stack |
| buf | 1.75.0 | the Protobuf contracts |
| protoc-gen-go | v1.36.12 | the Protobuf contracts |
| curl, jq, ffmpeg | any | the end-to-end test |

## Install and run

```bash
scripts/check-toolchain.sh          # check the tools in the table above
deploy/compose/up.sh                # start the local stack (infrastructure only)
deploy/compose/smoke-test.sh        # verify every component
contracts/check.sh                  # lint/breaking/generate the Protobuf contracts
deploy/compose/up.sh --apps         # also build and start the services; the gateway is http://localhost:8081
tests/e2e/pipeline.sh               # upload → READY → playback → delete, through the gateway
```
