# Event-Driven Video Streaming Microservices

A learning project: a video streaming backend built as event-driven microservices on Apache Kafka.

* Architecture: [`docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md`](docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md)
* Decisions: [`docs/adr/`](docs/adr/README.md)

## Quickstart

```bash
scripts/check-toolchain.sh          # Java 25, Go 1.26+, Docker Compose, buf, protoc-gen-go
deploy/compose/up.sh                # start the local stack (infrastructure only)
deploy/compose/smoke-test.sh        # verify every component
contracts/check.sh                  # lint/breaking/generate the Protobuf contracts
deploy/compose/up.sh --apps         # also build and start the services; the gateway is http://localhost:8081
tests/e2e/pipeline.sh               # upload → READY → playback → delete, through the gateway
```

See [`deploy/compose/README.md`](deploy/compose/README.md) for ports and credentials.
