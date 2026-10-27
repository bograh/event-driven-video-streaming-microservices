# Local stack

All ports are bound to `127.0.0.1`. Credentials are for local development only.

| Component | Address | Credentials / notes |
|---|---|---|
| PostgreSQL 18 | `localhost:15432` (host), `postgres:5432` (containers) | admin `postgres`/`postgres`; per service: user = password = db = `identity`, `video`, `media`, `engagement`, `notification`, `analytics` |
| Kafka 4.4 (KRaft) | `localhost:29092` (host), `kafka:9092` (containers) | topics only from `kafka/topics.conf`; auto-create disabled |
| SeaweedFS S3 | `http://localhost:8333` | `devaccesskey`/`devsecretkey`, region `us-east-1`, path-style; buckets `uploads`, `media` |
| Redis 8 | `localhost:6380` (host), `redis:6379` (containers) | host port is 6380 because 6379 is commonly taken by a local Redis |
| Mailpit | SMTP `localhost:2525` (host), `mailpit:1025` (containers); UI `http://localhost:8025` | host SMTP port is 2525 because 1025 can collide with a Windows ephemeral port |
| Grafana LGTM | UI `http://localhost:3000`, OTLP `localhost:14317` (gRPC) / `14318` (HTTP) on the host, `lgtm:4317` / `lgtm:4318` in containers | `admin`/`admin` |
| Kafbat UI | `http://localhost:18080` | decodes Protobuf from `contracts/proto` |

## Commands

```bash
./up.sh                                   # start + provision topics and buckets
./smoke-test.sh [component...]            # postgres kafka seaweedfs redis mailpit lgtm kafbat
docker compose -f compose.yaml down -v    # stop and delete data
```

## Adding a topic

Add a line to `kafka/topics.conf` (`<name> <partitions> <configs|->`), then run
`docker compose -f compose.yaml run --rm kafka-init`. If the topic carries Protobuf, also map it in
`kafbat/config.yml` under `protobufMessageNameByTopic`.
