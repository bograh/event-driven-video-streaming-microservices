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
| Identity (`--apps`) | no host port; reached through the gateway under `http://localhost:8081/auth` (ADR-0119) | seeded admin `admin@example.com` / `admin-password-local`; gateway client secret `dev-gateway-secret`; signing key `identity/dev-signing-key.pem`. All dev-only |
| Gateway (`--apps`) | `http://localhost:8081` | the only application port on the host (ADR-0017); sign in at `/login` (browser) or with the device flow (`cli` client, see `identity/README.md`); dev profile: `/dev/player?video={id}` |

## Commands

```bash
./up.sh                                   # start + provision topics and buckets (infrastructure only)
./up.sh --apps                            # also build and start identity, video, transcoder, thumbnailer, gateway (ADR-0108)
./smoke-test.sh [component...]            # postgres kafka seaweedfs redis mailpit lgtm kafbat
docker compose -f compose.yaml --profile apps down -v    # stop everything and delete data
```

The application services carry the `apps` profile, so a plain `up.sh` leaves them stopped. You can then
run one of them from the IDE without a container competing for its consumer group. Identity, Video,
transcoder and thumbnailer publish no host ports: reach them through the gateway.

## Adding a topic

Add a line to `kafka/topics.conf` (`<name> <partitions> <configs|->`), then run
`docker compose -f compose.yaml run --rm kafka-init`. If the topic carries Protobuf, also map it in
`kafbat/config.yml` under `protobufMessageNameByTopic`.
