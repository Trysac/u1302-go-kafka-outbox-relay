# go-kafka-outbox-relay

Transactional outbox relay from PostgreSQL to Kafka with idempotency,
per-aggregate ordering, retries and Prometheus metrics.

[![Go Reference](https://pkg.go.dev/badge/github.com/Trysac/u1302-go-kafka-outbox-relay.svg)](https://pkg.go.dev/github.com/Trysac/u1302-go-kafka-outbox-relay)
[![CI](https://github.com/Trysac/u1302-go-kafka-outbox-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/Trysac/u1302-go-kafka-outbox-relay/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Why

Writing to the database and publishing an event cannot be one transaction, so
services lose or duplicate events. The outbox pattern fixes this only if the
relay keeps per-aggregate order, survives crashes mid-batch and lets consumers
drop duplicates. This relay does that:

- it claims outbox rows in batches with `SELECT ... FOR UPDATE SKIP LOCKED`;
- it publishes with the aggregate id as the Kafka key and a stable `event-id`
  header;
- it marks rows sent only after the broker ack, so a crash mid-batch
  republishes them and the idempotent consumer helper drops the duplicates;
- rows that fail validation or exhaust the retry budget are marked dead and
  never block other aggregates;
- it exposes Prometheus metrics for published events, failures, lag seconds
  and batch duration.

See [docs/SECURITY.md](docs/SECURITY.md) for the threat model.

## Install

```sh
go get github.com/Trysac/u1302-go-kafka-outbox-relay
```

Runtime dependencies: [pgx v5](https://github.com/jackc/pgx),
[franz-go](https://github.com/twmb/franz-go) and
[prometheus/client_golang](https://github.com/prometheus/client_golang).

## Usage

```go
import ( gokafkaoutboxrelay "github.com/Trysac/u1302-go-kafka-outbox-relay"; "net/http"; "github.com/jackc/pgx/v5/pgxpool"; "github.com/twmb/franz-go/pkg/kgo" )
pool, _ := pgxpool.New(ctx, "postgres://localhost:5432/appdb")
store, _ := gokafkaoutboxrelay.NewPostgresStore(pool)
client, _ := kgo.NewClient(kgo.SeedBrokers("localhost:9092"))
pub, _ := gokafkaoutboxrelay.NewKafkaPublisher(client)
metrics := gokafkaoutboxrelay.NewMetrics()
http.Handle("/metrics", metrics.Handler())
rel, _ := gokafkaoutboxrelay.NewRelay(store, pub, gokafkaoutboxrelay.WithMetrics(metrics))
go func() { _ = rel.Run(ctx) }()
```

Consumers drop duplicates by the `event-id` header:

```go
dedup, _ := gokafkaoutboxrelay.NewDeduplicator(65536)
fresh, _ := dedup.Filter(events)
```

## The outbox table

`gokafkaoutboxrelay.OutboxSchema` is the DDL the store expects:

```sql
CREATE TABLE IF NOT EXISTS outbox (
    id          TEXT PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    topic       TEXT NOT NULL,
    payload     BYTEA NOT NULL,
    headers     JSONB NOT NULL DEFAULT '{}',
    attempts    INT NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at     TIMESTAMPTZ,
    dead_at     TIMESTAMPTZ,
    dead_cause  TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS outbox_event_id_key ON outbox (event_id);
CREATE INDEX IF NOT EXISTS outbox_unsent_idx
    ON outbox (aggregate_id, created_at, id)
    WHERE sent_at IS NULL AND dead_at IS NULL;
```

Write rows with `store.Insert` (a `pgx.Tx` also satisfies the `DB` interface,
so you can insert inside the same transaction as your domain change) or with
your own `INSERT` — the relay only reads the table.

## Public API

| Symbol | Purpose |
|---|---|
| `NewRelay(store, publisher, ...Option)` | Builds the relay from a `Store` and a `Publisher`. |
| `Relay.Run(ctx)` | Claims, publishes, retries and marks rows until the context is cancelled. |
| `NewPostgresStore(db)` | PostgreSQL `Store` implementation using pgx. |
| `NewKafkaPublisher(client)` | franz-go `Publisher` implementation; aggregate id as key, stable `event-id` header. |
| `NewMetrics()` / `Metrics.Handler()` | Prometheus metrics and HTTP handler for `/metrics`. |
| `NewDeduplicator(capacity)` / `Deduplicator.Filter(events)` | Bounded in-memory duplicate suppression by event id. |
| `Event.Validate()` | Rejects blank or oversized ids, payloads and headers before publish. |
| `OutboxSchema` | DDL string expected by `PostgresStore`. |

Errors: constructors return errors for invalid arguments or options;
`Event.Validate` returns an error for blank or oversized ids, payloads or
headers; `Run` returns context cancellation or store/publisher errors.

Limits: batch size defaults to 100 rows, poll interval to 500ms, max attempts
to 5, and exponential backoff to 100ms base / 30s cap. `Deduplicator` capacity
is caller-supplied and bounded.

## Configuration

| Option | Default | Meaning |
|---|---|---|
| `WithBatchSize` | 100 | rows claimed per batch |
| `WithPollInterval` | 500ms | wait after an empty batch |
| `WithMaxAttempts` | 5 | publish attempts before a row is dead |
| `WithBackoff` | 100ms, 30s | exponential retry backoff, base and cap |
| `WithMetrics` | unregistered | Prometheus metrics to update |
| `WithFaultHook` | none | crash injection for tests |

## Metrics

| Metric | Meaning |
|---|---|
| `gokafkaoutboxrelay_published_total` | events published to Kafka |
| `gokafkaoutboxrelay_publish_failures_total` | batches whose publish failed |
| `gokafkaoutboxrelay_lag_seconds` | age of the oldest event in the last published batch |
| `gokafkaoutboxrelay_batch_duration_seconds` | publish batch duration |

Serve them with `metrics.Handler()` on `/metrics`.

## How to verify

```sh
go run ./scripts/check    # gofmt, go vet, tests with coverage, docs gate, secret scan
go test ./...             # offline suite; service tests skip with a warning
```

The crash test runs against real services when they are reachable:

```sh
POSTGRES_URL=postgres://localhost:5432/appdb KAFKA_BROKERS=localhost:9092 \
    go test -run TestRealPostgresKafkaCrashExactlyOnce .
```

It kills the relay mid-batch with a fault hook, restarts it and asserts the
consumer sees every event exactly once and in per-aggregate order.

## License

MIT — see [LICENSE](LICENSE). Security notes: [docs/SECURITY.md](docs/SECURITY.md).
