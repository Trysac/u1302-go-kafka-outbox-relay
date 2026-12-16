# Architecture

## Components

All public API lives in the single Go package `gokafkaoutboxrelay`
(`github.com/Trysac/u1302-go-kafka-outbox-relay`).

| Piece | File | Role |
|---|---|---|
| `Relay` | `relay.go` | Claims batches, publishes, marks rows sent, retries with exponential backoff, moves poison rows to a dead state. |
| `Store` / `Publisher` | `gokafkaoutboxrelay.go` | Interfaces the relay depends on; the relay core is testable with in-memory fakes. |
| `PostgresStore` | `pgstore.go` | `Store` over a PostgreSQL outbox table using pgx; claims with `SELECT ... FOR UPDATE SKIP LOCKED`. |
| `KafkaPublisher` | `kafkapub.go` | `Publisher` over franz-go; aggregate id as the Kafka key, `event-id` header, waits for the broker ack. |
| `Deduplicator` | `consumer.go` | Bounded in-memory idempotent-consumer helper that drops duplicates by event id. |
| `Metrics` | `metrics.go` | Prometheus counters, lag gauge and batch-duration histogram, plus an HTTP handler for `/metrics`. |

## Decisions

- **The claim transaction spans the publish.** `PostgresStore.Claim` opens a
  transaction, selects unsent rows with `FOR UPDATE SKIP LOCKED` and keeps the
  transaction open; `MarkSent` commits it only after the broker acked. A crash
  mid-batch therefore rolls the claim back and the rows are republished after
  a restart (at-least-once), while concurrent relay instances never grab the
  same rows.
- **Exactly-once is the consumer's job.** Every message carries a stable
  `event-id` header; the bounded `Deduplicator` drops duplicates, so the
  visible effect is exactly once. This is the headline trade-off and is
  recorded in the ADR.
- **Per-aggregate order.** Rows are claimed ordered by aggregate id, creation
  time and row id, and the aggregate id is the Kafka message key, so all
  events of one aggregate land on one partition in order.
- **Poison rows die, they do not block.** Events that fail `Event.Validate`
  (blank or oversized ids, payloads or headers) or exceed `WithMaxAttempts`
  publish attempts are marked dead with a cause and skipped by later claims;
  other aggregates keep flowing.
- **Fault injection instead of process killing.** `WithFaultHook` fires at
  `StageClaimed` or `StagePublished`. Failing at `StagePublished` reproduces a
  crash between the broker ack and the `sent_at` update, which is how the
  crash test proves the exactly-once property deterministically — with
  in-memory fakes by default and with real PostgreSQL and Kafka when
  `POSTGRES_URL` and `KAFKA_BROKERS` are set.
- **One package, real dependencies.** pgx, franz-go and the Prometheus client
  are runtime dependencies of the package itself; the relay core only sees the
  `Store` and `Publisher` interfaces, so the offline tests inject fakes, a
  clock and a wait function and never touch a network.

## Threat model

See [SECURITY.md](SECURITY.md). The relay only reads `topic`, `aggregate_id`,
`event_id`, `payload` and `headers` from the outbox table and enforces size
limits (`Event.Validate`) before publishing; error messages never include
payload contents and cap any echoed input at 200 characters. The table name is
validated as a plain SQL identifier before it is interpolated into SQL, and
all other values are bound parameters.
