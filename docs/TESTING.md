# Testing

## Tiers

**Unit (offline, deterministic).** The relay core is tested through the public
API with in-memory fakes for `Store`, `Publisher`, the pgx `DB`/`Tx` surface and
the Kafka producer, plus an injected clock and an injected wait function. These
tests live in the package's `*_test.go` files. They cover validation of blank
and oversized ids, payloads and headers, invalid rows next to valid ones,
publish failures at each stage, retry backoff, dead marking, metrics updates
and fault-injected crashes.

**Integration (env-gated).** `TestRealPostgresKafkaCrashExactlyOnce` runs the
crash scenario against real PostgreSQL and Kafka. It runs only when both
`POSTGRES_URL` and `KAFKA_BROKERS` are set and otherwise skips with a visible
warning, so the offline suite passes without any service.

## Commands

```sh
go test ./...         # offline suite
go run ./scripts/check  # full gate: gofmt, vet, coverage, docs, secret scan
POSTGRES_URL=postgres://localhost:5432/appdb KAFKA_BROKERS=localhost:9092 \
  go test -run TestRealPostgresKafkaCrashExactlyOnce .
```

## Fixtures

The integration test creates its own outbox rows, topic and aggregate ids
(unique per run) and needs no recorded external answers; every other test is
pure in-memory with injected time.
