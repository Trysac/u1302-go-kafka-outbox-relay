# Project record

## Objective

Transactional outbox relay from PostgreSQL to Kafka with idempotency, per-aggregate ordering, retries and Prometheus metrics.

## Scope

- Claim outbox rows in batches with `SELECT ... FOR UPDATE SKIP LOCKED`.
- Publish each event to Kafka with the aggregate id as the Kafka key and a stable `event-id` header.
- Mark rows sent only after the broker ack, so crashes mid-batch republish rows and consumers can drop duplicates.
- Provide a bounded in-memory `Deduplicator` that filters duplicate event ids for consumers.
- Retry publish failures with exponential backoff and move rows that exceed the max-attempts budget to a dead state.
- Keep poison rows from blocking other aggregates.
- Expose Prometheus metrics for published events, publish failures, lag seconds and batch duration through `Metrics.Handler()` on `/metrics`.
- Ship the crash scenario as a deterministic test with in-memory fakes, runnable against real PostgreSQL and Kafka when `POSTGRES_URL` and `KAFKA_BROKERS` are set.
- Depend only on pgx v5, franz-go and prometheus/client_golang at runtime.

## Out of scope

- Broker-level exactly-once delivery. The relay is at-least-once after a crash between broker ack and `sent_at` update; visible exactly-once is done by the consumer helper or the consumer's own deduplication.
- Kafka topic or schema management.
- Stores or publishers other than the shipped PostgreSQL `PostgresStore` and Kafka `KafkaPublisher` implementations.
- A hosted service, UI or operational control plane.
- Encryption, authentication or authorization for PostgreSQL, Kafka or the `/metrics` endpoint; those are configured and protected by the caller.

## Timeline

| Date | Event |
|---|---|
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric | Value |
|---|---|
| Tokens (input / output) | 2307321 / 166916 |
| Hours (human) | pending measurement |
| Cost (USD) | 1.9702 |

## Factory run u1302 (measured from API usage)

| Date (UTC) | Phase | Model | Batch | Input | Output | Cache write | Cache read | Cost (USD) |
|---|---|---|---|---|---|---|---|---|
| 2026-12-15 | generation | glm-5.3 | yes | 4028 | 98226 | 0 | 0 | 0.4378 |
| 2026-12-15 | fix-1 | glm-5.3 | no | 394993 | 48535 | 0 | 1160128 | 1.0682 |
| 2026-12-15 | fix-1 | glm-5.3 | no | 134615 | 7324 | 0 | 376064 | 0.3185 |
| 2026-12-15 | fix-2 | glm-5.3 | no | 52819 | 2542 | 0 | 179456 | 0.1318 |
| 2026-12-15 | docs | deepseek-v4.1-flash-1017 | no | 5218 | 10289 | 0 | 0 | 0.0139 |

Total: $1.9702. Prices: huawei line, as measured by its adapter. Providers serve the current version of each model id, so the date tells which version answered; versions, launch stages and price sources per line are in the factory's model register (docs/MODELS.md).

### Run summary

| Field | Value |
|---|---|
| Configuration | config-2 |
| Generation model | glm-5.3 |
| Generation effort | low |
| Fix rounds | 2 |
| Elapsed (queue to ready) | 172.6 min |

| Round | Gate results |
|---|---|
| 0 | format ok, vet failed, format ok, vet failed |
| 1 | format ok, vet failed, format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities failed |
| 2 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities ok, osv ok, format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities ok, osv ok |
