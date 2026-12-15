# At-least-once relay with the claim transaction held until the broker ack and consumer-side deduplication

Status: accepted (generated, pending human review)

## Context

Writing to PostgreSQL and publishing to Kafka cannot be one transaction. The outbox pattern only helps if the relay keeps per-aggregate order, survives crashes between the broker ack and the sent_at update, and lets consumers drop duplicates. Holding row locks for the whole publish bounds latency, and any relay design must choose where exactly-once is enforced.

## Decision

PostgresStore claims unsent rows with SELECT ... FOR UPDATE SKIP LOCKED inside a transaction that stays open until MarkSent commits after the broker ack, so a crash mid-batch republishes the rows and concurrent relays never double-claim. KafkaPublisher uses the aggregate id as the Kafka key (per-aggregate partition ordering) and adds a stable event-id header. Delivery is therefore at-least-once; the bounded Deduplicator gives exactly-once visible effects on the consumer. Rows that fail validation or exceed the retry budget are marked dead with a cause so poison rows never block other aggregates. The relay core depends only on the Store and Publisher interfaces; pgx and franz-go adapters live in the same public package, and crashes are reproduced deterministically with a fault hook at StageClaimed/StagePublished instead of killing processes.

## Consequences

Duplicate delivery is expected and must be deduplicated by event id on the consumer. Row locks are held for the duration of a publish, so batch sizes stay modest. A single public package means pgx, franz-go and the Prometheus client are hard runtime dependencies, but the interface-based core keeps the whole test suite offline and deterministic, with the real-service crash test running only when POSTGRES_URL and KAFKA_BROKERS are set.
