# Security notes

## Threat model

`github.com/Trysac/u1302-go-kafka-outbox-relay` is a Go library with runtime
dependencies on pgx, franz-go and prometheus/client_golang. It reads outbox
rows from PostgreSQL, publishes to Kafka and serves metrics through
`Metrics.Handler()`.

### Defended

- **SQL injection through the table name.** `PostgresStore` validates the
table name as a plain SQL identifier before interpolating it into SQL; all
other values are bound parameters.
- **Malformed event data.** `Event.Validate` rejects blank or oversized ids,
payloads and headers before publish. The relay adds no second size limit.
- **Payload leakage in errors.** Validation and publish errors never include
payload contents and cap any echoed input at 200 characters.
- **Unbounded poison-row retries.** Rows that exceed `WithMaxAttempts`, or fail
validation, are marked dead with a cause and skipped by later claims.
- **Supply chain drift.** The module constrains pgx to `>=5,<6`, franz-go to
`>=1.15,<2` and prometheus/client_golang to `>=1.18,<2`; `go.sum` is verified
by the Go toolchain. CI runs `govulncheck`, `gitleaks` and pinned GitHub
Actions with minimal permissions.
- **Committed secrets.** `gitleaks` runs in the local gates and in CI, and
`.env` files are git-ignored.

### Not defended

- **Exactly-once broker delivery.** The relay is at-least-once. A crash after
the broker ack and before `MarkSent` republishes the batch. Consumers must drop
duplicates by the `event-id` header, using `Deduplicator` or their own store.
- **Deduplicator persistence and eviction.** `Deduplicator` is bounded and
in-memory; it does not survive process restart and can evict old event ids.
- **Database and Kafka authentication, authorization and transport security.**
Those are configured by the caller through pgx and franz-go; the relay does not
add credentials, TLS policy or access control.
- **Metrics endpoint exposure.** `Metrics.Handler()` serves `/metrics` without
authentication; the caller must protect the endpoint.
- **Payload confidentiality.** The relay does not encrypt payloads or headers;
Kafka receives them as stored in the outbox row.
- **Hostile code in the same process.** The library does not sandbox callers or
dependencies.

## Publishing

Releases are git tags served through the Go module proxy and checksum database. No registry token is stored in the repository.

To report a vulnerability, use the repository's private security advisory channel.
