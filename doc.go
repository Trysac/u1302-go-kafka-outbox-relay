// Package gokafkaoutboxrelay implements a transactional outbox relay that
// publishes PostgreSQL outbox rows to Kafka with per-aggregate ordering,
// at-least-once delivery, idempotent consumption and Prometheus metrics.
//
// The relay claims unsent rows in batches with SELECT ... FOR UPDATE SKIP
// LOCKED, publishes them with the aggregate id as the Kafka message key and
// a stable event id header, and marks rows sent only after the broker
// acknowledges. Consumers drop duplicates with the [Deduplicator], which
// yields exactly-once visible effects even across crashes mid-batch.
package gokafkaoutboxrelay
