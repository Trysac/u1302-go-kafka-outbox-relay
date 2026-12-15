// Package gokafkaoutboxrelay is a small, dependency-free Go library: Transactional outbox relay from PostgreSQL to Kafka with idempotency, per-aggregate ordering, retries and Prometheus metrics
//
// The public API is every exported identifier of this root package. Functions are pure: they do
// no I/O, keep no global mutable state and report invalid input through returned errors.
package gokafkaoutboxrelay
