# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Added a PostgreSQL-to-Kafka transactional outbox relay: batches claimed with `FOR UPDATE SKIP LOCKED`, aggregate id as the Kafka key, stable `event-id` header, idempotent consumer deduplication, exponential-backoff retries with a dead state for poison rows, and Prometheus metrics (published total, failures, lag seconds, batch duration) served on `/metrics`.
- Initial project structure from the factory utility template.
