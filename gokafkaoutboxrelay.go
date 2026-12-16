package gokafkaoutboxrelay

import "context"

// Store is the outbox persistence contract. Implementations must order
// claimed rows by aggregate id, then creation time, then row id, so that
// per-aggregate order is preserved, and must never return rows that are
// already sent or dead.
type Store interface {
	// Claim returns up to limit unsent, non-dead rows. While a claim is in
	// progress, MarkSent, MarkFailed or MarkDead finishes it.
	Claim(ctx context.Context, limit int) ([]Event, error)
	// MarkSent records that the given rows were published and acknowledged.
	MarkSent(ctx context.Context, ids []string) error
	// MarkFailed records one failed publish attempt for the given rows.
	MarkFailed(ctx context.Context, ids []string) error
	// MarkDead moves the given rows to a terminal dead state with a cause.
	MarkDead(ctx context.Context, ids []string, cause error) error
}

// Publisher delivers events and returns only after the broker acknowledges
// them.
type Publisher interface {
	Publish(ctx context.Context, events []Event) error
}
