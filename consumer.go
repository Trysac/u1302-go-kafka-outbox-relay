package gokafkaoutboxrelay

import (
	"fmt"
	"strings"
	"sync"
)

// MaxSeenCapacity is the upper bound for a [Deduplicator] capacity.
const MaxSeenCapacity = 1 << 20

// Deduplicator is a bounded, in-memory, idempotent-consumer helper that
// drops duplicate events by event id. When the capacity is reached the
// oldest recorded id is evicted (first-in, first-out).
type Deduplicator struct {
	mu       sync.Mutex
	seen     map[string]struct{}
	order    []string
	capacity int
}

// NewDeduplicator builds a deduplicator that remembers at most capacity
// distinct event ids.
func NewDeduplicator(capacity int) (*Deduplicator, error) {
	if capacity < 1 {
		return nil, &Error{Code: ErrCodeCapacity, Message: fmt.Sprintf("capacity %d must be at least 1", capacity)}
	}
	if capacity > MaxSeenCapacity {
		return nil, &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("capacity %d exceeds the maximum of %d", capacity, MaxSeenCapacity)}
	}
	return &Deduplicator{seen: make(map[string]struct{}, capacity), capacity: capacity}, nil
}

// AlreadySeen records the event id and reports whether it was already seen.
func (d *Deduplicator) AlreadySeen(eventID string) (bool, error) {
	if strings.TrimSpace(eventID) == "" {
		return false, &Error{Code: ErrCodeBlank, Message: "event id is blank"}
	}
	if len(eventID) > DefaultIDLimit {
		return false, &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("event id is %d bytes, limit is %d", len(eventID), DefaultIDLimit)}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.seen[eventID]; ok {
		return true, nil
	}
	if len(d.seen) >= d.capacity {
		oldest := d.order[0]
		d.order = d.order[1:]
		delete(d.seen, oldest)
	}
	d.seen[eventID] = struct{}{}
	d.order = append(d.order, eventID)
	return false, nil
}

// Filter returns the events whose event id has not been seen before, in
// input order, recording their ids.
func (d *Deduplicator) Filter(events []Event) ([]Event, error) {
	out := make([]Event, 0, len(events))
	for _, e := range events {
		dup, err := d.AlreadySeen(e.EventID)
		if err != nil {
			return nil, err
		}
		if !dup {
			out = append(out, e)
		}
	}
	return out, nil
}
