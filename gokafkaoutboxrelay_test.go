package gokafkaoutboxrelay_test

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

// memRow is one row of the in-memory outbox used to test the relay without
// a database.
type memRow struct {
	ev        relay.Event
	sent      bool
	dead      bool
	deadCause error
}

// memStore is an in-memory relay.Store. It claims unsent, non-dead rows
// ordered by aggregate id, creation time and row id, mirroring the
// PostgreSQL store's ordering contract.
type memStore struct {
	mu            sync.Mutex
	rows          []*memRow
	claimErr      error
	markSentErr   error
	markFailedErr error
	markDeadErr   error
}

func (s *memStore) add(ev relay.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = append(s.rows, &memRow{ev: ev})
}

func (s *memStore) Claim(_ context.Context, limit int) ([]relay.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimErr != nil {
		return nil, s.claimErr
	}
	var candidates []*memRow
	for _, r := range s.rows {
		if !r.sent && !r.dead {
			candidates = append(candidates, r)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i].ev, candidates[j].ev
		if a.AggregateID != b.AggregateID {
			return a.AggregateID < b.AggregateID
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	events := make([]relay.Event, 0, len(candidates))
	for _, r := range candidates {
		events = append(events, r.ev)
	}
	return events, nil
}

func (s *memStore) MarkSent(_ context.Context, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markSentErr != nil {
		return s.markSentErr
	}
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	for _, r := range s.rows {
		if wanted[r.ev.ID] {
			r.sent = true
		}
	}
	return nil
}

func (s *memStore) MarkFailed(_ context.Context, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markFailedErr != nil {
		return s.markFailedErr
	}
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	for _, r := range s.rows {
		if wanted[r.ev.ID] {
			r.ev.Attempts++
		}
	}
	return nil
}

func (s *memStore) MarkDead(_ context.Context, ids []string, cause error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markDeadErr != nil {
		return s.markDeadErr
	}
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	for _, r := range s.rows {
		if wanted[r.ev.ID] {
			r.dead = true
			r.deadCause = cause
		}
	}
	return nil
}

func (s *memStore) sentIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for _, r := range s.rows {
		if r.sent {
			ids = append(ids, r.ev.ID)
		}
	}
	return ids
}

func (s *memStore) deadIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for _, r := range s.rows {
		if r.dead {
			ids = append(ids, r.ev.ID)
		}
	}
	return ids
}

func (s *memStore) attempts(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.rows {
		if r.ev.ID == id {
			return r.ev.Attempts
		}
	}
	return -1
}

func (s *memStore) deadCause(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.rows {
		if r.ev.ID == id {
			return r.deadCause
		}
	}
	return nil
}

// fakePublisher records every published event; the log survives relay
// restarts, like a real broker would.
type fakePublisher struct {
	mu    sync.Mutex
	log   []relay.Event
	fail  func(events []relay.Event) error
	calls int
}

func (p *fakePublisher) Publish(_ context.Context, events []relay.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.fail != nil {
		if err := p.fail(events); err != nil {
			return err
		}
	}
	p.log = append(p.log, events...)
	return nil
}

func (p *fakePublisher) published() []relay.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]relay.Event(nil), p.log...)
}

// fakeClock returns a fixed time.
type fakeClock struct{ t time.Time }

func (c fakeClock) Now() time.Time { return c.t }

// waitRecorder replaces the relay's sleep for deterministic Run tests.
type waitRecorder struct {
	mu     sync.Mutex
	ds     []time.Duration
	onWait func(call int, d time.Duration) error
}

func (w *waitRecorder) wait(_ context.Context, d time.Duration) error {
	w.mu.Lock()
	w.ds = append(w.ds, d)
	call := len(w.ds)
	w.mu.Unlock()
	if w.onWait != nil {
		return w.onWait(call, d)
	}
	return nil
}

func (w *waitRecorder) delays() []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]time.Duration(nil), w.ds...)
}

func TestMemStoreClaimsPerAggregateOrder(t *testing.T) {
	s := &memStore{}
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	s.add(relay.Event{ID: "2", AggregateID: "a", EventID: "e2", Topic: "t", CreatedAt: base.Add(time.Second)})
	s.add(relay.Event{ID: "1", AggregateID: "a", EventID: "e1", Topic: "t", CreatedAt: base})
	s.add(relay.Event{ID: "3", AggregateID: "b", EventID: "e3", Topic: "t", CreatedAt: base})
	got, err := s.Claim(context.Background(), 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	want := []string{"1", "2", "3"}
	if len(got) != len(want) {
		t.Fatalf("claim = %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i] {
			t.Fatalf("claim order = %v, want %v", got, want)
		}
	}
	limited, err := s.Claim(context.Background(), 2)
	if err != nil {
		t.Fatalf("Claim with limit: %v", err)
	}
	if len(limited) != 2 {
		t.Fatalf("claim with limit 2 returned %d rows", len(limited))
	}
}
