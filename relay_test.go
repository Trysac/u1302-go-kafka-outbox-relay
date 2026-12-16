package gokafkaoutboxrelay_test

import (
	"context"
	"errors"
	"testing"
	"time"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

func mustRelay(t *testing.T, store relay.Store, pub relay.Publisher, opts ...relay.Option) *relay.Relay {
	t.Helper()
	r, err := relay.NewRelay(store, pub, opts...)
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	return r
}

func relayErrorCode(t *testing.T, err error) string {
	t.Helper()
	var e *relay.Error
	if !errors.As(err, &e) {
		t.Fatalf("error %v is not *relay.Error", err)
	}
	return e.Code
}

func TestNewRelayValidation(t *testing.T) {
	store := &memStore{}
	pub := &fakePublisher{}
	tests := []struct {
		name string
		opts []relay.Option
		code string
	}{
		{"batch size zero", []relay.Option{relay.WithBatchSize(0)}, relay.ErrCodeInvalid},
		{"max attempts zero", []relay.Option{relay.WithMaxAttempts(0)}, relay.ErrCodeInvalid},
		{"negative poll interval", []relay.Option{relay.WithPollInterval(-time.Second)}, relay.ErrCodeInvalid},
		{"negative backoff", []relay.Option{relay.WithBackoff(-time.Second, time.Second)}, relay.ErrCodeInvalid},
		{"max backoff below base", []relay.Option{relay.WithBackoff(2*time.Second, time.Second)}, relay.ErrCodeInvalid},
		{"nil clock", []relay.Option{relay.WithClock(nil)}, relay.ErrCodeInvalid},
		{"nil wait func", []relay.Option{relay.WithWaitFunc(nil)}, relay.ErrCodeInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := relay.NewRelay(store, pub, tt.opts...)
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := relayErrorCode(t, err); got != tt.code {
				t.Fatalf("code = %q, want %q", got, tt.code)
			}
		})
	}
	if _, err := relay.NewRelay(nil, pub); err == nil {
		t.Fatal("nil store must be rejected")
	}
	if _, err := relay.NewRelay(store, nil); err == nil {
		t.Fatal("nil publisher must be rejected")
	}
	if _, err := relay.NewRelay(store, pub); err != nil {
		t.Fatalf("valid relay: %v", err)
	}
}

func TestStepPublishesAndMarksSent(t *testing.T) {
	store := &memStore{}
	pub := &fakePublisher{}
	now := time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "orders", Payload: []byte("p1"), CreatedAt: now.Add(-90 * time.Second)})
	store.add(relay.Event{ID: "r2", AggregateID: "a", EventID: "e2", Topic: "orders", Payload: []byte("p2"), CreatedAt: now.Add(-60 * time.Second)})
	store.add(relay.Event{ID: "r3", AggregateID: "b", EventID: "e3", Topic: "orders", Payload: []byte("p3"), CreatedAt: now.Add(-30 * time.Second)})
	reg := relay.NewRegistry()
	m, err := relay.NewMetricsFor(reg)
	if err != nil {
		t.Fatalf("NewMetricsFor: %v", err)
	}
	r := mustRelay(t, store, pub, relay.WithMetrics(m), relay.WithClock(fakeClock{t: now}))
	n, err := r.Step(context.Background())
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	if n != 3 {
		t.Fatalf("Step published %d events, want 3", n)
	}
	if got := len(store.sentIDs()); got != 3 {
		t.Fatalf("rows marked sent = %d, want 3", got)
	}
	if got := len(pub.published()); got != 3 {
		t.Fatalf("published = %d events, want 3", got)
	}
	if got := m.PublishedTotal.Value(); got != 3 {
		t.Fatalf("published_total = %v, want 3", got)
	}
	if got := m.LagSeconds.Value(); got != 90 {
		t.Fatalf("lag_seconds = %v, want 90", got)
	}
	if got := m.BatchDuration.Count(); got < 1 {
		t.Fatalf("batch duration observations = %d, want at least 1", got)
	}
}

func TestStepEmptyBatch(t *testing.T) {
	store := &memStore{}
	pub := &fakePublisher{}
	r := mustRelay(t, store, pub)
	n, err := r.Step(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("Step = (%d, %v), want (0, nil)", n, err)
	}
	if pub.calls != 0 {
		t.Fatalf("publisher calls = %d, want 0", pub.calls)
	}
}

func TestStepClaimError(t *testing.T) {
	store := &memStore{claimErr: errors.New("db gone")}
	r := mustRelay(t, store, &fakePublisher{})
	_, err := r.Step(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeStore {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeStore)
	}
	if !errors.Is(err, store.claimErr) {
		t.Fatal("the cause must be wrapped")
	}
}

func TestStepInvalidRowsGoDead(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "bad", AggregateID: "a", EventID: "e1", Topic: "t", Payload: make([]byte, relay.DefaultPayloadLimit+1)})
	store.add(relay.Event{ID: "good", AggregateID: "b", EventID: "e2", Topic: "t", Payload: []byte("ok")})
	r := mustRelay(t, store, &fakePublisher{})
	n, err := r.Step(context.Background())
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	if n != 1 {
		t.Fatalf("Step published %d events, want 1 (the valid neighbour)", n)
	}
	if got := store.deadIDs(); len(got) != 1 || got[0] != "bad" {
		t.Fatalf("dead rows = %v, want [bad]", got)
	}
	if cause := store.deadCause("bad"); cause == nil {
		t.Fatal("the dead row must carry a cause")
	}
	if got := store.sentIDs(); len(got) != 1 || got[0] != "good" {
		t.Fatalf("sent rows = %v, want [good]", got)
	}
}

func TestStepAllInvalidRowsDead(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "b1", AggregateID: "", EventID: "e1", Topic: "t"})
	store.add(relay.Event{ID: "b2", AggregateID: "a", EventID: "e2", Topic: ""})
	pub := &fakePublisher{}
	r := mustRelay(t, store, pub)
	n, err := r.Step(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("Step = (%d, %v), want (0, nil)", n, err)
	}
	if pub.calls != 0 {
		t.Fatalf("publisher calls = %d, want 0", pub.calls)
	}
	if got := len(store.deadIDs()); got != 2 {
		t.Fatalf("dead rows = %v, want both", store.deadIDs())
	}
}

func TestStepMarkDeadError(t *testing.T) {
	store := &memStore{markDeadErr: errors.New("nope")}
	store.add(relay.Event{ID: "bad", AggregateID: "a", EventID: "e1", Topic: "t", Payload: make([]byte, relay.DefaultPayloadLimit+1)})
	r := mustRelay(t, store, &fakePublisher{})
	_, err := r.Step(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeStore {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeStore)
	}
}

func TestStepPublishFailureSplitsRetryAndDead(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "fresh", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x"), Attempts: 0})
	store.add(relay.Event{ID: "tired", AggregateID: "b", EventID: "e2", Topic: "t", Payload: []byte("x"), Attempts: 1})
	pub := &fakePublisher{fail: func([]relay.Event) error { return errors.New("broker down") }}
	r := mustRelay(t, store, pub, relay.WithMaxAttempts(2))
	n, err := r.Step(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("Step = (%d, %v), want (0, nil)", n, err)
	}
	if got := store.attempts("fresh"); got != 1 {
		t.Fatalf("fresh attempts = %d, want 1", got)
	}
	if got := store.deadIDs(); len(got) != 1 || got[0] != "tired" {
		t.Fatalf("dead rows = %v, want [tired]", got)
	}
	var e *relay.Error
	if cause := store.deadCause("tired"); !errors.As(cause, &e) || e.Code != relay.ErrCodePublish {
		t.Fatalf("dead cause = %v, want a publish error", store.deadCause("tired"))
	}
	if got := len(pub.published()); got != 0 {
		t.Fatalf("published = %d, want 0", got)
	}
}

func TestStepPublishFailureRetries(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	pub := &fakePublisher{}
	calls := 0
	pub.fail = func([]relay.Event) error {
		calls++
		if calls == 1 {
			return errors.New("transient")
		}
		return nil
	}
	r := mustRelay(t, store, pub)
	if n, err := r.Step(context.Background()); err != nil || n != 0 {
		t.Fatalf("first Step = (%d, %v), want (0, nil)", n, err)
	}
	if got := store.attempts("r1"); got != 1 {
		t.Fatalf("attempts after failure = %d, want 1", got)
	}
	if n, err := r.Step(context.Background()); err != nil || n != 1 {
		t.Fatalf("second Step = (%d, %v), want (1, nil)", n, err)
	}
	if got := len(store.sentIDs()); got != 1 {
		t.Fatalf("sent rows = %d, want 1", got)
	}
}

func TestStepMarkFailedError(t *testing.T) {
	store := &memStore{markFailedErr: errors.New("nope")}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	pub := &fakePublisher{fail: func([]relay.Event) error { return errors.New("broker down") }}
	r := mustRelay(t, store, pub)
	_, err := r.Step(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeStore {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeStore)
	}
}

func TestStepMarkDeadOnPublishFailureError(t *testing.T) {
	store := &memStore{markDeadErr: errors.New("nope")}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x"), Attempts: 5})
	pub := &fakePublisher{fail: func([]relay.Event) error { return errors.New("broker down") }}
	r := mustRelay(t, store, pub, relay.WithMaxAttempts(1))
	_, err := r.Step(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeStore {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeStore)
	}
}

func TestStepMarkSentError(t *testing.T) {
	store := &memStore{markSentErr: errors.New("commit lost")}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	pub := &fakePublisher{}
	r := mustRelay(t, store, pub)
	_, err := r.Step(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeStore {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeStore)
	}
	// At-least-once: the events were published even though marking failed.
	if got := len(pub.published()); got != 1 {
		t.Fatalf("published = %d, want 1", got)
	}
}

func TestStepFaultHookAtClaim(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	pub := &fakePublisher{}
	r := mustRelay(t, store, pub, relay.WithFaultHook(func(s relay.Stage) error {
		if s == relay.StageClaimed {
			return errors.New("killed before publish")
		}
		return nil
	}))
	_, err := r.Step(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeFault {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeFault)
	}
	if pub.calls != 0 {
		t.Fatalf("publisher calls = %d, want 0", pub.calls)
	}
	if got := len(store.sentIDs()); got != 0 {
		t.Fatalf("sent rows = %d, want 0", got)
	}
}

func TestCrashRestartExactlyOnce(t *testing.T) {
	store := &memStore{}
	pub := &fakePublisher{}
	base := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	for _, e := range []relay.Event{
		{ID: "r1", AggregateID: "a", EventID: "a-1", Topic: "orders", Payload: []byte("1"), CreatedAt: base},
		{ID: "r2", AggregateID: "a", EventID: "a-2", Topic: "orders", Payload: []byte("2"), CreatedAt: base.Add(time.Second)},
		{ID: "r3", AggregateID: "b", EventID: "b-1", Topic: "orders", Payload: []byte("3"), CreatedAt: base.Add(2 * time.Second)},
		{ID: "r4", AggregateID: "b", EventID: "b-2", Topic: "orders", Payload: []byte("4"), CreatedAt: base.Add(3 * time.Second)},
	} {
		store.add(e)
	}
	crashed := false
	before := mustRelay(t, store, pub, relay.WithBatchSize(4), relay.WithFaultHook(func(s relay.Stage) error {
		if s == relay.StagePublished && !crashed {
			crashed = true
			return errors.New("process killed mid-batch")
		}
		return nil
	}))
	if _, err := before.Step(context.Background()); err == nil {
		t.Fatal("the injected crash must fail the step")
	}
	if got := len(pub.published()); got != 4 {
		t.Fatalf("published before the crash = %d, want 4", got)
	}
	if got := len(store.sentIDs()); got != 0 {
		t.Fatalf("rows marked sent before the crash = %d, want 0", got)
	}
	// Restart on the same state, without the fault.
	after := mustRelay(t, store, pub, relay.WithBatchSize(4))
	n, err := after.Step(context.Background())
	if err != nil || n != 4 {
		t.Fatalf("Step after restart = (%d, %v), want (4, nil)", n, err)
	}
	if got := len(store.sentIDs()); got != 4 {
		t.Fatalf("rows marked sent after restart = %d, want 4", got)
	}
	log := pub.published()
	if got := len(log); got != 8 {
		t.Fatalf("publish log = %d entries, want 8 (4 before the crash, 4 after)", got)
	}
	// The idempotent consumer drops the duplicates from the redelivery.
	d, err := relay.NewDeduplicator(64)
	if err != nil {
		t.Fatalf("NewDeduplicator: %v", err)
	}
	unique, err := d.Filter(log)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if got := len(unique); got != 4 {
		t.Fatalf("unique events = %d, want 4 (exactly once)", got)
	}
	counts := map[string]int{}
	for _, e := range log {
		counts[e.EventID]++
	}
	for id, c := range counts {
		if c != 2 {
			t.Fatalf("event %s delivered %d times, want 2 (once per run)", id, c)
		}
	}
	// Per-aggregate order survives the crash and the redelivery.
	for _, agg := range []string{"a", "b"} {
		var order []string
		for _, e := range unique {
			if e.AggregateID == agg {
				order = append(order, e.EventID)
			}
		}
		want := []string{agg + "-1", agg + "-2"}
		if len(order) != 2 || order[0] != want[0] || order[1] != want[1] {
			t.Fatalf("aggregate %q order = %v, want %v", agg, order, want)
		}
	}
}

func TestRunBackoff(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	pub := &fakePublisher{fail: func([]relay.Event) error { return errors.New("broker down") }}
	wr := &waitRecorder{onWait: func(call int, _ time.Duration) error {
		if call == 3 {
			return context.Canceled
		}
		return nil
	}}
	r := mustRelay(t, store, pub,
		relay.WithMaxAttempts(10),
		relay.WithBackoff(time.Second, 8*time.Second),
		relay.WithWaitFunc(wr.wait),
	)
	if err := r.Run(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	got := wr.delays()
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	if len(got) != len(want) {
		t.Fatalf("delays = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delays = %v, want %v", got, want)
		}
	}
}

func TestRunPollInterval(t *testing.T) {
	store := &memStore{}
	wr := &waitRecorder{onWait: func(call int, d time.Duration) error {
		if call == 1 && d != 250*time.Millisecond {
			t.Errorf("first delay = %v, want 250ms", d)
		}
		return context.Canceled
	}}
	r := mustRelay(t, store, &fakePublisher{}, relay.WithPollInterval(250*time.Millisecond), relay.WithWaitFunc(wr.wait))
	if err := r.Run(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

func TestRunDrainsWithoutWaiting(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	store.add(relay.Event{ID: "r2", AggregateID: "b", EventID: "e2", Topic: "t", Payload: []byte("y")})
	wr := &waitRecorder{onWait: func(call int, d time.Duration) error {
		if call == 1 && d != 0 {
			t.Errorf("delay after a successful batch = %v, want 0", d)
		}
		if call == 2 {
			return context.Canceled
		}
		return nil
	}}
	r := mustRelay(t, store, &fakePublisher{}, relay.WithPollInterval(250*time.Millisecond), relay.WithWaitFunc(wr.wait))
	if err := r.Run(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if got := len(store.sentIDs()); got != 2 {
		t.Fatalf("sent rows = %d, want 2", got)
	}
}

func TestRunRealTimer(t *testing.T) {
	store := &memStore{}
	store.add(relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "t", Payload: []byte("x")})
	r := mustRelay(t, store, &fakePublisher{}, relay.WithPollInterval(time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := r.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run error = %v, want context.DeadlineExceeded", err)
	}
	if got := len(store.sentIDs()); got != 1 {
		t.Fatalf("sent rows = %d, want 1", got)
	}
}

func TestRunStepErrorPropagates(t *testing.T) {
	store := &memStore{claimErr: errors.New("db gone")}
	r := mustRelay(t, store, &fakePublisher{})
	err := r.Run(context.Background())
	if got := relayErrorCode(t, err); got != relay.ErrCodeStore {
		t.Fatalf("code = %q, want %q", got, relay.ErrCodeStore)
	}
}
