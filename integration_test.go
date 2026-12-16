package gokafkaoutboxrelay_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

// TestRealPostgresCrashExactlyOnce runs the crash scenario against real
// PostgreSQL: the relay is killed mid-batch (fault injection hook after the
// publish, before the rows are marked sent), restarted on a fresh
// connection pool, and every event must then be published exactly once per
// run and in per-aggregate order. It skips with a visible warning when
// POSTGRES_URL is not set, so the offline suite passes without any service.
func TestRealPostgresCrashExactlyOnce(t *testing.T) {
	pgURL := os.Getenv("POSTGRES_URL")
	if pgURL == "" {
		t.Skipf("POSTGRES_URL=%q: skipping the real-service crash test; the in-memory fakes cover the same scenario offline", pgURL)
	}
	ctx := context.Background()
	pool, err := pgx.Connect(ctx, pgURL)
	if err != nil {
		t.Fatalf("connecting to PostgreSQL: %v", err)
	}
	// pgx rejects multi-statement Exec, so run one statement at a time.
	for _, stmt := range strings.Split(relay.OutboxSchema, ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("creating the outbox schema: %v", err)
		}
	}
	run := time.Now().UnixNano()
	prefix := fmt.Sprintf("crash-it-%d-", run)
	aggA := prefix + "agg-a"
	aggB := prefix + "agg-b"
	base := time.Now()
	seed := []relay.Event{
		{ID: prefix + "row-1", AggregateID: aggA, EventID: prefix + "evt-1", Topic: "orders", Payload: []byte(`{"n":1}`), CreatedAt: base},
		{ID: prefix + "row-2", AggregateID: aggA, EventID: prefix + "evt-2", Topic: "orders", Payload: []byte(`{"n":2}`), CreatedAt: base.Add(time.Second)},
		{ID: prefix + "row-3", AggregateID: aggB, EventID: prefix + "evt-3", Topic: "orders", Payload: []byte(`{"n":3}`), CreatedAt: base.Add(2 * time.Second)},
		{ID: prefix + "row-4", AggregateID: aggB, EventID: prefix + "evt-4", Topic: "orders", Payload: []byte(`{"n":4}`), CreatedAt: base.Add(3 * time.Second)},
	}
	seeder, err := relay.NewPostgresStore(pool)
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	for _, e := range seed {
		if err := seeder.Insert(ctx, e); err != nil {
			t.Fatalf("inserting seed row: %v", err)
		}
	}
	// The publish log survives the crash, like a broker would.
	pub := &fakePublisher{}
	crashed := false
	before, err := relay.NewRelay(seeder, pub,
		relay.WithBatchSize(10),
		relay.WithFaultHook(func(s relay.Stage) error {
			if s == relay.StagePublished && !crashed {
				crashed = true
				return errors.New("simulated crash mid-batch")
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	if _, err := before.Step(ctx); err == nil {
		t.Fatal("the injected crash must fail the step")
	}
	// Closing the pool abandons the open claim transaction, exactly like a
	// process that is killed mid-batch.
	pool.Close(ctx)
	pool2, err := pgx.Connect(ctx, pgURL)
	if err != nil {
		t.Fatalf("reconnecting to PostgreSQL: %v", err)
	}
	defer pool2.Close(ctx)
	afterStore, err := relay.NewPostgresStore(pool2)
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	after, err := relay.NewRelay(afterStore, pub, relay.WithBatchSize(10))
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	drained := false
	for i := 0; i < 5; i++ {
		n, err := after.Step(ctx)
		if err != nil {
			t.Fatalf("step after restart: %v", err)
		}
		if n == 0 {
			drained = true
			break
		}
	}
	if !drained {
		t.Fatal("the outbox never drained after the restart")
	}
	// Only this run's events count; leftovers of earlier aborted runs may
	// also be claimed by the drain.
	var consumed []relay.Event
	for _, e := range pub.published() {
		if strings.HasPrefix(e.EventID, prefix) {
			consumed = append(consumed, e)
		}
	}
	if len(consumed) != 8 {
		t.Fatalf("published %d records for this run, want 8 (4 before the crash, 4 after the restart)", len(consumed))
	}
	dedup, err := relay.NewDeduplicator(1024)
	if err != nil {
		t.Fatalf("NewDeduplicator: %v", err)
	}
	unique, err := dedup.Filter(consumed)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(unique) != 4 {
		t.Fatalf("unique events = %d, want 4 (exactly once)", len(unique))
	}
	counts := map[string]int{}
	for _, e := range consumed {
		counts[e.EventID]++
	}
	for id, n := range counts {
		if n != 2 {
			t.Fatalf("event %s delivered %d times, want exactly 2 (once before the crash, once after)", id, n)
		}
	}
	// Per-aggregate order: the unique events of each aggregate must be in
	// ascending event id order (evt-1 before evt-2).
	for _, agg := range []string{aggA, aggB} {
		var order []string
		for _, e := range unique {
			if e.AggregateID == agg {
				order = append(order, e.EventID)
			}
		}
		if len(order) != 2 || order[0] >= order[1] {
			t.Fatalf("aggregate %q order = %v, want ascending event ids", agg, order)
		}
	}
}
