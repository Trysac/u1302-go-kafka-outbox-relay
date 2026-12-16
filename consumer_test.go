package gokafkaoutboxrelay_test

import (
	"strings"
	"testing"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

func TestNewDeduplicator(t *testing.T) {
	_, err := relay.NewDeduplicator(0)
	if got := relayErrorCode(t, err); got != relay.ErrCodeCapacity {
		t.Fatalf("capacity 0 code = %q, want %q", got, relay.ErrCodeCapacity)
	}
	_, err = relay.NewDeduplicator(relay.MaxSeenCapacity + 1)
	if got := relayErrorCode(t, err); got != relay.ErrCodeLimit {
		t.Fatalf("oversized capacity code = %q, want %q", got, relay.ErrCodeLimit)
	}
	if _, err := relay.NewDeduplicator(1); err != nil {
		t.Fatalf("capacity 1: %v", err)
	}
}

func TestDeduplicatorAlreadySeen(t *testing.T) {
	d, err := relay.NewDeduplicator(2)
	if err != nil {
		t.Fatalf("NewDeduplicator: %v", err)
	}
	first, err := d.AlreadySeen("evt-1")
	if err != nil || first {
		t.Fatalf("first sighting = (%v, %v)", first, err)
	}
	duplicate, err := d.AlreadySeen("evt-1")
	if err != nil || !duplicate {
		t.Fatalf("duplicate sighting = (%v, %v)", duplicate, err)
	}
	if _, err := d.AlreadySeen("evt-2"); err != nil {
		t.Fatal(err)
	}
	// Capacity 2: evt-1 is evicted by evt-3, so evt-2 is the oldest id
	// still in the window.
	if _, err := d.AlreadySeen("evt-3"); err != nil {
		t.Fatal(err)
	}
	still, err := d.AlreadySeen("evt-2")
	if err != nil || !still {
		t.Fatalf("evt-2 = (%v, %v)", still, err)
	}
	evicted, err := d.AlreadySeen("evt-1")
	if err != nil || evicted {
		t.Fatalf("evicted id reported as seen: (%v, %v)", evicted, err)
	}
}

func TestDeduplicatorRejectsBadIDs(t *testing.T) {
	d, err := relay.NewDeduplicator(4)
	if err != nil {
		t.Fatalf("NewDeduplicator: %v", err)
	}
	_, err = d.AlreadySeen("   ")
	if got := relayErrorCode(t, err); got != relay.ErrCodeBlank {
		t.Fatalf("blank id code = %q, want %q", got, relay.ErrCodeBlank)
	}
	_, err = d.AlreadySeen(strings.Repeat("x", relay.DefaultIDLimit+1))
	if got := relayErrorCode(t, err); got != relay.ErrCodeLimit {
		t.Fatalf("oversized id code = %q, want %q", got, relay.ErrCodeLimit)
	}
}

func TestDeduplicatorFilter(t *testing.T) {
	d, err := relay.NewDeduplicator(16)
	if err != nil {
		t.Fatalf("NewDeduplicator: %v", err)
	}
	events := []relay.Event{
		{EventID: "e1"},
		{EventID: "e2"},
		{EventID: "e1"},
		{EventID: "e3"},
	}
	got, err := d.Filter(events)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	want := []string{"e1", "e2", "e3"}
	if len(got) != len(want) {
		t.Fatalf("filtered = %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].EventID != want[i] {
			t.Fatalf("got[%d] = %s, want %s", i, got[i].EventID, want[i])
		}
	}
	if _, err := d.Filter([]relay.Event{{EventID: ""}}); err == nil {
		t.Fatal("a blank event id must be rejected")
	}
}
