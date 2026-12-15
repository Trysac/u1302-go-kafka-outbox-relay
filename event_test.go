package gokafkaoutboxrelay_test

import (
	"errors"
	"strings"
	"testing"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

func TestEventValidate(t *testing.T) {
	valid := relay.Event{AggregateID: "agg-1", EventID: "evt-1", Topic: "orders", Payload: []byte("x")}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	long := strings.Repeat("x", relay.DefaultIDLimit+1)
	bigPayload := make([]byte, relay.DefaultPayloadLimit+1)
	tests := []struct {
		name string
		ev   relay.Event
		code string
	}{
		{"blank aggregate id", relay.Event{EventID: "e", Topic: "t"}, relay.ErrCodeBlank},
		{"blank event id", relay.Event{AggregateID: "a", Topic: "t"}, relay.ErrCodeBlank},
		{"blank topic", relay.Event{AggregateID: "a", EventID: "e"}, relay.ErrCodeBlank},
		{"aggregate id too long", relay.Event{AggregateID: long, EventID: "e", Topic: "t"}, relay.ErrCodeLimit},
		{"event id too long", relay.Event{AggregateID: "a", EventID: long, Topic: "t"}, relay.ErrCodeLimit},
		{"topic too long", relay.Event{AggregateID: "a", EventID: "e", Topic: long}, relay.ErrCodeLimit},
		{"payload too large", relay.Event{AggregateID: "a", EventID: "e", Topic: "t", Payload: bigPayload}, relay.ErrCodeLimit},
		{"blank header name", relay.Event{AggregateID: "a", EventID: "e", Topic: "t", Headers: map[string]string{" ": "v"}}, relay.ErrCodeBlank},
		{"headers too large", relay.Event{AggregateID: "a", EventID: "e", Topic: "t", Headers: map[string]string{"h": strings.Repeat("v", relay.DefaultHeaderBytesLimit)}}, relay.ErrCodeLimit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.ev.Validate()
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := relayErrorCode(t, err); got != tt.code {
				t.Fatalf("code = %q, want %q", got, tt.code)
			}
		})
	}
}

func TestErrorMessage(t *testing.T) {
	bare := &relay.Error{Code: relay.ErrCodeBlank, Message: "event id is blank"}
	if got, want := bare.Error(), "gokafkaoutboxrelay: event id is blank"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	cause := errors.New("boom")
	wrapped := &relay.Error{Code: relay.ErrCodeStore, Message: "claiming outbox batch failed", Err: cause}
	if got, want := wrapped.Error(), "gokafkaoutboxrelay: claiming outbox batch failed: boom"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if wrapped.Unwrap() != cause {
		t.Fatal("Unwrap must return the cause")
	}
	if !errors.Is(wrapped, cause) {
		t.Fatal("errors.Is must see the cause")
	}
}
