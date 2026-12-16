package gokafkaoutboxrelay

import (
	"fmt"
	"strings"
	"time"
)

// HeaderEventID is the Kafka header that carries the stable event id used
// for deduplication on the consumer side.
const HeaderEventID = "event-id"

// Input size limits enforced by [Event.Validate] before anything is
// published.
const (
	DefaultIDLimit          = 255
	DefaultPayloadLimit     = 1 << 20
	DefaultHeaderBytesLimit = 4096
)

// Event is one outbox row: a domain event destined for a Kafka topic.
type Event struct {
	ID          string
	AggregateID string
	EventID     string
	Topic       string
	Payload     []byte
	Headers     map[string]string
	Attempts    int
	CreatedAt   time.Time
}

// Validate enforces the library's size limits. The relay marks rows that
// fail validation dead instead of publishing them.
func (e Event) Validate() error {
	if strings.TrimSpace(e.AggregateID) == "" {
		return &Error{Code: ErrCodeBlank, Message: "aggregate id is blank"}
	}
	if strings.TrimSpace(e.EventID) == "" {
		return &Error{Code: ErrCodeBlank, Message: "event id is blank"}
	}
	if strings.TrimSpace(e.Topic) == "" {
		return &Error{Code: ErrCodeBlank, Message: "topic is blank"}
	}
	if len(e.AggregateID) > DefaultIDLimit {
		return &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("aggregate id is %d bytes, limit is %d", len(e.AggregateID), DefaultIDLimit)}
	}
	if len(e.EventID) > DefaultIDLimit {
		return &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("event id is %d bytes, limit is %d", len(e.EventID), DefaultIDLimit)}
	}
	if len(e.Topic) > DefaultIDLimit {
		return &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("topic is %d bytes, limit is %d", len(e.Topic), DefaultIDLimit)}
	}
	if len(e.Payload) > DefaultPayloadLimit {
		return &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("payload is %d bytes, limit is %d", len(e.Payload), DefaultPayloadLimit)}
	}
	total := 0
	for name, value := range e.Headers {
		if strings.TrimSpace(name) == "" {
			return &Error{Code: ErrCodeBlank, Message: "header name is blank"}
		}
		total += len(name) + len(value)
		if total > DefaultHeaderBytesLimit {
			return &Error{Code: ErrCodeLimit, Message: fmt.Sprintf("headers total %d bytes, limit is %d", total, DefaultHeaderBytesLimit)}
		}
	}
	return nil
}
