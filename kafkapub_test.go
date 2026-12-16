package gokafkaoutboxrelay_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

type fakeProducer struct {
	calls [][]*relay.Record
	err   error
}

func (p *fakeProducer) ProduceSync(_ context.Context, records ...*relay.Record) error {
	p.calls = append(p.calls, records)
	return p.err
}

func TestNewKafkaPublisher(t *testing.T) {
	if _, err := relay.NewKafkaPublisher(nil); err == nil {
		t.Fatal("a nil client must be rejected")
	}
}

func TestKafkaPublisherPublish(t *testing.T) {
	producer := &fakeProducer{}
	pub, err := relay.NewKafkaPublisher(producer)
	if err != nil {
		t.Fatalf("NewKafkaPublisher: %v", err)
	}
	if err := pub.Publish(context.Background(), nil); err != nil {
		t.Fatalf("empty publish: %v", err)
	}
	if len(producer.calls) != 0 {
		t.Fatal("an empty publish must not call the client")
	}
	events := []relay.Event{
		{AggregateID: "agg-1", EventID: "evt-1", Topic: "orders", Payload: []byte("p1")},
		{AggregateID: "agg-2", EventID: "evt-2", Topic: "orders", Payload: []byte("p2"), Headers: map[string]string{"trace": "t-42"}},
	}
	if err := pub.Publish(context.Background(), events); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(producer.calls) != 1 || len(producer.calls[0]) != 2 {
		t.Fatalf("calls = %+v", producer.calls)
	}
	first := producer.calls[0][0]
	if first.Topic != "orders" || string(first.Key) != "agg-1" || string(first.Value) != "p1" {
		t.Fatalf("record = %+v (key must be the aggregate id)", first)
	}
	if len(first.Headers) != 1 || first.Headers[0].Key != relay.HeaderEventID || string(first.Headers[0].Value) != "evt-1" {
		t.Fatalf("headers = %+v", first.Headers)
	}
	second := producer.calls[0][1]
	if len(second.Headers) != 2 || second.Headers[1].Key != "trace" || string(second.Headers[1].Value) != "t-42" {
		t.Fatalf("headers = %+v", second.Headers)
	}
}

func TestKafkaPublisherPublishError(t *testing.T) {
	producer := &fakeProducer{err: errors.New("broker said no")}
	pub, _ := relay.NewKafkaPublisher(producer)
	events := []relay.Event{
		{AggregateID: "a", EventID: "e1", Topic: "orders", Payload: []byte("p")},
		{AggregateID: "b", EventID: "e2", Topic: "invoices", Payload: []byte("q")},
	}
	err := pub.Publish(context.Background(), events)
	if err == nil {
		t.Fatal("a broker failure must propagate")
	}
	var e *relay.Error
	if !errors.As(err, &e) || e.Code != relay.ErrCodePublish {
		t.Fatalf("error = %v, want code %q", err, relay.ErrCodePublish)
	}
	if !strings.Contains(err.Error(), "broker said no") {
		t.Fatalf("error message = %q", err.Error())
	}
}
