package gokafkaoutboxrelay

import (
	"context"
)

// RecordHeader is one Kafka message header.
type RecordHeader struct {
	Key   string
	Value []byte
}

// Record is one Kafka message ready to produce. The key routes the message
// to a partition, so all events of one aggregate stay in order.
type Record struct {
	Topic   string
	Key     []byte
	Value   []byte
	Headers []RecordHeader
}

// Producer is the broker-client surface the publisher needs: ProduceSync
// must return only after the broker acknowledged every record. A real
// implementation wraps a Kafka client.
type Producer interface {
	ProduceSync(ctx context.Context, records ...*Record) error
}

// KafkaPublisher is a [Publisher] over a [Producer]. It uses the aggregate
// id as the Kafka message key (so all events of one aggregate stay in order
// on one partition) and adds the stable [HeaderEventID] header for
// deduplication on the consumer side.
type KafkaPublisher struct {
	client Producer
}

// NewKafkaPublisher builds a publisher over a Kafka producer client.
func NewKafkaPublisher(client Producer) (*KafkaPublisher, error) {
	if client == nil {
		return nil, &Error{Code: ErrCodeInvalid, Message: "kafka client is nil"}
	}
	return &KafkaPublisher{client: client}, nil
}

// Publish produces all events and returns only after the broker acked them.
func (p *KafkaPublisher) Publish(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	records := make([]*Record, 0, len(events))
	for _, e := range events {
		headers := make([]RecordHeader, 0, len(e.Headers)+1)
		headers = append(headers, RecordHeader{Key: HeaderEventID, Value: []byte(e.EventID)})
		for name, value := range e.Headers {
			headers = append(headers, RecordHeader{Key: name, Value: []byte(value)})
		}
		records = append(records, &Record{
			Topic:   e.Topic,
			Key:     []byte(e.AggregateID),
			Value:   e.Payload,
			Headers: headers,
		})
	}
	if err := p.client.ProduceSync(ctx, records...); err != nil {
		return &Error{Code: ErrCodePublish, Message: "broker rejected the records", Err: err}
	}
	return nil
}
