package gokafkaoutboxrelay

import (
	"context"
	"time"
)

// DefaultBatchSize is the number of outbox rows claimed per batch.
const DefaultBatchSize = 100

// DefaultMaxAttempts is the number of publish attempts before a row is dead.
const DefaultMaxAttempts = 5

// DefaultPollInterval is the wait between empty batches.
const DefaultPollInterval = 500 * time.Millisecond

// DefaultBaseBackoff is the first retry backoff after a failed publish.
const DefaultBaseBackoff = 100 * time.Millisecond

// DefaultMaxBackoff caps the exponential retry backoff.
const DefaultMaxBackoff = 30 * time.Second

// Stage identifies the point of a relay step a [FaultHook] fires at.
type Stage int

const (
	// StageClaimed fires after a batch is claimed and before it is published.
	StageClaimed Stage = iota
	// StagePublished fires after the broker acked but before the rows are
	// marked sent; failing here simulates a crash mid-batch.
	StagePublished
)

// FaultHook injects failures for crash testing. A non-nil error aborts the
// step without marking the batch sent.
type FaultHook func(stage Stage) error

// Clock provides the current time; inject one in tests.
type Clock interface {
	Now() time.Time
}

// Option configures a [Relay].
type Option func(*Relay)

// WithBatchSize sets the number of rows claimed per batch.
func WithBatchSize(n int) Option { return func(r *Relay) { r.batchSize = n } }

// WithPollInterval sets the wait between empty batches.
func WithPollInterval(d time.Duration) Option { return func(r *Relay) { r.pollInterval = d } }

// WithMaxAttempts sets the publish attempts before a row is dead.
func WithMaxAttempts(n int) Option { return func(r *Relay) { r.maxAttempts = n } }

// WithBackoff sets the exponential retry backoff base and cap.
func WithBackoff(base, max time.Duration) Option {
	return func(r *Relay) { r.baseBackoff = base; r.maxBackoff = max }
}

// WithMetrics sets the Prometheus metrics the relay updates.
func WithMetrics(m *Metrics) Option { return func(r *Relay) { r.metrics = m } }

// WithFaultHook installs a crash-injection hook for tests.
func WithFaultHook(h FaultHook) Option { return func(r *Relay) { r.fault = h } }

// WithClock injects the time source.
func WithClock(c Clock) Option {
	return func(r *Relay) {
		if c == nil {
			r.clock = nil
		} else {
			r.clock = c.Now
		}
	}
}

// WithWaitFunc injects the sleep function; it receives the context and the
// delay and returns the context error when the context is done.
func WithWaitFunc(f func(context.Context, time.Duration) error) Option {
	return func(r *Relay) { r.wait = f }
}

// Relay polls the outbox and publishes claimed rows to Kafka.
type Relay struct {
	store        Store
	pub          Publisher
	batchSize    int
	pollInterval time.Duration
	maxAttempts  int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	clock        func() time.Time
	wait         func(context.Context, time.Duration) error
	metrics      *Metrics
	fault        FaultHook
	failures     int
}

// NewRelay builds a relay from a store and a publisher.
func NewRelay(store Store, pub Publisher, opts ...Option) (*Relay, error) {
	if store == nil {
		return nil, &Error{Code: ErrCodeInvalid, Message: "store is nil"}
	}
	if pub == nil {
		return nil, &Error{Code: ErrCodeInvalid, Message: "publisher is nil"}
	}
	r := &Relay{
		store:        store,
		pub:          pub,
		batchSize:    DefaultBatchSize,
		pollInterval: DefaultPollInterval,
		maxAttempts:  DefaultMaxAttempts,
		baseBackoff:  DefaultBaseBackoff,
		maxBackoff:   DefaultMaxBackoff,
		clock:        time.Now,
		wait:         timerWait,
		metrics:      newMetrics(),
	}
	for _, o := range opts {
		if o != nil {
			o(r)
		}
	}
	switch {
	case r.batchSize < 1:
		return nil, &Error{Code: ErrCodeInvalid, Message: "batch size must be at least 1"}
	case r.maxAttempts < 1:
		return nil, &Error{Code: ErrCodeInvalid, Message: "max attempts must be at least 1"}
	case r.pollInterval < 0:
		return nil, &Error{Code: ErrCodeInvalid, Message: "poll interval must not be negative"}
	case r.baseBackoff < 0:
		return nil, &Error{Code: ErrCodeInvalid, Message: "base backoff must not be negative"}
	case r.maxBackoff < r.baseBackoff:
		return nil, &Error{Code: ErrCodeInvalid, Message: "max backoff must be at least the base backoff"}
	case r.clock == nil:
		return nil, &Error{Code: ErrCodeInvalid, Message: "clock is nil"}
	case r.wait == nil:
		return nil, &Error{Code: ErrCodeInvalid, Message: "wait function is nil"}
	}
	if r.metrics == nil {
		r.metrics = newMetrics()
	}
	return r, nil
}

// Step claims one batch, publishes it and marks the rows sent. It returns
// the number of events published in this step. Invalid rows and rows that
// exceeded the attempt budget are marked dead; publish failures are marked
// failed and retried later, so poison rows never block other aggregates.
func (r *Relay) Step(ctx context.Context) (int, error) {
	events, err := r.store.Claim(ctx, r.batchSize)
	if err != nil {
		return 0, &Error{Code: ErrCodeStore, Message: "claiming outbox batch failed", Err: err}
	}
	if len(events) == 0 {
		r.failures = 0
		return 0, nil
	}
	var valid []Event
	var invalidIDs []string
	var invalidCause error
	for _, e := range events {
		if err := e.Validate(); err != nil {
			invalidIDs = append(invalidIDs, e.ID)
			if invalidCause == nil {
				invalidCause = err
			}
			continue
		}
		valid = append(valid, e)
	}
	if len(invalidIDs) > 0 {
		if err := r.store.MarkDead(ctx, invalidIDs, invalidCause); err != nil {
			return 0, &Error{Code: ErrCodeStore, Message: "marking invalid rows dead failed", Err: err}
		}
	}
	if len(valid) == 0 {
		return 0, nil
	}
	if r.fault != nil {
		if err := r.fault(StageClaimed); err != nil {
			return 0, &Error{Code: ErrCodeFault, Message: "injected fault after claim", Err: err}
		}
	}
	start := r.clock()
	pubErr := r.pub.Publish(ctx, valid)
	r.metrics.BatchDuration.Observe(r.clock().Sub(start).Seconds())
	if pubErr != nil {
		r.metrics.PublishFailures.Inc()
		var retryIDs, deadIDs []string
		for _, e := range valid {
			if e.Attempts+1 >= r.maxAttempts {
				deadIDs = append(deadIDs, e.ID)
			} else {
				retryIDs = append(retryIDs, e.ID)
			}
		}
		if len(deadIDs) > 0 {
			cause := &Error{Code: ErrCodePublish, Message: "max publish attempts exceeded", Err: pubErr}
			if err := r.store.MarkDead(ctx, deadIDs, cause); err != nil {
				return 0, &Error{Code: ErrCodeStore, Message: "marking rows dead failed", Err: err}
			}
		}
		if len(retryIDs) > 0 {
			if err := r.store.MarkFailed(ctx, retryIDs); err != nil {
				return 0, &Error{Code: ErrCodeStore, Message: "recording failed rows failed", Err: err}
			}
		}
		r.failures++
		return 0, nil
	}
	if r.fault != nil {
		if err := r.fault(StagePublished); err != nil {
			return 0, &Error{Code: ErrCodeFault, Message: "injected fault after publish", Err: err}
		}
	}
	ids := make([]string, len(valid))
	oldest := valid[0].CreatedAt
	for i, e := range valid {
		ids[i] = e.ID
		if e.CreatedAt.Before(oldest) {
			oldest = e.CreatedAt
		}
	}
	if err := r.store.MarkSent(ctx, ids); err != nil {
		return 0, &Error{Code: ErrCodeStore, Message: "marking rows sent failed", Err: err}
	}
	r.metrics.PublishedTotal.Add(float64(len(valid)))
	r.metrics.LagSeconds.Set(r.clock().Sub(oldest).Seconds())
	r.failures = 0
	return len(valid), nil
}

// Run polls the outbox until ctx is cancelled, an error occurs or an
// injected fault fires. It waits pollInterval after an empty batch, nothing
// while draining and an exponentially growing backoff after failures.
func (r *Relay) Run(ctx context.Context) error {
	for {
		n, err := r.Step(ctx)
		if err != nil {
			return err
		}
		delay := r.pollInterval
		if n > 0 {
			delay = 0
		}
		if r.failures > 0 {
			delay = r.nextBackoff()
		}
		if err := r.wait(ctx, delay); err != nil {
			return err
		}
	}
}

// nextBackoff doubles the base backoff for every consecutive failure,
// capped at maxBackoff.
func (r *Relay) nextBackoff() time.Duration {
	d := r.baseBackoff
	for i := 1; i < r.failures && d < r.maxBackoff; i++ {
		d *= 2
	}
	if d > r.maxBackoff {
		return r.maxBackoff
	}
	return d
}

// timerWait sleeps for d, or returns when ctx is done.
func timerWait(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
