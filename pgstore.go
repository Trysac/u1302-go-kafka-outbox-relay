package gokafkaoutboxrelay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DefaultOutboxTable is the outbox table name used unless [WithTable]
// says otherwise.
const DefaultOutboxTable = "outbox"

// OutboxSchema is the DDL the PostgreSQL store expects.
const OutboxSchema = `CREATE TABLE IF NOT EXISTS outbox (
	id TEXT PRIMARY KEY,
	aggregate_id TEXT NOT NULL,
	event_id TEXT NOT NULL,
	topic TEXT NOT NULL,
	payload BYTEA NOT NULL,
	headers JSONB NOT NULL DEFAULT '{}',
	attempts INT NOT NULL DEFAULT 0,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	sent_at TIMESTAMPTZ,
	dead_at TIMESTAMPTZ,
	dead_cause TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS outbox_event_id_key ON outbox (event_id);
CREATE INDEX IF NOT EXISTS outbox_unsent_idx ON outbox (aggregate_id, created_at, id) WHERE sent_at IS NULL AND dead_at IS NULL;`

const pgSelectSQL = `SELECT id, aggregate_id, event_id, topic, payload, headers, attempts, created_at FROM %s WHERE sent_at IS NULL AND dead_at IS NULL ORDER BY aggregate_id, created_at, id LIMIT $1 FOR UPDATE SKIP LOCKED`

const pgUpdateSentSQL = `UPDATE %s SET sent_at = $2 WHERE id = ANY($1)`

const pgUpdateAttemptsSQL = `UPDATE %s SET attempts = attempts + 1 WHERE id = ANY($1) AND sent_at IS NULL`

const pgUpdateDeadSQL = `UPDATE %s SET dead_at = $2, dead_cause = $3 WHERE id = ANY($1)`

const pgInsertSQL = `INSERT INTO %s (id, aggregate_id, event_id, topic, payload, headers, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`

// pgIdent matches plain SQL identifiers, so the table name cannot inject
// SQL.
var pgIdent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// DB is the PostgreSQL access the store needs; it is satisfied by
// *pgxpool.Pool and by pgx transactions.
type DB interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Begin(ctx context.Context) (pgx.Tx, error)
}

// PostgresOption configures a [PostgresStore].
type PostgresOption func(*PostgresStore)

// WithTable overrides the outbox table name.
func WithTable(name string) PostgresOption { return func(s *PostgresStore) { s.table = name } }

// WithPGNow overrides the clock used for sent_at, dead_at and created_at.
func WithPGNow(now func() time.Time) PostgresOption { return func(s *PostgresStore) { s.now = now } }

// PostgresStore is a [Store] backed by a PostgreSQL outbox table.
type PostgresStore struct {
	db    DB
	table string
	now   func() time.Time
	tx    pgx.Tx
}

// NewPostgresStore builds a PostgreSQL outbox store.
func NewPostgresStore(db DB, opts ...PostgresOption) (*PostgresStore, error) {
	if db == nil {
		return nil, &Error{Code: ErrCodeInvalid, Message: "db is nil"}
	}
	s := &PostgresStore{db: db, table: DefaultOutboxTable, now: time.Now}
	for _, o := range opts {
		if o != nil {
			o(s)
		}
	}
	if !pgIdent.MatchString(s.table) {
		return nil, &Error{Code: ErrCodeInvalid, Message: fmt.Sprintf("table name %q is not a plain identifier", s.table)}
	}
	if s.now == nil {
		return nil, &Error{Code: ErrCodeInvalid, Message: "now function is nil"}
	}
	return s, nil
}

// Claim opens a transaction, selects unsent rows with FOR UPDATE SKIP
// LOCKED and keeps the transaction open until the batch is finished, so the
// rows are marked sent only after the broker ack.
func (s *PostgresStore) Claim(ctx context.Context, limit int) ([]Event, error) {
	if limit < 1 {
		return nil, &Error{Code: ErrCodeInvalid, Message: "claim limit must be at least 1"}
	}
	if s.tx != nil {
		return nil, &Error{Code: ErrCodeInvalid, Message: "a claim is already in progress"}
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, &Error{Code: ErrCodeStore, Message: "beginning claim transaction failed", Err: err}
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(pgSelectSQL, s.table), limit)
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, &Error{Code: ErrCodeStore, Message: "selecting outbox rows failed", Err: err}
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		var e Event
		var headers []byte
		if err := rows.Scan(&e.ID, &e.AggregateID, &e.EventID, &e.Topic, &e.Payload, &headers, &e.Attempts, &e.CreatedAt); err != nil {
			_ = tx.Rollback(ctx)
			return nil, &Error{Code: ErrCodeStore, Message: "scanning outbox row failed", Err: err}
		}
		if len(headers) > 0 {
			if err := json.Unmarshal(headers, &e.Headers); err != nil {
				_ = tx.Rollback(ctx)
				return nil, &Error{Code: ErrCodeStore, Message: "decoding outbox row headers failed", Err: err}
			}
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		_ = tx.Rollback(ctx)
		return nil, &Error{Code: ErrCodeStore, Message: "iterating outbox rows failed", Err: err}
	}
	if len(events) == 0 {
		_ = tx.Rollback(ctx)
		return nil, nil
	}
	s.tx = tx
	return events, nil
}

// takeTx hands out the in-flight claim transaction, if any.
func (s *PostgresStore) takeTx() (pgx.Tx, error) {
	if s.tx == nil {
		return nil, &Error{Code: ErrCodeNoClaim, Message: "no claim in progress"}
	}
	tx := s.tx
	s.tx = nil
	return tx, nil
}

// MarkSent stamps sent_at and commits the claim transaction.
func (s *PostgresStore) MarkSent(ctx context.Context, ids []string) error {
	tx, err := s.takeTx()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(pgUpdateSentSQL, s.table), ids, s.now()); err != nil {
		_ = tx.Rollback(ctx)
		return &Error{Code: ErrCodeStore, Message: "marking rows sent failed", Err: err}
	}
	if err := tx.Commit(ctx); err != nil {
		return &Error{Code: ErrCodeStore, Message: "committing sent rows failed", Err: err}
	}
	return nil
}

// MarkFailed rolls the claim back and increments the attempts counter of the
// given rows so they are retried later.
func (s *PostgresStore) MarkFailed(ctx context.Context, ids []string) error {
	tx, err := s.takeTx()
	if err != nil {
		return err
	}
	_ = tx.Rollback(ctx)
	if _, err := s.db.Exec(ctx, fmt.Sprintf(pgUpdateAttemptsSQL, s.table), ids); err != nil {
		return &Error{Code: ErrCodeStore, Message: "incrementing attempts failed", Err: err}
	}
	return nil
}

// MarkDead rolls the claim back and moves the given rows to a terminal dead
// state with the failing cause, so they stop blocking other aggregates.
func (s *PostgresStore) MarkDead(ctx context.Context, ids []string, cause error) error {
	tx, err := s.takeTx()
	if err != nil {
		return err
	}
	_ = tx.Rollback(ctx)
	deadCause := ""
	if cause != nil {
		deadCause = cause.Error()
	}
	if _, err := s.db.Exec(ctx, fmt.Sprintf(pgUpdateDeadSQL, s.table), ids, s.now(), deadCause); err != nil {
		return &Error{Code: ErrCodeStore, Message: "marking rows dead failed", Err: err}
	}
	return nil
}

// Insert writes one event to the outbox table. A pgx.Tx also satisfies the
// DB interface, so rows can be inserted inside the caller's own transaction.
func (s *PostgresStore) Insert(ctx context.Context, e Event) error {
	if err := e.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(e.ID) == "" {
		buf := make([]byte, 16)
		if _, err := rand.Read(buf); err != nil {
			return &Error{Code: ErrCodeEntropy, Message: "generating an outbox row id failed", Err: err}
		}
		e.ID = hex.EncodeToString(buf)
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = s.now()
	}
	headers := []byte("{}")
	if e.Headers != nil {
		encoded, err := json.Marshal(e.Headers)
		if err != nil {
			return &Error{Code: ErrCodeInvalid, Message: "encoding headers failed", Err: err}
		}
		headers = encoded
	}
	if _, err := s.db.Exec(ctx, fmt.Sprintf(pgInsertSQL, s.table), e.ID, e.AggregateID, e.EventID, e.Topic, e.Payload, headers, e.CreatedAt); err != nil {
		return &Error{Code: ErrCodeStore, Message: "inserting outbox row failed", Err: err}
	}
	return nil
}
