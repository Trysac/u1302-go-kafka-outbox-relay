package gokafkaoutboxrelay_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

type rawRow struct {
	id        string
	aggregate string
	eventID   string
	topic     string
	payload   []byte
	headers   []byte
	attempts  int
	createdAt time.Time
}

type fakeRows struct {
	pgx.Rows
	rows    []rawRow
	i       int
	scanErr error
	err     error
}

func (r *fakeRows) Next() bool {
	if r.i < len(r.rows) {
		r.i++
		return true
	}
	return false
}

func (r *fakeRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	row := r.rows[r.i-1]
	*dest[0].(*string) = row.id
	*dest[1].(*string) = row.aggregate
	*dest[2].(*string) = row.eventID
	*dest[3].(*string) = row.topic
	*dest[4].(*[]byte) = row.payload
	*dest[5].(*[]byte) = row.headers
	*dest[6].(*int) = row.attempts
	*dest[7].(*time.Time) = row.createdAt
	return nil
}

func (r *fakeRows) Close() {}

func (r *fakeRows) Err() error { return r.err }

type execCall struct {
	sql  string
	args []any
}

type fakeTx struct {
	pgx.Tx
	rows      []rawRow
	querySQL  string
	queryArgs []any
	queryErr  error
	scanErr   error
	rowsErr   error
	execErr   error
	commitErr error
	committed bool
	rolled    bool
	execs     []execCall
}

func (tx *fakeTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	tx.querySQL = sql
	tx.queryArgs = args
	if tx.queryErr != nil {
		return nil, tx.queryErr
	}
	return &fakeRows{rows: tx.rows, scanErr: tx.scanErr, err: tx.rowsErr}, nil
}

func (tx *fakeTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.execs = append(tx.execs, execCall{sql: sql, args: args})
	if tx.execErr != nil {
		return pgconn.NewCommandTag(""), tx.execErr
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (tx *fakeTx) Commit(context.Context) error {
	if tx.commitErr != nil {
		return tx.commitErr
	}
	tx.committed = true
	return nil
}

func (tx *fakeTx) Rollback(context.Context) error {
	tx.rolled = true
	return nil
}

type fakeDB struct {
	tx       *fakeTx
	beginErr error
	execErr  error
	execs    []execCall
}

func (db *fakeDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected DB.Query")
}

func (db *fakeDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	db.execs = append(db.execs, execCall{sql: sql, args: args})
	if db.execErr != nil {
		return pgconn.NewCommandTag(""), db.execErr
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (db *fakeDB) Begin(context.Context) (pgx.Tx, error) {
	if db.beginErr != nil {
		return nil, db.beginErr
	}
	return db.tx, nil
}

func TestNewPostgresStore(t *testing.T) {
	if _, err := relay.NewPostgresStore(nil); err == nil {
		t.Fatal("a nil db must be rejected")
	}
	for _, name := range []string{"bad name", "9x", "a;b", ""} {
		if _, err := relay.NewPostgresStore(&fakeDB{}, relay.WithTable(name)); err == nil {
			t.Fatalf("table %q must be rejected", name)
		}
	}
	if _, err := relay.NewPostgresStore(&fakeDB{}, relay.WithPGNow(nil)); err == nil {
		t.Fatal("a nil now function must be rejected")
	}
	if _, err := relay.NewPostgresStore(&fakeDB{}, relay.WithTable("outbox_events")); err != nil {
		t.Fatalf("valid store: %v", err)
	}
}

func TestPostgresClaim(t *testing.T) {
	now := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	tx := &fakeTx{rows: []rawRow{
		{id: "r1", aggregate: "a", eventID: "e1", topic: "orders", payload: []byte("p1"), headers: []byte(`{"trace":"t1"}`), attempts: 2, createdAt: now},
		{id: "r2", aggregate: "b", eventID: "e2", topic: "orders", payload: []byte("p2"), createdAt: now},
	}}
	db := &fakeDB{tx: tx}
	s, err := relay.NewPostgresStore(db, relay.WithPGNow(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	events, err := s.Claim(context.Background(), 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("claimed %d events, want 2", len(events))
	}
	first := events[0]
	if first.ID != "r1" || first.AggregateID != "a" || first.EventID != "e1" || first.Topic != "orders" || string(first.Payload) != "p1" || first.Attempts != 2 || !first.CreatedAt.Equal(now) {
		t.Fatalf("first event = %+v", first)
	}
	if first.Headers["trace"] != "t1" {
		t.Fatalf("headers = %v", first.Headers)
	}
	if events[1].Headers != nil {
		t.Fatalf("headers = %v, want nil", events[1].Headers)
	}
	// The claim must use SELECT ... FOR UPDATE SKIP LOCKED on the outbox table.
	if !strings.Contains(tx.querySQL, "FOR UPDATE SKIP LOCKED") {
		t.Fatalf("claim SQL %q must lock with SKIP LOCKED", tx.querySQL)
	}
	if !strings.Contains(tx.querySQL, "FROM outbox") {
		t.Fatalf("claim SQL %q must read the outbox table", tx.querySQL)
	}
	if got := tx.queryArgs[0]; got != 10 {
		t.Fatalf("limit arg = %v, want 10", got)
	}
	// A second claim before the batch is finished is rejected.
	if _, err := s.Claim(context.Background(), 10); err == nil {
		t.Fatal("overlapping claims must be rejected")
	}
}

func TestPostgresClaimNoRows(t *testing.T) {
	tx := &fakeTx{}
	db := &fakeDB{tx: tx}
	s, _ := relay.NewPostgresStore(db)
	events, err := s.Claim(context.Background(), 5)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("claimed %d, want 0", len(events))
	}
	if !tx.rolled {
		t.Fatal("an empty claim must roll back")
	}
	if err := s.MarkSent(context.Background(), []string{"x"}); err == nil {
		t.Fatal("finishing a non-existent claim must be rejected")
	}
}

func TestPostgresClaimLimit(t *testing.T) {
	s, _ := relay.NewPostgresStore(&fakeDB{})
	if _, err := s.Claim(context.Background(), 0); err == nil {
		t.Fatal("limit 0 must be rejected")
	}
}

func TestPostgresClaimErrors(t *testing.T) {
	ctx := context.Background()
	tx := &fakeTx{queryErr: errors.New("bad sql")}
	s, _ := relay.NewPostgresStore(&fakeDB{tx: tx})
	if _, err := s.Claim(ctx, 5); err == nil {
		t.Fatal("a query error must propagate")
	}
	if !tx.rolled {
		t.Fatal("a failed claim must roll back")
	}
	tx2 := &fakeTx{scanErr: errors.New("type mismatch"), rows: []rawRow{{id: "r1"}}}
	s2, _ := relay.NewPostgresStore(&fakeDB{tx: tx2})
	if _, err := s2.Claim(ctx, 5); err == nil {
		t.Fatal("a scan error must propagate")
	}
	if !tx2.rolled {
		t.Fatal("a failed claim must roll back")
	}
	tx3 := &fakeTx{rowsErr: errors.New("connection lost"), rows: []rawRow{{id: "r1"}}}
	s3, _ := relay.NewPostgresStore(&fakeDB{tx: tx3})
	if _, err := s3.Claim(ctx, 5); err == nil {
		t.Fatal("a rows error must propagate")
	}
	if !tx3.rolled {
		t.Fatal("a failed claim must roll back")
	}
	tx4 := &fakeTx{rows: []rawRow{{id: "r1", aggregate: "a", eventID: "e", topic: "t", headers: []byte("{not json")}}}
	s4, _ := relay.NewPostgresStore(&fakeDB{tx: tx4})
	if _, err := s4.Claim(ctx, 5); err == nil {
		t.Fatal("bad header JSON must propagate")
	}
	if !tx4.rolled {
		t.Fatal("a failed claim must roll back")
	}
	s5, _ := relay.NewPostgresStore(&fakeDB{beginErr: errors.New("no connection")})
	if _, err := s5.Claim(ctx, 5); err == nil {
		t.Fatal("a begin error must propagate")
	}
}

func TestPostgresMarkSent(t *testing.T) {
	now := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	tx := &fakeTx{rows: []rawRow{{id: "r1", aggregate: "a", eventID: "e", topic: "t"}}}
	db := &fakeDB{tx: tx}
	s, _ := relay.NewPostgresStore(db, relay.WithPGNow(func() time.Time { return now }))
	if _, err := s.Claim(context.Background(), 5); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := s.MarkSent(context.Background(), []string{"r1"}); err != nil {
		t.Fatalf("MarkSent: %v", err)
	}
	if !tx.committed {
		t.Fatal("MarkSent must commit the claim")
	}
	if len(tx.execs) != 1 {
		t.Fatalf("execs = %d, want 1", len(tx.execs))
	}
	if !strings.Contains(tx.execs[0].sql, "sent_at = $2") {
		t.Fatalf("sql = %q", tx.execs[0].sql)
	}
	ids, ok := tx.execs[0].args[0].([]string)
	if !ok || len(ids) != 1 || ids[0] != "r1" {
		t.Fatalf("ids arg = %v", tx.execs[0].args[0])
	}
	if got := tx.execs[0].args[1]; got != now {
		t.Fatalf("sent_at arg = %v, want %v", got, now)
	}
}

func TestPostgresMarkSentErrors(t *testing.T) {
	ctx := context.Background()
	s, _ := relay.NewPostgresStore(&fakeDB{})
	if err := s.MarkSent(ctx, nil); err == nil {
		t.Fatal("finishing a non-existent claim must be rejected")
	}
	tx := &fakeTx{rows: []rawRow{{id: "r1"}}, execErr: errors.New("write failed")}
	s2, _ := relay.NewPostgresStore(&fakeDB{tx: tx})
	if _, err := s2.Claim(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := s2.MarkSent(ctx, []string{"r1"}); err == nil {
		t.Fatal("an exec error must propagate")
	}
	if !tx.rolled {
		t.Fatal("a failed MarkSent must roll back")
	}
	tx3 := &fakeTx{rows: []rawRow{{id: "r1"}}, commitErr: errors.New("commit failed")}
	s3, _ := relay.NewPostgresStore(&fakeDB{tx: tx3})
	if _, err := s3.Claim(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := s3.MarkSent(ctx, []string{"r1"}); err == nil {
		t.Fatal("a commit error must propagate")
	}
}

func TestPostgresMarkFailedAndDead(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	tx := &fakeTx{rows: []rawRow{{id: "r1"}}}
	db := &fakeDB{tx: tx}
	s, _ := relay.NewPostgresStore(db, relay.WithPGNow(func() time.Time { return now }))
	if _, err := s.Claim(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkFailed(ctx, []string{"r1"}); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}
	if !tx.rolled {
		t.Fatal("MarkFailed must roll back the claim")
	}
	if len(db.execs) != 1 || !strings.Contains(db.execs[0].sql, "attempts = attempts + 1") {
		t.Fatalf("execs = %+v", db.execs)
	}
	tx2 := &fakeTx{rows: []rawRow{{id: "r2"}}}
	db2 := &fakeDB{tx: tx2}
	s2, _ := relay.NewPostgresStore(db2, relay.WithPGNow(func() time.Time { return now }))
	if _, err := s2.Claim(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := s2.MarkDead(ctx, []string{"r2"}, errors.New("poison payload")); err != nil {
		t.Fatalf("MarkDead: %v", err)
	}
	if !tx2.rolled {
		t.Fatal("MarkDead must roll back the claim")
	}
	if len(db2.execs) != 1 || !strings.Contains(db2.execs[0].sql, "dead_at = $2") {
		t.Fatalf("execs = %+v", db2.execs)
	}
	if got := db2.execs[0].args[2]; got != "poison payload" {
		t.Fatalf("dead cause = %v, want the cause text", got)
	}
}

func TestPostgresMarkFailedAndDeadErrors(t *testing.T) {
	ctx := context.Background()
	s, _ := relay.NewPostgresStore(&fakeDB{})
	if err := s.MarkFailed(ctx, nil); err == nil {
		t.Fatal("finishing a non-existent claim must be rejected")
	}
	if err := s.MarkDead(ctx, nil, nil); err == nil {
		t.Fatal("finishing a non-existent claim must be rejected")
	}
	tx := &fakeTx{rows: []rawRow{{id: "r1"}}}
	db := &fakeDB{tx: tx, execErr: errors.New("write failed")}
	s2, _ := relay.NewPostgresStore(db)
	if _, err := s2.Claim(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := s2.MarkFailed(ctx, []string{"r1"}); err == nil {
		t.Fatal("an exec error must propagate")
	}
	tx3 := &fakeTx{rows: []rawRow{{id: "r1"}}}
	db3 := &fakeDB{tx: tx3, execErr: errors.New("write failed")}
	s3, _ := relay.NewPostgresStore(db3)
	if _, err := s3.Claim(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := s3.MarkDead(ctx, []string{"r1"}, nil); err == nil {
		t.Fatal("an exec error must propagate")
	}
}

func TestPostgresInsert(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	db := &fakeDB{}
	s, _ := relay.NewPostgresStore(db, relay.WithPGNow(func() time.Time { return now }))
	ev := relay.Event{ID: "r1", AggregateID: "a", EventID: "e1", Topic: "orders", Payload: []byte("p"), Headers: map[string]string{"trace": "t"}}
	if err := s.Insert(ctx, ev); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if len(db.execs) != 1 || !strings.Contains(db.execs[0].sql, "INSERT INTO outbox") {
		t.Fatalf("execs = %+v", db.execs)
	}
	if got := db.execs[0].args[0]; got != "r1" {
		t.Fatalf("id arg = %v", got)
	}
	if got := db.execs[0].args[5].([]byte); string(got) != `{"trace":"t"}` {
		t.Fatalf("headers arg = %s", got)
	}
	if got := db.execs[0].args[6].(time.Time); !got.Equal(now) {
		t.Fatalf("created_at arg = %v", got)
	}
	// A blank id is generated, nil headers become {} and a zero CreatedAt
	// becomes the injected now.
	db2 := &fakeDB{}
	s2, _ := relay.NewPostgresStore(db2, relay.WithPGNow(func() time.Time { return now }))
	if err := s2.Insert(ctx, relay.Event{AggregateID: "a", EventID: "e2", Topic: "orders"}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	id, ok := db2.execs[0].args[0].(string)
	if !ok || len(id) != 32 {
		t.Fatalf("generated id = %v, want 32 hex chars", db2.execs[0].args[0])
	}
	if got := db2.execs[0].args[5].([]byte); string(got) != "{}" {
		t.Fatalf("headers arg = %s", got)
	}
	// Invalid events are rejected before touching the database.
	if err := s2.Insert(ctx, relay.Event{AggregateID: "", EventID: "e", Topic: "t"}); err == nil {
		t.Fatal("an invalid event must be rejected")
	}
	if got := len(db2.execs); got != 1 {
		t.Fatalf("execs = %d, want 1", got)
	}
	// Database failures propagate.
	db3 := &fakeDB{execErr: errors.New("insert failed")}
	s3, _ := relay.NewPostgresStore(db3)
	if err := s3.Insert(ctx, relay.Event{ID: "r", AggregateID: "a", EventID: "e", Topic: "t"}); err == nil {
		t.Fatal("an exec error must propagate")
	}
}
