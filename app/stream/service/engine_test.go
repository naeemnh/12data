package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	alertrepository "github.com/naeemnh/12data/app/alert/repository"
	"github.com/naeemnh/12data/app/rule"
	rulerepository "github.com/naeemnh/12data/app/rule/repository"
	ruleservice "github.com/naeemnh/12data/app/rule/service"
	"github.com/naeemnh/12data/app/stream"
	streamrepository "github.com/naeemnh/12data/app/stream/repository"
	"github.com/naeemnh/12data/app/stream/service"
	"github.com/naeemnh/12data/internal/database"
)

// system is one engine process on a database file, so a test can "restart"
// by opening a second system on the same file.
type system struct {
	engine *service.Engine
	rules  *ruleservice.Service
	alerts *alertrepository.Repository
}

func start(t *testing.T, path string) *system {
	t.Helper()
	ctx := context.Background()
	db, err := database.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	alerts := alertrepository.New(db)
	rules := rulerepository.New(db)
	engine := service.New(streamrepository.New(db, alerts), slog.New(slog.NewTextHandler(io.Discard, nil)))
	all, err := rules.All(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Load(ctx, all); err != nil {
		t.Fatal(err)
	}
	return &system{engine: engine, rules: ruleservice.New(rules, engine), alerts: alerts}
}

func (s *system) create(t *testing.T, user, symbol, cond string) string {
	t.Helper()
	r, err := s.rules.Create(context.Background(), user, rule.Draft{Symbols: []string{symbol}, Condition: json.RawMessage(cond)})
	if err != nil {
		t.Fatal(err)
	}
	return r.ID
}

func (s *system) count(t *testing.T, user string) int {
	t.Helper()
	got, err := s.alerts.ListByUser(context.Background(), user, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	return len(got)
}

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func ticks(symbol string, prices ...float64) []stream.Tick {
	out := make([]stream.Tick, len(prices))
	for i, p := range prices {
		out[i] = stream.Tick{Symbol: symbol, Price: p, Time: t0.Add(time.Duration(i) * time.Second)}
	}
	return out
}

func TestFiresOnceAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	ctx := context.Background()

	a := start(t, path)
	a.create(t, "u1", "EVAL:A", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	a.create(t, "u1", "EVAL:A", `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`)
	if err := a.engine.Process(ctx, ticks("EVAL:A", 9, 9.5)); err != nil {
		t.Fatal(err)
	}
	if n := a.count(t, "u1"); n != 1 {
		t.Fatalf("before restart: %d alerts, want 1", n)
	}

	// Restart: same file, fresh process. The always-true rule must not fire
	// again, and the crossing must remember the previous tick (9.5).
	b := start(t, path)
	later := []stream.Tick{{Symbol: "EVAL:A", Price: 11, Time: t0.Add(time.Minute)}}
	if err := b.engine.Process(ctx, later); err != nil {
		t.Fatal(err)
	}
	if n := b.count(t, "u1"); n != 2 {
		t.Fatalf("after restart: %d alerts, want 2 (no repeat, one crossing)", n)
	}

	// Order is enforced across the restart too.
	var order *stream.OrderError
	if err := b.engine.Process(ctx, ticks("EVAL:A", 1)); !errors.As(err, &order) {
		t.Fatalf("want OrderError for a tick before the saved cursor, got %v", err)
	}
}

func TestOutOfOrderBatchChangesNothing(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "engine.db"))
	ctx := context.Background()
	s.create(t, "u1", "EVAL:A", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)

	batch := []stream.Tick{
		{Symbol: "EVAL:A", Price: 1, Time: t0.Add(time.Second)},
		{Symbol: "EVAL:A", Price: 1, Time: t0},
	}
	var order *stream.OrderError
	if err := s.engine.Process(ctx, batch); !errors.As(err, &order) || order.Index != 1 {
		t.Fatalf("want OrderError at index 1, got %v", err)
	}
	if n := s.count(t, "u1"); n != 0 {
		t.Fatalf("rejected batch produced %d alerts", n)
	}
	// The rejected batch did not move the cursor, so t0 is still accepted.
	if err := s.engine.Process(ctx, batch[1:]); err != nil {
		t.Fatal(err)
	}
	if n := s.count(t, "u1"); n != 1 {
		t.Fatalf("%d alerts, want 1", n)
	}
}

func TestOnlyOwnSymbolAndUser(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "engine.db"))
	ctx := context.Background()
	s.create(t, "u1", "EVAL:A", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	s.create(t, "u2", "EVAL:B", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)

	if err := s.engine.Process(ctx, ticks("EVAL:A", 1)); err != nil {
		t.Fatal(err)
	}
	if n := s.count(t, "u1"); n != 1 {
		t.Fatalf("u1: %d alerts, want 1", n)
	}
	if n := s.count(t, "u2"); n != 0 {
		t.Fatalf("u2: %d alerts from another symbol's tick", n)
	}
}

func TestDeletedRuleStopsFiring(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "engine.db"))
	ctx := context.Background()
	id := s.create(t, "u1", "EVAL:A", `{"left":{"price":{}},"op":"gt","right":{"value":10}}`)
	if err := s.rules.Delete(ctx, "u1", id); err != nil {
		t.Fatal(err)
	}
	if err := s.engine.Process(ctx, ticks("EVAL:A", 11)); err != nil {
		t.Fatal(err)
	}
	if n := s.count(t, "u1"); n != 0 {
		t.Fatalf("deleted rule fired %d times", n)
	}
	if err := s.rules.Delete(ctx, "u1", id); !errors.Is(err, rule.ErrNotFound) {
		t.Fatalf("second delete: want ErrNotFound, got %v", err)
	}
}
