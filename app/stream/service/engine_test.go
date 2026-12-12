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

func TestIngestDropsStaleTicksOnly(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "engine.db"))
	ctx := context.Background()
	s.create(t, "u1", "BTC/USD", `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`)

	batch := []stream.Tick{
		{Symbol: "BTC/USD", Price: 9, Time: t0.Add(time.Second)},
		{Symbol: "BTC/USD", Price: 50, Time: t0}, // late: dropped, not a crossing
		{Symbol: "BTC/USD", Price: 9.5, Time: t0.Add(2 * time.Second)},
		{Symbol: "BTC/USD", Price: 11, Time: t0.Add(3 * time.Second)},
	}
	if err := s.engine.Ingest(ctx, batch); err != nil {
		t.Fatalf("live batch with a late tick: %v", err)
	}
	if n := s.count(t, "u1"); n != 1 {
		t.Fatalf("%d alerts, want 1: the late tick must be ignored, the crossing after it counted", n)
	}
	// Eval ticks keep the strict all-or-nothing rule.
	var order *stream.OrderError
	if err := s.engine.Process(ctx, batch); !errors.As(err, &order) {
		t.Fatalf("Process: want OrderError, got %v", err)
	}
}

// failingStore fails every commit while fail is set.
type failingStore struct {
	fail    bool
	commits []stream.Changes
}

func (f *failingStore) Load(context.Context) (map[stream.StateKey]rule.State, map[string]time.Time, error) {
	return nil, nil, nil
}

func (f *failingStore) Commit(_ context.Context, ch stream.Changes) error {
	if f.fail {
		return errors.New("disk full")
	}
	f.commits = append(f.commits, ch)
	return nil
}

func TestFailedCommitLeavesMemoryAsSaved(t *testing.T) {
	ctx := context.Background()
	store := &failingStore{}
	engine := service.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	r, err := rule.Build("r1", "u1", rule.Draft{Symbols: []string{"EVAL:A"},
		Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":10}}`)}, t0)
	if err != nil {
		t.Fatal(err)
	}
	engine.Watch(r)

	store.fail = true
	if err := engine.Process(ctx, ticks("EVAL:A", 11)); err == nil {
		t.Fatal("want the commit error")
	}
	// Had the engine kept Active=true in memory, this tick would not fire
	// and the alert would be lost for good. The cursor must not have moved
	// either, so the same timestamp is accepted again.
	store.fail = false
	if err := engine.Process(ctx, ticks("EVAL:A", 11)); err != nil {
		t.Fatal(err)
	}
	if len(store.commits) != 1 || len(store.commits[0].Alerts) != 1 {
		t.Fatalf("commits %+v, want one commit with one alert", store.commits)
	}
}

func TestSymbolsChangedSignalsNewAndGoneSymbols(t *testing.T) {
	engine := service.New(&failingStore{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	build := func(id, symbol string) *rule.Rule {
		r, err := rule.Build(id, "u1", rule.Draft{Symbols: []string{symbol},
			Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":1}}`)}, t0)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	signalled := func() bool {
		select {
		case <-engine.SymbolsChanged():
			return true
		default:
			return false
		}
	}
	a, b := build("r1", "BTC/USD"), build("r2", "BTC/USD")
	engine.Watch(a)
	if !signalled() {
		t.Fatal("first rule on a symbol: no signal")
	}
	engine.Watch(b)
	if signalled() {
		t.Fatal("second rule on the same symbol: symbols did not change")
	}
	engine.Unwatch(a)
	if signalled() {
		t.Fatal("symbol still watched by r2")
	}
	engine.Unwatch(b)
	if !signalled() || len(engine.Symbols()) != 0 {
		t.Fatal("last rule gone: want a signal and no symbols")
	}
}

func (f *failingStore) LoadFrames(context.Context) (map[string]stream.Frames, error) {
	return nil, nil
}

func (f *failingStore) LoadCandles(context.Context) (map[stream.HistoryKey][]stream.Candle, error) {
	return nil, nil
}
