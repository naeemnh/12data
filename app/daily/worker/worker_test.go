package worker

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	alertrepository "github.com/naeemnh/12data/app/alert/repository"
	"github.com/naeemnh/12data/app/daily/repository"
	"github.com/naeemnh/12data/app/rule"
	rulerepository "github.com/naeemnh/12data/app/rule/repository"
	"github.com/naeemnh/12data/internal/database"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// fakeSource serves candles per symbol from a map the test edits.
type fakeSource struct {
	mu        sync.Mutex
	series    map[string]twelvedata.Series
	rsi       map[string]map[string]float64
	prefetch  int // symbols asked for in batch requests
	indicator int
}

func (f *fakeSource) Prefetch(_ context.Context, symbols []string, _ int) (map[string]error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prefetch += len(symbols)
	return map[string]error{}, nil
}

func (f *fakeSource) Daily(_ context.Context, symbol string, _ int) (twelvedata.Series, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.series[symbol]
	s.Candles = append([]twelvedata.Candle(nil), s.Candles...)
	return s, nil
}

func (f *fakeSource) Indicator(_ context.Context, symbol string, _ rule.IndicatorSpec, _ int) (map[string]float64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.indicator++
	return f.rsi[symbol], nil
}

func (f *fakeSource) Field(context.Context, string, rule.FieldPath) (float64, bool, error) {
	return 0, false, nil
}

func (f *fakeSource) add(symbol, date string, close float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.series[symbol]
	s.Candles = append(s.Candles, twelvedata.Candle{Date: date, Close: close})
	f.series[symbol] = s
}

type env struct {
	t       *testing.T
	src     *fakeSource
	store   *repository.Store
	rules   *rulerepository.Repository
	alerts  *alertrepository.Repository
	clock   time.Time
	worker  *Worker
	created []*rule.Rule
}

func newEnv(t *testing.T) *env {
	db, err := database.Open(context.Background(), filepath.Join(t.TempDir(), "e.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	alerts := alertrepository.New(db)
	e := &env{
		t:      t,
		src:    &fakeSource{series: map[string]twelvedata.Series{}, rsi: map[string]map[string]float64{}},
		store:  repository.NewStore(db, alerts),
		rules:  rulerepository.New(db),
		alerts: alerts,
		clock:  time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC),
	}
	e.restart()
	return e
}

// restart builds a fresh worker on the same database, as after kill -9.
func (e *env) restart() {
	e.worker = New(e.src, e.store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.worker.now = func() time.Time { return e.clock }
	if err := e.worker.Load(context.Background(), e.created); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) rule(cond string, symbols ...string) *rule.Rule {
	r, err := rule.Build("r"+string(rune('0'+len(e.created))), "u1", rule.Draft{Symbols: symbols, Condition: []byte(cond)}, e.clock)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.rules.Insert(context.Background(), r); err != nil {
		e.t.Fatal(err)
	}
	e.created = append(e.created, r)
	e.worker.Watch(r)
	return r
}

func (e *env) round(at time.Time) []string {
	e.clock = at
	e.worker.Round(context.Background())
	all, err := e.alerts.ListByUser(context.Background(), "u1", time.Time{})
	if err != nil {
		e.t.Fatal(err)
	}
	var out []string
	for _, a := range all {
		out = append(out, a.RuleID+":"+a.Symbol+"@"+a.TriggeredAt.Format(time.DateOnly))
	}
	return out
}

func day(d int, h int) time.Time { return time.Date(2026, 12, d, h, 0, 0, 0, time.UTC) }

// rsiDaily makes a rule daily (not streaming) so the worker owns it.
const rsiAbove = `{"all":[{"left":{"price":{}},"op":"crosses_above","right":{"value":100}},
	{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":0}}]}`

func TestWorkerFiresOncePerNewCandleAndSurvivesRestart(t *testing.T) {
	e := newEnv(t)
	e.src.series["BTC/USD"] = twelvedata.Series{Timezone: time.UTC}
	e.src.add("BTC/USD", "2026-12-10", 90)
	e.src.add("BTC/USD", "2026-12-11", 110) // crossed before the rule existed
	e.src.rsi["BTC/USD"] = map[string]float64{"2026-12-10": 50, "2026-12-11": 50, "2026-12-12": 50, "2026-12-13": 50}
	e.rule(rsiAbove, "BTC/USD")

	if got := e.round(day(12, 10)); len(got) != 0 {
		t.Fatalf("history before the rule fired: %v", got)
	}
	calls := e.src.prefetch
	if got := e.round(day(12, 11)); len(got) != 0 || e.src.prefetch != calls {
		t.Fatalf("checked again before the next candle closed (prefetch %d → %d)", calls, e.src.prefetch)
	}

	e.src.add("BTC/USD", "2026-12-12", 95)
	e.round(day(13, 1))
	e.src.add("BTC/USD", "2026-12-13", 105)
	got := e.round(day(14, 1))
	if len(got) != 1 || got[0] != "r0:BTC/USD@2026-12-13" {
		t.Fatalf("alerts = %v, want one on the crossing candle", got)
	}

	e.restart()
	if got := e.round(day(14, 2)); len(got) != 1 {
		t.Fatalf("after restart alerts = %v, want no repeat", got)
	}
}

func TestWorkerWaitsForIndicatorValues(t *testing.T) {
	e := newEnv(t)
	e.src.series["ETH/USD"] = twelvedata.Series{Timezone: time.UTC}
	e.src.add("ETH/USD", "2026-12-11", 90)
	e.src.rsi["ETH/USD"] = map[string]float64{"2026-12-11": 50}
	e.rule(rsiAbove, "ETH/USD")
	e.round(day(12, 10))

	e.src.add("ETH/USD", "2026-12-12", 120) // RSI for the 12th not published yet
	if got := e.round(day(13, 1)); len(got) != 0 {
		t.Fatalf("fired without the indicator: %v", got)
	}
	e.src.rsi["ETH/USD"]["2026-12-12"] = 50
	if got := e.round(day(13, 2)); len(got) != 1 {
		t.Fatalf("alerts = %v, want the crossing once the indicator is in", got)
	}
}

func TestWorkerIgnoresStreamingRulesAndUnwatch(t *testing.T) {
	e := newEnv(t)
	e.rule(`{"left":{"price":{}},"op":"gt","right":{"value":1}}`, "AAPL")
	r := e.rule(rsiAbove, "MSFT")
	e.worker.Unwatch(r)
	e.round(day(12, 10))
	if e.src.prefetch != 0 {
		t.Fatalf("fetched %d symbols for streaming or deleted rules", e.src.prefetch)
	}
}

func TestSchedule(t *testing.T) {
	ny, _ := time.LoadLocation("America/New_York")
	series := func(last string) twelvedata.Series {
		return twelvedata.Series{Timezone: ny, Candles: []twelvedata.Candle{{Date: last, Close: 1}}}
	}
	// Tuesday 00:05 in New York, Monday's candle is in: next check is
	// Wednesday just after midnight New York time.
	now := time.Date(2026, 12, 15, 0, 5, 0, 0, ny)
	next, retries := schedule(now, series("2026-12-14"), 0)
	if want := time.Date(2026, 12, 16, 0, 2, 0, 0, ny); !next.Equal(want) || retries != 0 {
		t.Fatalf("next = %v (%d), want %v", next, retries, want)
	}
	// Monday's candle is late: retry in an hour, at most maxRetries times.
	next, retries = schedule(now, series("2026-12-11"), 0)
	if !next.Equal(now.Add(retry)) || retries != 1 {
		t.Fatalf("late data: next = %v (%d)", next, retries)
	}
	if next, _ = schedule(now, series("2026-12-11"), maxRetries); !next.Equal(time.Date(2026, 12, 16, 0, 2, 0, 0, ny)) {
		t.Fatalf("after %d retries next = %v, want the next midnight", maxRetries, next)
	}
}
