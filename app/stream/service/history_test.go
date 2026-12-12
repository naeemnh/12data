package service_test

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/stream"
	"github.com/naeemnh/12data/app/stream/service"
	"github.com/naeemnh/12data/internal/database"
)

// sma5 is ready after five closed 1min candles.
const sma5 = `{"left":{"indicator":{"interval":"1min","name":"sma","time_period":5}},"op":"gt","right":{"value":1.10}}`

// minuteTicks returns one tick a minute from t0 + first minutes, priced
// 1 + minute/100.
func minuteTicks(symbol string, first, n int) []stream.Tick {
	out := make([]stream.Tick, n)
	for i := range out {
		m := first + i
		out[i] = stream.Tick{Symbol: symbol, Price: 1 + float64(m)/100, Time: t0.Add(time.Duration(m) * time.Minute)}
	}
	return out
}

func savedCandles(t *testing.T, path, symbol, interval string) int {
	t.Helper()
	db, err := database.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var n int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM eval_candles WHERE symbol = ? AND interval = ?`,
		symbol, interval).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// checkSeeded expects the rule to fire on minute 20 with sma want: 1.17 over
// the closes of minutes 15 to 19 when the minute-19 candle closes on that
// tick, 1.16 over minutes 14 to 18 when a restart lost that unfinished candle.
func checkSeeded(t *testing.T, s *system, user string, want float64) {
	t.Helper()
	if err := s.engine.Process(t.Context(), minuteTicks("EVAL:X", 20, 1)); err != nil {
		t.Fatal(err)
	}
	got, err := s.alerts.ListByUser(t.Context(), user, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d alerts, want 1 on the rule's first tick", len(got))
	}
	if v := got[0].Values["sma(1min,time_period=5)"]; v < want-1e-4 || v > want+1e-4 {
		t.Fatalf("sma = %v, want %v", v, want)
	}
}

func TestTicksBeforeARuleSeedItsIndicators(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "stream.db"))
	if err := s.engine.Process(t.Context(), minuteTicks("EVAL:X", 0, 20)); err != nil {
		t.Fatal(err)
	}
	s.create(t, "u", "EVAL:X", sma5)
	checkSeeded(t, s, "u", 1.17)
}

// Closed candles survive a restart. The unfinished candle of a symbol
// without indicator rules is not saved each batch (it would slow every burst
// commit), so the restart loses minute 19 and the rule is seeded from minutes
// 14 to 18: still ready on its first tick.
func TestEvalHistorySurvivesRestart(t *testing.T) {
	t.Run("rule added after restart", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "stream.db")
		a := start(t, path)
		if err := a.engine.Process(t.Context(), minuteTicks("EVAL:X", 0, 20)); err != nil {
			t.Fatal(err)
		}
		b := start(t, path)
		b.create(t, "u", "EVAL:X", sma5)
		checkSeeded(t, b, "u", 1.16)
	})
	t.Run("rule seeded before restart, no tick since", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "stream.db")
		a := start(t, path)
		if err := a.engine.Process(t.Context(), minuteTicks("EVAL:X", 0, 20)); err != nil {
			t.Fatal(err)
		}
		a.create(t, "u", "EVAL:X", sma5)
		checkSeeded(t, start(t, path), "u", 1.16)
	})
}

func TestEvalHistoryIsCapped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.db")
	s := start(t, path)
	n := stream.HistoryCap + 40
	if err := s.engine.Process(t.Context(), minuteTicks("EVAL:X", 0, n)); err != nil {
		t.Fatal(err)
	}
	if got := savedCandles(t, path, "EVAL:X", "1min"); got != stream.HistoryCap {
		t.Fatalf("saved %d 1min candles, want the cap %d", got, stream.HistoryCap)
	}
	if got, want := savedCandles(t, path, "EVAL:X", "5min"), (n-1)/5; got != want {
		t.Fatalf("saved %d 5min candles, want %d", got, want)
	}
	// The kept history is the latest: an sma over all of it is ready, and
	// its value is the mean of the last HistoryCap closes.
	s.create(t, "u", "EVAL:X",
		`{"left":{"indicator":{"interval":"1min","name":"sma","time_period":500}},"op":"gt","right":{"value":0}}`)
	if err := s.engine.Process(t.Context(), minuteTicks("EVAL:X", n, 1)); err != nil {
		t.Fatal(err)
	}
	got, err := s.alerts.ListByUser(t.Context(), "u", time.Time{})
	if err != nil || len(got) != 1 {
		t.Fatalf("alerts %+v err %v, want one", got, err)
	}
	// Closes of minutes n-500 .. n-1, priced 1 + m/100.
	want := 1 + float64(2*n-stream.HistoryCap-1)/2/100
	if v := got[0].Values["sma(1min,time_period=500)"]; v < want-1e-9 || v > want+1e-9 {
		t.Fatalf("sma = %v, want %v", v, want)
	}
}

func TestEvalHistoryOrderAndRealSymbols(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.db")
	s := start(t, path)
	if err := s.engine.Process(t.Context(), minuteTicks("EVAL:X", 0, 10)); err != nil {
		t.Fatal(err)
	}
	before := savedCandles(t, path, "EVAL:X", "1min")
	late := append(minuteTicks("EVAL:X", 20, 1), minuteTicks("EVAL:X", 5, 1)...)
	var order *stream.OrderError
	if err := s.engine.Process(t.Context(), late); !errors.As(err, &order) {
		t.Fatalf("err = %v, want an OrderError", err)
	}
	if got := savedCandles(t, path, "EVAL:X", "1min"); got != before {
		t.Fatalf("rejected batch saved candles: %d, want %d", got, before)
	}
	// Real symbols are warmed up from /time_series, not from their ticks.
	if err := s.engine.Process(t.Context(), minuteTicks("BTC/USD", 0, 10)); err != nil {
		t.Fatal(err)
	}
	if got := savedCandles(t, path, "BTC/USD", "1min"); got != 0 {
		t.Fatalf("saved %d candles for a real symbol, want 0", got)
	}
}

func TestFailedCommitRollsBackEvalHistory(t *testing.T) {
	store := &failingStore{}
	e := service.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := e.Process(t.Context(), minuteTicks("EVAL:X", 0, 15)); err != nil {
		t.Fatal(err)
	}
	store.fail = true
	if err := e.Process(t.Context(), minuteTicks("EVAL:X", 15, 5)); err == nil {
		t.Fatal("want the commit error")
	}
	// The same ticks are accepted again and close each candle once.
	store.fail = false
	if err := e.Process(t.Context(), minuteTicks("EVAL:X", 15, 5)); err != nil {
		t.Fatal(err)
	}
	var starts []time.Time
	for _, ch := range store.commits {
		for _, c := range ch.Candles {
			if c.Interval == "1min" {
				starts = append(starts, c.Candle.Start)
			}
		}
	}
	if len(starts) != 19 {
		t.Fatalf("saved %d 1min candles, want 19 (minutes 0 to 18), each once", len(starts))
	}
	for i, s := range starts {
		if !s.Equal(t0.Add(time.Duration(i) * time.Minute)) {
			t.Fatalf("candle %d starts at %v", i, s)
		}
	}
	// In-memory history matches what was saved: a new rule sees minutes 14 to 18.
	r, err := rule.Build("r", "u", rule.Draft{Symbols: []string{"EVAL:X"}, Condition: json.RawMessage(sma5)}, t0)
	if err != nil {
		t.Fatal(err)
	}
	e.Watch(r)
	if err := e.Process(t.Context(), minuteTicks("EVAL:X", 20, 1)); err != nil {
		t.Fatal(err)
	}
	alerts := store.commits[len(store.commits)-1].Alerts
	if len(alerts) != 1 || alerts[0].Values["sma(1min,time_period=5)"] < 1.1699 || alerts[0].Values["sma(1min,time_period=5)"] > 1.1701 {
		t.Fatalf("alerts %+v, want one with sma 1.17", alerts)
	}
}
