package service_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/stream"
	"github.com/naeemnh/12data/app/stream/service"
)

const smaRule = `{"left":{"indicator":{"interval":"1min","name":"sma","time_period":2}},"op":"gt","right":{"value":12}}`

func minutes(prices ...float64) []stream.Tick {
	batch := ticks("EVAL:A", prices...)
	for n := range batch {
		batch[n].Time = t0.Add(time.Duration(n) * time.Minute)
	}
	return batch
}

func TestIndicatorRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.db")
	a := start(t, path)
	a.create(t, "u", "EVAL:A", smaRule)
	batch := minutes(10, 12, 16, 999, 1)
	if err := a.engine.Process(t.Context(), batch[:3]); err != nil {
		t.Fatal(err)
	}
	if a.count(t, "u") != 0 {
		t.Fatal("used an open candle")
	}
	b := start(t, path)
	if err := b.engine.Process(t.Context(), batch[3:]); err != nil {
		t.Fatal(err)
	}
	got, err := b.alerts.ListByUser(t.Context(), "u", time.Time{})
	if err != nil || len(got) != 1 || got[0].Values["sma(1min,time_period=2)"] != 14 || !got[0].TriggeredAt.Equal(batch[3].Time) {
		t.Fatalf("alerts %+v err %v", got, err)
	}
}

func TestIndicatorRollback(t *testing.T) {
	store := &failingStore{}
	e := service.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	r, err := rule.Build("r", "u", rule.Draft{Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(smaRule)}, t0)
	if err != nil {
		t.Fatal(err)
	}
	e.Watch(r)
	batch := minutes(10, 12, 16, 1)
	if err := e.Process(t.Context(), batch[:3]); err != nil {
		t.Fatal(err)
	}
	store.fail = true
	if err := e.Process(t.Context(), batch[3:]); err == nil {
		t.Fatal("expected failure")
	}
	store.fail = false
	if err := e.Process(t.Context(), batch[3:]); err != nil {
		t.Fatal(err)
	}
	got := store.commits[1].Alerts
	if len(got) != 1 || got[0].Values["sma(1min,time_period=2)"] != 14 {
		t.Fatalf("retry alerts %+v", got)
	}
}
