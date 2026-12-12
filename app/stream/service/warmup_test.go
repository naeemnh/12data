package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/stream"
	"github.com/naeemnh/12data/internal/twelvedata"
)

func TestWarmup(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 30, 0, time.UTC)
	e := New(nil, slog.Default())
	e.now = func() time.Time { return now }
	for _, id := range []string{"a", "b"} {
		r, err := rule.Build(id, "u", rule.Draft{Symbols: []string{"EVAL:X", "ABC"}, Condition: json.RawMessage(`{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":1}}`)}, now)
		if err != nil {
			t.Fatal(err)
		}
		e.Watch(r)
	}
	var calls atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if q := r.URL.Query(); r.URL.Path != "/time_series" || q.Get("symbol") != "ABC" || q.Get("timezone") != "UTC" || q.Get("interval") != "1min" {
			t.Errorf("unexpected %s", r.URL)
		}
		_, _ = fmt.Fprint(w, `{"values":[{"datetime":"2026-01-02 12:00:00","close":"999"},{"datetime":"2026-01-02 11:59:00","close":"8"},{"datetime":"2026-01-02 11:58:00","close":"4"}]}`)
	}))
	defer api.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); e.RunWarmup(ctx, twelvedata.New(api.URL, "", twelvedata.NewLimiter(10))) }()
	defer func() { cancel(); <-done }()
	b := e.books["ABC"]
	spec := rule.IndicatorSpec{Name: "sma", Interval: "1min", Params: map[string]string{"time_period": "2"}}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		b.mu.Lock()
		v, ok := b.Indicator(spec)
		b.mu.Unlock()
		if ok {
			if v != 6 || calls.Load() != 1 {
				t.Fatalf("value %g calls %d", v, calls.Load())
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no warmup")
}

func TestWarmupOverlappingTicks(t *testing.T) {
	spec := rule.IndicatorSpec{Name: "sma", Interval: "1min", Params: map[string]string{"time_period": "2", "series_type": "high"}}
	fs := stream.Frames{}
	fs.Watch(spec, true)
	start := time.Unix(120, 0)
	fs.Advance(stream.Tick{Price: 10, Time: start})
	fs.Advance(stream.Tick{Price: 3, Time: start.Add(time.Second)})
	fs.Advance(stream.Tick{Price: 5, Time: start.Add(time.Minute)})
	fs["1min"].Warm([]stream.Candle{{Start: start.Add(-time.Minute), High: 4}, {Start: start, High: 100}})
	if got, ok := fs.Value(spec); !ok || got != 7 {
		t.Fatalf("warmup value %g", got)
	}
}
