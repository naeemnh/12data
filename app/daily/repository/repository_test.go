package repository

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// fakeAPI serves canned Twelve Data responses and counts calls per endpoint.
type fakeAPI struct {
	mu    sync.Mutex
	calls map[string]int
	srv   *httptest.Server
}

func newFakeAPI(t *testing.T, bodies map[string]string) *fakeAPI {
	f := &fakeAPI{calls: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Path[1:] + "?" + r.URL.Query().Get("symbol")
		f.mu.Lock()
		f.calls[key]++
		f.mu.Unlock()
		body, ok := bodies[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			body = `{"code":404,"message":"not found","status":"error"}`
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeAPI) count(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[key]
}

func newSource(f *fakeAPI, now time.Time) *Source {
	s := New(twelvedata.New(f.srv.URL, "k", twelvedata.NewLimiter(1000)))
	s.now = func() time.Time { return now }
	return s
}

const btc = `{"meta":{"exchange_timezone":"UTC"},"values":[
	{"datetime":"2026-12-12","close":"49000"},
	{"datetime":"2026-12-11","close":"50500"},
	{"datetime":"2026-12-10","close":"49900"}],"status":"ok"}`

func TestCandlesDropTodaysOpenCandleAndShareCalls(t *testing.T) {
	f := newFakeAPI(t, map[string]string{"time_series?BTC/USD": btc})
	src := newSource(f, time.Date(2026, 12, 12, 18, 0, 0, 0, time.UTC))
	for _, n := range []int{2, 1, 30} {
		got, err := src.Candles(context.Background(), "BTC/USD", n)
		if err != nil {
			t.Fatal(err)
		}
		if got[len(got)-1].Date != "2026-12-11" {
			t.Fatalf("last candle %s: today's open candle must not count", got[len(got)-1].Date)
		}
		if n == 1 && len(got) != 1 {
			t.Fatalf("n=1 returned %d candles", len(got))
		}
	}
	if c := f.count("time_series?BTC/USD"); c != 1 {
		t.Fatalf("time_series called %d times, want 1 shared call", c)
	}
}

func TestCandlesUnknownSymbol(t *testing.T) {
	src := newSource(newFakeAPI(t, nil), time.Now())
	_, err := src.Candles(context.Background(), "NOPE", 30)
	var verr *rule.ValidationError
	if !errors.As(err, &verr) || verr.Field != "symbols" {
		t.Fatalf("err = %v, want a validation error naming symbols", err)
	}
}

func TestIndicatorOutput(t *testing.T) {
	f := newFakeAPI(t, map[string]string{
		"macd?AAPL":   `{"values":[{"datetime":"2026-12-11","macd":"1.5","macd_signal":"1.2","macd_hist":"0.3"}],"status":"ok"}`,
		"bbands?AAPL": `{"values":[{"datetime":"2026-12-11","upper_band":"3","middle_band":"2","lower_band":"1"}],"status":"ok"}`,
	})
	src := newSource(f, time.Now())
	ctx := context.Background()

	v, err := src.Indicator(ctx, "AAPL", rule.IndicatorSpec{Name: "macd", Interval: "1day"}, 30)
	if err != nil || v["2026-12-11"] != 1.5 {
		t.Fatalf("macd default output = %v, %v; want the value named like the indicator", v, err)
	}
	v, err = src.Indicator(ctx, "AAPL", rule.IndicatorSpec{Name: "macd", Interval: "1day", Output: "macd_signal"}, 30)
	if err != nil || v["2026-12-11"] != 1.2 {
		t.Fatalf("macd_signal = %v, %v", v, err)
	}
	var verr *rule.ValidationError
	if _, err := src.Indicator(ctx, "AAPL", rule.IndicatorSpec{Name: "bbands", Interval: "1day"}, 30); !errors.As(err, &verr) {
		t.Fatalf("bbands without output: err = %v, want a validation error asking for output", err)
	}
}

func TestField(t *testing.T) {
	f := newFakeAPI(t, map[string]string{
		"earnings?AAPL": `{"meta":{},"earnings":[{"eps_actual":1.9,"surprise_prc":"3.2"},{"eps_actual":1.5}],"status":"ok"}`,
	})
	src := newSource(f, time.Now())
	ctx := context.Background()
	field := func(symbol string, path ...string) (float64, bool) {
		t.Helper()
		v, ok, err := src.Field(ctx, symbol, rule.FieldPath{Endpoint: "earnings", Path: path})
		if err != nil {
			t.Fatal(err)
		}
		return v, ok
	}
	if v, ok := field("AAPL", "earnings", "0", "surprise_prc"); !ok || v != 3.2 {
		t.Fatalf("earnings.0.surprise_prc = %v, %v", v, ok)
	}
	if v, ok := field("AAPL", "earnings", "1", "eps_actual"); !ok || v != 1.5 {
		t.Fatalf("earnings.1.eps_actual = %v, %v", v, ok)
	}
	for _, p := range [][]string{{"earnings", "5", "eps_actual"}, {"earnings", "x"}, {"nope"}, {"meta"}} {
		if _, ok := field("AAPL", p...); ok {
			t.Fatalf("path %v should have no value", p)
		}
	}
	if _, ok := field("SPY", "earnings", "0", "surprise_prc"); ok {
		t.Fatal("an endpoint with no data for the symbol should have no value")
	}
	if c := f.count("earnings?AAPL"); c != 1 {
		t.Fatalf("earnings called %d times, want 1", c)
	}
}
