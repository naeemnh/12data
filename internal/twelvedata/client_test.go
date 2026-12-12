package twelvedata

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientWaitsAfter429(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "apikey secret" {
			t.Errorf("Authorization = %q", got)
		}
		if r.URL.Query().Has("apikey") {
			t.Error("key leaked into the URL")
		}
		if calls.Add(1) == 1 {
			// Twelve Data reports a spent budget as 200 with an error body.
			_, _ = w.Write([]byte(`{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"ok","values":[]}`))
	}))
	defer srv.Close()

	l, clock := newTestLimiter(100, time.Date(2026, 12, 12, 15, 0, 45, 0, time.UTC))
	c := New(srv.URL, "secret", l)
	if _, err := c.Get(context.Background(), "time_series", url.Values{"symbol": {"AAPL"}}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", calls.Load())
	}
	if len(clock.waits) != 1 || clock.waits[0] != 15*time.Second {
		t.Fatalf("waits = %v, want to wait 15s for the next minute before retrying", clock.waits)
	}
}

func TestClientHTTP429(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	l, clock := newTestLimiter(100, time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC))
	_, err := New(srv.URL, "k", l).Get(context.Background(), "rsi", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusTooManyRequests {
		t.Fatalf("err = %v, want a 429 APIError after giving up", err)
	}
	if calls.Load() != maxAttempts || len(clock.waits) != maxAttempts-1 {
		t.Fatalf("calls = %d, waits = %v", calls.Load(), clock.waits)
	}
}

func TestClientErrorBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":404,"message":"symbol not found","status":"error"}`))
	}))
	defer srv.Close()
	_, err := New(srv.URL, "k", NewLimiter(10)).TimeSeries(context.Background(), "NOPE", "1day", 10)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || !apiErr.NotFound() || apiErr.Message != "symbol not found" {
		t.Fatalf("err = %v", err)
	}
}

func TestTimeSeriesOldestFirst(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"meta":{"exchange_timezone":"America/New_York"},"values":[
			{"datetime":"2026-12-11","close":"101.5"},{"datetime":"2026-12-10","close":"100"}],"status":"ok"}`))
	}))
	defer srv.Close()
	s, err := New(srv.URL, "k", NewLimiter(10)).TimeSeries(context.Background(), "AAPL", "1day", 2)
	if err != nil {
		t.Fatal(err)
	}
	if s.Timezone.String() != "America/New_York" || len(s.Candles) != 2 ||
		s.Candles[0] != (Candle{"2026-12-10", 100}) || s.Candles[1] != (Candle{"2026-12-11", 101.5}) {
		t.Fatalf("series = %+v", s)
	}
}

func TestTimeSeriesBatch(t *testing.T) {
	var symbols string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		symbols = r.URL.Query().Get("symbol")
		_, _ = w.Write([]byte(`{
			"AAPL":{"meta":{"exchange_timezone":"America/New_York"},"values":[{"datetime":"2026-12-11","close":"338.65"}],"status":"ok"},
			"BTC/USD":{"meta":{},"values":[{"datetime":"2026-12-12","close":"47668.28"}],"status":"ok"},
			"NOPE":{"code":404,"message":"**symbol** not found: NOPE","status":"error"}}`))
	}))
	defer srv.Close()
	l := NewLimiter(100)
	series, errs, err := New(srv.URL, "k", l).TimeSeriesBatch(context.Background(), []string{"AAPL", "BTC/USD", "NOPE"}, "1day", 2)
	if err != nil {
		t.Fatal(err)
	}
	if symbols != "AAPL,BTC/USD,NOPE" {
		t.Fatalf("symbol param = %q", symbols)
	}
	if series["AAPL"].Candles[0].Close != 338.65 || series["BTC/USD"].Timezone != time.UTC || len(series) != 2 {
		t.Fatalf("series = %+v", series)
	}
	var apiErr *APIError
	if !errors.As(errs["NOPE"], &apiErr) || !apiErr.NotFound() {
		t.Fatalf("errs = %v", errs)
	}
	if got := l.Usage().Total; got != 3 {
		t.Fatalf("credits = %d, want one per symbol", got)
	}
}

func TestPressReleases(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("symbol") {
		case "AAPL":
			_, _ = w.Write([]byte(`{"pagination":{},"press_releases":[
				{"id":"n2","datetime":"2026-12-03T14:57:00Z","title":"b"},
				{"id":"","datetime":"2026-12-02T10:00:00Z","title":"no id"},
				{"id":"n1","datetime":"2026-12-02T10:00:00Z","title":"a"}]}`))
		case "SPY":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":404,"message":"not found","status":"error"}`))
		default:
			_, _ = w.Write([]byte(`{"code":400,"message":"There is an error in the query","status":"error"}`))
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "k", NewLimiter(10))
	items, err := c.PressReleases(context.Background(), "AAPL", 10)
	if err != nil || len(items) != 2 || items[0].ID != "n2" || !items[1].Time.Equal(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("items = %+v, err = %v", items, err)
	}
	if items, err := c.PressReleases(context.Background(), "SPY", 10); err != nil || len(items) != 0 {
		t.Fatalf("no news: items = %v, err = %v", items, err)
	}
	if _, err := c.PressReleases(context.Background(), "BAD", 10); err == nil {
		t.Fatal("a rejected query must be an error, not an empty list")
	}
}
