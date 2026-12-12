package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/naeemnh/12data/app/stream"
)

type fakeEngine struct {
	mu      sync.Mutex
	symbols []string
	changed chan struct{}
	ticks   chan []stream.Tick
}

func newFakeEngine(symbols ...string) *fakeEngine {
	return &fakeEngine{symbols: symbols, changed: make(chan struct{}, 1), ticks: make(chan []stream.Tick, 16)}
}

func (e *fakeEngine) Symbols() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.symbols...)
}

func (e *fakeEngine) SymbolsChanged() <-chan struct{} { return e.changed }

func (e *fakeEngine) Ingest(_ context.Context, ticks []stream.Tick) error {
	e.ticks <- append([]stream.Tick(nil), ticks...)
	return nil
}

func (e *fakeEngine) setSymbols(symbols ...string) {
	e.mu.Lock()
	e.symbols = symbols
	e.mu.Unlock()
	e.changed <- struct{}{}
}

// fakeServer accepts WebSocket connections and hands each to the test.
type fakeServer struct {
	*httptest.Server
	conns chan *websocket.Conn
	keys  chan string
}

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	s := &fakeServer{conns: make(chan *websocket.Conn, 4), keys: make(chan string, 4)}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		s.keys <- r.URL.Query().Get("apikey")
		s.conns <- c
		<-r.Context().Done()
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *fakeServer) accept(t *testing.T) *websocket.Conn {
	t.Helper()
	select {
	case c := <-s.conns:
		t.Cleanup(func() { _ = c.CloseNow() })
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("feed did not connect")
		return nil
	}
}

func startFeed(t *testing.T, srv *fakeServer, engine Engine, tune func(*Feed)) {
	t.Helper()
	f, err := New("ws"+strings.TrimPrefix(srv.URL, "http"), "secret", engine, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	f.minBackoff, f.maxBackoff = 10*time.Millisecond, 50*time.Millisecond
	if tune != nil {
		tune(f)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		f.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// expect reads client messages until one has the given action, skipping
// heartbeats, and returns its symbols.
func expect(t *testing.T, c *websocket.Conn, want string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			t.Fatalf("waiting for %q: %v", want, err)
		}
		var a action
		if err := json.Unmarshal(data, &a); err != nil {
			t.Fatal(err)
		}
		if a.Action == want {
			if a.Params == nil {
				return ""
			}
			return a.Params.Symbols
		}
		if a.Action != "heartbeat" {
			t.Fatalf("got %s, want %s", data, want)
		}
	}
}

func send(t *testing.T, c *websocket.Conn, msg string) {
	t.Helper()
	if err := c.Write(context.Background(), websocket.MessageText, []byte(msg)); err != nil {
		t.Fatal(err)
	}
}

func TestFeedSubscribesAndDeliversTicks(t *testing.T) {
	srv := newFakeServer(t)
	engine := newFakeEngine("BTC/USD", "EVAL:A", "EUR/USD")
	startFeed(t, srv, engine, nil)
	c := srv.accept(t)
	if key := <-srv.keys; key != "secret" {
		t.Fatalf("apikey %q", key)
	}

	if got := expect(t, c, "subscribe"); got != "BTC/USD,EUR/USD" {
		t.Fatalf("subscribed to %q; eval symbols must never be subscribed", got)
	}
	send(t, c, `{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD"}],"fails":[]}`)
	send(t, c, `{"event":"price","symbol":"BTC/USD","price":91000.5,"timestamp":1765551600}`)

	select {
	case got := <-engine.ticks:
		// Arrival (now) is long after the stamped minute: the tick is dated
		// at that minute's last millisecond.
		want := stream.Tick{Symbol: "BTC/USD", Price: 91000.5, Time: time.Unix(1765551600, 0).UTC().Add(time.Minute - time.Millisecond)}
		if len(got) != 1 || got[0] != want {
			t.Fatalf("ingested %v, want [%v]", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no tick reached the engine")
	}

	engine.setSymbols("ETH/USD", "EUR/USD")
	if got := expect(t, c, "unsubscribe"); got != "BTC/USD" {
		t.Fatalf("unsubscribed %q, want BTC/USD", got)
	}
	if got := expect(t, c, "subscribe"); got != "ETH/USD" {
		t.Fatalf("subscribed %q, want ETH/USD", got)
	}
}

func TestFeedBatchesTicks(t *testing.T) {
	srv := newFakeServer(t)
	engine := newFakeEngine("EUR/USD")
	startFeed(t, srv, engine, func(f *Feed) { f.batchWindow = 200 * time.Millisecond })
	c := srv.accept(t)
	expect(t, c, "subscribe")
	for i := range 3 {
		send(t, c, `{"event":"price","symbol":"EUR/USD","price":1.0`+string(rune('1'+i))+`,"timestamp":1765551600}`)
	}
	select {
	case got := <-engine.ticks:
		if len(got) != 3 {
			t.Fatalf("batch of %d ticks, want 3 in one batch", len(got))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no batch reached the engine")
	}
}

func TestFeedDrainsBoundedBacklogInOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	engine := newFakeEngine("EUR/USD")
	feed := &Feed{
		engine: engine, log: slog.New(slog.DiscardHandler),
		maxBatch: 2, batchWindow: 25 * time.Millisecond,
	}
	in := make(chan stream.Tick, 13)
	for i := range cap(in) {
		in <- stream.Tick{Symbol: "EUR/USD", Price: float64(i), Time: time.Unix(int64(i), 0)}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		feed.batch(ctx, in)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	seen := 0
	for _, size := range []int{8, 5} {
		select {
		case got := <-engine.ticks:
			if len(got) != size {
				t.Fatalf("batch has %d ticks, want %d", len(got), size)
			}
			for _, tick := range got {
				if tick.Symbol != "EUR/USD" || tick.Price != float64(seen) || tick.Time.Unix() != int64(seen) {
					t.Fatalf("tick %d arrived out of order: %+v", seen, tick)
				}
				seen++
			}
		case <-time.After(time.Second):
			t.Fatal("backlog did not reach the engine")
		}
	}
}

func TestFeedHeartbeatsAndReconnects(t *testing.T) {
	srv := newFakeServer(t)
	engine := newFakeEngine("BTC/USD")
	startFeed(t, srv, engine, func(f *Feed) {
		f.heartbeat = 20 * time.Millisecond
		f.readTimeout = 300 * time.Millisecond
	})

	first := srv.accept(t)
	expect(t, first, "subscribe")
	expect(t, first, "heartbeat")

	// The server goes silent: the feed must give up on it and resubscribe on
	// a new connection.
	second := srv.accept(t)
	if got := expect(t, second, "subscribe"); got != "BTC/USD" {
		t.Fatalf("resubscribed %q after reconnect", got)
	}

	// A connection closed by the server is replaced too.
	_ = second.Close(websocket.StatusGoingAway, "bye")
	third := srv.accept(t)
	expect(t, third, "subscribe")
}

func TestTickClock(t *testing.T) {
	minute := time.Date(2026, 12, 12, 9, 3, 0, 0, time.UTC)
	var c tickClock
	steps := []struct {
		name           string
		stamp, arrival time.Time
		want           time.Time
	}{
		{"arrival inside the stamped minute is used", minute, minute.Add(12500 * time.Millisecond), minute.Add(12500 * time.Millisecond)},
		{"same minute, later arrival", minute, minute.Add(40 * time.Second), minute.Add(40 * time.Second)},
		{"same minute arriving after it ended gets the minute's last millisecond", minute, minute.Add(61 * time.Second), minute.Add(time.Minute - time.Millisecond)},
		{"next minute, on time", minute.Add(time.Minute), minute.Add(62 * time.Second), minute.Add(62 * time.Second)},
		{"arrival before the stamp (clock skew) keeps the stamp", minute.Add(2 * time.Minute), minute.Add(119 * time.Second), minute.Add(2 * time.Minute)},
		{"arrival long after is dated at the end of its minute", minute.Add(3 * time.Minute), minute.Add(10 * time.Minute), minute.Add(4*time.Minute - time.Millisecond)},
	}
	prev := time.Time{}
	for _, s := range steps {
		got := c.at("BTC/USD", s.stamp, s.arrival)
		if !got.Equal(s.want) {
			t.Fatalf("%s: got %s, want %s", s.name, got, s.want)
		}
		if got.Before(prev) {
			t.Fatalf("%s: %s goes back before %s", s.name, got, prev)
		}
		prev = got
	}
	// Symbols are independent.
	if got := c.at("EUR/USD", minute, minute.Add(5*time.Second)); !got.Equal(minute.Add(5 * time.Second)) {
		t.Fatalf("EUR/USD: got %s", got)
	}
}

func TestFeedDatesTicksByArrivalWithinTheMinute(t *testing.T) {
	srv := newFakeServer(t)
	engine := newFakeEngine("BTC/USD")
	stamp := time.Date(2026, 12, 12, 9, 3, 0, 0, time.UTC)
	arrival := stamp.Add(12500 * time.Millisecond)
	startFeed(t, srv, engine, func(f *Feed) { f.now = func() time.Time { return arrival } })
	c := srv.accept(t)
	expect(t, c, "subscribe")
	send(t, c, `{"event":"price","symbol":"BTC/USD","price":91000.5,"timestamp":`+strconv.FormatInt(stamp.Unix(), 10)+`}`)
	select {
	case got := <-engine.ticks:
		if len(got) != 1 || !got[0].Time.Equal(arrival) {
			t.Fatalf("ingested %v, want time %s", got, arrival)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no tick reached the engine")
	}
}
