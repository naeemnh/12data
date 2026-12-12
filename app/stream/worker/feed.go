// Package worker runs the live price feed: a Twelve Data WebSocket client
// that keeps one subscription per streamed symbol and hands ticks to the
// engine in small batches.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/naeemnh/12data/app/stream"
)

// Engine is what the feed needs from the stream engine.
type Engine interface {
	// Symbols lists every symbol some streaming rule watches.
	Symbols() []string
	// SymbolsChanged signals that Symbols may have changed.
	SymbolsChanged() <-chan struct{}
	// Ingest evaluates live ticks, dropping any older than their symbol's
	// last tick.
	Ingest(ctx context.Context, ticks []stream.Tick) error
}

// Feed keeps a WebSocket connection open, subscribed to exactly the engine's
// non-eval symbols, and reconnects with backoff when it drops.
type Feed struct {
	url    string
	engine Engine
	log    *slog.Logger

	heartbeat   time.Duration // how often to send a heartbeat (the docs ask for every 10 s)
	readTimeout time.Duration // reconnect when nothing, not even a heartbeat reply, arrives for this long
	batchWindow time.Duration // how long ticks may wait to be evaluated together
	maxBatch    int
	minBackoff  time.Duration
	maxBackoff  time.Duration
	chunk       int // symbols per subscribe message
	now         func() time.Time
}

// New returns a feed for the WebSocket endpoint at baseURL.
func New(baseURL, apiKey string, engine Engine, log *slog.Logger) (*Feed, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("feed url: %w", err)
	}
	q := u.Query()
	q.Set("apikey", apiKey)
	u.RawQuery = q.Encode()
	return &Feed{
		url:         u.String(),
		engine:      engine,
		log:         log.With("component", "feed"),
		heartbeat:   10 * time.Second,
		readTimeout: 30 * time.Second,
		batchWindow: 50 * time.Millisecond,
		maxBatch:    1000,
		minBackoff:  time.Second,
		maxBackoff:  15 * time.Second,
		chunk:       100,
		now:         time.Now,
	}, nil
}

// Run feeds the engine until ctx is cancelled.
func (f *Feed) Run(ctx context.Context) {
	ticks := make(chan stream.Tick, 4096)
	var wg sync.WaitGroup
	wg.Go(func() { f.batch(ctx, ticks) })
	defer wg.Wait()

	backoff := f.minBackoff
	for {
		started := time.Now()
		err := f.session(ctx, ticks)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > f.readTimeout {
			backoff = f.minBackoff // the connection was healthy for a while
		}
		f.log.WarnContext(ctx, "feed disconnected", "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, f.maxBackoff)
	}
}

// session runs one connection until it fails or ctx ends.
func (f *Feed) session(ctx context.Context, ticks chan<- stream.Tick) error {
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, resp, err := websocket.Dial(dialCtx, f.url, nil)
	cancel()
	if err != nil {
		// The server explains a refused handshake (bad key, plan limits) in
		// the body of a plain HTTP response.
		if resp != nil && resp.Body != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			return fmt.Errorf("dial: %w: %s", err, bytes.TrimSpace(body))
		}
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(1 << 20)
	f.log.InfoContext(ctx, "feed connected")

	subs := newSubscriptions()
	if err := f.sync(ctx, conn, subs); err != nil {
		return err
	}

	readErr := make(chan error, 1)
	go func() { readErr <- f.read(ctx, conn, subs, ticks) }()

	heartbeat := time.NewTicker(f.heartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = conn.Close(websocket.StatusNormalClosure, "shutting down")
			return ctx.Err()
		case err := <-readErr:
			return err
		case <-heartbeat.C:
			if err := f.send(ctx, conn, action{Action: "heartbeat"}); err != nil {
				return err
			}
		case <-f.engine.SymbolsChanged():
			if err := f.sync(ctx, conn, subs); err != nil {
				return err
			}
		}
	}
}

type action struct {
	Action string  `json:"action"`
	Params *params `json:"params,omitempty"`
}

type params struct {
	Symbols string `json:"symbols"`
}

// sync subscribes to the engine's symbols that are not subscribed yet and
// unsubscribes from the ones no rule watches any more. Eval symbols are
// never subscribed.
func (f *Feed) sync(ctx context.Context, conn *websocket.Conn, subs *subscriptions) error {
	var want []string
	for _, s := range f.engine.Symbols() {
		if !stream.IsEval(s) {
			want = append(want, s)
		}
	}
	add, remove := subs.diff(want)
	for _, step := range []struct {
		verb    string
		symbols []string
	}{{"unsubscribe", remove}, {"subscribe", add}} {
		verb := step.verb
		for part := range slices.Chunk(step.symbols, f.chunk) {
			if err := f.send(ctx, conn, action{Action: verb, Params: &params{Symbols: strings.Join(part, ",")}}); err != nil {
				return err
			}
			f.log.InfoContext(ctx, "feed "+verb, "symbols", part)
		}
	}
	subs.set(want)
	return nil
}

func (f *Feed) send(ctx context.Context, conn *websocket.Conn, a action) error {
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := conn.Write(writeCtx, websocket.MessageText, data); err != nil {
		return fmt.Errorf("send %s: %w", a.Action, err)
	}
	return nil
}

// message is any event from the server; fields are set according to Event.
type message struct {
	Event     string   `json:"event"`
	Symbol    string   `json:"symbol"`
	Price     *float64 `json:"price"`
	Timestamp float64  `json:"timestamp"`
	Status    string   `json:"status"`
	Fails     []struct {
		Symbol string `json:"symbol"`
	} `json:"fails"`
	Messages json.RawMessage `json:"messages"`
}

// read turns price events into ticks until the connection fails. A read that
// waits longer than readTimeout ends the connection, so a silent server is
// detected even though heartbeats are still being sent.
func (f *Feed) read(ctx context.Context, conn *websocket.Conn, subs *subscriptions, ticks chan<- stream.Tick) error {
	clock := tickClock{}
	for {
		readCtx, cancel := context.WithTimeout(ctx, f.readTimeout)
		_, data, err := conn.Read(readCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		var m message
		if err := json.Unmarshal(data, &m); err != nil {
			f.log.WarnContext(ctx, "feed: unreadable message", "err", err, "data", string(data))
			continue
		}
		switch m.Event {
		case "price":
			if m.Price == nil || m.Timestamp <= 0 {
				f.log.DebugContext(ctx, "feed: price event without price or timestamp", "data", string(data))
				continue
			}
			stamp := time.UnixMilli(int64(m.Timestamp * 1000)).UTC()
			at := clock.at(m.Symbol, stamp, f.now().UTC())
			for _, symbol := range subs.lookup(m.Symbol) {
				select {
				case ticks <- stream.Tick{Symbol: symbol, Price: *m.Price, Time: at}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		case "subscribe-status":
			if m.Status != "ok" || len(m.Fails) > 0 {
				f.log.WarnContext(ctx, "feed: subscription problem", "status", m.Status, "fails", m.Fails, "messages", m.Messages)
			}
		case "heartbeat", "unsubscribe-status":
		default:
			f.log.InfoContext(ctx, "feed: unexpected event", "data", string(data))
		}
	}
}

// tickClock dates live ticks. Twelve Data floors a price event's timestamp
// to the start of its minute, so within that minute the arrival time is the
// most precise estimate of when the tick happened. A tick that arrives after
// its minute ended (a trade at 09:03:59.9 arriving at 09:04:00.2) happened no
// later than the end of that minute, so it is dated at the minute's last
// millisecond: the latest time it can have happened, as arrival time is
// within the minute. Dating it at the start of the minute, or at an earlier
// tick's time, would add up to a minute of latency that never happened.
//
// Arrival times only move forward, so this never reorders ticks of one
// minute; a tick is never dated before the previous tick of its minute, so
// the engine does not drop it as out of order.
type tickClock struct {
	last  map[string]time.Time // symbol → time given to its last tick
	stamp map[string]time.Time // symbol → server timestamp of that tick
}

func (c *tickClock) at(symbol string, stamp, arrival time.Time) time.Time {
	if c.last == nil {
		c.last, c.stamp = map[string]time.Time{}, map[string]time.Time{}
	}
	at := stamp // arrival before the stamp: clock skew, trust the server
	switch end := stamp.Add(time.Minute); {
	case arrival.Before(stamp):
	case arrival.Before(end):
		at = arrival
	default:
		at = end.Add(-time.Millisecond)
	}
	if c.stamp[symbol].Equal(stamp) && at.Before(c.last[symbol]) {
		at = c.last[symbol]
	}
	c.last[symbol], c.stamp[symbol] = at, stamp
	return at
}

// batch evaluates ticks in micro-batches: the first tick waits at most
// batchWindow for others to share its database transaction.
func (f *Feed) batch(ctx context.Context, in <-chan stream.Tick) {
	buf := make([]stream.Tick, 0, f.maxBatch)
	for {
		select {
		case <-ctx.Done():
			return
		case t := <-in:
			buf = append(buf[:0], t)
		}
		window := time.NewTimer(f.batchWindow)
	fill:
		for len(buf) < f.maxBatch {
			select {
			case t := <-in:
				buf = append(buf, t)
			case <-window.C:
				break fill
			case <-ctx.Done():
				window.Stop()
				return
			}
		}
		window.Stop()
		if len(buf) == f.maxBatch {
			// When caught up, never wait beyond the existing window. When
			// behind, drain only an already-queued, bounded FIFO snapshot
			// so one commit can persist more ticks without building a new queue.
			for range min(len(in), 3*f.maxBatch) {
				select {
				case <-ctx.Done():
					return
				case t := <-in:
					buf = append(buf, t)
				}
			}
		}
		if err := f.engine.Ingest(ctx, buf); err != nil && !errors.Is(err, context.Canceled) {
			f.log.ErrorContext(ctx, "feed: ticks not applied", "ticks", len(buf), "err", err)
		}
	}
}

// subscriptions is the set of symbols the current connection subscribed to,
// indexed case-insensitively because the server may answer with its own
// spelling of a symbol.
type subscriptions struct {
	mu      sync.RWMutex
	symbols map[string][]string // upper-case symbol → engine symbols
}

func newSubscriptions() *subscriptions {
	return &subscriptions{symbols: map[string][]string{}}
}

func (s *subscriptions) diff(want []string) (add, remove []string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	have := map[string]bool{}
	for _, list := range s.symbols {
		for _, symbol := range list {
			have[symbol] = true
		}
	}
	wanted := map[string]bool{}
	for _, symbol := range want {
		if !have[symbol] {
			add = append(add, symbol)
		}
		delete(have, symbol)
		wanted[strings.ToUpper(symbol)] = true
	}
	for symbol := range have {
		// The server does not tell "btc/usd" from "BTC/USD"; keep it while
		// any spelling is still wanted.
		if !wanted[strings.ToUpper(symbol)] {
			remove = append(remove, symbol)
		}
	}
	slices.Sort(remove)
	return add, remove
}

func (s *subscriptions) set(symbols []string) {
	index := make(map[string][]string, len(symbols))
	for _, symbol := range symbols {
		key := strings.ToUpper(symbol)
		index[key] = append(index[key], symbol)
	}
	s.mu.Lock()
	s.symbols = index
	s.mu.Unlock()
}

func (s *subscriptions) lookup(symbol string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.symbols[strings.ToUpper(symbol)]
}
