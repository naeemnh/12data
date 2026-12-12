// Package service matches ticks against rules and records alerts.
package service

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/stream"
	"github.com/naeemnh/12data/internal/id"
)

// Store persists what the engine needs to resume after a restart.
type Store interface {
	Load(ctx context.Context) (map[stream.StateKey]rule.State, map[string]time.Time, error)
	Commit(ctx context.Context, ch stream.Changes) error
}

// Engine keeps an index from symbol to the streaming rules that watch it, so
// a tick only touches the rules for its own symbol.
type Engine struct {
	store Store
	log   *slog.Logger
	now   func() time.Time

	mu    sync.RWMutex
	books map[string]*book
}

// New returns an engine with no rules. Call Load before serving.
func New(store Store, log *slog.Logger) *Engine {
	return &Engine{store: store, log: log, now: time.Now, books: map[string]*book{}}
}

// book is everything the engine knows about one symbol. Its mutex serialises
// ticks for the symbol, which keeps them in timestamp order.
type book struct {
	mu       sync.Mutex
	lastTick time.Time
	price    float64
	hasPrice bool
	watches  map[string]*watch // by rule ID
}

type watch struct {
	rule  *rule.Rule
	state rule.State
}

// book is the rule.Snapshot for its symbol's latest tick.
func (b *book) Price() (float64, bool) { return b.price, b.hasPrice }

// Indicator has no values yet: stream indicators are not computed.
func (b *book) Indicator(rule.IndicatorSpec) (float64, bool) { return 0, false }

// Field is never available on the stream: fields belong to daily rules.
func (b *book) Field(rule.FieldPath) (float64, bool) { return 0, false }

// Load starts watching rules and restores saved state.
func (e *Engine) Load(ctx context.Context, rules []*rule.Rule) error {
	states, cursors, err := e.store.Load(ctx)
	if err != nil {
		return fmt.Errorf("load stream state: %w", err)
	}
	for _, r := range rules {
		e.Watch(r)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for key, st := range states {
		if b, ok := e.books[key.Symbol]; ok {
			if w, ok := b.watches[key.RuleID]; ok {
				w.state = st
			}
		}
	}
	for symbol, t := range cursors {
		e.bookLocked(symbol).lastTick = t
	}
	return nil
}

// Watch starts checking a rule on its symbols' ticks. Rules with daily
// operands are not streaming rules and are ignored.
func (e *Engine) Watch(r *rule.Rule) {
	if !r.Program.Streaming() {
		return
	}
	for _, symbol := range r.Symbols {
		e.mu.Lock()
		b := e.bookLocked(symbol)
		e.mu.Unlock()
		b.mu.Lock()
		b.watches[r.ID] = &watch{rule: r}
		b.mu.Unlock()
	}
}

// Unwatch stops checking a rule.
func (e *Engine) Unwatch(r *rule.Rule) {
	for _, symbol := range r.Symbols {
		e.mu.RLock()
		b, ok := e.books[symbol]
		e.mu.RUnlock()
		if !ok {
			continue
		}
		b.mu.Lock()
		delete(b.watches, r.ID)
		b.mu.Unlock()
	}
}

// Symbols returns every symbol with at least one streaming rule.
func (e *Engine) Symbols() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []string
	for symbol, b := range e.books {
		b.mu.Lock()
		if len(b.watches) > 0 {
			out = append(out, symbol)
		}
		b.mu.Unlock()
	}
	slices.Sort(out)
	return out
}

// Process applies a batch of ticks: it checks each tick against its symbol's
// rules, in order, and saves alerts and state in one transaction before
// returning. A tick older than its symbol's last tick rejects the whole batch
// with an *stream.OrderError and changes nothing.
func (e *Engine) Process(ctx context.Context, ticks []stream.Tick) error {
	if len(ticks) == 0 {
		return nil
	}
	books := e.lock(ticks)
	defer func() {
		for _, b := range books {
			b.mu.Unlock()
		}
	}()

	last := make(map[string]time.Time, len(books))
	for symbol, b := range books {
		last[symbol] = b.lastTick
	}
	for i, t := range ticks {
		if t.Time.Before(last[t.Symbol]) {
			return &stream.OrderError{Index: i, Symbol: t.Symbol, At: t.Time, Last: last[t.Symbol]}
		}
		last[t.Symbol] = t.Time
	}

	ch := stream.Changes{States: map[stream.StateKey]rule.State{}, Cursors: last}
	dirty := map[stream.StateKey]*watch{}
	for _, t := range ticks {
		b := books[t.Symbol]
		b.price, b.hasPrice, b.lastTick = t.Price, true, t.Time
		for _, w := range b.watches {
			out := w.rule.Program.Evaluate(b, &w.state)
			if out.Fired {
				ch.Alerts = append(ch.Alerts, alert.Alert{
					ID:          id.New("a"),
					UserID:      w.rule.UserID,
					RuleID:      w.rule.ID,
					Symbol:      t.Symbol,
					TriggeredAt: t.Time,
					DetectedAt:  e.now().UTC(),
					Values:      w.rule.Program.Values(b),
				})
			}
			if out.Dirty {
				dirty[stream.StateKey{RuleID: w.rule.ID, Symbol: t.Symbol}] = w
			}
		}
	}
	for key, w := range dirty {
		ch.States[key] = w.state.Clone()
	}
	if err := e.store.Commit(ctx, ch); err != nil {
		return fmt.Errorf("commit %d ticks: %w", len(ticks), err)
	}
	for _, a := range ch.Alerts {
		e.log.InfoContext(ctx, "alert", "rule_id", a.RuleID, "user_id", a.UserID, "symbol", a.Symbol,
			"triggered_at", a.TriggeredAt, "latency", a.DetectedAt.Sub(a.TriggeredAt))
	}
	return nil
}

// lock returns the books for the ticks' symbols, each locked. Locks are taken
// in symbol order so concurrent batches cannot deadlock.
func (e *Engine) lock(ticks []stream.Tick) map[string]*book {
	books := make(map[string]*book)
	e.mu.Lock()
	for _, t := range ticks {
		books[t.Symbol] = e.bookLocked(t.Symbol)
	}
	e.mu.Unlock()
	for _, symbol := range slices.Sorted(maps.Keys(books)) {
		books[symbol].mu.Lock()
	}
	return books
}

func (e *Engine) bookLocked(symbol string) *book {
	b, ok := e.books[symbol]
	if !ok {
		b = &book{watches: map[string]*watch{}}
		e.books[symbol] = b
	}
	return b
}
