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
	LoadFrames(context.Context) (map[string]stream.Frames, error)
	LoadCandles(context.Context) (map[stream.HistoryKey][]stream.Candle, error)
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

	// symbolsChanged holds one pending signal when a symbol gained its first
	// rule or lost its last one.
	symbolsChanged chan struct{}
	warmChanged    chan struct{}
}

// New returns an engine with no rules. Call Load before serving.
func New(store Store, log *slog.Logger) *Engine {
	return &Engine{
		store:          store,
		log:            log,
		now:            time.Now,
		books:          map[string]*book{},
		warmChanged:    make(chan struct{}, 1),
		symbolsChanged: make(chan struct{}, 1),
	}
}

// book is everything the engine knows about one symbol. Its mutex serialises
// ticks for the symbol, which keeps them in timestamp order.
type book struct {
	mu       sync.Mutex
	lastTick time.Time
	price    float64
	hasPrice bool
	frames   stream.Frames
	watches  map[string]*watch // by rule ID
}

type watch struct {
	rule  *rule.Rule
	state rule.State
}

// keepHistory makes an EVAL: book build and keep candles for every history
// interval: those symbols have no API history, so their ticks are their
// history. Real symbols are warmed up from /time_series instead.
func (b *book) keepHistory() {
	if b.frames == nil {
		b.frames = stream.Frames{}
	}
	b.frames.KeepHistory()
}

// book is the rule.Snapshot for its symbol's latest tick.
func (b *book) Price() (float64, bool) { return b.price, b.hasPrice }

func (b *book) Indicator(spec rule.IndicatorSpec) (float64, bool) { return b.frames.Value(spec) }

// Field is never available on the stream: fields belong to daily rules.
func (b *book) Field(rule.FieldPath) (float64, bool) { return 0, false }

// Load starts watching rules and restores saved state.
func (e *Engine) Load(ctx context.Context, rules []*rule.Rule) error {
	states, cursors, err := e.store.Load(ctx)
	if err != nil {
		return fmt.Errorf("load stream state: %w", err)
	}
	frames, err := e.store.LoadFrames(ctx)
	if err != nil {
		return fmt.Errorf("load stream frames: %w", err)
	}
	candles, err := e.store.LoadCandles(ctx)
	if err != nil {
		return fmt.Errorf("load eval candles: %w", err)
	}
	// EVAL: history first, so rules watched below are seeded from it.
	e.mu.Lock()
	for key, history := range candles {
		b := e.bookLocked(key.Symbol)
		b.keepHistory()
		if f := b.frames[key.Interval]; f != nil {
			f.History = history
		}
	}
	e.mu.Unlock()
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
		b := e.bookLocked(symbol)
		b.lastTick = t
		if stream.IsEval(symbol) {
			b.keepHistory()
		}
		b.frames.Restore(frames[symbol])
	}
	return nil
}

// Watch starts checking a rule on its symbols' ticks. Rules with daily
// operands are not streaming rules and are ignored.
func (e *Engine) Watch(r *rule.Rule) {
	if !r.Program.Streaming() {
		return
	}
	specs := r.Program.Indicators()
	for _, symbol := range r.Symbols {
		e.mu.Lock()
		b := e.bookLocked(symbol)
		e.mu.Unlock()
		b.mu.Lock()
		first := len(b.watches) == 0
		if _, exists := b.watches[r.ID]; !exists {
			b.watches[r.ID] = &watch{rule: r}
			if len(specs) > 0 {
				if b.frames == nil {
					b.frames = stream.Frames{}
				}
				live := !stream.IsEval(symbol)
				if !live {
					b.keepHistory()
				}
				// A new series waits for warm-up: from /time_series for a
				// real symbol, from its own ticks for an EVAL: symbol.
				for _, spec := range specs {
					b.frames.Watch(spec, true)
				}
				if live {
					select {
					case e.warmChanged <- struct{}{}:
					default:
					}
				} else {
					for _, spec := range specs {
						b.frames.Seed(spec)
					}
				}
			}
		}
		b.mu.Unlock()
		if first {
			e.notifySymbols()
		}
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
		_, had := b.watches[r.ID]
		if had {
			for _, spec := range b.watches[r.ID].rule.Program.Indicators() {
				b.frames.Unwatch(spec)
			}
			delete(b.watches, r.ID)
		}
		gone := had && len(b.watches) == 0
		b.mu.Unlock()
		if gone {
			e.notifySymbols()
		}
	}
}

// SymbolsChanged receives a value after the result of Symbols has changed.
// Signals coalesce: one receive may stand for many changes, so read Symbols
// again after each. It is meant for a single reader, the live feed.
func (e *Engine) SymbolsChanged() <-chan struct{} { return e.symbolsChanged }

func (e *Engine) notifySymbols() {
	select {
	case e.symbolsChanged <- struct{}{}:
	default:
	}
}

// Symbols returns every symbol with at least one streaming rule.
// It copies the book map first so it never holds e.mu while waiting on a book
// that is mid-commit.
func (e *Engine) Symbols() []string {
	e.mu.RLock()
	books := maps.Clone(e.books)
	e.mu.RUnlock()
	var out []string
	for symbol, b := range books {
		b.mu.Lock()
		if len(b.watches) > 0 {
			out = append(out, symbol)
		}
		b.mu.Unlock()
	}
	slices.Sort(out)
	return out
}

// Process applies a batch of eval ticks: it checks each tick against its
// symbol's rules, in order, and saves alerts and state in one transaction
// before returning. A tick older than its symbol's last tick rejects the whole
// batch with an *stream.OrderError and changes nothing.
func (e *Engine) Process(ctx context.Context, ticks []stream.Tick) error {
	return e.process(ctx, ticks, false)
}

// Ingest applies a batch of live ticks the same way, except that a tick
// older than its symbol's last tick is dropped instead of rejecting the batch:
// a late tick from the feed must not hold back the ticks around it.
func (e *Engine) Ingest(ctx context.Context, ticks []stream.Tick) error {
	return e.process(ctx, ticks, true)
}

func (e *Engine) process(ctx context.Context, ticks []stream.Tick, dropStale bool) error {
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
	kept := ticks[:0:0]
	for i, t := range ticks {
		if t.Time.Before(last[t.Symbol]) {
			if !dropStale {
				return &stream.OrderError{Index: i, Symbol: t.Symbol, At: t.Time, Last: last[t.Symbol]}
			}
			e.log.DebugContext(ctx, "drop stale tick", "symbol", t.Symbol, "at", t.Time, "last", last[t.Symbol])
			continue
		}
		last[t.Symbol] = t.Time
		kept = append(kept, t)
	}
	if len(kept) == 0 {
		return nil
	}

	// Evaluation changes books and rule states in place. Keep what they were
	// so a failed commit can put them back: memory never runs ahead of the
	// database, and the next tick is evaluated against what was saved.
	undo := newUndo(books)
	ch := stream.Changes{States: map[stream.StateKey]rule.State{}, Cursors: last}
	dirty := map[stream.StateKey]*watch{}
	for _, t := range kept {
		b := books[t.Symbol]
		b.price, b.hasPrice, b.lastTick = t.Price, true, t.Time
		if stream.IsEval(t.Symbol) {
			b.keepHistory()
		}
		if closed := b.frames.Advance(t); len(closed) > 0 {
			ch.Candles = append(ch.Candles, closed...)
		}
		for _, w := range b.watches {
			undo.save(w)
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
	for symbol, b := range books {
		// Open candles and indicator windows are saved only where a rule
		// computes an indicator: rewriting the open candles of every EVAL:
		// symbol each batch made burst commits ~20% slower. Closed candles
		// are always saved (ch.Candles), so a restart loses at most the
		// unfinished candle of a symbol without indicator rules.
		if stream.IsEval(symbol) && b.frames.HasSeries() {
			if ch.Frames == nil {
				ch.Frames = map[string]stream.Frames{}
			}
			ch.Frames[symbol] = b.frames
		}
	}
	for key, w := range dirty {
		ch.States[key] = w.state.Clone()
	}
	for _, c := range ch.Candles {
		if h := books[c.Symbol].frames[c.Interval].History; len(h) == stream.HistoryCap {
			if ch.HistoryFrom == nil {
				ch.HistoryFrom = map[stream.HistoryKey]time.Time{}
			}
			ch.HistoryFrom[stream.HistoryKey{Symbol: c.Symbol, Interval: c.Interval}] = h[0].Start
		}
	}
	if err := e.store.Commit(ctx, ch); err != nil {
		undo.restore()
		return fmt.Errorf("commit %d ticks (rolled back in memory): %w", len(kept), err)
	}
	e.logAlerts(ctx, ch.Alerts)
	return nil
}

// logAlerts limits Info output to one line per firing batch. Individual
// alerts remain persisted and queryable, and are visible at Debug level.
func (e *Engine) logAlerts(ctx context.Context, alerts []alert.Alert) {
	if len(alerts) == 0 {
		return
	}
	debug := e.log.Enabled(ctx, slog.LevelDebug)
	maxLatency := alerts[0].DetectedAt.Sub(alerts[0].TriggeredAt)
	for _, a := range alerts {
		latency := a.DetectedAt.Sub(a.TriggeredAt)
		maxLatency = max(maxLatency, latency)
		if debug {
			e.log.DebugContext(ctx, "alert", "rule_id", a.RuleID, "user_id", a.UserID, "symbol", a.Symbol,
				"triggered_at", a.TriggeredAt, "latency", latency)
		}
	}
	e.log.InfoContext(ctx, "alerts persisted", "count", len(alerts), "max_detection_latency", maxLatency)
}

// undo remembers the books and rule states a batch is about to change. It
// copies a rule's state only the first time the batch touches it.
type undo struct {
	books  map[*book]bookState
	states map[*watch]rule.State
}

type bookState struct {
	frames   stream.Frames
	lastTick time.Time
	price    float64
	hasPrice bool
}

func newUndo(books map[string]*book) *undo {
	u := &undo{books: make(map[*book]bookState, len(books)), states: map[*watch]rule.State{}}
	for _, b := range books {
		u.books[b] = bookState{frames: b.frames.Clone(), lastTick: b.lastTick, price: b.price, hasPrice: b.hasPrice}
	}
	return u
}

func (u *undo) save(w *watch) {
	if _, ok := u.states[w]; !ok {
		u.states[w] = w.state.Clone()
	}
}

func (u *undo) restore() {
	for b, s := range u.books {
		b.frames = s.frames
		b.lastTick, b.price, b.hasPrice = s.lastTick, s.price, s.hasPrice
	}
	for w, s := range u.states {
		w.state = s
	}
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
