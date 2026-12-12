// Package worker fires news rules: once per new press release for each
// symbol a news rule watches.
package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/app/daily/repository"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/id"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// Event is the rule event this worker handles: {"event": "news"}.
const Event = rule.EventNews

const (
	// pageSize is how many latest items one poll reads; the API rejects
	// more than 10.
	pageSize = 10
	// maxSeen bounds the remembered item IDs per rule and symbol; it is well
	// above pageSize, so an item that drops off the page is never seen as new.
	maxSeen = 200
)

// API is the part of the Twelve Data client the worker uses.
type API interface {
	PressReleases(ctx context.Context, symbol string, n int) ([]twelvedata.NewsItem, error)
}

// Store persists rule state with the alerts it produces; see
// app/daily/repository.Store.
type Store interface {
	Load(ctx context.Context) (map[repository.Key]json.RawMessage, error)
	Commit(ctx context.Context, alerts []alert.Alert, states map[repository.Key]any) error
}

// State is what a news rule remembers per symbol.
type State struct {
	// Primed is set after the first poll, which only records the items
	// that already exist: a rule fires on news that arrives after it.
	Primed bool `json:"primed"`
	// Seen holds the IDs of items already handled, newest first.
	Seen []string `json:"seen,omitempty"`
}

// Worker polls news for the symbols of news rules.
type Worker struct {
	api   API
	store Store
	log   *slog.Logger
	now   func() time.Time
	// every is the shortest time between two polls of one symbol; budget
	// is how many symbols one round (one minute) polls at most, so news
	// never takes more than budget of the engine's 610 credits a minute.
	every  time.Duration
	budget int

	mu      sync.Mutex
	symbols map[string]*symbol
	states  map[repository.Key]State
}

type symbol struct {
	rules  map[string]*rule.Rule
	polled time.Time
}

// New returns a worker that spends at most budget credits a minute and polls
// each symbol at most once every every.
func New(api API, store Store, every time.Duration, budget int, log *slog.Logger) *Worker {
	return &Worker{
		api:     api,
		store:   store,
		log:     log,
		now:     time.Now,
		every:   every,
		budget:  budget,
		symbols: map[string]*symbol{},
		states:  map[repository.Key]State{},
	}
}

// Load restores saved state and starts watching rules.
func (w *Worker) Load(ctx context.Context, rules []*rule.Rule) error {
	saved, err := w.store.Load(ctx)
	if err != nil {
		return err
	}
	ours := map[string]bool{}
	for _, r := range rules {
		ours[r.ID] = r.Program.Event() == Event
	}
	w.mu.Lock()
	for key, raw := range saved {
		if !ours[key.RuleID] {
			continue
		}
		var st State
		if err := json.Unmarshal(raw, &st); err != nil {
			w.mu.Unlock()
			return fmt.Errorf("news state %v: %w", key, err)
		}
		w.states[key] = st
	}
	w.mu.Unlock()
	for _, r := range rules {
		w.Watch(r)
	}
	return nil
}

// Watch starts polling news for a news rule's symbols; other rules are
// ignored.
func (w *Worker) Watch(r *rule.Rule) {
	if r.Program.Event() != Event {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range r.Symbols {
		sym, ok := w.symbols[s]
		if !ok {
			sym = &symbol{rules: map[string]*rule.Rule{}}
			w.symbols[s] = sym
		}
		sym.rules[r.ID] = r
		sym.polled = time.Time{} // prime the new rule on the next round
	}
}

// Unwatch stops polling for a rule.
func (w *Worker) Unwatch(r *rule.Rule) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range r.Symbols {
		if sym, ok := w.symbols[s]; ok {
			delete(sym.rules, r.ID)
			if len(sym.rules) == 0 {
				delete(w.symbols, s)
			}
		}
		delete(w.states, repository.Key{RuleID: r.ID, Symbol: s})
	}
}

// Run polls once a minute until ctx is done.
func (w *Worker) Run(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		w.Round(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Round polls the symbols that have waited longest, up to the budget.
func (w *Worker) Round(ctx context.Context) {
	now := w.now()
	w.mu.Lock()
	var due []string
	for s, sym := range w.symbols {
		if now.Sub(sym.polled) >= w.every {
			due = append(due, s)
		}
	}
	slices.SortFunc(due, func(a, b string) int { return w.symbols[a].polled.Compare(w.symbols[b].polled) })
	due = due[:min(len(due), w.budget)]
	w.mu.Unlock()

	fired := 0
	for _, s := range due {
		n, err := w.poll(ctx, s, now)
		if err != nil {
			w.log.WarnContext(ctx, "news poll failed", "symbol", s, "err", err)
			continue
		}
		fired += n
	}
	if len(due) > 0 {
		w.log.InfoContext(ctx, "news round", "polled", len(due), "alerts", fired)
	}
}

// poll reads a symbol's latest news and fires every rule on it once per item
// it has not seen, saving the alerts and seen IDs together.
func (w *Worker) poll(ctx context.Context, s string, now time.Time) (int, error) {
	items, err := w.api.PressReleases(ctx, s, pageSize)
	if err != nil {
		return 0, err
	}
	slices.SortStableFunc(items, func(a, b twelvedata.NewsItem) int { return b.Time.Compare(a.Time) })

	w.mu.Lock()
	sym, ok := w.symbols[s]
	if !ok {
		w.mu.Unlock()
		return 0, nil
	}
	sym.polled = now
	var rules []*rule.Rule
	for _, r := range sym.rules {
		rules = append(rules, r)
	}
	states := map[repository.Key]State{}
	for _, r := range rules {
		key := repository.Key{RuleID: r.ID, Symbol: s}
		st := w.states[key]
		st.Seen = slices.Clone(st.Seen)
		states[key] = st
	}
	w.mu.Unlock()

	var alerts []alert.Alert
	changed := map[repository.Key]any{}
	for _, r := range rules {
		key := repository.Key{RuleID: r.ID, Symbol: s}
		st := states[key]
		var fresh []string
		for i := len(items) - 1; i >= 0; i-- { // oldest first
			it := items[i]
			if slices.Contains(st.Seen, it.ID) {
				continue
			}
			fresh = append(fresh, it.ID)
			if st.Primed {
				alerts = append(alerts, alert.Alert{
					ID:          id.New("a"),
					UserID:      r.UserID,
					RuleID:      r.ID,
					Symbol:      s,
					TriggeredAt: it.Time,
					DetectedAt:  now.UTC(),
					Values:      map[string]float64{},
				})
			}
		}
		if len(fresh) == 0 && st.Primed {
			continue
		}
		slices.Reverse(fresh) // newest first, like Seen
		st.Seen = append(fresh, st.Seen...)
		st.Seen = st.Seen[:min(len(st.Seen), maxSeen)]
		st.Primed = true
		states[key] = st
		changed[key] = st
	}
	if len(changed) == 0 {
		return 0, nil
	}
	if err := w.store.Commit(ctx, alerts, changed); err != nil {
		return 0, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for key := range changed {
		if sym, ok := w.symbols[key.Symbol]; ok && sym.rules[key.RuleID] != nil {
			w.states[key] = states[key]
		}
	}
	return len(alerts), nil
}
