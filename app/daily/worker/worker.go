// Package worker evaluates daily rules live: once per symbol per closed daily
// candle, on a schedule that spends as few API credits as possible.
package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/app/daily"
	"github.com/naeemnh/12data/app/daily/repository"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/id"
	"github.com/naeemnh/12data/internal/twelvedata"
)

const (
	// lookback is how many closed candles a check reads: enough to catch up
	// after downtime and to prime crossings for a new rule.
	lookback = 30
	// grace after the exchange's midnight before the new candle is fetched.
	grace = 2 * time.Minute
	// retry is the wait after a check found no new candle (data late, or
	// a holiday) or failed.
	retry = time.Hour
	// maxRetries bounds the extra checks per day, so weekends and holidays
	// cost a few credits per symbol, not one per poll.
	maxRetries = 3
	// workers bounds concurrent symbol evaluations.
	workers = 4
)

// Source serves daily data; see app/daily/repository.
type Source interface {
	daily.Source
	Prefetch(ctx context.Context, symbols []string, n int) (map[string]error, error)
	Daily(ctx context.Context, symbol string, n int) (twelvedata.Series, error)
}

// Store persists rule state with the alerts it produces.
type Store interface {
	Load(ctx context.Context) (map[repository.Key]json.RawMessage, error)
	Commit(ctx context.Context, alerts []alert.Alert, states map[repository.Key]any) error
}

// Worker watches daily rules and evaluates each of their symbols when a new
// daily candle has closed.
type Worker struct {
	source Source
	store  Store
	log    *slog.Logger
	now    func() time.Time
	poll   time.Duration
	usage  func() twelvedata.Usage

	mu      sync.Mutex
	symbols map[string]*symbol
	states  map[repository.Key]daily.State
	wake    chan struct{}
}

// symbol is the schedule of one symbol and the daily rules on it.
type symbol struct {
	rules   map[string]*rule.Rule
	next    time.Time // zero: check as soon as possible
	retries int
}

// New returns a worker. usage, if set, is logged after each round.
func New(source Source, store Store, usage func() twelvedata.Usage, log *slog.Logger) *Worker {
	return &Worker{
		source:  source,
		store:   store,
		log:     log,
		now:     time.Now,
		poll:    30 * time.Second,
		usage:   usage,
		symbols: map[string]*symbol{},
		states:  map[repository.Key]daily.State{},
		wake:    make(chan struct{}, 1),
	}
}

// Load restores saved state and starts watching rules.
func (w *Worker) Load(ctx context.Context, rules []*rule.Rule) error {
	saved, err := w.store.Load(ctx)
	if err != nil {
		return err
	}
	ids := map[string]bool{}
	for _, r := range rules {
		ids[r.ID] = !r.Program.Streaming() && r.Program.Event() == ""
	}
	w.mu.Lock()
	for key, raw := range saved {
		if !ids[key.RuleID] {
			continue // not a rule of ours, or deleted
		}
		var st daily.State
		if err := json.Unmarshal(raw, &st); err != nil {
			w.mu.Unlock()
			return fmt.Errorf("daily state %v: %w", key, err)
		}
		w.states[key] = st
	}
	w.mu.Unlock()
	for _, r := range rules {
		w.Watch(r)
	}
	return nil
}

// Watch starts evaluating a daily rule. Streaming and event rules are ignored.
func (w *Worker) Watch(r *rule.Rule) {
	if r.Program.Streaming() || r.Program.Event() != "" {
		return
	}
	w.mu.Lock()
	for _, s := range r.Symbols {
		sym, ok := w.symbols[s]
		if !ok {
			sym = &symbol{rules: map[string]*rule.Rule{}}
			w.symbols[s] = sym
		}
		sym.rules[r.ID] = r
		if _, ok := w.states[repository.Key{RuleID: r.ID, Symbol: s}]; !ok {
			sym.next = time.Time{} // a new rule is primed right away
		}
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Unwatch stops evaluating a rule.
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

// Run checks due symbols until ctx is done.
func (w *Worker) Run(ctx context.Context) {
	t := time.NewTicker(w.poll)
	defer t.Stop()
	for {
		w.Round(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-w.wake:
		}
	}
}

// Round checks every symbol that is due: one batch time_series request per
// 100 symbols, then indicators and fields only for symbols with a new candle.
func (w *Worker) Round(ctx context.Context) {
	now := w.now()
	w.mu.Lock()
	var due []string
	for s, sym := range w.symbols {
		if !now.Before(sym.next) {
			due = append(due, s)
		}
	}
	w.mu.Unlock()
	if len(due) == 0 {
		return
	}
	slices.Sort(due)
	failed, err := w.source.Prefetch(ctx, due, lookback)
	if err != nil {
		w.log.WarnContext(ctx, "daily prefetch failed", "symbols", len(due), "err", err)
		w.reschedule(due, now.Add(retry/4))
		return
	}

	var fired, checked int
	var mu sync.Mutex
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for _, s := range due {
		if err, bad := failed[s]; bad {
			w.log.WarnContext(ctx, "daily symbol has no data", "symbol", s, "err", err)
			w.reschedule([]string{s}, nextDay(now, time.UTC))
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			n, err := w.check(ctx, s, now)
			if err != nil {
				w.log.WarnContext(ctx, "daily check failed", "symbol", s, "err", err)
				w.reschedule([]string{s}, now.Add(retry/4))
				return
			}
			mu.Lock()
			fired += n
			checked++
			mu.Unlock()
		})
	}
	wg.Wait()
	attrs := []any{"due", len(due), "checked", checked, "alerts", fired}
	if w.usage != nil {
		u := w.usage()
		attrs = append(attrs, "credits_this_minute", u.ThisMinute, "credits_total", u.Total, "rate_limited", u.RateLimited)
	}
	w.log.InfoContext(ctx, "daily round", attrs...)
}

// check evaluates one symbol's rules on every candle that closed since
// their last evaluation, saves alerts and state together, and schedules the
// next check. It returns how many alerts fired.
func (w *Worker) check(ctx context.Context, s string, now time.Time) (int, error) {
	series, err := w.source.Daily(ctx, s, lookback)
	if err != nil {
		return 0, err
	}
	w.mu.Lock()
	sym, ok := w.symbols[s]
	if !ok {
		w.mu.Unlock()
		return 0, nil // unwatched meanwhile
	}
	rules := slices.Collect(maps.Values(sym.rules))
	states := make(map[repository.Key]daily.State, len(rules))
	for _, r := range rules {
		key := repository.Key{RuleID: r.ID, Symbol: s}
		if st, ok := w.states[key]; ok {
			states[key] = daily.State{State: st.State.Clone(), Date: st.Date}
		}
	}
	w.mu.Unlock()

	candles := series.Candles
	var latest string
	if len(candles) > 0 {
		latest = candles[len(candles)-1].Date
	}
	var alerts []alert.Alert
	changed := map[repository.Key]daily.State{}
	for _, r := range rules {
		key := repository.Key{RuleID: r.ID, Symbol: s}
		st, known := states[key]
		if latest == "" || (known && st.Date >= latest) {
			continue
		}
		data, err := daily.Load(ctx, w.source, r.Program, s, candles, lookback)
		if err != nil {
			return 0, err
		}
		if !data.Ready(latest) {
			return 0, fmt.Errorf("indicators for %s have no value for %s yet", s, latest)
		}
		for i, c := range candles {
			if known && c.Date <= st.Date {
				continue
			}
			snap := data.Day(i)
			if r.Program.Evaluate(snap, &st.State).Fired && known {
				alerts = append(alerts, alert.Alert{
					ID:          id.New("a"),
					UserID:      r.UserID,
					RuleID:      r.ID,
					Symbol:      s,
					TriggeredAt: daily.Date(c.Date),
					DetectedAt:  now.UTC(),
					Values:      r.Program.Values(snap),
				})
			}
			st.Date = c.Date
		}
		if !known {
			// A new rule starts like a stream rule: not active, so the next
			// candle on which its condition holds fires. Replaying history
			// only primes the previous values of crossings.
			st.Active = false
		}
		changed[key] = st
	}
	if len(changed) > 0 {
		save := make(map[repository.Key]any, len(changed))
		for k, v := range changed {
			save[k] = v
		}
		if err := w.store.Commit(ctx, alerts, save); err != nil {
			return 0, err
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	for key, st := range changed {
		if sym, ok := w.symbols[key.Symbol]; ok && sym.rules[key.RuleID] != nil {
			w.states[key] = st
		}
	}
	if sym, ok := w.symbols[s]; ok {
		sym.next, sym.retries = schedule(now, series, sym.retries)
	}
	return len(alerts), nil
}

// schedule picks the next check: just after the exchange's next midnight if
// yesterday's candle is in, otherwise in an hour (the data may be late), up
// to maxRetries times a day.
func schedule(now time.Time, series twelvedata.Series, retries int) (time.Time, int) {
	tz := series.Timezone
	if tz == nil {
		tz = time.UTC
	}
	midnight := nextDay(now, tz)
	yesterday := midnight.AddDate(0, 0, -2).Format(time.DateOnly)
	n := len(series.Candles)
	if (n > 0 && series.Candles[n-1].Date >= yesterday) || retries >= maxRetries {
		return midnight, 0
	}
	if at := now.Add(retry); at.Before(midnight) {
		return at, retries + 1
	}
	return midnight, 0
}

func (w *Worker) reschedule(symbols []string, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range symbols {
		if sym, ok := w.symbols[s]; ok {
			sym.next = at
		}
	}
}

// nextDay is the next midnight in tz, plus grace for the API to publish the
// candle that just closed.
func nextDay(t time.Time, tz *time.Location) time.Time {
	y, m, d := t.In(tz).Date()
	return time.Date(y, m, d+1, 0, 0, 0, 0, tz).Add(grace)
}
