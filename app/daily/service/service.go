// Package service runs rules on daily candles: the backtest.
package service

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// MaxDays is the longest backtest window.
const MaxDays = 1000

// symbolWorkers bounds how many symbols of one rule are fetched at once.
const symbolWorkers = 8

// Rules finds a user's rule.
type Rules interface {
	Get(ctx context.Context, userID, ruleID string) (*rule.Rule, error)
}

// Source serves daily data; see app/daily/repository.
type Source interface {
	Candles(ctx context.Context, symbol string, n int) ([]twelvedata.Candle, error)
	Indicator(ctx context.Context, symbol string, spec rule.IndicatorSpec, n int) (map[string]float64, error)
	Field(ctx context.Context, symbol string, path rule.FieldPath) (float64, bool, error)
}

// Alert is one firing in a backtest.
type Alert struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

// Service runs backtests.
type Service struct {
	rules  Rules
	source Source
}

// New returns a backtest service.
func New(rules Rules, source Source) *Service {
	return &Service{rules: rules, source: source}
}

// Backtest replays a rule over the last days trading days of each of its
// symbols and returns what would have fired, per symbol in date order. It
// uses the same Program.Evaluate and State as the stream, one candle at a
// time; the day before the window sets the starting state, so a crossing on
// the window's first day counts.
func (s *Service) Backtest(ctx context.Context, userID, ruleID string, days int) ([]Alert, error) {
	if days < 1 || days > MaxDays {
		return nil, &rule.ValidationError{Field: "days", Reason: fmt.Sprintf("must be a whole number from 1 to %d", MaxDays)}
	}
	r, err := s.rules.Get(ctx, userID, ruleID)
	if err != nil {
		return nil, err
	}
	if !r.Program.Backtestable() {
		var intraday []string
		for _, spec := range r.Program.Indicators() {
			if spec.Interval != rule.Daily {
				intraday = append(intraday, spec.Key())
			}
		}
		return nil, &rule.ValidationError{Field: "rule",
			Reason: fmt.Sprintf("uses intraday indicators (%s), which only exist on the live stream; backtest runs on daily candles, so use interval %q",
				strings.Join(intraday, ", "), rule.Daily)}
	}

	results := make([][]Alert, len(r.Symbols))
	errs := make([]error, len(r.Symbols))
	sem := make(chan struct{}, symbolWorkers)
	var wg sync.WaitGroup
	for i, sym := range r.Symbols {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			results[i], errs[i] = s.symbol(ctx, r.Program, sym, days)
		})
	}
	wg.Wait()
	out := []Alert{}
	for i := range r.Symbols {
		if errs[i] != nil {
			return nil, errs[i]
		}
		out = append(out, results[i]...)
	}
	return out, nil
}

func (s *Service) symbol(ctx context.Context, p *rule.Program, symbol string, days int) ([]Alert, error) {
	n := days + 1 // the day before the window sets the starting state
	candles, err := s.source.Candles(ctx, symbol, n)
	if err != nil {
		return nil, err
	}
	ind := map[string]map[string]float64{}
	for _, spec := range p.Indicators() {
		vals, err := s.source.Indicator(ctx, symbol, spec, n)
		if err != nil {
			return nil, err
		}
		ind[spec.Key()] = vals
	}
	fields := map[string]value{}
	for _, path := range p.Fields() {
		v, ok, err := s.source.Field(ctx, symbol, path)
		if err != nil {
			return nil, err
		}
		fields[path.Raw] = value{v, ok}
	}

	var st rule.State
	var out []Alert
	for i, c := range candles {
		snap := day{close: c.Close, date: c.Date, indicators: ind, fields: fields}
		fired := p.Evaluate(snap, &st).Fired
		if fired && i >= len(candles)-days {
			out = append(out, Alert{Symbol: symbol, TriggeredAt: c.Date, Values: p.Values(snap)})
		}
	}
	return out, nil
}

type value struct {
	v  float64
	ok bool
}

// day is one daily candle as a rule.Snapshot.
type day struct {
	close      float64
	date       string
	indicators map[string]map[string]float64
	fields     map[string]value
}

func (d day) Price() (float64, bool) { return d.close, true }

func (d day) Indicator(spec rule.IndicatorSpec) (float64, bool) {
	v, ok := d.indicators[spec.Key()][d.date]
	return v, ok
}

func (d day) Field(path rule.FieldPath) (float64, bool) {
	f := d.fields[path.Raw]
	return f.v, f.ok
}
