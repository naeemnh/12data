// Package daily holds the daily-rule domain: rules evaluated once per closed
// daily candle, both in backtests and live.
package daily

import (
	"context"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// Source serves the data daily rules read; see app/daily/repository.
type Source interface {
	Indicator(ctx context.Context, symbol string, spec rule.IndicatorSpec, n int) (map[string]float64, error)
	Field(ctx context.Context, symbol string, path rule.FieldPath) (float64, bool, error)
}

// State is what a daily rule remembers per symbol: the rule.State shared with
// the stream, plus the date of the last candle it was evaluated on.
type State struct {
	rule.State
	Date string `json:"date,omitempty"`
}

// Data is everything one program reads for one symbol over some candles.
type Data struct {
	Candles    []twelvedata.Candle
	indicators map[string]map[string]float64
	fields     map[string]value
}

type value struct {
	v  float64
	ok bool
}

// Load fetches the indicators and fields p reads for symbol, covering the
// last n days.
func Load(ctx context.Context, src Source, p *rule.Program, symbol string, candles []twelvedata.Candle, n int) (*Data, error) {
	d := &Data{Candles: candles, indicators: map[string]map[string]float64{}, fields: map[string]value{}}
	for _, spec := range p.Indicators() {
		vals, err := src.Indicator(ctx, symbol, spec, n)
		if err != nil {
			return nil, err
		}
		d.indicators[spec.Key()] = vals
	}
	for _, path := range p.Fields() {
		v, ok, err := src.Field(ctx, symbol, path)
		if err != nil {
			return nil, err
		}
		d.fields[path.Raw] = value{v, ok}
	}
	return d, nil
}

// Ready reports whether every indicator has a value for date. Right after
// a candle closes the API may not have its indicator values yet.
func (d *Data) Ready(date string) bool {
	for _, vals := range d.indicators {
		if _, ok := vals[date]; !ok {
			return false
		}
	}
	return true
}

// Day is candle i as a rule.Snapshot.
func (d *Data) Day(i int) rule.Snapshot { return day{d: d, i: i} }

type day struct {
	d *Data
	i int
}

func (s day) Price() (float64, bool) { return s.d.Candles[s.i].Close, true }

func (s day) Indicator(spec rule.IndicatorSpec) (float64, bool) {
	v, ok := s.d.indicators[spec.Key()][s.d.Candles[s.i].Date]
	return v, ok
}

func (s day) Field(path rule.FieldPath) (float64, bool) {
	f := s.d.fields[path.Raw]
	return f.v, f.ok
}

// Date parses a daily candle's date as midnight UTC, the triggered_at of
// its alerts.
func Date(date string) time.Time {
	t, _ := time.Parse(time.DateOnly, date)
	return t
}
