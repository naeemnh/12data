package stream

import (
	"maps"
	"slices"
	"time"

	"github.com/naeemnh/12data/app/rule"
)

// Candle is one OHLC bar built from ticks.
type Candle struct {
	Start                  time.Time
	Open, High, Low, Close float64
}

// Frames holds a symbol's candle frames, keyed by interval.
type Frames map[string]*Frame

// Frame is one interval's candle in progress and the indicators fed by it.
type Frame struct {
	Current Candle
	Series  map[string]*Indicator
	// History holds the latest closed candles of a frame that keeps them
	// (EVAL: symbols, see KeepHistory), oldest first, at most
	// HistoryCap. It only grows at the end and is trimmed by reslicing, so
	// a shallow copy (Clone, the engine's undo) stays valid. It is saved
	// row by row (eval_candles), not with the frame.
	History []Candle `json:"-"`
	keep    bool
	// Closed while waiting for REST. Only live frames need this buffer.
	waiting []Candle
}

// HistoryCap bounds the closed candles kept per EVAL: symbol and interval.
const HistoryCap = 500

// WarmupCandles is the most candles a warm-up asks Twelve Data for, and the
// most live candles a frame queues while that request is in flight.
const WarmupCandles = 5000

// HistoryIntervals are the intervals an EVAL: symbol builds candles for from
// its first tick, whether or not a rule uses them.
var HistoryIntervals = []string{"1min", "5min", "1h"}

// ClosedCandle is a candle that closed in a batch, for a frame that keeps
// history.
type ClosedCandle struct {
	Symbol   string
	Interval string
	Candle   Candle
}

// KeepHistory makes fs build candles for every HistoryIntervals interval and
// keep the closed ones. EVAL: symbols have no API history, so the ticks
// posted for them are their history: a rule added later is seeded from it.
func (fs Frames) KeepHistory() {
	for _, interval := range HistoryIntervals {
		f := fs[interval]
		if f == nil {
			f = &Frame{Series: map[string]*Indicator{}}
			fs[interval] = f
		}
		f.keep = true
	}
}

// Seed fills spec's series, if it is still waiting for warm-up, from the
// frame's own history: the same path as the /time_series warm-up.
func (fs Frames) Seed(spec rule.IndicatorSpec) {
	if f := fs[spec.Interval]; f != nil && f.NeedsWarmup() {
		f.Warm(f.History)
	}
}

// Duration returns an interval's length, which must be a validated intraday interval.
func Duration(interval string) time.Duration {
	switch interval {
	case "1min":
		return time.Minute
	case "5min":
		return 5 * time.Minute
	case "1h":
		return time.Hour
	default:
		panic("unvalidated intraday interval")
	}
}

// Watch adds a reference to spec's indicator, creating it if needed. A live
// indicator waits for a warm-up from Twelve Data before it is ready.
func (fs Frames) Watch(spec rule.IndicatorSpec, live bool) {
	f := fs[spec.Interval]
	if f == nil {
		f = &Frame{Series: map[string]*Indicator{}}
		fs[spec.Interval] = f
	}
	key := spec.Key()
	if f.Series[key] == nil {
		i := newIndicator(spec)
		i.pending = live
		f.Series[key] = i
	}
	f.Series[key].refs++
}

// Unwatch drops a reference to spec's indicator and removes it, and its
// frame, once nothing uses them.
func (fs Frames) Unwatch(spec rule.IndicatorSpec) {
	f := fs[spec.Interval]
	key := spec.Key()
	i := f.Series[key]
	i.refs--
	if i.refs == 0 {
		delete(f.Series, key)
	}
	if len(f.Series) == 0 && !f.keep {
		delete(fs, spec.Interval)
	}
}

// Value returns spec's current indicator value, if it is ready.
func (fs Frames) Value(spec rule.IndicatorSpec) (float64, bool) {
	if f := fs[spec.Interval]; f != nil {
		if i := f.Series[spec.Key()]; i != nil && i.Ready {
			return i.Value, true
		}
	}
	return 0, false
}

// Advance publishes only the previous nonempty candle. The opening tick of
// the next bucket remains available as price for the same evaluation. It
// returns the candles that closed in frames that keep history.
func (fs Frames) Advance(t Tick) []ClosedCandle {
	var closed []ClosedCandle
	for interval, f := range fs {
		start := t.Time.UTC().Truncate(Duration(interval))
		c := &f.Current
		if c.Start.Equal(start) {
			c.High = max(c.High, t.Price)
			c.Low = min(c.Low, t.Price)
			c.Close = t.Price
			continue
		}
		if !c.Start.IsZero() {
			for _, i := range f.Series {
				i.update(*c)
			}
			if f.NeedsWarmup() && len(f.waiting) < WarmupCandles {
				f.waiting = append(f.waiting, *c)
			}
			if f.keep {
				f.History = append(f.History, *c)
				if len(f.History) > HistoryCap {
					f.History = f.History[len(f.History)-HistoryCap:]
				}
				closed = append(closed, ClosedCandle{Symbol: t.Symbol, Interval: interval, Candle: *c})
			}
		}
		*c = Candle{start, t.Price, t.Price, t.Price, t.Price}
	}
	return closed
}

// HasSeries reports whether any rule's indicator is computed on fs.
func (fs Frames) HasSeries() bool {
	for _, f := range fs {
		if len(f.Series) > 0 {
			return true
		}
	}
	return false
}

// NeedsWarmup reports whether any indicator still waits for a warm-up.
func (f *Frame) NeedsWarmup() bool {
	for _, i := range f.Series {
		if i.pending {
			return true
		}
	}
	return false
}

// Warm merges history with ticks received while the request was in flight.
// Overlapping buckets belong to the stream. Existing series are untouched.
func (f *Frame) Warm(history []Candle) {
	cutoff := f.Current.Start
	if len(f.waiting) > 0 {
		cutoff = f.waiting[0].Start
	}
	for key, i := range f.Series {
		if !i.pending {
			continue
		}
		if len(f.waiting) == WarmupCandles {
			i.pending = false
			continue
		}
		seeded := newIndicator(i.spec)
		seeded.refs = i.refs
		for _, c := range history {
			if cutoff.IsZero() || c.Start.Before(cutoff) {
				seeded.update(c)
			}
		}
		for _, c := range f.waiting {
			seeded.update(c)
		}
		f.Series[key] = seeded
	}
	f.waiting = nil
}

// Restore uses only series still referenced by rules at startup.
func (fs Frames) Restore(saved Frames) {
	for interval, f := range fs {
		prev := saved[interval]
		if prev == nil {
			continue
		}
		f.Current = prev.Current
		for key, i := range f.Series {
			if state := prev.Series[key]; state != nil {
				i.indicatorState = state.indicatorState
			}
		}
	}
}

// Clone returns a copy that the engine can restore if a commit fails.
func (fs Frames) Clone() Frames {
	out := maps.Clone(fs)
	for interval, f := range fs {
		dup := *f
		dup.waiting = slices.Clone(f.waiting)
		dup.Series = maps.Clone(f.Series)
		for key, i := range f.Series {
			dup.Series[key] = i.clone()
		}
		out[interval] = &dup
	}
	return out
}
