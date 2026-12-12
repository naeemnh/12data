package stream

import (
	"maps"
	"slices"
	"time"

	"github.com/naeemnh/12data/app/rule"
)

type Candle struct {
	Start                  time.Time
	Open, High, Low, Close float64
}

type Frames map[string]*Frame

type Frame struct {
	Current Candle
	Series  map[string]*Indicator
	// Closed while waiting for REST. Only live frames need this buffer.
	waiting []Candle
}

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

func (fs Frames) Unwatch(spec rule.IndicatorSpec) {
	f := fs[spec.Interval]
	key := spec.Key()
	i := f.Series[key]
	i.refs--
	if i.refs == 0 {
		delete(f.Series, key)
	}
	if len(f.Series) == 0 {
		delete(fs, spec.Interval)
	}
}

func (fs Frames) Value(spec rule.IndicatorSpec) (float64, bool) {
	if f := fs[spec.Interval]; f != nil {
		if i := f.Series[spec.Key()]; i != nil && i.Ready {
			return i.Value, true
		}
	}
	return 0, false
}

// Advance publishes only the previous nonempty candle. The opening tick of
// the next bucket remains available as price for the same evaluation.
func (fs Frames) Advance(t Tick) {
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
			if f.NeedsWarmup() && len(f.waiting) < 5000 {
				f.waiting = append(f.waiting, *c)
			}
		}
		*c = Candle{start, t.Price, t.Price, t.Price, t.Price}
	}
}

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
		if len(f.waiting) == 5000 {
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

func (fs Frames) Clone() Frames {
	out := maps.Clone(fs)
	for interval, f := range fs {
		copy := *f
		copy.waiting = slices.Clone(f.waiting)
		copy.Series = maps.Clone(f.Series)
		for key, i := range f.Series {
			copy.Series[key] = i.clone()
		}
		out[interval] = &copy
	}
	return out
}
