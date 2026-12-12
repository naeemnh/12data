// Package repository is the daily data source: closed daily candles,
// indicators and fundamentals from the Twelve Data REST API, cached so that
// many rules on one symbol share each call.
package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// rowBucket rounds request sizes up, so backtests over 20 and 30 days share
// one cached call.
const rowBucket = 50

// API is the part of the Twelve Data client the source uses.
type API interface {
	TimeSeries(ctx context.Context, symbol, interval string, size int) (twelvedata.Series, error)
	TimeSeriesBatch(ctx context.Context, symbols []string, interval string, size int) (map[string]twelvedata.Series, map[string]error, error)
	Indicator(ctx context.Context, name, symbol, interval string, params map[string]string, size int) (map[string]map[string]float64, error)
	Get(ctx context.Context, endpoint string, params url.Values) (json.RawMessage, error)
}

// Source serves daily market data.
type Source struct {
	api   API
	cache *cache
	now   func() time.Time
}

// New returns a source backed by api.
func New(api API) *Source {
	return &Source{api: api, cache: newCache(), now: time.Now}
}

// Candles returns the last n closed daily candles of symbol, oldest first.
func (s *Source) Candles(ctx context.Context, symbol string, n int) ([]twelvedata.Candle, error) {
	series, err := s.Daily(ctx, symbol, n)
	return series.Candles, err
}

// Daily returns the last n closed daily candles of symbol with its exchange
// timezone. Today's candle is still open and is left out; a trading day is
// any day the API has a candle for, so crypto and forex have one every
// calendar day.
func (s *Source) Daily(ctx context.Context, symbol string, n int) (twelvedata.Series, error) {
	now := s.now()
	size := bucket(n + 1) // one more, in case today's open candle is in the response
	v, err := s.cache.get(seriesKey(symbol), size, now, nextHour(now), func() (any, error) {
		return s.api.TimeSeries(ctx, symbol, rule.Daily, size)
	})
	if err != nil {
		return twelvedata.Series{}, notFound("symbols", symbol, "daily candles", err)
	}
	return closed(v.(twelvedata.Series), now, n), nil
}

// Prefetch refreshes the daily candles of many symbols with batch requests,
// so that the Daily calls that follow are served from the cache. Symbols the
// API rejects are returned in failed; they are not cached.
func (s *Source) Prefetch(ctx context.Context, symbols []string, n int) (failed map[string]error, err error) {
	now := s.now()
	size := bucket(n + 1)
	failed = map[string]error{}
	for chunk := range slices.Chunk(symbols, twelvedata.MaxBatch) {
		series, errs, err := s.api.TimeSeriesBatch(ctx, chunk, rule.Daily, size)
		if err != nil {
			return failed, err
		}
		for sym, ser := range series {
			s.cache.put(seriesKey(sym), size, ser, nextHour(now))
		}
		for sym, e := range errs {
			failed[sym] = notFound("symbols", sym, "daily candles", e)
		}
	}
	return failed, nil
}

func seriesKey(symbol string) string { return "time_series|" + symbol }

// closed drops candles that are not closed yet at now (today's, in the
// exchange's timezone) and keeps the last n.
func closed(series twelvedata.Series, now time.Time, n int) twelvedata.Series {
	today := now.In(series.Timezone).Format(time.DateOnly)
	end := len(series.Candles)
	for end > 0 && series.Candles[end-1].Date >= today {
		end--
	}
	series.Candles = series.Candles[max(0, end-n):end]
	return series
}

// Indicator returns the values of spec for symbol over at least the last n
// days, keyed by date.
func (s *Source) Indicator(ctx context.Context, symbol string, spec rule.IndicatorSpec, n int) (map[string]float64, error) {
	now := s.now()
	size := bucket(n + 1)
	v, err := s.cache.get("indicator|"+symbol+"|"+spec.Key(), size, now, nextHour(now), func() (any, error) {
		rows, err := s.api.Indicator(ctx, spec.Name, symbol, spec.Interval, spec.Params, size)
		if err != nil {
			return nil, err
		}
		return pickOutput(spec, rows)
	})
	if err != nil {
		var verr *rule.ValidationError
		if errors.As(err, &verr) {
			return nil, err
		}
		return nil, notFound("indicator "+spec.Key(), symbol, "values of "+spec.Name, err)
	}
	return v.(map[string]float64), nil
}

// pickOutput reduces each row to one value: spec.Output if set, otherwise the
// indicator's only value or the one named like the indicator.
func pickOutput(spec rule.IndicatorSpec, rows map[string]map[string]float64) (map[string]float64, error) {
	out := make(map[string]float64, len(rows))
	for date, vals := range rows {
		key := spec.Output
		if key == "" {
			switch _, named := vals[spec.Name]; {
			case named:
				key = spec.Name
			case len(vals) == 1:
				for k := range vals {
					key = k
				}
			default:
				names := slices.Sorted(maps.Keys(vals))
				return nil, &rule.ValidationError{Field: "indicator " + spec.Name,
					Reason: fmt.Sprintf(`returns several values (%s); add "output" to pick one, for example "output": %q`,
						strings.Join(names, ", "), names[0])}
			}
		}
		v, ok := vals[key]
		if !ok {
			names := slices.Sorted(maps.Keys(vals))
			return nil, &rule.ValidationError{Field: "indicator " + spec.Name + ".output",
				Reason: fmt.Sprintf("%q is not one of its values; use one of: %s", key, strings.Join(names, ", "))}
		}
		out[date] = v
	}
	return out, nil
}

// Field returns the value at path in the fundamentals endpoint's response for
// symbol. ok is false when the path does not exist or holds no number, which
// makes every comparison with it false.
func (s *Source) Field(ctx context.Context, symbol string, path rule.FieldPath) (value float64, ok bool, err error) {
	now := s.now()
	v, err := s.cache.get("field|"+symbol+"|"+path.Endpoint, 0, now, nextDay(now), func() (any, error) {
		body, err := s.api.Get(ctx, path.Endpoint, url.Values{"symbol": {symbol}})
		var apiErr *twelvedata.APIError
		if errors.As(err, &apiErr) && apiErr.NotFound() {
			return nil, nil // no such data for this symbol, e.g. earnings for an ETF
		}
		if err != nil {
			return nil, err
		}
		var doc any
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			return nil, fmt.Errorf("%s %s: %w", path.Endpoint, symbol, err)
		}
		return doc, nil
	})
	if err != nil {
		return 0, false, fmt.Errorf("%s for %s: %w", path.Endpoint, symbol, err)
	}
	value, ok = lookup(v, path.Path)
	return value, ok, nil
}

// lookup walks a decoded JSON document; numeric segments index arrays.
func lookup(doc any, path []string) (float64, bool) {
	for _, seg := range path {
		switch node := doc.(type) {
		case map[string]any:
			doc = node[seg]
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(node) {
				return 0, false
			}
			doc = node[i]
		default:
			return 0, false
		}
	}
	return twelvedata.Number(doc)
}

// notFound turns "the API has no such data" into a reason the client can act
// on; other errors pass through.
func notFound(field, symbol, what string, err error) error {
	var apiErr *twelvedata.APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		return &rule.ValidationError{Field: field,
			Reason: fmt.Sprintf("Twelve Data has no %s for %q: %s", what, symbol, apiErr.Message)}
	}
	return fmt.Errorf("%s for %s: %w", what, symbol, err)
}

func bucket(n int) int { return (n + rowBucket - 1) / rowBucket * rowBucket }

func nextHour(t time.Time) time.Time { return t.Truncate(time.Hour).Add(time.Hour) }

func nextDay(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d+1, 0, 0, 0, 0, time.UTC)
}
