package service

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/naeemnh/12data/app/stream"
	"github.com/naeemnh/12data/internal/twelvedata"
)

// RunWarmup shares one history request across new indicators on the same
// symbol and interval. Never hold a book lock during network or credit waits.
func (e *Engine) RunWarmup(ctx context.Context, api *twelvedata.Client) {
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.warmChanged:
		case <-retry:
			retry = nil
		}
		e.mu.RLock()
		books := maps.Clone(e.books)
		e.mu.RUnlock()
		for symbol, b := range books {
			if stream.IsEval(symbol) {
				continue
			}
			b.mu.Lock()
			var intervals []string
			for interval, f := range b.frames {
				if f.NeedsWarmup() {
					intervals = append(intervals, interval)
				}
			}
			b.mu.Unlock()
			for _, interval := range intervals {
				if ctx.Err() != nil {
					return
				}
				cutoff := e.now().UTC().Truncate(stream.Duration(interval))
				closed, err := closedHistory(ctx, api, symbol, interval, cutoff)
				if err != nil {
					e.log.WarnContext(ctx, "stream warmup failed", "symbol", symbol, "interval", interval, "error", err)
					if retry == nil {
						retry = time.After(time.Minute)
					}
					continue
				}
				b.mu.Lock()
				if f := b.frames[interval]; f != nil {
					f.Warm(closed)
				}
				b.mu.Unlock()
			}
		}
	}
}

// Ask for UTC explicitly so daylight saving and the exchange's local zone
// cannot change which bars are already closed.
func closedHistory(ctx context.Context, api *twelvedata.Client, symbol, interval string, cutoff time.Time) ([]stream.Candle, error) {
	raw, err := api.Get(ctx, "time_series", url.Values{"symbol": {symbol}, "interval": {interval}, "timezone": {"UTC"}, "outputsize": {strconv.Itoa(stream.WarmupCandles)}})
	if err != nil {
		return nil, err
	}
	var response struct {
		Values []map[string]any `json:"values"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, err
	}
	var out []stream.Candle
	for _, row := range slices.Backward(response.Values) {
		date, _ := row["datetime"].(string)
		start, err := time.Parse(time.DateTime, date)
		if err != nil {
			return nil, fmt.Errorf("parse intraday bar: %w", err)
		}
		if start.Add(stream.Duration(interval)).After(cutoff) {
			continue
		}
		closePrice, ok := twelvedata.Number(row["close"])
		if !ok {
			continue
		}
		c := stream.Candle{Start: start, Close: closePrice}
		c.Open, _ = twelvedata.Number(row["open"])
		c.High, _ = twelvedata.Number(row["high"])
		c.Low, _ = twelvedata.Number(row["low"])
		out = append(out, c)
	}
	return out, nil
}
