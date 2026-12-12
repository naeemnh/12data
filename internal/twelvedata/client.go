// Package twelvedata is a REST client for the Twelve Data API. Every call
// goes through one credit Limiter shared by the whole engine.
package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// BaseURL is the production REST endpoint.
	BaseURL = "https://api.twelvedata.com"
	// CreditsPerMinute is the engine's budget; every call costs one credit.
	CreditsPerMinute = 610

	maxAttempts  = 3
	maxBodyBytes = 32 << 20
)

// APIError is an error reported by Twelve Data, such as an unknown symbol or
// an endpoint with no data for it.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("twelve data %d: %s", e.Code, e.Message) }

// NotFound reports whether the API has no such data (unknown symbol,
// endpoint, or nothing for this symbol), as opposed to a failure worth
// retrying later.
func (e *APIError) NotFound() bool {
	return e.Code == http.StatusBadRequest || e.Code == http.StatusNotFound
}

// Client calls the REST API.
type Client struct {
	base    string
	key     string
	http    *http.Client
	limiter *Limiter
}

// New returns a client for base (normally BaseURL) that spends credits from
// limiter. The key is sent in a header, so it never appears in URLs or logs.
func New(base, key string, limiter *Limiter) *Client {
	return &Client{
		base:    base,
		key:     key,
		http:    &http.Client{Timeout: 30 * time.Second},
		limiter: limiter,
	}
}

// Get calls endpoint with params and returns the raw JSON body. On a 429,
// whether as an HTTP status or in the body, it waits for the next minute's
// credits and tries again.
func (c *Client) Get(ctx context.Context, endpoint string, params url.Values) (json.RawMessage, error) {
	return c.getN(ctx, endpoint, params, 1)
}

// getN is Get for a request that costs credits credits, such as a batch
// request with one credit per symbol.
func (c *Client) getN(ctx context.Context, endpoint string, params url.Values, credits int) (json.RawMessage, error) {
	u := c.base + "/" + url.PathEscape(endpoint) + "?" + params.Encode()
	var err error
	for range maxAttempts {
		var body json.RawMessage
		body, err = c.get(ctx, u, credits)
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.Code == http.StatusTooManyRequests {
			c.limiter.Exhaust()
			continue
		}
		return body, err
	}
	return nil, err
}

// Usage reports the credits this client's limiter has handed out.
func (c *Client) Usage() Usage { return c.limiter.Usage() }

func (c *Client) get(ctx context.Context, u string, credits int) (json.RawMessage, error) {
	if err := c.limiter.AcquireN(ctx, credits); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "apikey "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, err
	}
	// Errors come either as an HTTP status or as 200 with
	// {"status": "error", "code": 429, "message": ...}.
	var status struct {
		Status  string `json:"status"`
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &status)
	switch {
	case status.Status == "error":
		if status.Code == 0 {
			status.Code = resp.StatusCode
		}
		return nil, &APIError{Code: status.Code, Message: status.Message}
	case resp.StatusCode != http.StatusOK:
		return nil, &APIError{Code: resp.StatusCode, Message: http.StatusText(resp.StatusCode)}
	}
	return body, nil
}

// Candle is one daily (or other interval) bar's date and close.
type Candle struct {
	Date  string // as the API gives it: "2026-12-11" for daily bars
	Close float64
}

// Series is a time series, oldest first, with the exchange's timezone.
type Series struct {
	Timezone *time.Location
	Candles  []Candle
}

// TimeSeries returns up to size bars of symbol at interval, oldest first.
func (c *Client) TimeSeries(ctx context.Context, symbol, interval string, size int) (Series, error) {
	params := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(size)}}
	body, err := c.Get(ctx, "time_series", params)
	if err != nil {
		return Series{}, err
	}
	return parseSeries(symbol, body)
}

// MaxBatch is the most symbols sent in one batch request.
const MaxBatch = 100

// TimeSeriesBatch fetches several symbols in one request (one credit per
// symbol). A symbol the API rejects gets an *APIError in errs; err is for the
// request as a whole.
func (c *Client) TimeSeriesBatch(ctx context.Context, symbols []string, interval string, size int) (series map[string]Series, errs map[string]error, err error) {
	if len(symbols) == 1 {
		s, err := c.TimeSeries(ctx, symbols[0], interval, size)
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			return nil, map[string]error{symbols[0]: err}, nil
		}
		return map[string]Series{symbols[0]: s}, nil, err
	}
	params := url.Values{"symbol": {strings.Join(symbols, ",")}, "interval": {interval}, "outputsize": {strconv.Itoa(size)}}
	body, err := c.getN(ctx, "time_series", params, len(symbols))
	if err != nil {
		return nil, nil, err
	}
	var parts map[string]json.RawMessage
	if err := json.Unmarshal(body, &parts); err != nil {
		return nil, nil, fmt.Errorf("time_series batch: %w", err)
	}
	series, errs = map[string]Series{}, map[string]error{}
	for _, sym := range symbols {
		part, ok := parts[sym]
		if !ok {
			errs[sym] = &APIError{Code: http.StatusNotFound, Message: "missing from the batch response"}
			continue
		}
		var status struct {
			Status  string `json:"status"`
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(part, &status)
		if status.Status == "error" {
			errs[sym] = &APIError{Code: status.Code, Message: status.Message}
			continue
		}
		s, err := parseSeries(sym, part)
		if err != nil {
			errs[sym] = err
			continue
		}
		series[sym] = s
	}
	return series, errs, nil
}

func parseSeries(symbol string, body []byte) (Series, error) {
	var resp struct {
		Meta struct {
			ExchangeTimezone string `json:"exchange_timezone"`
		} `json:"meta"`
		Values []map[string]string `json:"values"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return Series{}, fmt.Errorf("time_series %s: %w", symbol, err)
	}
	s := Series{Timezone: time.UTC}
	if loc, err := time.LoadLocation(resp.Meta.ExchangeTimezone); err == nil && resp.Meta.ExchangeTimezone != "" {
		s.Timezone = loc
	}
	for i := len(resp.Values) - 1; i >= 0; i-- {
		v := resp.Values[i]
		f, err := strconv.ParseFloat(v["close"], 64)
		if err != nil {
			continue
		}
		s.Candles = append(s.Candles, Candle{Date: v["datetime"], Close: f})
	}
	return s, nil
}

// Indicator returns up to size values of a technical indicator, keyed by
// datetime, each a map from output name ("rsi", "macd_signal") to value.
func (c *Client) Indicator(ctx context.Context, name, symbol, interval string, params map[string]string, size int) (map[string]map[string]float64, error) {
	q := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(size)}}
	for k, v := range params {
		q.Set(k, v)
	}
	body, err := c.Get(ctx, name, q)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Values []map[string]any `json:"values"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("%s %s: %w", name, symbol, err)
	}
	out := make(map[string]map[string]float64, len(resp.Values))
	for _, row := range resp.Values {
		date, _ := row["datetime"].(string)
		vals := make(map[string]float64, len(row))
		for k, raw := range row {
			if k == "datetime" {
				continue
			}
			if f, ok := Number(raw); ok {
				vals[k] = f
			}
		}
		out[date] = vals
	}
	return out, nil
}

// Number reads a JSON value as a float: the API sends most numbers as
// strings.
func Number(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(n, 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	}
	return 0, false
}

// NewsItem is one press release.
type NewsItem struct {
	ID    string
	Time  time.Time
	Title string
}

// PressReleases returns the latest n (at most 10) press releases for
// symbol, newest first. A symbol the API has none for returns an empty list.
func (c *Client) PressReleases(ctx context.Context, symbol string, n int) ([]NewsItem, error) {
	body, err := c.Get(ctx, "press_releases", url.Values{"symbol": {symbol}, "outputsize": {strconv.Itoa(n)}})
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var resp struct {
		Items []struct {
			ID       string `json:"id"`
			Datetime string `json:"datetime"`
			Title    string `json:"title"`
		} `json:"press_releases"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("press_releases %s: %w", symbol, err)
	}
	out := make([]NewsItem, 0, len(resp.Items))
	for _, it := range resp.Items {
		if it.ID == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, it.Datetime)
		if err != nil {
			continue
		}
		out = append(out, NewsItem{ID: it.ID, Time: t.UTC(), Title: it.Title})
	}
	return out, nil
}
