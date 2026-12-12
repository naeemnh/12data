package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/twelvedata"
)

type fakeRules map[string]*rule.Rule

func (f fakeRules) Get(_ context.Context, userID, ruleID string) (*rule.Rule, error) {
	r, ok := f[userID+"/"+ruleID]
	if !ok {
		return nil, rule.ErrNotFound
	}
	return r, nil
}

// fakeSource has closes and rsi per symbol, one value per consecutive day
// starting 2026-12-01.
type fakeSource struct {
	closes map[string][]float64
	rsi    map[string][]float64
	fields map[string]float64
}

func date(i int) string { return time.Date(2026, 12, 1+i, 0, 0, 0, 0, time.UTC).Format(time.DateOnly) }

func (f fakeSource) Candles(_ context.Context, symbol string, n int) ([]twelvedata.Candle, error) {
	closes, ok := f.closes[symbol]
	if !ok {
		return nil, &rule.ValidationError{Field: "symbols", Reason: "unknown " + symbol}
	}
	var out []twelvedata.Candle
	for i, c := range closes {
		out = append(out, twelvedata.Candle{Date: date(i), Close: c})
	}
	return out[max(0, len(out)-n):], nil
}

func (f fakeSource) Indicator(_ context.Context, symbol string, _ rule.IndicatorSpec, _ int) (map[string]float64, error) {
	out := map[string]float64{}
	for i, v := range f.rsi[symbol] {
		out[date(i)] = v
	}
	return out, nil
}

func (f fakeSource) Field(_ context.Context, symbol string, path rule.FieldPath) (float64, bool, error) {
	v, ok := f.fields[symbol+":"+path.Raw]
	return v, ok, nil
}

func newService(t *testing.T, cond string, symbols []string, src fakeSource) *Service {
	t.Helper()
	r, err := rule.Build("r1", "u1", rule.Draft{Symbols: symbols, Condition: []byte(cond)}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return New(fakeRules{"u1/r1": r}, src)
}

func fired(alerts []Alert) string {
	var s []string
	for _, a := range alerts {
		s = append(s, a.Symbol+"@"+a.TriggeredAt)
	}
	return strings.Join(s, " ")
}

func TestBacktest(t *testing.T) {
	src := fakeSource{
		closes: map[string][]float64{
			//   day: 0   1   2   3   4   5
			"A": {9, 11, 12, 9, 11, 10},
			"B": {11, 9, 9, 12, 12, 12},
		},
		rsi: map[string][]float64{
			"A": {50, 20, 20, 50, 25, 25},
		},
		fields: map[string]float64{"A:earnings.earnings.0.surprise_prc": 3},
	}
	cases := []struct {
		name, cond string
		days       int
		want       string
	}{
		{"crossing on the window's first day uses the day before",
			`{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`, 5,
			"A@2026-12-02 A@2026-12-05 B@2026-12-04"},
		{"window shorter than history",
			`{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`, 2,
			"A@2026-12-05"},
		{"level re-arms after going false",
			`{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}`, 5,
			"A@2026-12-02 A@2026-12-05"},
		{"all with a field",
			`{"all":[{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"lt","right":{"value":5}},
			         {"left":{"price":{}},"op":"gt","right":{"value":10}}]}`, 5,
			"A@2026-12-02 A@2026-12-05"},
		{"field true before the window does not fire; missing field never does",
			`{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}`, 5,
			""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			svc := newService(t, c.cond, []string{"A", "B"}, src)
			alerts, err := svc.Backtest(context.Background(), "u1", "r1", c.days)
			if err != nil {
				t.Fatal(err)
			}
			if got := fired(alerts); got != c.want {
				t.Fatalf("fired %q, want %q", got, c.want)
			}
		})
	}
}

func TestBacktestValuesRecorded(t *testing.T) {
	src := fakeSource{closes: map[string][]float64{"A": {9, 11}}}
	svc := newService(t, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`, []string{"A"}, src)
	alerts, err := svc.Backtest(context.Background(), "u1", "r1", 1)
	if err != nil || len(alerts) != 1 || alerts[0].Values["price"] != 11 {
		t.Fatalf("alerts = %+v, err = %v", alerts, err)
	}
}

func TestBacktestRejects(t *testing.T) {
	src := fakeSource{closes: map[string][]float64{"A": {1}}}
	intraday := `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}`
	daily := `{"left":{"price":{}},"op":"gt","right":{"value":1}}`
	cases := []struct {
		cond    string
		symbols []string
		user    string
		days    int
		want    string
	}{
		{intraday, []string{"A"}, "u1", 30, "rsi(5min,time_period=14)"},
		{daily, []string{"A"}, "u1", 0, "days: must be"},
		{daily, []string{"A"}, "u1", MaxDays + 1, "days: must be"},
		{daily, []string{"A", "ZZZ"}, "u1", 30, "unknown ZZZ"},
	}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.want), func(t *testing.T) {
			svc := newService(t, c.cond, c.symbols, src)
			_, err := svc.Backtest(context.Background(), c.user, "r1", c.days)
			var verr *rule.ValidationError
			if !errors.As(err, &verr) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want a validation error containing %q", err, c.want)
			}
		})
	}
	svc := newService(t, daily, []string{"A"}, src)
	if _, err := svc.Backtest(context.Background(), "other", "r1", 30); !errors.Is(err, rule.ErrNotFound) {
		t.Fatalf("other user's rule: err = %v, want ErrNotFound", err)
	}
}
