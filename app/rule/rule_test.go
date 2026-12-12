package rule

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestBuildRejects(t *testing.T) {
	cases := []struct {
		name, body, want string
	}{
		{"unsupported interval",
			`{"symbols":["EUR/USD"],"condition":{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}}`,
			`condition.left.indicator.interval: unsupported interval "13min"`},
		{"unknown operator",
			`{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"between","right":{"value":1}}}`,
			`condition.op: unknown operator "between"`},
		{"unknown operand",
			`{"symbols":["EUR/USD"],"condition":{"left":{"vibes":{}},"op":"gt","right":{"value":1}}}`,
			`condition.left: unknown operand "vibes"`},
		{"missing right",
			`{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt"}}`,
			`missing "right"`},
		{"empty symbols",
			`{"symbols":[],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`,
			`symbols: is required`},
		{"nested path in error",
			`{"symbols":["A"],"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"any":[{"left":{"price":{}},"op":"nope","right":{"value":1}}]}]}}`,
			`condition.all[1].any[0].op`},
		{"empty all",
			`{"symbols":["A"],"condition":{"all":[]}}`,
			`condition.all: must be a non-empty array`},
		{"unknown output of a multi-line indicator",
			`{"symbols":["A"],"condition":{"left":{"indicator":{"name":"bbands","interval":"5min","output":"top_band"}},"op":"gt","right":{"value":1}}}`,
			`condition.left.indicator.output: "top_band" is not a line of bbands; use one of: upper_band, middle_band, lower_band`},
		{"daily and intraday mixed",
			`{"symbols":["A"],"condition":{"all":[{"left":{"field":"statistics.x"},"op":"gt","right":{"value":1}},{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":1}}]}}`,
			`mixes daily operands`},
		{"intraday indicator we cannot compute",
			`{"symbols":["A"],"condition":{"left":{"indicator":{"name":"adx","interval":"1min"}},"op":"gt","right":{"value":1}}}`,
			`not available on intraday intervals`},
		{"bad time_period",
			`{"symbols":["A"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":0}},"op":"gt","right":{"value":1}}}`,
			`time_period: must be a whole number`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var d Draft
			if err := json.Unmarshal([]byte(tc.body), &d); err != nil {
				t.Fatal(err)
			}
			_, err := Build("r1", "u1", d, time.Now())
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Fatalf("want ValidationError, got %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestBuildAccepts(t *testing.T) {
	cases := map[string]struct {
		body                    string
		streaming, backtestable bool
	}{
		"price only": {`{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`, true, true},
		"daily rsi":  {`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}}`, false, true},
		"field":      {`{"symbols":["AAPL"],"condition":{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}}}`, false, true},
		"intraday":   {`{"symbols":["EUR/USD"],"condition":{"left":{"indicator":{"name":"macd","interval":"5min","output":"macd_signal"}},"op":"gt","right":{"value":0}}}`, true, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var d Draft
			if err := json.Unmarshal([]byte(tc.body), &d); err != nil {
				t.Fatal(err)
			}
			r, err := Build("r1", "u1", d, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if got := r.Program.Streaming(); got != tc.streaming {
				t.Errorf("Streaming() = %v, want %v", got, tc.streaming)
			}
			if got := r.Program.Backtestable(); got != tc.backtestable {
				t.Errorf("Backtestable() = %v, want %v", got, tc.backtestable)
			}
		})
	}
}

func TestIndicatorKeyIsCanonical(t *testing.T) {
	a := IndicatorSpec{Name: "rsi", Interval: "5min", Params: map[string]string{"time_period": "14", "series_type": "close"}}
	b := IndicatorSpec{Name: "rsi", Interval: "5min", Params: map[string]string{"series_type": "close", "time_period": "14"}}
	if a.Key() != b.Key() {
		t.Fatalf("%q != %q", a.Key(), b.Key())
	}
	if want := "rsi(5min,series_type=close,time_period=14)"; a.Key() != want {
		t.Fatalf("Key() = %q, want %q", a.Key(), want)
	}
}

func TestProgramListsIndicatorsAndFields(t *testing.T) {
	p, err := Compile([]byte(`{"all":[
		{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}},
		{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"rsi","interval":"1day","time_period":14}}},
		{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if ind := p.Indicators(); len(ind) != 1 || ind[0].Key() != "rsi(1day,time_period=14)" {
		t.Fatalf("Indicators() = %v, want rsi once", ind)
	}
	if f := p.Fields(); len(f) != 2 || f[0].Raw != "earnings.earnings.0.eps_actual" || f[1].Endpoint != "earnings" {
		t.Fatalf("Fields() = %v", f)
	}
}

func TestEventRule(t *testing.T) {
	p, err := Compile([]byte(`{"event":"news"}`))
	if err != nil {
		t.Fatal(err)
	}
	if p.Event() != "news" || p.Streaming() || p.Backtestable() {
		t.Fatalf("event=%q streaming=%v backtestable=%v", p.Event(), p.Streaming(), p.Backtestable())
	}
	for body, want := range map[string]string{
		`{"event":"rumours"}`:                  `condition.event: must be one of: news`,
		`{"all":[{"event":"news"}]}`:           `must be the whole condition`,
		`{"event":"news","left":{"price":{}}}`: `no other keys`,
	} {
		if _, err := Compile([]byte(body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", body, err, want)
		}
	}
}

func TestMultiLineIndicatorDefaultsToFirstLine(t *testing.T) {
	for name, want := range map[string]string{"bbands": "upper_band", "macd": "macd"} {
		for _, interval := range []string{"5min", "1day"} {
			p, err := Compile([]byte(`{"left":{"indicator":{"name":"` + name + `","interval":"` + interval + `"}},"op":"gt","right":{"value":1}}`))
			if err != nil {
				t.Fatal(err)
			}
			if got := p.Indicators()[0].Output; got != want {
				t.Errorf("%s(%s) without output uses %q, want %q", name, interval, got, want)
			}
		}
	}
}
