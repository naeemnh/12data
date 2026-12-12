package stream

import (
	"math"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/rule"
)

func TestClosedIndicators(t *testing.T) {
	for _, tc := range []struct {
		name, output string
		first        int
		want         float64
	}{
		{"sma", "", 3, 11.0 / 3},
		{"ema", "", 3, 4},
		{"rsi", "", 4, 100},
		{"roc", "", 4, 500},
		{"macd", "macd", 3, 5.0 / 6},
		{"macd", "macd_signal", 4, 2.0 / 3},
		{"macd", "macd_hist", 4, 1.0 / 6},
		{"bbands", "middle_band", 3, 11.0 / 3},
		{"bbands", "upper_band", 3, (11 + math.Sqrt(26)) / 3},
		{"bbands", "lower_band", 3, (11 - math.Sqrt(26)) / 3},
	} {
		t.Run(tc.name+tc.output, func(t *testing.T) {
			spec := rule.IndicatorSpec{Name: tc.name, Interval: "1min", Output: tc.output, Params: map[string]string{"time_period": "3", "fast_period": "2", "slow_period": "3", "signal_period": "2", "sd": "1"}}
			fs := Frames{}
			fs.Watch(spec, false)
			fs.Watch(spec, false)
			fs.Unwatch(spec)
			for n, x := range []float64{1, 2, 3, 6, 999} {
				fs.Advance(Tick{Price: x, Time: time.Unix(int64(n*60), 0)})
				v, ok := fs.Value(spec)
				if ok != (n >= tc.first) || (n == 4 && math.Abs(v-tc.want) > 1e-10) {
					t.Fatalf("after %d closes: %g ready=%t, want first at %d, final %g", n, v, ok, tc.first, tc.want)
				}
			}
			fs.Unwatch(spec)
			if len(fs) != 0 {
				t.Fatal("unused series retained")
			}
		})
	}
}

func TestRecordedCloses(t *testing.T) {
	// GBP/USD, 2026-10-29 through 2026-12-11, Twelve Data daily closes
	// and final outputs from twelvedata/hackathon-backend/evals/public_candles.json.
	closes := []float64{
		1.33651, 1.3395, 1.33888, 1.33895, 1.34111, 1.34149, 1.34677, 1.34574, 1.33488, 1.33522, 1.33463,
		1.3441, 1.33501, 1.328, 1.32363, 1.32117, 1.32113, 1.32139, 1.31869, 1.32156, 1.31408, 1.31007,
		1.30874, 1.30875, 1.30873, 1.30353, 1.31179, 1.31227, 1.31089, 1.3097, 1.31009, 1.31049, 1.30423,
		1.30153, 1.30152, 1.29792, 1.29948, 1.29901, 1.2986, 1.29973, 1.30128, 1.30472, 1.29131, 1.29152,
	}
	for _, tc := range []struct {
		name, n string
		want    float64
	}{{"sma", "20", 1.30342}, {"rsi", "14", 29.56459}} {
		i := newIndicator(rule.IndicatorSpec{Name: tc.name, Params: map[string]string{"time_period": tc.n}})
		for _, x := range closes {
			i.add(x)
		}
		if !i.Ready || math.Abs(i.Value/tc.want-1) > .005 {
			t.Errorf("%s got %g want %g within 0.5%%", tc.name, i.Value, tc.want)
		}
	}
}

func TestOHLCAndGaps(t *testing.T) {
	fs := Frames{}
	for _, interval := range []string{"1min", "5min", "1h"} {
		fs.Watch(rule.IndicatorSpec{Name: "sma", Interval: interval, Params: map[string]string{"time_period": "1"}}, false)
	}
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	for n, x := range []float64{5, 7, 2, 6} {
		fs.Advance(Tick{Time: start.Add(time.Duration(n) * time.Second), Price: x})
	}
	if got := fs["1min"].Current; got != (Candle{start, 5, 7, 2, 6}) {
		t.Fatal(got)
	}
	for _, tc := range []struct {
		minute   int
		interval string
		want     float64
	}{{4, "1min", 6}, {5, "5min", 4}, {61, "1h", 5}} {
		fs.Advance(Tick{Time: start.Add(time.Duration(tc.minute) * time.Minute), Price: float64(tc.minute)})
		got, ok := fs.Value(rule.IndicatorSpec{Name: "sma", Interval: tc.interval, Params: map[string]string{"time_period": "1"}})
		if !ok || got != tc.want {
			t.Fatalf("%s got %g want %g", tc.interval, got, tc.want)
		}
	}
}
