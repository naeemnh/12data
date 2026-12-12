package stream

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/naeemnh/12data/app/rule"
)

// TestAPIParity feeds closes recorded from Twelve Data's /time_series through
// each indicator with no parameters (so the defaults are checked too) and
// compares the last values with what the API's own indicator endpoints
// returned for the same bars. The level 4 bar is 0.5%, but on a price-level
// series such as a Bollinger band that would hide real mistakes (sample
// instead of population deviation moves BTC's upper band by only ~0.003%),
// so the check is the API's own rounding: it prints 5 or 6 decimals.
func TestAPIParity(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "parity_*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no parity fixtures: %v", err)
	}
	outputs := []struct{ name, output, field string }{
		{"ema", "", "ema"},
		{"macd", "macd", "macd"},
		{"macd", "macd_signal", "macd_signal"},
		{"macd", "macd_hist", "macd_hist"},
		{"bbands", "upper_band", "upper_band"},
		{"bbands", "middle_band", "middle_band"},
		{"bbands", "lower_band", "lower_band"},
		{"roc", "", "roc"},
	}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var fx struct {
			Closes   []float64
			Expected []map[string]any
		}
		if err := json.Unmarshal(raw, &fx); err != nil {
			t.Fatal(err)
		}
		first := len(fx.Closes) - len(fx.Expected)
		for _, o := range outputs {
			t.Run(filepath.Base(file)+"/"+o.field, func(t *testing.T) {
				i := newIndicator(rule.IndicatorSpec{Name: o.name, Output: o.output, Params: map[string]string{}})
				for n, x := range fx.Closes {
					i.add(x)
					if n < first {
						continue
					}
					row := fx.Expected[n-first]
					want, ok := row[o.field].(float64)
					if !ok {
						t.Fatalf("%s: fixture has no %s", row["datetime"], o.field)
					}
					if !i.Ready {
						t.Fatalf("%s: not ready after %d closes", row["datetime"], n+1)
					}
					if d := math.Abs(i.Value - want); d > 1e-5 {
						t.Fatalf("%s: got %.8g, API %.8g (%.4f%% off)", row["datetime"], i.Value, want, 100*d/math.Abs(want))
					}
				}
			})
		}
	}
}
