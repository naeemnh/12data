package stream

import (
	"math"
	"slices"
	"strconv"

	"github.com/naeemnh/12data/app/rule"
)

// Indicator contains the running state for one distinct output. The rule
// supplies its configuration again on restart.
type Indicator struct {
	spec                       rule.IndicatorSpec
	period, fast, slow, signal int
	refs                       int
	pending                    bool
	indicatorState
}

type indicatorState struct {
	Value              float64
	Ready              bool
	Window             []float64
	Next               int
	Sum, Squares       float64
	Previous           float64
	Count              int
	Gain, Loss         float64
	Fast, Slow, Signal average
}

func period(spec rule.IndicatorSpec, key string, fallback int) int {
	n, err := strconv.Atoi(spec.Params[key])
	if err != nil || n < 1 || n > 1000 {
		return fallback
	}
	return n
}

func newIndicator(spec rule.IndicatorSpec) *Indicator {
	n := 9
	switch spec.Name {
	case "rsi":
		n = 14
	case "bbands":
		n = 20
	}
	return &Indicator{spec: spec, period: period(spec, "time_period", n),
		fast: period(spec, "fast_period", 12), slow: period(spec, "slow_period", 26), signal: period(spec, "signal_period", 9)}
}

// Seed an EMA with the simple mean of its first n samples.
type average struct {
	Count int
	Value float64
}

func (a *average) add(x float64, n int) bool {
	if a.Count < n {
		a.Count++
		a.Value += x
		if a.Count == n {
			a.Value /= float64(n)
		}
	} else {
		a.Value += (x - a.Value) * 2 / float64(n+1)
	}
	return a.Count == n
}

func (i *Indicator) update(c Candle) {
	x := c.Close
	switch i.spec.Params["series_type"] {
	case "open":
		x = c.Open
	case "high":
		x = c.High
	case "low":
		x = c.Low
	}
	i.add(x)
}

func (i *Indicator) add(x float64) {
	switch i.spec.Name {
	case "ema":
		i.Ready = i.Fast.add(x, i.period)
		i.Value = i.Fast.Value
	case "sma", "bbands", "roc":
		i.rolling(x)
	case "rsi":
		i.rsi(x)
	case "macd":
		i.macd(x)
	}
}

// The ring evicts the close exactly n candles ago, also the base for ROC.
func (i *Indicator) rolling(x float64) {
	full := len(i.Window) == i.period
	var old float64
	if full {
		old = i.Window[i.Next]
		i.Window[i.Next] = x
		i.Next = (i.Next + 1) % i.period
	} else {
		i.Window = append(i.Window, x)
	}
	if i.spec.Name == "roc" {
		i.Ready = full && old != 0
		if i.Ready {
			i.Value = 100 * (x - old) / old
		}
		return
	}
	i.Sum += x - old
	i.Squares += (x - old) * (x + old)
	if len(i.Window) < i.period {
		return
	}
	i.Ready = true
	i.Value = i.Sum / float64(i.period)
	if i.spec.Name == "sma" {
		return
	}
	deviation := math.Sqrt(max(0, i.Squares/float64(i.period)-i.Value*i.Value))
	switch i.spec.Output {
	case "upper_band":
		i.Value += i.multiplier() * deviation
	case "lower_band":
		i.Value -= i.multiplier() * deviation
	case "", "middle_band":
	default:
		i.Ready = false
	}
}

func (i *Indicator) multiplier() float64 {
	v, err := strconv.ParseFloat(i.spec.Params["sd"], 64)
	if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
		return 2
	}
	return v
}

func (i *Indicator) rsi(x float64) {
	delta := x - i.Previous
	i.Previous = x
	i.Count++
	if i.Count == 1 {
		return
	}
	// Arithmetic mean of n changes, then Wilder's smoothing (alpha=1/n).
	n := float64(min(i.Count-1, i.period))
	i.Gain += (max(delta, 0) - i.Gain) / n
	i.Loss += (max(-delta, 0) - i.Loss) / n
	if i.Count <= i.period {
		return
	}
	i.Ready = true
	i.Value = 0
	if total := i.Gain + i.Loss; total > 0 {
		i.Value = 100 * i.Gain / total
	}
}

func (i *Indicator) macd(x float64) {
	fast := i.Fast.add(x, i.fast)
	slow := i.Slow.add(x, i.slow)
	if !fast || !slow {
		return
	}
	line := i.Fast.Value - i.Slow.Value
	signal := i.Signal.add(line, i.signal)
	switch i.spec.Output {
	case "", "macd":
		i.Value, i.Ready = line, true
	case "macd_signal":
		i.Value, i.Ready = i.Signal.Value, signal
	case "macd_hist", "macd_histogram":
		i.Value, i.Ready = line-i.Signal.Value, signal
	}
}

func (i *Indicator) clone() *Indicator {
	copy := *i
	copy.Window = slices.Clone(i.Window)
	return &copy
}
