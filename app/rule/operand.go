package rule

import (
	"encoding/json"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Snapshot is the market data a condition is evaluated against: the latest
// tick on the stream, or one daily candle in a backtest.
type Snapshot interface {
	Price() (float64, bool)
	Indicator(IndicatorSpec) (float64, bool)
	Field(FieldPath) (float64, bool)
}

// Timeframe says which kind of rule an operand can appear in.
type Timeframe int

const (
	// TimeframeAny operands (constants, price) work in stream and daily rules.
	TimeframeAny Timeframe = iota
	// TimeframeIntraday operands need the live stream.
	TimeframeIntraday
	// TimeframeDaily operands need daily candles or fundamentals.
	TimeframeDaily
)

// Operand is one side of a comparison.
type Operand interface {
	// Label names the operand in an alert's values; empty for constants.
	Label() string
	Resolve(Snapshot) (float64, bool)
	Timeframe() Timeframe
}

type operandParser func(body json.RawMessage, path string) (Operand, error)

// MaxTimePeriod is the largest time_period an indicator accepts.
const MaxTimePeriod = 1000

// operandKinds is the single place to add a new operand.
var operandKinds = map[string]operandParser{
	"value":     parseValue,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
}

func operandNames() string { return strings.Join(slices.Sorted(maps.Keys(operandKinds)), ", ") }

func parseOperand(raw json.RawMessage, path string) (Operand, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	if len(obj) != 1 {
		return nil, invalid(path, "an operand is an object with exactly one key, one of: %s", operandNames())
	}
	for kind, body := range obj {
		parse, ok := operandKinds[kind]
		if !ok {
			return nil, invalid(path, "unknown operand %q; use one of: %s", kind, operandNames())
		}
		return parse(body, path+"."+kind)
	}
	return nil, nil // unreachable: obj has exactly one key
}

// value: {"value": 1.085}

type constant float64

func parseValue(body json.RawMessage, path string) (Operand, error) {
	var v float64
	if err := json.Unmarshal(body, &v); err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
		return nil, invalid(path, `must be a number, for example {"value": 1.085}`)
	}
	return constant(v), nil
}

func (c constant) Label() string                    { return "" }
func (c constant) Resolve(Snapshot) (float64, bool) { return float64(c), true }
func (c constant) Timeframe() Timeframe             { return TimeframeAny }

// price: {"price": {}}

type price struct{}

func parsePrice(body json.RawMessage, path string) (Operand, error) {
	obj, err := object(body, path)
	if err != nil || len(obj) != 0 {
		return nil, invalid(path, `takes no parameters: write {"price": {}}`)
	}
	return price{}, nil
}

func (price) Label() string                      { return "price" }
func (price) Resolve(s Snapshot) (float64, bool) { return s.Price() }
func (price) Timeframe() Timeframe               { return TimeframeAny }

// indicator: {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}

// Daily is the interval of daily rules.
const Daily = "1day"

// Intervals the engine supports, in the order they are listed to clients.
var supportedIntervals = []string{"1min", "5min", "1h", Daily}

// Indicators the engine computes itself from stream ticks. Daily rules may use
// any API indicator, since their values come from the API.
var streamIndicators = []string{"bbands", "ema", "macd", "roc", "rsi", "sma"}

// indicatorLines lists the lines of multi-line indicators, named as in the
// API response, first line first. A rule without "output" uses the first.
var indicatorLines = map[string][]string{
	"bbands": {"upper_band", "middle_band", "lower_band"},
	"macd":   {"macd", "macd_signal", "macd_hist"},
}

// Parameters that the engine sets itself when it calls the API.
var reservedParams = []string{"apikey", "format", "outputsize", "symbol", "start_date", "end_date", "timezone"}

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// IndicatorSpec identifies one indicator series. Params are passed to the API
// as query parameters; Output picks one value of a multi-value indicator.
type IndicatorSpec struct {
	Name     string
	Interval string
	Params   map[string]string
	Output   string
}

// Key is a canonical name: two rules asking for the same series share it.
func (s IndicatorSpec) Key() string {
	keys := make([]string, 0, len(s.Params))
	for k := range s.Params {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	b.WriteString(s.Name)
	b.WriteString("(")
	b.WriteString(s.Interval)
	for _, k := range keys {
		b.WriteString("," + k + "=" + s.Params[k])
	}
	b.WriteString(")")
	if s.Output != "" {
		b.WriteString("." + s.Output)
	}
	return b.String()
}

type indicator struct{ spec IndicatorSpec }

func parseIndicator(body json.RawMessage, path string) (Operand, error) {
	obj, err := object(body, path)
	if err != nil {
		return nil, err
	}
	spec := IndicatorSpec{Params: map[string]string{}}
	if err := json.Unmarshal(obj["name"], &spec.Name); err != nil || !identifier.MatchString(spec.Name) {
		return nil, invalid(path+".name", `is required: an indicator name such as "rsi"`)
	}
	if _, ok := obj["interval"]; !ok {
		return nil, invalid(path+".interval", "is required; use one of: %s", strings.Join(supportedIntervals, ", "))
	}
	if err := json.Unmarshal(obj["interval"], &spec.Interval); err != nil || !slices.Contains(supportedIntervals, spec.Interval) {
		return nil, invalid(path+".interval", "unsupported interval %s; use one of: %s",
			strings.TrimSpace(string(obj["interval"])), strings.Join(supportedIntervals, ", "))
	}
	if spec.Interval != Daily && !slices.Contains(streamIndicators, spec.Name) {
		return nil, invalid(path+".name", "indicator %q is not available on intraday intervals; use one of: %s, or interval %q",
			spec.Name, strings.Join(streamIndicators, ", "), Daily)
	}
	for k, v := range obj {
		switch {
		case k == "name" || k == "interval":
		case k == "output":
			if err := json.Unmarshal(v, &spec.Output); err != nil || !identifier.MatchString(spec.Output) {
				return nil, invalid(path+".output", `must name one value of the indicator, for example "macd_signal"`)
			}
		case slices.Contains(reservedParams, k):
			return nil, invalid(path+"."+k, "is set by the engine; remove it")
		default:
			p, err := param(v)
			if err != nil {
				return nil, invalid(path+"."+k, "%s", err.Error())
			}
			spec.Params[k] = p
		}
	}
	if lines, ok := indicatorLines[spec.Name]; ok {
		switch {
		case spec.Output == "":
			spec.Output = lines[0]
		case !slices.Contains(lines, spec.Output):
			return nil, invalid(path+".output", "%q is not a line of %s; use one of: %s",
				spec.Output, spec.Name, strings.Join(lines, ", "))
		}
	}
	if tp, ok := spec.Params["time_period"]; ok {
		if n, err := strconv.Atoi(tp); err != nil || n < 1 || n > MaxTimePeriod {
			return nil, invalid(path+".time_period", "must be a whole number from 1 to %d", MaxTimePeriod)
		}
	}
	return indicator{spec: spec}, nil
}

func param(v json.RawMessage) (string, error) {
	var n json.Number
	if err := json.Unmarshal(v, &n); err == nil {
		return n.String(), nil
	}
	var s string
	if err := json.Unmarshal(v, &s); err == nil {
		return s, nil
	}
	return "", &ValidationError{Reason: "must be a number or a string"}
}

func (i indicator) Label() string                      { return i.spec.Key() }
func (i indicator) Resolve(s Snapshot) (float64, bool) { return s.Indicator(i.spec) }
func (i indicator) Timeframe() Timeframe {
	if i.spec.Interval == Daily {
		return TimeframeDaily
	}
	return TimeframeIntraday
}

// field: {"field": "statistics.valuations_metrics.trailing_pe"}

// FieldPath is an API endpoint and a path into its JSON response. Numeric
// segments index arrays.
type FieldPath struct {
	Endpoint string
	Path     []string
	Raw      string
}

type field struct{ path FieldPath }

func parseField(body json.RawMessage, path string) (Operand, error) {
	var raw string
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, invalid(path, `must be a string such as "earnings.earnings.0.surprise_prc"`)
	}
	segs := strings.Split(raw, ".")
	if len(segs) < 2 || !identifier.MatchString(segs[0]) || slices.Contains(segs, "") {
		return nil, invalid(path, `must be an endpoint followed by a path into its response, for example "statistics.valuations_metrics.trailing_pe"`)
	}
	return field{path: FieldPath{Endpoint: segs[0], Path: segs[1:], Raw: raw}}, nil
}

func (f field) Label() string                      { return f.path.Raw }
func (f field) Resolve(s Snapshot) (float64, bool) { return s.Field(f.path) }
func (f field) Timeframe() Timeframe               { return TimeframeDaily }
