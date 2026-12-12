// Package stream holds the live-price domain: ticks, and the per-symbol
// state the engine keeps while matching ticks against rules.
package stream

import (
	"fmt"
	"strings"
	"time"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/httpx"
)

// EvalPrefix marks symbols that only get ticks from POST /eval/ticks.
const EvalPrefix = "EVAL:"

// IsEval reports whether symbol is an eval-only symbol.
func IsEval(symbol string) bool { return strings.HasPrefix(symbol, EvalPrefix) }

// Tick is one price update for one symbol.
type Tick struct {
	Symbol string
	Price  float64
	Time   time.Time
}

// StateKey identifies the state of one rule for one symbol.
type StateKey struct {
	RuleID string
	Symbol string
}

// Changes is everything one batch of ticks produced. It is saved in one
// transaction, so an alert is never stored without the state that prevents
// it from firing again, and vice versa.
type Changes struct {
	Frames map[string]Frames
	// Candles closed in this batch by frames that keep history, and for each
	// symbol and interval whose history reached HistoryCap, the start of its
	// oldest kept candle: older saved candles are deleted.
	Candles     []ClosedCandle
	HistoryFrom map[HistoryKey]time.Time
	Alerts      []alert.Alert
	States      map[StateKey]rule.State
	Cursors     map[string]time.Time // symbol → time of its last tick
}

// HistoryKey identifies the candle history of one symbol and interval.
type HistoryKey struct {
	Symbol   string
	Interval string
}

// OrderError rejects a tick older than the previous tick of its symbol.
type OrderError struct {
	Index  int
	Symbol string
	At     time.Time
	Last   time.Time
}

func (e *OrderError) Error() string {
	return fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick at %s",
		e.Index, e.Symbol, httpx.Time(e.At), httpx.Time(e.Last))
}
