// Package alert holds the alert domain: one record per rule firing.
package alert

import "time"

// Alert is one firing of a rule for one symbol.
type Alert struct {
	ID          string
	UserID      string
	RuleID      string
	Symbol      string
	TriggeredAt time.Time // time of the tick or candle that fired the rule
	DetectedAt  time.Time // when the engine noticed
	Values      map[string]float64
}
