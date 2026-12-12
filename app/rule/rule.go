// Package rule holds the rule domain: what a trader asks to be alerted about,
// and the condition language that describes it.
package rule

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	maxNameLen = 200
	maxSymbols = 500
)

// ErrNotFound is returned when a rule does not exist for the given user.
var ErrNotFound = errors.New("rule not found")

// Rule is a user's alert definition with its compiled condition.
type Rule struct {
	ID        string
	UserID    string
	Name      string
	Symbols   []string
	Condition json.RawMessage
	CreatedAt time.Time
	Program   *Program
}

// Draft is a rule as submitted by a client, before validation.
type Draft struct {
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

// Build validates a draft and compiles its condition. It is used both for new
// rules and for rules loaded from storage, so both go through the same checks.
func Build(id, userID string, d Draft, createdAt time.Time) (*Rule, error) {
	name := strings.TrimSpace(d.Name)
	if len(name) > maxNameLen {
		return nil, invalid("name", "must be at most %d characters", maxNameLen)
	}
	symbols, err := normalizeSymbols(d.Symbols)
	if err != nil {
		return nil, err
	}
	prog, err := Compile(d.Condition)
	if err != nil {
		return nil, err
	}
	var cond bytes.Buffer
	if err := json.Compact(&cond, d.Condition); err != nil {
		return nil, invalid("condition", "must be valid JSON")
	}
	return &Rule{
		ID:        id,
		UserID:    userID,
		Name:      name,
		Symbols:   symbols,
		Condition: cond.Bytes(),
		CreatedAt: createdAt,
		Program:   prog,
	}, nil
}

func normalizeSymbols(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, invalid("symbols", `is required: give at least one symbol, for example ["EUR/USD"]`)
	}
	if len(in) > maxSymbols {
		return nil, invalid("symbols", "has %d entries; at most %d are allowed per rule", len(in), maxSymbols)
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for i, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			return nil, invalid(indexPath("symbols", i), "must be a non-empty symbol such as \"AAPL\" or \"BTC/USD\"")
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out, nil
}
