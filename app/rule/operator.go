package rule

import (
	"slices"
	"strings"
)

// Pair is the value of both sides of one comparison at one tick or candle.
// OK is false when either side has no value (no data yet, missing field).
type Pair struct {
	L  float64 `json:"l"`
	R  float64 `json:"r"`
	OK bool    `json:"ok"`
}

// Operator decides whether a comparison holds. Crossing operators look at the
// previous Pair as well, so the engine keeps and persists it for them.
type Operator struct {
	holds    func(prev, cur Pair) bool
	crossing bool
}

// operators is the single place to add a new operator.
var operators = map[string]Operator{
	"gt":  {holds: func(_, c Pair) bool { return c.L > c.R }},
	"gte": {holds: func(_, c Pair) bool { return c.L >= c.R }},
	"lt":  {holds: func(_, c Pair) bool { return c.L < c.R }},
	"lte": {holds: func(_, c Pair) bool { return c.L <= c.R }},
	"crosses_above": {crossing: true, holds: func(p, c Pair) bool {
		return p.OK && p.L <= p.R && c.L > c.R
	}},
	"crosses_below": {crossing: true, holds: func(p, c Pair) bool {
		return p.OK && p.L >= p.R && c.L < c.R
	}},
}

func operatorNames() string {
	names := make([]string, 0, len(operators))
	for n := range operators {
		names = append(names, n)
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}
