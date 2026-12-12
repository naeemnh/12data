package rule

import (
	"encoding/json"
	"strings"
)

const (
	maxDepth       = 16
	maxComparisons = 64
)

// Program is a compiled condition, ready to evaluate against snapshots.
type Program struct {
	root        node
	comparisons []*comparison
	daily       bool   // uses daily-only operands
	intraday    bool   // uses intraday-only operands
	event       string // an event rule, such as "news"; see event.go
}

// Streaming reports whether the rule is checked on every stream tick.
func (p *Program) Streaming() bool { return !p.daily }

// Backtestable reports whether the rule can run on daily candles.
func (p *Program) Backtestable() bool { return !p.intraday && p.event == "" }

// Event names the event an event rule fires on, or is empty for a condition
// on market data.
func (p *Program) Event() string { return p.event }

// Compile parses and validates a condition.
func Compile(raw json.RawMessage) (*Program, error) {
	p := &Program{}
	root, err := p.node(raw, "condition", 0)
	if err != nil {
		return nil, err
	}
	if p.daily && p.intraday {
		return nil, invalid("condition", "mixes daily operands (1day indicators, fields) with intraday indicators; put them in separate rules")
	}
	p.root = root
	return p, nil
}

type node interface {
	eval(*evaluation) bool
}

func (p *Program) node(raw json.RawMessage, path string, depth int) (node, error) {
	if depth > maxDepth {
		return nil, invalid(path, "conditions nest deeper than %d levels", maxDepth)
	}
	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	_, hasAll := obj["all"]
	_, hasAny := obj["any"]
	if _, ok := obj["event"]; ok {
		return p.eventNode(obj, path, depth)
	}
	switch {
	case hasAll && hasAny:
		return nil, invalid(path, `use either "all" or "any" in one object, not both`)
	case hasAll:
		return p.group(obj, "all", path, depth)
	case hasAny:
		return p.group(obj, "any", path, depth)
	default:
		return p.comparison(obj, path)
	}
}

type group struct {
	children []node
	all      bool
}

func (p *Program) group(obj map[string]json.RawMessage, key, path string, depth int) (node, error) {
	if len(obj) != 1 {
		return nil, invalid(path, "an %q object has no other keys; found %s", key, keyList(obj))
	}
	path += "." + key
	var items []json.RawMessage
	if err := json.Unmarshal(obj[key], &items); err != nil || len(items) == 0 {
		return nil, invalid(path, "must be a non-empty array of conditions")
	}
	g := &group{all: key == "all"}
	for i, item := range items {
		child, err := p.node(item, indexPath(path, i), depth+1)
		if err != nil {
			return nil, err
		}
		g.children = append(g.children, child)
	}
	return g, nil
}

// eval checks every child, without short-circuiting, so crossing operators
// see the previous value of every tick.
func (g *group) eval(e *evaluation) bool {
	result := g.all
	for _, c := range g.children {
		ok := c.eval(e)
		if g.all {
			result = result && ok
		} else {
			result = result || ok
		}
	}
	return result
}

type comparison struct {
	idx         int
	left, right Operand
	op          Operator
}

func (p *Program) comparison(obj map[string]json.RawMessage, path string) (node, error) {
	for k := range obj {
		if k != "left" && k != "op" && k != "right" {
			return nil, invalid(path, `unknown key %q; a condition is {"all": [...]}, {"any": [...]}, {"left": ..., "op": ..., "right": ...} or {"event": "<kind>"} with kind one of: %s`, k, strings.Join(eventKinds, ", "))
		}
	}
	for _, k := range []string{"left", "op", "right"} {
		if _, ok := obj[k]; !ok {
			return nil, invalid(path, "missing %q: a comparison needs left, op and right", k)
		}
	}
	if len(p.comparisons) >= maxComparisons {
		return nil, invalid(path, "a rule may have at most %d comparisons", maxComparisons)
	}
	var opName string
	if err := json.Unmarshal(obj["op"], &opName); err != nil {
		return nil, invalid(path+".op", "must be a string, one of: %s", operatorNames())
	}
	op, ok := operators[opName]
	if !ok {
		return nil, invalid(path+".op", "unknown operator %q; use one of: %s", opName, operatorNames())
	}
	left, err := parseOperand(obj["left"], path+".left")
	if err != nil {
		return nil, err
	}
	right, err := parseOperand(obj["right"], path+".right")
	if err != nil {
		return nil, err
	}
	for _, o := range []Operand{left, right} {
		switch o.Timeframe() {
		case TimeframeDaily:
			p.daily = true
		case TimeframeIntraday:
			p.intraday = true
		}
	}
	c := &comparison{idx: len(p.comparisons), left: left, right: right, op: op}
	p.comparisons = append(p.comparisons, c)
	return c, nil
}

func (c *comparison) eval(e *evaluation) bool {
	l, lok := c.left.Resolve(e.snap)
	r, rok := c.right.Resolve(e.snap)
	cur := Pair{OK: lok && rok}
	if cur.OK {
		cur.L, cur.R = l, r
	}
	prev := e.state.Prev[c.idx]
	if c.op.crossing && prev != cur {
		e.state.Prev[c.idx] = cur
		e.dirty = true
	}
	return cur.OK && c.op.holds(prev, cur)
}

func object(raw json.RawMessage, path string) (map[string]json.RawMessage, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, invalid(path, "is required")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, invalid(path, "must be a JSON object")
	}
	return obj, nil
}

func keyList(obj map[string]json.RawMessage) string {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, `"`+k+`"`)
	}
	return strings.Join(keys, ", ")
}

// Indicators lists the distinct indicator series the condition reads, so a
// data source can fetch each once.
func (p *Program) Indicators() []IndicatorSpec {
	var out []IndicatorSpec
	seen := map[string]bool{}
	for _, c := range p.comparisons {
		for _, o := range [2]Operand{c.left, c.right} {
			if i, ok := o.(indicator); ok && !seen[i.spec.Key()] {
				seen[i.spec.Key()] = true
				out = append(out, i.spec)
			}
		}
	}
	return out
}

// Fields lists the distinct fundamentals paths the condition reads.
func (p *Program) Fields() []FieldPath {
	var out []FieldPath
	seen := map[string]bool{}
	for _, c := range p.comparisons {
		for _, o := range [2]Operand{c.left, c.right} {
			if f, ok := o.(field); ok && !seen[f.path.Raw] {
				seen[f.path.Raw] = true
				out = append(out, f.path)
			}
		}
	}
	return out
}
