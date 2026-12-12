package rule

import "slices"

// State is what a rule remembers per symbol between ticks or candles: whether
// its condition was true last time (so it fires once per false→true edge) and
// the previous values of crossing comparisons.
type State struct {
	Active bool   `json:"active"`
	Prev   []Pair `json:"prev,omitempty"`
}

// Clone returns a copy that does not share Prev.
func (s State) Clone() State {
	s.Prev = slices.Clone(s.Prev)
	return s
}

// Outcome is the result of one evaluation.
type Outcome struct {
	// Fired is true when the condition went from false to true.
	Fired bool
	// Dirty is true when State changed and should be persisted.
	Dirty bool
}

type evaluation struct {
	snap  Snapshot
	state *State
	dirty bool
}

// Evaluate checks the condition against snap and advances st.
func (p *Program) Evaluate(snap Snapshot, st *State) Outcome {
	if len(st.Prev) != len(p.comparisons) {
		st.Prev = make([]Pair, len(p.comparisons))
	}
	e := evaluation{snap: snap, state: st}
	result := p.root.eval(&e)
	out := Outcome{
		Fired: result && !st.Active,
		Dirty: e.dirty || result != st.Active,
	}
	st.Active = result
	return out
}

// Values returns the current value of every non-constant operand, keyed by
// label, for recording in an alert.
func (p *Program) Values(snap Snapshot) map[string]float64 {
	out := make(map[string]float64)
	for _, c := range p.comparisons {
		for _, o := range [2]Operand{c.left, c.right} {
			if label := o.Label(); label != "" {
				if v, ok := o.Resolve(snap); ok {
					out[label] = v
				}
			}
		}
	}
	return out
}
