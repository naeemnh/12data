package rule

import (
	"encoding/json"
	"testing"
)

type snap struct {
	price float64
	ind   map[string]float64
}

func (s snap) Price() (float64, bool) { return s.price, true }
func (s snap) Indicator(spec IndicatorSpec) (float64, bool) {
	v, ok := s.ind[spec.Key()]
	return v, ok
}
func (s snap) Field(FieldPath) (float64, bool) { return 0, false }

func compile(t *testing.T, cond string) *Program {
	t.Helper()
	p, err := Compile(json.RawMessage(cond))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// run feeds prices one by one and returns the indexes where the rule fired.
func run(p *Program, prices ...float64) []int {
	var st State
	var fired []int
	for i, px := range prices {
		if p.Evaluate(snap{price: px}, &st).Fired {
			fired = append(fired, i)
		}
	}
	return fired
}

func equal(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestEvaluate(t *testing.T) {
	cases := []struct {
		name   string
		cond   string
		prices []float64
		want   []int
	}{
		{"gt fires once while true", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`,
			[]float64{1, 2, 3}, []int{0}},
		{"gt re-arms after false", `{"left":{"price":{}},"op":"gt","right":{"value":10}}`,
			[]float64{11, 12, 9, 11, 11}, []int{0, 3}},
		{"crosses_above needs a previous tick", `{"left":{"price":{}},"op":"crosses_above","right":{"value":0}}`,
			[]float64{1, 2, 3}, nil},
		{"crosses_above from equal", `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`,
			[]float64{9, 10, 11, 12, 9, 11}, []int{2, 5}},
		{"crosses_below", `{"left":{"price":{}},"op":"crosses_below","right":{"value":10}}`,
			[]float64{11, 9, 8, 11, 10, 9}, []int{1, 5}},
		{"any with one true branch", `{"any":[{"left":{"price":{}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"lt","right":{"value":0}}]}`,
			[]float64{1, 1}, []int{0}},
		// The crossing inside "all" must see every tick even while the other
		// branch is false, or it would miss its previous value.
		{"no short-circuit for crossings", `{"all":[{"left":{"price":{}},"op":"lt","right":{"value":10.5}},{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}]}`,
			[]float64{11, 9, 10.2, 11, 9, 10.2}, []int{2, 5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := run(compile(t, tc.cond), tc.prices...); !equal(got, tc.want) {
				t.Fatalf("fired at %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMissingIndicatorIsFalse(t *testing.T) {
	p := compile(t, `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":100}}`)
	var st State
	if p.Evaluate(snap{price: 1}, &st).Fired {
		t.Fatal("fired without an indicator value")
	}
	s := snap{price: 1, ind: map[string]float64{"rsi(5min,time_period=14)": 30}}
	if !p.Evaluate(s, &st).Fired {
		t.Fatal("did not fire once the indicator had a value")
	}
	if got := p.Values(s); got["rsi(5min,time_period=14)"] != 30 {
		t.Fatalf("Values() = %v", got)
	}
}

func TestStateSurvivesJSON(t *testing.T) {
	p := compile(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`)
	var st State
	p.Evaluate(snap{price: 9}, &st)
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	var restored State
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	if !p.Evaluate(snap{price: 11}, &restored).Fired {
		t.Fatal("crossing lost across a save and restore")
	}
}
