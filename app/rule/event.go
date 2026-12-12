package rule

import (
	"encoding/json"
	"slices"
	"strings"
)

// EventNews is the event kind of a rule that fires once per news item.
const EventNews = "news"

// eventKinds is the single place to add a new event rule. An event rule is
// {"event": "<kind>"} as the whole condition; it fires once per event (for
// example once per news item) instead of on a false→true edge, so it is
// evaluated by the worker that watches that kind of event, not by Evaluate.
var eventKinds = []string{EventNews}

func (p *Program) eventNode(obj map[string]json.RawMessage, path string, depth int) (node, error) {
	var kind string
	if err := json.Unmarshal(obj["event"], &kind); err != nil || !slices.Contains(eventKinds, kind) {
		return nil, invalid(path+".event", "must be one of: %s", strings.Join(eventKinds, ", "))
	}
	if len(obj) != 1 {
		return nil, invalid(path, `an event condition has no other keys: write {"event": %q}`, kind)
	}
	if depth != 0 {
		return nil, invalid(path, `{"event": %q} must be the whole condition, not part of "all" or "any"`, kind)
	}
	p.event = kind
	p.daily = true // not checked on stream ticks
	return never{}, nil
}

// never is the condition of an event rule: Evaluate is never true for it,
// since events fire through their own worker.
type never struct{}

func (never) eval(*evaluation) bool { return false }
