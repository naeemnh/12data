package service

import (
	"context"
	"errors"
	"testing"

	"github.com/naeemnh/12data/app/rule"
)

type store struct {
	rule      *rule.Rule
	deleteErr error
}

func (s *store) Insert(context.Context, *rule.Rule) error { return nil }
func (s *store) ListByUser(context.Context, string) ([]*rule.Rule, error) {
	return []*rule.Rule{s.rule}, nil
}
func (s *store) Get(context.Context, string, string) (*rule.Rule, error) { return s.rule, nil }
func (s *store) Delete(context.Context, string, string) error            { return s.deleteErr }

type watcher struct{ watching map[string]bool }

func (w *watcher) Watch(r *rule.Rule)   { w.watching[r.ID] = true }
func (w *watcher) Unwatch(r *rule.Rule) { delete(w.watching, r.ID) }

func TestDelete(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deleteErr error
		watching  bool
	}{
		{"stops watching a deleted rule", nil, false},
		{"keeps watching a rule the store failed to delete", errors.New("disk full"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &rule.Rule{ID: "r1"}
			w := &watcher{watching: map[string]bool{"r1": true}}
			s := New(&store{rule: r, deleteErr: tc.deleteErr}, w)

			err := s.Delete(context.Background(), "u1", "r1")
			if !errors.Is(err, tc.deleteErr) {
				t.Fatalf("Delete error = %v, want %v", err, tc.deleteErr)
			}
			if w.watching["r1"] != tc.watching {
				t.Errorf("watching after Delete = %v, want %v", w.watching["r1"], tc.watching)
			}
		})
	}
}
