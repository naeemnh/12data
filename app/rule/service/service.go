// Package service implements rule use cases: create, list, delete.
package service

import (
	"context"
	"time"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/id"
)

// Store persists rules.
type Store interface {
	Insert(ctx context.Context, r *rule.Rule) error
	ListByUser(ctx context.Context, userID string) ([]*rule.Rule, error)
	Get(ctx context.Context, userID, ruleID string) (*rule.Rule, error)
	Delete(ctx context.Context, userID, ruleID string) error
}

// Watcher is told about rule changes so it can start or stop evaluating them.
type Watcher interface {
	Watch(r *rule.Rule)
	Unwatch(r *rule.Rule)
}

// Service manages users' rules.
type Service struct {
	store    Store
	watchers []Watcher
	now      func() time.Time
}

// New returns a service that notifies watchers of every change.
func New(store Store, watchers ...Watcher) *Service {
	return &Service{store: store, watchers: watchers, now: time.Now}
}

// Create validates and stores a rule, then starts watching it.
func (s *Service) Create(ctx context.Context, userID string, d rule.Draft) (*rule.Rule, error) {
	r, err := rule.Build(id.New("r"), userID, d, s.now().UTC())
	if err != nil {
		return nil, err
	}
	if err := s.store.Insert(ctx, r); err != nil {
		return nil, err
	}
	for _, w := range s.watchers {
		w.Watch(r)
	}
	return r, nil
}

// List returns a user's rules.
func (s *Service) List(ctx context.Context, userID string) ([]*rule.Rule, error) {
	return s.store.ListByUser(ctx, userID)
}

// Delete stops watching a rule and removes it.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	r, err := s.store.Get(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	// Unwatch first so no worker writes state back for a deleted rule. If the
	// delete fails the rule is still stored, so it goes back to being watched.
	for _, w := range s.watchers {
		w.Unwatch(r)
	}
	if err := s.store.Delete(ctx, userID, ruleID); err != nil {
		for _, w := range s.watchers {
			w.Watch(r)
		}
		return err
	}
	return nil
}
