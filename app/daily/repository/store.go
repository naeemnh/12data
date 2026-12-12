package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/naeemnh/12data/app/alert"
)

// AlertWriter saves alerts inside a transaction.
type AlertWriter interface {
	InsertTx(ctx context.Context, tx *sql.Tx, alerts []alert.Alert) error
}

// Key identifies the state of one rule for one symbol.
type Key struct {
	RuleID string
	Symbol string
}

// Store persists the per-symbol state of rules evaluated off the stream
// (daily and news rules) in the rule_state table the stream uses too. A rule
// is owned by exactly one evaluator, and deleting a rule clears its state the
// same way for all of them. Each evaluator decodes its own state type.
type Store struct {
	db     *sql.DB
	alerts AlertWriter
}

// NewStore returns a store on db that saves alerts through alerts.
func NewStore(db *sql.DB, alerts AlertWriter) *Store {
	return &Store{db: db, alerts: alerts}
}

// Load returns every saved state as JSON; the caller decodes those of its
// rules.
func (s *Store) Load(ctx context.Context) (map[Key]json.RawMessage, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, fmt.Errorf("query daily state: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[Key]json.RawMessage{}
	for rows.Next() {
		var key Key
		var raw string
		if err := rows.Scan(&key.RuleID, &key.Symbol, &raw); err != nil {
			return nil, err
		}
		out[key] = json.RawMessage(raw)
	}
	return out, rows.Err()
}

// Commit saves alerts and the states that produced them in one transaction,
// so after a crash the engine has both (and will not fire again) or neither
// (and evaluates the candle again).
func (s *Store) Commit(ctx context.Context, alerts []alert.Alert, states map[Key]any) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.alerts.InsertTx(ctx, tx, alerts); err != nil {
		return err
	}
	for key, st := range states {
		raw, err := json.Marshal(st)
		if err != nil {
			return err
		}
		// A rule deleted meanwhile has no row in rules: skip its state.
		if _, err := tx.ExecContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state)
			SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM rules WHERE rule_id = ?)
			ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`,
			key.RuleID, key.Symbol, string(raw), key.RuleID); err != nil {
			return fmt.Errorf("save rule state: %w", err)
		}
	}
	return tx.Commit()
}
