package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/app/daily"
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

// Store persists daily rule state in the rule_state table the stream uses
// too (a rule is either daily or streaming, never both), so deleting a rule
// clears it the same way.
type Store struct {
	db     *sql.DB
	alerts AlertWriter
}

// NewStore returns a store on db that saves alerts through alerts.
func NewStore(db *sql.DB, alerts AlertWriter) *Store {
	return &Store{db: db, alerts: alerts}
}

// Load returns every saved state; the caller keeps those of its rules.
func (s *Store) Load(ctx context.Context) (map[Key]daily.State, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, fmt.Errorf("query daily state: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[Key]daily.State{}
	for rows.Next() {
		var key Key
		var raw string
		if err := rows.Scan(&key.RuleID, &key.Symbol, &raw); err != nil {
			return nil, err
		}
		var st daily.State
		if err := json.Unmarshal([]byte(raw), &st); err != nil {
			return nil, fmt.Errorf("daily state %v: %w", key, err)
		}
		out[key] = st
	}
	return out, rows.Err()
}

// Commit saves alerts and the states that produced them in one transaction,
// so after a crash the engine has both (and will not fire again) or neither
// (and evaluates the candle again).
func (s *Store) Commit(ctx context.Context, alerts []alert.Alert, states map[Key]daily.State) error {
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
			return fmt.Errorf("save daily state: %w", err)
		}
	}
	return tx.Commit()
}
