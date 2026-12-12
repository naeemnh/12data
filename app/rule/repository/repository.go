// Package repository stores rules in SQLite.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/naeemnh/12data/app/rule"
)

// Repository reads and writes rules.
type Repository struct{ db *sql.DB }

// New returns a repository on db.
func New(db *sql.DB) *Repository { return &Repository{db: db} }

const columns = `rule_id, user_id, name, symbols, condition, created_at`

// Insert stores a new rule.
func (r *Repository) Insert(ctx context.Context, ru *rule.Rule) error {
	symbols, err := json.Marshal(ru.Symbols)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx,
		`INSERT INTO rules (`+columns+`) VALUES (?, ?, ?, ?, ?, ?)`,
		ru.ID, ru.UserID, ru.Name, string(symbols), string(ru.Condition), ru.CreatedAt.UnixNano())
	if err != nil {
		return fmt.Errorf("insert rule: %w", err)
	}
	return nil
}

// ListByUser returns a user's rules, oldest first.
func (r *Repository) ListByUser(ctx context.Context, userID string) ([]*rule.Rule, error) {
	return r.query(ctx, `SELECT `+columns+` FROM rules WHERE user_id = ? ORDER BY created_at, rule_id`, userID)
}

// All returns every rule, for loading the engine at startup.
func (r *Repository) All(ctx context.Context) ([]*rule.Rule, error) {
	return r.query(ctx, `SELECT `+columns+` FROM rules ORDER BY created_at, rule_id`)
}

// Get returns one of a user's rules or rule.ErrNotFound.
func (r *Repository) Get(ctx context.Context, userID, ruleID string) (*rule.Rule, error) {
	rules, err := r.query(ctx, `SELECT `+columns+` FROM rules WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, rule.ErrNotFound
	}
	return rules[0], nil
}

// Delete removes a rule and its evaluation state. It returns rule.ErrNotFound
// if the user has no such rule.
func (r *Repository) Delete(ctx context.Context, userID, ruleID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return fmt.Errorf("delete rule: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return rule.ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id = ?`, ruleID); err != nil {
		return fmt.Errorf("delete rule state: %w", err)
	}
	return tx.Commit()
}

func (r *Repository) query(ctx context.Context, q string, args ...any) ([]*rule.Rule, error) {
	rows, err := r.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query rules: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []*rule.Rule
	for rows.Next() {
		var (
			id, userID, name, symbols, cond string
			created                         int64
		)
		if err := rows.Scan(&id, &userID, &name, &symbols, &cond, &created); err != nil {
			return nil, err
		}
		d := rule.Draft{Name: name, Condition: json.RawMessage(cond)}
		if err := json.Unmarshal([]byte(symbols), &d.Symbols); err != nil {
			return nil, fmt.Errorf("rule %s symbols: %w", id, err)
		}
		ru, err := rule.Build(id, userID, d, time.Unix(0, created).UTC())
		if err != nil {
			return nil, fmt.Errorf("stored rule %s: %w", id, err)
		}
		out = append(out, ru)
	}
	return out, rows.Err()
}
