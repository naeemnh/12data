// Package repository stores the stream engine's state in SQLite.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/stream"
)

// AlertWriter saves alerts inside a transaction.
type AlertWriter interface {
	InsertTx(ctx context.Context, tx *sql.Tx, alerts []alert.Alert) error
}

// Repository reads and writes rule and symbol state.
type Repository struct {
	db     *sql.DB
	alerts AlertWriter
}

// New returns a repository on db that saves alerts through alerts.
func New(db *sql.DB, alerts AlertWriter) *Repository {
	return &Repository{db: db, alerts: alerts}
}

// Load returns saved rule states and the last tick time of every symbol.
func (r *Repository) Load(ctx context.Context) (map[stream.StateKey]rule.State, map[string]time.Time, error) {
	states := map[stream.StateKey]rule.State{}
	rows, err := r.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, nil, fmt.Errorf("query rule state: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var key stream.StateKey
		var raw string
		if err := rows.Scan(&key.RuleID, &key.Symbol, &raw); err != nil {
			return nil, nil, err
		}
		var st rule.State
		if err := json.Unmarshal([]byte(raw), &st); err != nil {
			return nil, nil, fmt.Errorf("rule state %v: %w", key, err)
		}
		states[key] = st
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	cursors := map[string]time.Time{}
	crow, err := r.db.QueryContext(ctx, `SELECT symbol, last_tick_at FROM symbol_state`)
	if err != nil {
		return nil, nil, fmt.Errorf("query symbol state: %w", err)
	}
	defer func() { _ = crow.Close() }()
	for crow.Next() {
		var symbol string
		var at int64
		if err := crow.Scan(&symbol, &at); err != nil {
			return nil, nil, err
		}
		cursors[symbol] = time.Unix(0, at).UTC()
	}
	return states, cursors, crow.Err()
}

// Commit saves alerts, rule states and symbol cursors in one transaction.
func (r *Repository) Commit(ctx context.Context, ch stream.Changes) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := r.alerts.InsertTx(ctx, tx, ch.Alerts); err != nil {
		return err
	}
	if len(ch.States) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state) VALUES (?, ?, ?)
			ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`)
		if err != nil {
			return err
		}
		defer func() { _ = stmt.Close() }()
		for key, st := range ch.States {
			raw, err := json.Marshal(st)
			if err != nil {
				return err
			}
			if _, err := stmt.ExecContext(ctx, key.RuleID, key.Symbol, string(raw)); err != nil {
				return fmt.Errorf("save rule state: %w", err)
			}
		}
	}
	if len(ch.Cursors) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO symbol_state (symbol, last_tick_at) VALUES (?, ?)
			ON CONFLICT (symbol) DO UPDATE SET last_tick_at = excluded.last_tick_at`)
		if err != nil {
			return err
		}
		defer func() { _ = stmt.Close() }()
		for symbol, at := range ch.Cursors {
			if _, err := stmt.ExecContext(ctx, symbol, at.UnixNano()); err != nil {
				return fmt.Errorf("save symbol cursor: %w", err)
			}
		}
	}
	for symbol, frames := range ch.Frames {
		raw, err := json.Marshal(frames)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO stream_frames(symbol,frames) VALUES (?,?)
 ON CONFLICT(symbol) DO UPDATE SET frames=excluded.frames`, symbol, string(raw)); err != nil {
			return fmt.Errorf("save frames: %w", err)
		}
	}
	return tx.Commit()
}

func (r *Repository) LoadFrames(ctx context.Context) (map[string]stream.Frames, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT symbol, frames FROM stream_frames")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]stream.Frames{}
	for rows.Next() {
		var symbol string
		var raw []byte
		if err := rows.Scan(&symbol, &raw); err != nil {
			return nil, err
		}
		var frames stream.Frames
		if err := json.Unmarshal(raw, &frames); err != nil {
			return nil, fmt.Errorf("frames %s: %w", symbol, err)
		}
		out[symbol] = frames
	}
	return out, rows.Err()
}
