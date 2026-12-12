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
	"github.com/naeemnh/12data/internal/database"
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
	if err := saveStates(ctx, tx, ch.States); err != nil {
		return err
	}
	cursors := database.NewWriteBatch(tx, `INSERT INTO symbol_state (symbol, last_tick_at) VALUES `,
		` ON CONFLICT (symbol) DO UPDATE SET last_tick_at = excluded.last_tick_at`, 2, len(ch.Cursors))
	for symbol, at := range ch.Cursors {
		if err := cursors.Add(ctx, symbol, at.UnixNano()); err != nil {
			return fmt.Errorf("save symbol cursor: %w", err)
		}
	}
	if err := cursors.Flush(ctx); err != nil {
		return fmt.Errorf("save symbol cursor: %w", err)
	}
	candles := database.NewWriteBatch(tx, `INSERT INTO eval_candles (symbol, interval, start, open, high, low, close) VALUES `,
		` ON CONFLICT (symbol, interval, start) DO UPDATE SET open = excluded.open, high = excluded.high,
		low = excluded.low, close = excluded.close`, 7, len(ch.Candles))
	for _, c := range ch.Candles {
		if err := candles.Add(ctx, c.Symbol, c.Interval, c.Candle.Start.UnixNano(),
			c.Candle.Open, c.Candle.High, c.Candle.Low, c.Candle.Close); err != nil {
			return fmt.Errorf("save eval candle: %w", err)
		}
	}
	if err := candles.Flush(ctx); err != nil {
		return fmt.Errorf("save eval candle: %w", err)
	}
	for key, from := range ch.HistoryFrom {
		if _, err := tx.ExecContext(ctx, `DELETE FROM eval_candles WHERE symbol = ? AND interval = ? AND start < ?`,
			key.Symbol, key.Interval, from.UnixNano()); err != nil {
			return fmt.Errorf("prune eval candles: %w", err)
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

func saveStates(ctx context.Context, tx *sql.Tx, states map[stream.StateKey]rule.State) error {
	batch := database.NewWriteBatch(tx, `INSERT INTO rule_state (rule_id, symbol, state) VALUES `,
		` ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`, 3, len(states))
	for key, st := range states {
		raw, err := json.Marshal(st)
		if err != nil {
			return err
		}
		if err := batch.Add(ctx, key.RuleID, key.Symbol, string(raw)); err != nil {
			return fmt.Errorf("save rule state: %w", err)
		}
	}
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("save rule state: %w", err)
	}
	return nil
}

// LoadFrames reads the saved candle frames of every symbol.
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

// LoadCandles returns the saved candle history of every EVAL: symbol by
// interval, oldest first.
func (r *Repository) LoadCandles(ctx context.Context) (map[stream.HistoryKey][]stream.Candle, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT symbol, interval, start, open, high, low, close
		FROM eval_candles ORDER BY symbol, interval, start`)
	if err != nil {
		return nil, fmt.Errorf("query eval candles: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[stream.HistoryKey][]stream.Candle{}
	for rows.Next() {
		var key stream.HistoryKey
		var start int64
		var c stream.Candle
		if err := rows.Scan(&key.Symbol, &key.Interval, &start, &c.Open, &c.High, &c.Low, &c.Close); err != nil {
			return nil, err
		}
		c.Start = time.Unix(0, start).UTC()
		out[key] = append(out[key], c)
	}
	return out, rows.Err()
}
