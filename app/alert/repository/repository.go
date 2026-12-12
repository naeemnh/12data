// Package repository stores alerts in SQLite.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/internal/database"
)

// Repository reads and writes alerts.
type Repository struct{ db *sql.DB }

// New returns a repository on db.
func New(db *sql.DB) *Repository { return &Repository{db: db} }

// InsertTx stores alerts inside tx, so callers can save them atomically with
// the rule state that produced them.
func (r *Repository) InsertTx(ctx context.Context, tx *sql.Tx, alerts []alert.Alert) error {
	if len(alerts) == 0 {
		return nil
	}
	batch := database.NewWriteBatch(tx, `INSERT INTO alerts
		(alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals) VALUES `, "", 7, len(alerts))
	for _, a := range alerts {
		vals, err := json.Marshal(a.Values)
		if err != nil {
			return err
		}
		if err := batch.Add(ctx, a.ID, a.UserID, a.RuleID, a.Symbol,
			a.TriggeredAt.UnixNano(), a.DetectedAt.UnixNano(), string(vals)); err != nil {
			return fmt.Errorf("insert alert: %w", err)
		}
	}
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("insert alert: %w", err)
	}
	return nil
}

// ListByUser returns a user's alerts detected at or after since, oldest first.
func (r *Repository) ListByUser(ctx context.Context, userID string, since time.Time) ([]alert.Alert, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT alert_id, rule_id, symbol, triggered_at, detected_at, vals
		FROM alerts WHERE user_id = ? AND detected_at >= ?
		ORDER BY detected_at, alert_id`, userID, since.UnixNano())
	if err != nil {
		return nil, fmt.Errorf("query alerts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []alert.Alert
	for rows.Next() {
		a := alert.Alert{UserID: userID}
		var triggered, detected int64
		var vals string
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &triggered, &detected, &vals); err != nil {
			return nil, err
		}
		a.TriggeredAt = time.Unix(0, triggered).UTC()
		a.DetectedAt = time.Unix(0, detected).UTC()
		if err := json.Unmarshal([]byte(vals), &a.Values); err != nil {
			return nil, fmt.Errorf("alert %s values: %w", a.ID, err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
