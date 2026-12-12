package database

import (
	"context"
	"database/sql"
	"strings"
)

// WriteBatch executes a fixed-width multi-row statement in an existing
// transaction. The caller must Flush after adding the final row.
type WriteBatch struct {
	tx     *sql.Tx
	prefix string
	tuple  string
	suffix string
	width  int
	full   string
	stmt   *sql.Stmt
	reuse  bool
	args   []any
}

// NewWriteBatch takes static SQL syntax and binds all data as parameters.
// Keep at most 896 parameters per statement for the current row widths.
func NewWriteBatch(tx *sql.Tx, prefix, suffix string, width, rows int) *WriteBatch {
	const maxRows = 128
	capacity := min(rows, maxRows, 999/width)
	tuple := "(" + strings.Repeat("?,", width-1) + "?)"
	b := &WriteBatch{
		tx: tx, prefix: prefix, tuple: tuple, suffix: suffix, width: width,
		args: make([]any, 0, width*capacity), reuse: rows > capacity,
	}
	if capacity > 0 {
		b.full = b.query(capacity)
	}
	return b
}

func (b *WriteBatch) query(rows int) string {
	return b.prefix + b.tuple + strings.Repeat(","+b.tuple, rows-1) + b.suffix
}

// Add appends one row containing the number of columns passed to NewWriteBatch.
func (b *WriteBatch) Add(ctx context.Context, values ...any) error {
	b.args = append(b.args, values...)
	if len(b.args) == cap(b.args) {
		return b.Flush(ctx)
	}
	return nil
}

// Flush executes pending rows. Errors leave the surrounding transaction
// uncommitted; the caller must roll the transaction back.
func (b *WriteBatch) Flush(ctx context.Context) error {
	n := len(b.args)
	if n == 0 {
		return nil
	}
	var err error
	if n == cap(b.args) && b.reuse {
		if b.stmt == nil {
			b.stmt, err = b.tx.PrepareContext(ctx, b.full)
			if err != nil {
				return err
			}
		}
		_, err = b.stmt.ExecContext(ctx, b.args...)
	} else {
		query := b.full
		if n != cap(b.args) {
			query = b.query(n / b.width)
		}
		_, err = b.tx.ExecContext(ctx, query, b.args...)
	}
	clear(b.args)
	b.args = b.args[:0]
	return err
}
