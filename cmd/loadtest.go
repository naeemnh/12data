package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	alerts "github.com/naeemnh/12data/app/alert/repository"
	"github.com/naeemnh/12data/app/rule"
	rules "github.com/naeemnh/12data/app/rule/repository"
	rulesvc "github.com/naeemnh/12data/app/rule/service"
	"github.com/naeemnh/12data/app/stream"
	streams "github.com/naeemnh/12data/app/stream/repository"
	streamsvc "github.com/naeemnh/12data/app/stream/service"
	"github.com/naeemnh/12data/internal/database"
)

type loadConfig struct {
	users, rules, symbols, cycles int
}

func newLoadtestCmd() *cobra.Command {
	var c loadConfig
	cmd := &cobra.Command{
		Use:   "loadtest",
		Short: "Measure offline stream detection with synthetic EVAL ticks and temporary SQLite",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !cmd.Flags().Changed("symbols") && c.users > 0 && c.rules > 0 && c.users <= c.symbols/c.rules {
				c.symbols = c.users * c.rules
			}
			return c.run(cmd.Context(), cmd.OutOrStdout())
		},
	}
	f := cmd.Flags()
	f.IntVar(&c.users, "users", 500, "synthetic users")
	f.IntVar(&c.rules, "rules", 10, "rules per user")
	f.IntVar(&c.symbols, "symbols", 500, "symbols per batch (default capped at total rules)")
	f.IntVar(&c.cycles, "cycles", 10, "low/high batch pairs (one firing per rule per pair)")
	return cmd
}

func (c loadConfig) run(ctx context.Context, out io.Writer) error {
	if c.users < 1 || c.rules < 1 || c.symbols < 1 || c.cycles < 1 {
		return fmt.Errorf("users, rules, symbols and cycles must be positive")
	}
	const maxInt = int(^uint(0) >> 1)
	if c.users > maxInt/c.rules || c.users*c.rules > maxInt/c.cycles || c.symbols > maxInt/2/c.cycles {
		return fmt.Errorf("workload size overflows int")
	}
	total := c.users * c.rules
	if c.symbols > total {
		return fmt.Errorf("symbols cannot exceed total rules (%d)", total)
	}
	dir, err := os.MkdirTemp("", "alertengine-loadtest-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	db, err := database.Open(ctx, filepath.Join(dir, "load.db"))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	engine, ticks, err := c.setup(ctx, db)
	if err != nil {
		return err
	}

	var slowest time.Duration
	start := time.Now()
	for range c.cycles {
		for _, price := range []float64{99, 101} {
			began := time.Now()
			setBatch(ticks, began.UTC(), price)
			if err := engine.Process(ctx, ticks); err != nil {
				return err
			}
			slowest = max(slowest, time.Since(began))
		}
	}
	elapsed := time.Since(start)
	count, p50, p99, worst, err := detectionStats(ctx, db)
	if err != nil {
		return err
	}
	if want := total * c.cycles; count != want {
		return fmt.Errorf("persisted %d alerts, expected %d", count, want)
	}
	n := 2 * c.cycles * c.symbols
	_, err = fmt.Fprintf(out, "users=%d rules=%d symbols=%d ticks=%d alerts=%d ticks/s=%.1f\ndetection p50=%s p99=%s max=%s batch_max=%s\n",
		c.users, total, c.symbols, n, count, float64(n)/elapsed.Seconds(), p50, p99, worst, slowest)
	return err
}

func (c loadConfig) setup(ctx context.Context, db *sql.DB) (*streamsvc.Engine, []stream.Tick, error) {
	engine := streamsvc.New(streams.New(db, alerts.New(db)), slog.New(slog.DiscardHandler))
	if err := engine.Load(ctx, nil); err != nil {
		return nil, nil, err
	}
	svc := rulesvc.New(rules.New(db), engine)
	ticks := make([]stream.Tick, c.symbols)
	for i := range ticks {
		ticks[i].Symbol = fmt.Sprintf("EVAL:LOAD%d", i)
	}
	for i := range c.users * c.rules {
		op := "gt"
		if i%2 == 1 {
			op = "crosses_above"
		}
		_, err := svc.Create(ctx, fmt.Sprintf("user%d", i/c.rules), rule.Draft{
			Symbols:   []string{ticks[i%c.symbols].Symbol},
			Condition: []byte(fmt.Sprintf(`{"left":{"price":{}},"op":"%s","right":{"value":100}}`, op)),
		})
		if err != nil {
			return nil, nil, err
		}
	}
	return engine, ticks, nil
}

func setBatch(ticks []stream.Tick, at time.Time, price float64) {
	for i := range ticks {
		ticks[i].Time = at
		ticks[i].Price = price
	}
}

// Nearest ranks from committed timestamps. Let SQLite sort instead of
// retaining every alert in the load generator.
func detectionStats(ctx context.Context, db *sql.DB) (count int, p50, p99, worst time.Duration, err error) {
	err = db.QueryRowContext(ctx, `
        WITH samples AS (
            SELECT detected_at-triggered_at AS lag_ns,
                   row_number() OVER (ORDER BY detected_at-triggered_at) AS n,
                   count(*) OVER () AS total
            FROM alerts
        )
        SELECT count(*),
               coalesce(max(lag_ns) FILTER (WHERE n=total-total/2),0),
               coalesce(max(lag_ns) FILTER (WHERE n=total-total/100),0),
               coalesce(max(lag_ns),0)
        FROM samples`).Scan(&count, &p50, &p99, &worst)
	return
}
