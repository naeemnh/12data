package cmd

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/naeemnh/12data/internal/database"
)

func TestLoadtest(t *testing.T) {
	var out bytes.Buffer
	cmd := newLoadtestCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--users=3", "--rules=3", "--symbols=4", "--cycles=2"})
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"users=3 rules=9 symbols=4 ticks=16 alerts=18", "detection p50=", "p99=", "batch_max="} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in %s", want, out.String())
		}
	}
}

func BenchmarkEngineProcess(b *testing.B) {
	for _, mode := range []string{"quiet", "alternating"} {
		b.Run(mode, func(b *testing.B) {
			ctx := b.Context()
			db, err := database.Open(ctx, filepath.Join(b.TempDir(), "bench.db"))
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			c := loadConfig{users: 500, rules: 10, symbols: 500}
			engine, ticks, err := c.setup(ctx, db)
			if err != nil {
				b.Fatal(err)
			}
			setBatch(ticks, time.Now().UTC(), 99)
			if err := engine.Process(ctx, ticks); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			high := false
			for b.Loop() {
				price := 99.0
				if mode == "alternating" {
					high = !high
					if high {
						price = 101
					}
				}
				setBatch(ticks, time.Now().UTC(), price)
				if err := engine.Process(ctx, ticks); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDetectionStats(t *testing.T) {
	ctx := t.Context()
	db, err := database.Open(ctx, filepath.Join(t.TempDir(), "samples.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for i := 100; i > 0; i-- {
		_, err := db.ExecContext(ctx, `INSERT INTO alerts (alert_id,user_id,rule_id,symbol,triggered_at,detected_at,vals)
 VALUES (?, 'u', 'r', 'EVAL:A', 1000, ?, '{}')`, i, 1000+i)
		if err != nil {
			t.Fatal(err)
		}
	}
	count, p50, p99, worst, err := detectionStats(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if count != 100 || p50 != 50 || p99 != 99 || worst != 100 {
		t.Fatalf("got count=%d p50=%v p99=%v max=%v", count, p50, p99, worst)
	}
}

func TestInvalidWorkload(t *testing.T) {
	for _, args := range [][]string{{"--cycles=0"}, {"--users=-1"}, {"--users=1", "--rules=1", "--symbols=2"}} {
		cmd := newLoadtestCmd()
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true
		cmd.SetArgs(args)
		if err := cmd.ExecuteContext(t.Context()); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}

func TestBurstErrors(t *testing.T) {
	ctx := t.Context()
	db, err := database.Open(ctx, filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	start := time.Unix(100, 0)
	_, err = db.ExecContext(ctx, `INSERT INTO rules(rule_id,user_id,name,symbols,condition,created_at)
 VALUES ('r','u','test','["EVAL:A"]','{}',0)`)
	if err != nil {
		t.Fatal(err)
	}
	// Two identical highs mask a missing second high. A low is unexpected.
	for i, at := range []time.Time{start.Add(burstGap), start.Add(burstGap), start} {
		_, err = db.ExecContext(ctx, `INSERT INTO alerts(alert_id,user_id,rule_id,symbol,triggered_at,detected_at,vals)
 VALUES (?, 'u','r','EVAL:A',?,?,'{}')`, i, at.UnixNano(), at.UnixNano())
		if err != nil {
			t.Fatal(err)
		}
	}
	m, d, u, err := burstErrors(ctx, db, start, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if m != 1 || d != 1 || u != 1 {
		t.Fatalf("missing=%d duplicates=%d unexpected=%d", m, d, u)
	}
}

func TestBurstBounds(t *testing.T) {
	for _, args := range [][]string{{"--users=501"}, {"--cycles=11"}, {"--symbols=501"}} {
		cmd := newLoadtestCmd()
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true
		cmd.SetArgs(append([]string{"--burst"}, args...))
		if err := cmd.ExecuteContext(t.Context()); err == nil || !strings.Contains(err.Error(), "burst limited") {
			t.Fatalf("args %v: %v", args, err)
		}
	}
}
