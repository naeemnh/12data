package repository_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/alert"
	alerts "github.com/naeemnh/12data/app/alert/repository"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/stream"
	streams "github.com/naeemnh/12data/app/stream/repository"
	"github.com/naeemnh/12data/internal/database"
)

func TestCommitAcrossChunksIsAtomic(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, filepath.Join(t.TempDir(), "stream.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	alertRepo := alerts.New(db)
	repo := streams.New(db, alertRepo)

	const rows = 140 // Larger than one 128-row statement, with a partial tail.
	now := time.Unix(1800000000, 0).UTC()
	ch := stream.Changes{
		States:  make(map[stream.StateKey]rule.State, rows),
		Cursors: make(map[string]time.Time, rows),
		Frames:  map[string]stream.Frames{"EVAL:FRAME": {}},
	}
	for i := range rows {
		ruleID, symbol := fmt.Sprintf("r%d", i), fmt.Sprintf("EVAL:S%d", i)
		ch.Alerts = append(ch.Alerts, alert.Alert{
			ID: fmt.Sprintf("a%d", i), UserID: "user", RuleID: ruleID, Symbol: symbol,
			TriggeredAt: now, DetectedAt: now.Add(time.Millisecond), Values: map[string]float64{"price": float64(i)},
		})
		ch.States[stream.StateKey{RuleID: ruleID, Symbol: symbol}] = rule.State{Active: true}
		ch.Cursors[symbol] = now
	}

	// Failure in the final table must revert every previously inserted chunk.
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER fail_frames BEFORE INSERT ON stream_frames
		BEGIN SELECT RAISE(ABORT, 'injected frame write failure'); END;`); err != nil {
		t.Fatal(err)
	}
	if err := repo.Commit(ctx, ch); err == nil {
		t.Fatal("commit unexpectedly accepted failed frame insert")
	}
	for _, query := range []string{
		"SELECT count(*) FROM alerts", "SELECT count(*) FROM rule_state",
		"SELECT count(*) FROM symbol_state", "SELECT count(*) FROM stream_frames",
	} {
		var count int
		if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil || count != 0 {
			t.Fatalf("%s: got %d rows, err=%v", query, count, err)
		}
	}

	if _, err := db.ExecContext(ctx, `DROP TRIGGER fail_frames`); err != nil {
		t.Fatal(err)
	}
	if err := repo.Commit(ctx, ch); err != nil {
		t.Fatal(err)
	}
	got, err := alertRepo.ListByUser(ctx, "user", now)
	if err != nil || len(got) != rows {
		t.Fatalf("got %d alerts, want %d; err=%v", len(got), rows, err)
	}
	states, cursors, err := repo.Load(ctx)
	if err != nil || len(states) != rows || len(cursors) != rows {
		t.Fatalf("got %d states, %d cursors; err=%v", len(states), len(cursors), err)
	}
	frames, err := repo.LoadFrames(ctx)
	if err != nil || len(frames) != 1 {
		t.Fatalf("got %d frame sets; err=%v", len(frames), err)
	}
	// Updating state and cursors for existing keys must not add rows or replay alerts.
	ch.Alerts = nil
	for k := range ch.States {
		ch.States[k] = rule.State{}
	}
	for symbol := range ch.Cursors {
		ch.Cursors[symbol] = now.Add(time.Second)
	}
	if err := repo.Commit(ctx, ch); err != nil {
		t.Fatal(err)
	}
	states, cursors, err = repo.Load(ctx)
	if err != nil || len(states) != rows || len(cursors) != rows {
		t.Fatalf("after upsert: got %d states, %d cursors; err=%v", len(states), len(cursors), err)
	}
	for k := range ch.States {
		if states[k].Active || !cursors[k.Symbol].Equal(now.Add(time.Second)) {
			t.Fatalf("state or cursor not updated for %v", k)
		}
	}
}
