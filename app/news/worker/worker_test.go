package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/naeemnh/12data/app/alert"
	alertrepository "github.com/naeemnh/12data/app/alert/repository"
	"github.com/naeemnh/12data/app/daily/repository"
	"github.com/naeemnh/12data/app/rule"
	rulerepository "github.com/naeemnh/12data/app/rule/repository"
	"github.com/naeemnh/12data/internal/database"
	"github.com/naeemnh/12data/internal/twelvedata"
)

type fakeAPI struct {
	mu    sync.Mutex
	items map[string][]twelvedata.NewsItem // newest first, as the API sends
	calls int
}

func (f *fakeAPI) PressReleases(_ context.Context, symbol string, _ int) ([]twelvedata.NewsItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return append([]twelvedata.NewsItem(nil), f.items[symbol]...), nil
}

func (f *fakeAPI) publish(symbol, id string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.items[symbol] = append([]twelvedata.NewsItem{{ID: id, Time: at}}, f.items[symbol]...)
}

func TestNewsFiresOncePerItem(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, filepath.Join(t.TempDir(), "e.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	alerts := alertrepository.New(db)
	rules := rulerepository.New(db)
	store := repository.NewStore(db, alerts)
	api := &fakeAPI{items: map[string][]twelvedata.NewsItem{}}
	clock := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	r, err := rule.Build("r1", "u1", rule.Draft{Symbols: []string{"AAPL", "MSFT"}, Condition: []byte(`{"event":"news"}`)}, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := rules.Insert(ctx, r); err != nil {
		t.Fatal(err)
	}
	start := func() *Worker {
		w := New(api, store, 5*time.Minute, 60, slog.New(slog.NewTextHandler(io.Discard, nil)))
		w.now = func() time.Time { return clock }
		if err := w.Load(ctx, []*rule.Rule{r}); err != nil {
			t.Fatal(err)
		}
		return w
	}
	fired := func() []string {
		all, err := alerts.ListByUser(ctx, "u1", time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range all {
			out = append(out, a.Symbol+"@"+a.TriggeredAt.Format(time.RFC3339))
		}
		slices.Sort(out) // alerts of one poll share detected_at
		return out
	}

	api.publish("AAPL", "old", clock.Add(-time.Hour))
	w := start()
	w.Round(ctx)
	if got := fired(); len(got) != 0 {
		t.Fatalf("news from before the rule fired: %v", got)
	}

	api.publish("AAPL", "n1", clock.Add(time.Minute))
	api.publish("AAPL", "n2", clock.Add(2*time.Minute))
	clock = clock.Add(time.Minute)
	w.Round(ctx)
	if api.calls != 2 {
		t.Fatalf("polled %d times; a symbol is polled at most every 5 minutes", api.calls)
	}
	clock = clock.Add(5 * time.Minute)
	w.Round(ctx)
	want := []string{"AAPL@2026-12-12T10:01:00Z", "AAPL@2026-12-12T10:02:00Z"}
	if got := fired(); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("alerts = %v, want %v", got, want)
	}

	w = start() // restart: seen IDs survive
	clock = clock.Add(5 * time.Minute)
	w.Round(ctx)
	if got := fired(); len(got) != 2 {
		t.Fatalf("after restart alerts = %v, want no repeats", got)
	}
}

func TestNewsBudget(t *testing.T) {
	api := &fakeAPI{items: map[string][]twelvedata.NewsItem{}}
	w := New(api, nopStore{}, 5*time.Minute, 2, slog.New(slog.NewTextHandler(io.Discard, nil)))
	r, err := rule.Build("r1", "u1", rule.Draft{Symbols: []string{"A", "B", "C"}, Condition: []byte(`{"event":"news"}`)}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	w.Watch(r)
	w.Round(context.Background())
	if api.calls != 2 {
		t.Fatalf("polled %d symbols, budget is 2", api.calls)
	}
	w.Round(context.Background())
	if api.calls != 3 {
		t.Fatalf("second round polled %d in total, want the remaining symbol only", api.calls)
	}
}

type nopStore struct{}

func (nopStore) Load(context.Context) (map[repository.Key]json.RawMessage, error) { return nil, nil }

func (nopStore) Commit(context.Context, []alert.Alert, map[repository.Key]any) error { return nil }
