package twelvedata

import (
	"context"
	"testing"
	"time"
)

// fakeClock lets a test move time forward when the limiter waits.
type fakeClock struct {
	t     time.Time
	waits []time.Duration
}

func (c *fakeClock) now() time.Time { return c.t }

func (c *fakeClock) after(d time.Duration) <-chan time.Time {
	c.waits = append(c.waits, d)
	c.t = c.t.Add(d)
	ch := make(chan time.Time, 1)
	ch <- c.t
	return ch
}

func newTestLimiter(perMinute int, start time.Time) (*Limiter, *fakeClock) {
	clock := &fakeClock{t: start}
	l := NewLimiter(perMinute)
	l.now, l.after = clock.now, clock.after
	return l, clock
}

func TestLimiterWaitsForNextMinute(t *testing.T) {
	start := time.Date(2026, 12, 12, 15, 0, 40, 0, time.UTC)
	l, clock := newTestLimiter(2, start)
	for range 3 {
		if err := l.Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(clock.waits) != 1 || clock.waits[0] != 20*time.Second {
		t.Fatalf("waits = %v, want one wait of 20s to the next minute", clock.waits)
	}
}

func TestLimiterExhaust(t *testing.T) {
	start := time.Date(2026, 12, 12, 15, 0, 10, 0, time.UTC)
	l, clock := newTestLimiter(100, start)
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	l.Exhaust()
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 1 || clock.waits[0] != 50*time.Second {
		t.Fatalf("waits = %v, want one wait of 50s after a 429", clock.waits)
	}
}

func TestLimiterHonoursContext(t *testing.T) {
	l := NewLimiter(1)
	_ = l.Acquire(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l.Acquire(ctx); err == nil {
		t.Fatal("Acquire with a cancelled context and no credits left returned nil")
	}
}

func TestLimiterAcquireNAndUsage(t *testing.T) {
	start := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	l, clock := newTestLimiter(10, start)
	ctx := context.Background()
	if err := l.AcquireN(ctx, 7); err != nil {
		t.Fatal(err)
	}
	if err := l.AcquireN(ctx, 5); err != nil { // 12 > 10: waits for the next minute
		t.Fatal(err)
	}
	if len(clock.waits) != 1 {
		t.Fatalf("waits = %v, want one", clock.waits)
	}
	l.Exhaust()
	u := l.Usage()
	if u.LastMinute != 7 || u.Total != 12 || u.RateLimited != 1 || u.ThisMinute != 10 || u.Waiting != 0 {
		t.Fatalf("usage = %+v", u)
	}
}
