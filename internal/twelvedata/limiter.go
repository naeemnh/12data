package twelvedata

import (
	"context"
	"sync"
	"time"
)

// Limiter hands out API credits: at most limit per wall-clock minute, the
// window Twelve Data counts in. One Limiter is shared by every caller in the
// engine, so the whole engine stays under the key's budget.
type Limiter struct {
	limit int

	mu          sync.Mutex
	window      time.Time // start of the current minute
	used        int
	lastMinute  int // credits spent in the previous minute
	total       int64
	rateLimited int64 // 429 answers seen
	waiting     int   // callers blocked on the budget right now

	now   func() time.Time
	after func(time.Duration) <-chan time.Time
}

// Usage is a snapshot of credit spending, for logs and GET /credits.
type Usage struct {
	LimitPerMinute int   `json:"limit_per_minute"`
	ThisMinute     int   `json:"this_minute"`
	LastMinute     int   `json:"last_minute"`
	Total          int64 `json:"total"`
	RateLimited    int64 `json:"rate_limited"`
	Waiting        int   `json:"waiting"`
}

// NewLimiter returns a limiter allowing perMinute credits each minute.
func NewLimiter(perMinute int) *Limiter {
	return &Limiter{limit: perMinute, now: time.Now, after: time.After}
}

// Acquire takes one credit, waiting for the next minute if this one's are
// spent.
func (l *Limiter) Acquire(ctx context.Context) error { return l.AcquireN(ctx, 1) }

// AcquireN takes n credits at once, for a batch request that costs one
// credit per symbol. n is capped at the per-minute limit.
func (l *Limiter) AcquireN(ctx context.Context, n int) error {
	n = min(max(n, 1), l.limit)
	for {
		wait := l.take(n)
		if wait == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			l.unwait()
			return ctx.Err()
		case <-l.after(wait):
			l.unwait()
		}
	}
}

// take spends n credits and returns 0, or returns how long to wait.
func (l *Limiter) take(n int) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.roll(now)
	if l.used+n <= l.limit {
		l.used += n
		l.total += int64(n)
		return 0
	}
	l.waiting++
	return l.window.Add(time.Minute).Sub(now)
}

func (l *Limiter) unwait() {
	l.mu.Lock()
	l.waiting--
	l.mu.Unlock()
}

// roll starts a new window when the minute has changed. Callers hold mu.
func (l *Limiter) roll(now time.Time) {
	w := now.Truncate(time.Minute)
	if !w.After(l.window) {
		return
	}
	if w.Sub(l.window) == time.Minute {
		l.lastMinute = l.used
	} else {
		l.lastMinute = 0
	}
	l.window, l.used = w, 0
}

// Exhaust marks this minute's credits as spent. It is called when the API
// answers 429, so every caller waits for the next minute instead of retrying
// at once.
func (l *Limiter) Exhaust() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	l.used = l.limit
	l.rateLimited++
}

// Usage reports credits spent.
func (l *Limiter) Usage() Usage {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	return Usage{
		LimitPerMinute: l.limit,
		ThisMinute:     l.used,
		LastMinute:     l.lastMinute,
		Total:          l.total,
		RateLimited:    l.rateLimited,
		Waiting:        l.waiting,
	}
}
