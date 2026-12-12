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

	mu     sync.Mutex
	window time.Time // start of the current minute
	used   int

	now   func() time.Time
	after func(time.Duration) <-chan time.Time
}

// NewLimiter returns a limiter allowing perMinute credits each minute.
func NewLimiter(perMinute int) *Limiter {
	return &Limiter{limit: perMinute, now: time.Now, after: time.After}
}

// Acquire takes one credit, waiting for the next minute if this one's are
// spent.
func (l *Limiter) Acquire(ctx context.Context) error {
	for {
		wait := l.take()
		if wait == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.after(wait):
		}
	}
}

// take spends a credit and returns 0, or returns how long to wait.
func (l *Limiter) take() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if w := now.Truncate(time.Minute); w.After(l.window) {
		l.window, l.used = w, 0
	}
	if l.used < l.limit {
		l.used++
		return 0
	}
	return l.window.Add(time.Minute).Sub(now)
}

// Exhaust marks this minute's credits as spent. It is called when the API
// answers 429, so every caller waits for the next minute instead of retrying
// at once.
func (l *Limiter) Exhaust() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.window = l.now().Truncate(time.Minute)
	l.used = l.limit
}
