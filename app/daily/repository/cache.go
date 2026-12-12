package repository

import (
	"sync"
	"time"
)

// cache keeps API responses so that many rules on one symbol share a call.
// Concurrent requests for one key wait for a single fetch.
type cache struct {
	mu        sync.Mutex
	entries   map[string]*entry
	lastSweep time.Time
}

type entry struct {
	mu      sync.Mutex
	size    int // how many rows were requested; a bigger request refetches
	val     any
	expires time.Time
}

func newCache() *cache { return &cache{entries: map[string]*entry{}} }

// get returns the cached value for key if it is fresh and was fetched with at
// least size rows; otherwise it calls fetch and keeps the result until
// expires. Errors are not cached.
func (c *cache) get(key string, size int, now time.Time, expires time.Time, fetch func() (any, error)) (any, error) {
	c.mu.Lock()
	if now.Sub(c.lastSweep) > time.Minute {
		for k, e := range c.entries {
			if e.mu.TryLock() {
				if !now.Before(e.expires) {
					delete(c.entries, k)
				}
				e.mu.Unlock()
			}
		}
		c.lastSweep = now
	}
	e, ok := c.entries[key]
	if !ok {
		e = &entry{}
		c.entries[key] = e
	}
	c.mu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	if now.Before(e.expires) && e.size >= size {
		return e.val, nil
	}
	v, err := fetch()
	if err != nil {
		return nil, err
	}
	e.val, e.size, e.expires = v, size, expires
	return v, nil
}

// put stores a value fetched elsewhere, such as by a batch request.
func (c *cache) put(key string, size int, val any, expires time.Time) {
	c.mu.Lock()
	e, ok := c.entries[key]
	if !ok {
		e = &entry{}
		c.entries[key] = e
	}
	c.mu.Unlock()
	e.mu.Lock()
	e.val, e.size, e.expires = val, size, expires
	e.mu.Unlock()
}
