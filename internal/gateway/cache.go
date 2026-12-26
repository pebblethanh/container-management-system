package gateway

import (
	"sync"
	"time"
)

// cacheSize bounds each cache, so requests with random keys cannot exhaust memory.
const cacheSize = 10_000

// ttlCache is a bounded map whose entries expire.
type ttlCache[K comparable, V any] struct {
	mu  sync.Mutex
	m   map[K]cached[V]
	max int
	now func() time.Time
}

type cached[V any] struct {
	v       V
	expires time.Time
}

func newTTLCache[K comparable, V any](size int) *ttlCache[K, V] {
	return &ttlCache[K, V]{m: map[K]cached[V]{}, max: size, now: time.Now}
}

func (c *ttlCache[K, V]) get(k K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	if !ok || !c.now().Before(e.expires) {
		var zero V
		return zero, false
	}
	return e.v, true
}

func (c *ttlCache[K, V]) set(k K, v V, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.put(k, v, ttl)
}

// touch returns the entry for k, making it when absent, and restarts its TTL.
func (c *ttlCache[K, V]) touch(k K, ttl time.Duration, create func() V) V {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	if !ok || !c.now().Before(e.expires) {
		e.v = create()
	}
	c.put(k, e.v, ttl)
	return e.v
}

func (c *ttlCache[K, V]) put(k K, v V, ttl time.Duration) {
	now := c.now()
	if _, exists := c.m[k]; !exists && len(c.m) >= c.max {
		for old, e := range c.m {
			if !now.Before(e.expires) {
				delete(c.m, old)
			}
		}
		for old := range c.m {
			if len(c.m) < c.max {
				break
			}
			delete(c.m, old) // nothing has expired: make room at random
		}
	}
	c.m[k] = cached[V]{v, now.Add(ttl)}
}
