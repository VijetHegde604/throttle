package fixed_window

import (
	"sync"
	"time"
)

type Stats struct {
	AllowedRequests int
	TotalRequests   int
}

// FixedWindowLimiter implements a concurrent, in-memory fixed-window rate FixedWindowLimiter.
// Each client is identified by a unique key and maintains an independent
// request count. A mutex protects shared state from concurrent access.
type FixedWindowLimiter struct {
	mu         sync.Mutex
	requests   map[string]int
	limit      int
	window     time.Duration
	totalReq   int
	allowedReq int

	stopOnce sync.Once

	// stopCh signals the background reset loop to terminate.
	stopCh chan struct{}

	// doneCh signals that the background reset loop has fully exited.
	doneCh chan struct{}
}

// NewFixedWindowLimiter initializes a rate FixedWindowLimiter with the given request limit
// and time window. It also starts a background goroutine responsible
// for periodically resetting client request counters.
func New(limit int, window time.Duration) *FixedWindowLimiter {
	counter := &FixedWindowLimiter{
		requests: make(map[string]int),
		limit:    limit,
		window:   window,

		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	if window <= 0 {
		panic("time window must be positive")
	}

	if limit <= 0 {
		panic("request limit must be positive")
	}
	go counter.windowLoop(counter.window)

	return counter
}

// Allow checks whether a client has remaining requests in the current
// window. If the request is allowed, the client's counter and the
// lifetime statistics are incremented.
//
// The mutex ensures that concurrent requests cannot exceed the limit.
func (c *FixedWindowLimiter) Allow(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.totalReq++

	if c.requests[key] >= c.limit {
		return false
	}

	c.requests[key]++
	c.allowedReq++

	return true
}

// Value returns the current request count for the specified client.
// The mutex protects the map during concurrent reads and writes.
func (c *FixedWindowLimiter) Value(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.requests[key]
}

// reset clears all client request counters, effectively starting
// a new rate-limit window. Lifetime statistics are preserved.
func (c *FixedWindowLimiter) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	clear(c.requests)
}

// windowLoop runs in a background goroutine and periodically resets
// client counters using a ticker.
//
// It listens for two events:
//   - A ticker signal triggers a new rate-limit window.
//   - A shutdown signal terminates the loop.
//
// The deferred functions stop the ticker and signal completion.
func (c *FixedWindowLimiter) windowLoop(loopInterval time.Duration) {
	defer close(c.doneCh)

	ticker := time.NewTicker(loopInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.reset()

		case <-c.stopCh:
			return
		}
	}
}

// Stats returns lifetime request statistics.
// The mutex ensures consistent values are read during concurrent access.
func (c *FixedWindowLimiter) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()

	return Stats{
		TotalRequests:   c.totalReq,
		AllowedRequests: c.allowedReq,
	}
}

// Stop gracefully shuts down the background reset loop.
//
// Closing stopCh broadcasts a shutdown signal. Waiting on doneCh
// ensures WindowLoop has finished before Stop returns.
func (c *FixedWindowLimiter) Stop() {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	<-c.doneCh
}
