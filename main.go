package main

import (
	"fmt"
	"sync"
	"time"
)

// SafeCounter implements a concurrent, in-memory fixed-window rate limiter.
// Each client is identified by a unique key and maintains an independent
// request count. A mutex protects shared state from concurrent access.
type SafeCounter struct {
	mu          sync.Mutex
	v           map[int]int
	limit       int
	windowStart time.Time
	window      time.Duration
	totalReq    int
	allowedReq  int

	// stopCh signals the background reset loop to terminate.
	stopCh chan struct{}

	// doneCh signals that the background reset loop has fully exited.
	doneCh chan struct{}
}

// NewCounter initializes a rate limiter with the given request limit
// and time window. It also starts a background goroutine responsible
// for periodically resetting client request counters.
func NewCounter(limit int, window time.Duration) *SafeCounter {
	counter := &SafeCounter{
		v:      make(map[int]int),
		limit:  limit,
		window: window,

		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	go counter.WindowLoop(counter.window)

	return counter
}

// Allow checks whether a client has remaining requests in the current
// window. If the request is allowed, the client's counter and the
// lifetime statistics are incremented.
//
// The mutex ensures that concurrent requests cannot exceed the limit.
func (c *SafeCounter) Allow(key int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.totalReq++

	if c.v[key] >= c.limit {
		return false
	}

	c.v[key]++
	c.allowedReq++

	return true
}

// Value returns the current request count for the specified client.
// The mutex protects the map during concurrent reads and writes.
func (c *SafeCounter) Value(key int) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.v[key]
}

// Reset clears all client request counters, effectively starting
// a new rate-limit window. Lifetime statistics are preserved.
func (c *SafeCounter) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	clear(c.v)
}

// WindowLoop runs in a background goroutine and periodically resets
// client counters using a ticker.
//
// It listens for two events:
//   - A ticker signal triggers a new rate-limit window.
//   - A shutdown signal terminates the loop.
//
// The deferred functions stop the ticker and signal completion.
func (c *SafeCounter) WindowLoop(checkInterval time.Duration) {
	defer close(c.doneCh)

	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.Reset()

		case <-c.stopCh:
			return
		}
	}
}

// Stats prints lifetime request statistics.
// The mutex ensures consistent values are read during concurrent access.
func (c *SafeCounter) Stats() {
	c.mu.Lock()
	defer c.mu.Unlock()

	fmt.Println("Total Requests: ", c.totalReq)
	fmt.Println("Allowed Requests: ", c.allowedReq)
}

// Stop gracefully shuts down the background reset loop.
//
// Closing stopCh broadcasts a shutdown signal. Waiting on doneCh
// ensures WindowLoop has finished before Stop returns.
func (c *SafeCounter) Stop() {
	close(c.stopCh)
	<-c.doneCh
}

// worker simulates a client request by checking whether the rate limiter
// allows the request. The WaitGroup is notified when the worker finishes.
func worker(id int, wg *sync.WaitGroup, counter *SafeCounter) {
	defer wg.Done()

	if counter.Allow(id) {
		fmt.Println("Accepted")
	} else {
		fmt.Println("Rejected")
	}
}

func main() {
	var wg sync.WaitGroup
	counter := NewCounter(5, 5*time.Second)

	start := time.Now()

	for range 10 {
		wg.Add(1)
		go worker(1, &wg, counter)
	}

	wg.Wait()

	time.Sleep(6 * time.Second)

	for i := 0; i <= 100; i++ {
		for j := i; j <= 10; j++ {
			wg.Add(1)
			go worker(j, &wg, counter)
		}

	}

	wg.Wait()

	counter.Stop()

	end := time.Since(start)

	counter.Stats()
	fmt.Println("Total time taken: ", end)
}
