package main

import (
	"fmt"
	"sync"
	"time"
)

type SafeCounter struct {
	mu          sync.Mutex
	v           map[int]int
	limit       int
	windowStart time.Time
	window      time.Duration
	totalReq    int
	allowedReq  int
}

// Returns a new Counter with an indefinite timer loop in the background
func NewCounter(limit int, window time.Duration) *SafeCounter {
	now := time.Now()

	counter := &SafeCounter{
		v:           make(map[int]int),
		limit:       limit,
		window:      window,
		windowStart: now,
	}
	go counter.WindowLoop(counter.window)
	return counter
}

// Checks if the counter is below the limit and increments the count + 1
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

// Returns the value of a key in the counter
func (c *SafeCounter) Value(key int) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.v[key]
}

// Resets the map to 0
func (c *SafeCounter) Reset() {
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	c.windowStart = now
	clear(c.v)
}

// WindowLoop - triggers the Reset() function every unit time
func (c *SafeCounter) WindowLoop(checkInterval time.Duration) {
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for range ticker.C {
		c.Reset()
	}
}

// Provides the overall stats of the rate-limiter
func (c *SafeCounter) Stats() {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Println("Total Requests: ", c.totalReq)
	fmt.Println("Allowed Requests: ", c.allowedReq)
}

// Worker function to simulate requests
func worker(id int, wg *sync.WaitGroup, counter *SafeCounter) {
	defer wg.Done()

	time.Sleep(2 * time.Second)
	if counter.Allow(id) {
		fmt.Println("Accepted")
	} else {
		fmt.Println("Rejected")
	}

}

// Main function of the program
func main() {
	var wg sync.WaitGroup
	counter := NewCounter(5, 5*time.Second)

	start := time.Now()

	for i := range 5 {
		wg.Add(1)
		worker(i, &wg, counter)
	}

	wg.Wait()

	time.Sleep(6 * time.Second)

	for i := range 5 {
		wg.Add(1)
		worker(i, &wg, counter)
	}

	wg.Wait()

	end := time.Since(start)
	counter.Stats()
	fmt.Println("Total time taken: ", end)

}
