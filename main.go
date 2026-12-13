package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/VijetHegde604/throttle/limiter"
)

// worker simulates a client request by checking whether the rate limiter
// allows the request. The WaitGroup is notified when the worker finishes.
func worker(id int, wg *sync.WaitGroup, counter *limiter.Limiter) {
	defer wg.Done()

	if counter.Allow(id) {
		fmt.Println("Accepted")
	} else {
		fmt.Println("Rejected")
	}
}

func main() {
	var wg sync.WaitGroup
	counter := limiter.NewLimiter(5, 5*time.Second)

	start := time.Now()

	for clientID := range 10 {
		for range 10 {
			wg.Add(1)
			go worker(clientID, &wg, counter)
		}
	}

	wg.Wait()

	counter.Stop()
	counter.Stop()

	end := time.Since(start)

	stats := counter.Stats()
	fmt.Println("Total Requets: ", stats.TotalRequests)
	fmt.Println("Allowed Requets: ", stats.AllowedRequests)
	fmt.Println("Rejected Requets: ", stats.TotalRequests-stats.AllowedRequests)
	fmt.Println("Total time taken: ", end)
}
