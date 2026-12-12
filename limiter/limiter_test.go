package limiter

import (
	"sync"
	"testing"
	"time"
)

func TestAllow(t *testing.T) {
	limiter := NewLimiter(5, time.Hour)
	defer limiter.Stop()

	key := 1

	for i := range 5 {
		got := limiter.Allow(key)

		if !got {
			t.Errorf("request %d got rejected, want accepted", i+1)
		}
	}

	got := limiter.Allow(key)

	if got {
		t.Error("6th request got accepted, want rejected")
	}

}

func TestMultipleClients(t *testing.T) {
	limiter := NewLimiter(5, time.Hour)
	defer limiter.Stop()

	// Client 1 sends 5 requests.
	for i := range 5 {
		if !limiter.Allow(1) {
			t.Errorf("client 1: request %d should be allowed", i+1)
		}
	}

	// Client 2 sends 5 requests.
	for i := range 5 {
		if !limiter.Allow(2) {
			t.Errorf("client 2: request %d should be allowed", i+1)
		}
	}

	// Both clients should now be at their limits.
	if limiter.Allow(1) {
		t.Error("client 1: request beyond limit should be rejected")
	}

	if limiter.Allow(2) {
		t.Error("client 2: request beyond limit should be rejected")
	}
}

func TestAllowTable(t *testing.T) {
	limiter := NewLimiter(3, time.Hour)
	defer limiter.Stop()

	tests := []struct {
		name string
		key  int
		want bool
	}{
		{"first request", 1, true},
		{"second request", 1, true},
		{"third request", 1, true},
		{"fourth request", 1, false},
		{"first request from another client", 2, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := limiter.Allow(tt.key)

			if got != tt.want {
				t.Errorf("Allow(%d) = %t, want %t", tt.key, got, tt.want)
			}
		})
	}
}

func TestReset(t *testing.T) {
	limiter := NewLimiter(3, time.Hour)
	defer limiter.Stop()

	key := 1

	// Exhaust the client's limit.
	for range 3 {
		limiter.Allow(key)
	}

	// Verify that another request is rejected.
	if limiter.Allow(key) {
		t.Fatal("request should have been rejected before reset")
	}

	// Reset the limiter.
	limiter.reset()

	// Verify that the client can make requests again.
	if !limiter.Allow(key) {
		t.Error("request should have been allowed after reset")
	}

	if got := limiter.Value(key); got != 1 {
		t.Errorf("expected count 1 after reset, got %d", got)
	}
}

func TestConcurrentRequests(t *testing.T) {
	limiter := NewLimiter(5, time.Hour)
	defer limiter.Stop()

	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0

	for range 100 {

		wg.Go(func() {

			if limiter.Allow(1) {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		})
	}

	wg.Wait()

	if allowed != 5 {
		t.Errorf("expected 5 allowed requests, got %d", allowed)
	}
}
