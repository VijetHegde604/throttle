package limiter

import (
	"sync"
	"testing"
	"time"
)

const (
	ip_addr1 = "192.168.1.123"
	ip_addr2 = "192.168.1.124"
)

func TestAllow(t *testing.T) {
	limiter := NewLimiter(5, time.Hour)
	defer limiter.Stop()

	for i := range 5 {
		got := limiter.Allow(ip_addr1)

		if !got {
			t.Errorf("request %d got rejected, want accepted", i+1)
		}
	}

	got := limiter.Allow(ip_addr1)

	if got {
		t.Error("6th request got accepted, want rejected")
	}

}

func TestMultipleClients(t *testing.T) {
	limiter := NewLimiter(5, time.Hour)
	defer limiter.Stop()

	// Client 1 sends 5 requests.
	for i := range 5 {
		if !limiter.Allow(ip_addr1) {
			t.Errorf("client 1: request %d should be allowed", i+1)
		}
	}

	// Client 2 sends 5 requests.
	for i := range 5 {
		if !limiter.Allow(ip_addr2) {
			t.Errorf("client 2: request %d should be allowed", i+1)
		}
	}

	// Both clients should now be at their limits.
	if limiter.Allow(ip_addr1) {
		t.Error("client 1: request beyond limit should be rejected")
	}

	if limiter.Allow(ip_addr2) {
		t.Error("client 2: request beyond limit should be rejected")
	}
}

func TestAllowTable(t *testing.T) {
	limiter := NewLimiter(3, time.Hour)
	defer limiter.Stop()

	tests := []struct {
		name string
		key  string
		want bool
	}{
		{"first request", ip_addr1, true},
		{"second request", ip_addr1, true},
		{"third request", ip_addr1, true},
		{"fourth request", ip_addr1, false},
		{"first request from another client", ip_addr2, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := limiter.Allow(tt.key)

			if got != tt.want {
				t.Errorf("Allow(%s) = %t, want %t", tt.key, got, tt.want)
			}
		})
	}
}

func TestReset(t *testing.T) {
	limiter := NewLimiter(3, time.Hour)
	defer limiter.Stop()

	// Exhaust the client's limit.
	for range 3 {
		limiter.Allow(ip_addr1)
	}

	// Verify that another request is rejected.
	if limiter.Allow(ip_addr1) {
		t.Fatal("request should have been rejected before reset")
	}

	// Reset the limiter.
	limiter.reset()

	// Verify that the client can make requests again.
	if !limiter.Allow(ip_addr1) {
		t.Error("request should have been allowed after reset")
	}

	if got := limiter.Value(ip_addr1); got != 1 {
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

			if limiter.Allow(ip_addr1) {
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

func TestStats(t *testing.T) {
	limiter := NewLimiter(3, time.Hour)
	defer limiter.Stop()

	// Send 5 requests from the same client.
	for range 5 {
		limiter.Allow(ip_addr1)
	}

	got := limiter.Stats()

	if got.TotalRequests != 5 {
		t.Errorf("TotalRequests = %d, want 5", got.TotalRequests)
	}

	if got.AllowedRequests != 3 {
		t.Errorf("AllowedRequests = %d, want 3", got.AllowedRequests)
	}
}

func TestWindowLoopReset(t *testing.T) {
	limiter := NewLimiter(2, 30*time.Millisecond)
	defer limiter.Stop()

	limiter.Allow(ip_addr1)
	limiter.Allow(ip_addr1)

	if limiter.Allow(ip_addr1) {
		t.Fatal("expected 3rd request to be rejected before window expires")
	}

	// Wait slightly longer than the 30ms window for the background loop to reset
	time.Sleep(50 * time.Millisecond)

	if !limiter.Allow(ip_addr1) {
		t.Error("expected request to be allowed after background window reset")
	}
}

func TestStop(t *testing.T) {
	limiter := NewLimiter(3, time.Hour)

	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			limiter.Stop()
		})
	}
	wg.Wait()

	// Subsequent sequential call should also remain a safe no-op
	limiter.Stop()
}
