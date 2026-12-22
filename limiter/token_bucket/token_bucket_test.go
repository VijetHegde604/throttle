package token_bucket

import (
	"sync"
	"testing"
	"time"
)

func TestNewValidationPanics(t *testing.T) {
	t.Run("non-positive refillTime", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic for non-positive refillTime")
			}
		}()
		New(5, 0, 0)
	})

	t.Run("non-positive capacity", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic for non-positive capacity")
			}
		}()
		New(0, time.Second, 0)
	})

	t.Run("negative ttl", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic for negative ttl")
			}
		}()
		New(5, time.Second, -time.Millisecond)
	})
}

func TestAllowBurstAndRejection(t *testing.T) {
	tb := New(3, time.Second, 0)

	for i := 0; i < 3; i++ {
		if !tb.Allow("client-a") {
			t.Fatalf("expected request %d to be allowed", i+1)
		}
	}

	if tb.Allow("client-a") {
		t.Fatal("expected 4th request to be rejected")
	}

	stats := tb.Stats()
	if stats.AllowedReqs != 3 || stats.RejectedReqs != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestBucketsAreIsolatedByID(t *testing.T) {
	tb := New(1, time.Second, 0)

	if !tb.Allow("client-a") {
		t.Fatal("expected client-a first request to be allowed")
	}
	if tb.Allow("client-a") {
		t.Fatal("expected client-a second request to be rejected")
	}
	if !tb.Allow("client-b") {
		t.Fatal("expected client-b first request to be allowed")
	}
}

func TestLazyRefillAndCapacityClamp(t *testing.T) {
	refill := 25 * time.Millisecond
	tb := New(3, refill, 0)

	// Drain all 3 tokens.
	for i := 0; i < 3; i++ {
		if !tb.Allow("client-a") {
			t.Fatalf("expected initial token %d", i+1)
		}
	}
	if tb.Allow("client-a") {
		t.Fatal("expected bucket to be empty")
	}

	// Wait long enough for well over 3 refills; tokens must still clamp at 3.
	time.Sleep(5 * refill)

	for i := 0; i < 3; i++ {
		if !tb.Allow("client-a") {
			t.Fatalf("expected refilled token %d after sleep", i+1)
		}
	}
	if tb.Allow("client-a") {
		t.Fatal("expected tokens to be clamped to capacity (no inflation)")
	}
}

func TestTTLEviction(t *testing.T) {
	ttl := 40 * time.Millisecond
	tb := New(1, time.Hour, ttl)

	if !tb.Allow("client-a") {
		t.Fatal("expected initial request to be allowed")
	}
	if tb.Allow("client-a") {
		t.Fatal("expected second request to be rejected before TTL")
	}

	time.Sleep(ttl + 15*time.Millisecond)

	// Eviction runs on Allow, so client-a should start fresh with full capacity.
	if !tb.Allow("client-a") {
		t.Fatal("expected evicted bucket to reset to full capacity")
	}
}

func TestConcurrentAllowRaceFree(t *testing.T) {
	tb := New(50, 10*time.Millisecond, 0)

	const goroutines = 16
	const perGoroutine = 25

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			key := "shared"
			if id%2 == 0 {
				key = "even"
			}
			for i := 0; i < perGoroutine; i++ {
				_ = tb.Allow(key)
			}
		}(g)
	}

	wg.Wait()

	stats := tb.Stats()
	total := stats.AllowedReqs + stats.RejectedReqs
	if total != goroutines*perGoroutine {
		t.Fatalf("expected %d total recorded requests, got %d", goroutines*perGoroutine, total)
	}
}
