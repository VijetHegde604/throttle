package token_bucket

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestNewValidationPanics(t *testing.T) {
	// Constructor rejects settings that would make indexing or refill invalid.
	tests := []struct {
		name       string
		shardCount int
		capacity   int
		refillTime time.Duration
		ttl        time.Duration
	}{
		{"zero shards", 0, 3, time.Second, 0},
		{"negative shards", -2, 3, time.Second, 0},
		{"non-power-of-two shards", 6, 3, time.Second, 0},
		{"non-positive capacity", 4, 0, time.Second, 0},
		{"non-positive refillTime", 4, 3, 0, 0},
		{"negative refillTime", 4, 3, -time.Second, 0},
		{"negative ttl", 4, 3, time.Second, -time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected constructor to panic")
				}
			}()

			New(tt.shardCount, tt.capacity, tt.refillTime, tt.ttl)
		})
	}
}

func TestAllowBurstAndRejection(t *testing.T) {
	tb := New(4, 3, time.Second, 0)
	defer tb.Stop()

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
	tb := New(4, 1, time.Hour, 0)
	defer tb.Stop()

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
	tb := New(4, 3, refill, 0)
	defer tb.Stop()

	// Drain all tokens.
	for i := 0; i < 3; i++ {
		if !tb.Allow("client-a") {
			t.Fatalf("expected initial token %d", i+1)
		}
	}

	if tb.Allow("client-a") {
		t.Fatal("expected bucket to be empty")
	}

	// Wait for more refills than the bucket capacity.
	time.Sleep(5 * refill)

	for i := 0; i < 3; i++ {
		if !tb.Allow("client-a") {
			t.Fatalf("expected refilled token %d", i+1)
		}
	}

	if tb.Allow("client-a") {
		t.Fatal("expected bucket to be empty after consuming capacity")
	}
}

func TestShardDistribution(t *testing.T) {
	tb := New(16, 10, time.Second, 0)
	defer tb.Stop()

	usedShards := make(map[*Shard]bool)

	for i := 0; i < 1000; i++ {
		id := fmt.Sprintf("client-%d", i)
		shard := tb.getShard(id)
		usedShards[shard] = true
	}

	if len(usedShards) <= 1 {
		t.Fatalf(
			"expected keys to distribute across multiple shards, got %d",
			len(usedShards),
		)
	}

	// The same key must consistently map to the same shard.
	first := tb.getShard("client-a")

	for i := 0; i < 100; i++ {
		if tb.getShard("client-a") != first {
			t.Fatal("same key mapped to different shards")
		}
	}
}

func TestDifferentShardsHaveIndependentLocks(t *testing.T) {
	tb := New(4, 1, time.Second, 0)
	defer tb.Stop()

	// Find two IDs that map to different shards.
	var idA, idB string
	found := false

	for i := 0; i < 1000 && !found; i++ {
		for j := i + 1; j < 1000; j++ {
			a := fmt.Sprintf("client-%d", i)
			b := fmt.Sprintf("client-%d", j)

			if tb.getShard(a) != tb.getShard(b) {
				idA, idB = a, b
				found = true
				break
			}
		}
	}

	if !found {
		t.Fatal("could not find IDs in different shards")
	}

	shardA := tb.getShard(idA)
	shardB := tb.getShard(idB)

	shardA.mu.Lock()

	locked := make(chan struct{})

	go func() {
		shardB.mu.Lock()
		shardB.mu.Unlock()
		close(locked)
	}()

	select {
	case <-locked:
		// Different shard lock was acquired successfully.
	case <-time.After(time.Second):
		shardA.mu.Unlock()
		t.Fatal("different shards unexpectedly blocked each other")
	}

	shardA.mu.Unlock()
}

func TestTTLEviction(t *testing.T) {
	ttl := 40 * time.Millisecond
	tb := New(4, 1, time.Hour, ttl)
	defer tb.Stop()

	if !tb.Allow("client-a") {
		t.Fatal("expected initial request to be allowed")
	}

	if tb.Allow("client-a") {
		t.Fatal("expected second request to be rejected")
	}

	// Age the bucket directly to avoid timing-dependent ticker tests.
	shard := tb.getShard("client-a")

	shard.mu.Lock()
	shard.buckets["client-a"].lastSeen = time.Now().Add(-2 * ttl)
	shard.mu.Unlock()

	tb.evictExpired()

	if !tb.Allow("client-a") {
		t.Fatal("expected evicted client to receive a fresh bucket")
	}
}

func TestConcurrentAllowRaceFree(t *testing.T) {
	tb := New(16, 10, time.Second, 0)
	defer tb.Stop()

	const goroutines = 100
	const perGoroutine = 100

	var wg sync.WaitGroup

	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()

			key := fmt.Sprintf("client-%d", id%20)

			for i := 0; i < perGoroutine; i++ {
				tb.Allow(key)
			}
		}(g)
	}

	wg.Wait()

	stats := tb.Stats()

	total := stats.AllowedReqs + stats.RejectedReqs

	expected := goroutines * perGoroutine

	if total != expected {
		t.Fatalf(
			"expected %d total requests, got %d",
			expected,
			total,
		)
	}
}

func TestConcurrentStats(t *testing.T) {
	tb := New(16, 100000, time.Hour, 0)
	defer tb.Stop()

	var wg sync.WaitGroup

	for g := 0; g < 20; g++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			for i := 0; i < 1000; i++ {
				tb.Allow(fmt.Sprintf("client-%d", id))
				tb.Stats()
			}
		}(g)
	}

	wg.Wait()

	stats := tb.Stats()

	expected := 20 * 1000

	if stats.AllowedReqs+stats.RejectedReqs != expected {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestStop(t *testing.T) {
	tb := New(4, 3, time.Second, 100*time.Millisecond)

	tb.Allow("client-a")

	tb.Stop()

	// Stop should be safe to call more than once.
	tb.Stop()

	// Allow should remain usable after stopping eviction.
	if !tb.Allow("client-b") {
		t.Fatal("expected Allow to work after Stop")
	}
}
