package token_bucket

import (
	"sync"
	"time"
)

type Stats struct {
	AllowedReqs  int
	RejectedReqs int
}

type Bucket struct {
	tokens     int
	lastRefill time.Time
	lastSeen   time.Time
}

type TokenBucket struct {
	buckets    map[string]*Bucket
	mu         sync.Mutex
	refillTime time.Duration
	capacity   int
	ttl        time.Duration // optional: 0 disables idle eviction
	stats      Stats

	stopChan chan struct{}
	doneChan chan struct{}

	stopOnce sync.Once
}

func New(capacity int, refillTime time.Duration, ttl time.Duration) *TokenBucket {
	if refillTime <= 0 {
		panic("time must be positive")
	}
	if capacity <= 0 {
		panic("capacity must be more than 0")
	}

	if ttl < 0 {
		panic("ttl must be non-negative")
	}

	tb := &TokenBucket{
		buckets:    make(map[string]*Bucket),
		refillTime: refillTime,
		capacity:   capacity,
		ttl:        ttl,

		stopChan: make(chan struct{}),
		doneChan: make(chan struct{}),
	}

	if tb.ttl > 0 {
		go tb.evictExpiredLoop()
	} else {
		close(tb.doneChan)
	}

	return tb
}

func (tb *TokenBucket) Allow(id string) bool {
	now := time.Now()

	tb.mu.Lock()
	defer tb.mu.Unlock()

	b, exists := tb.buckets[id]
	if !exists {
		tb.buckets[id] = &Bucket{
			tokens:     tb.capacity - 1,
			lastRefill: now,
			lastSeen:   now,
		}
		tb.stats.AllowedReqs++
		return true
	}

	b.lastSeen = now
	tb.lazyRefill(b, now)

	if b.tokens > 0 {
		b.tokens--
		tb.stats.AllowedReqs++
		return true
	}

	tb.stats.RejectedReqs++
	return false
}

func (tb *TokenBucket) lazyRefill(b *Bucket, now time.Time) {
	if b.tokens >= tb.capacity {
		b.lastRefill = now
		return
	}

	elapsed := now.Sub(b.lastRefill)
	tokensToAdd := int(elapsed / tb.refillTime)

	if tokensToAdd <= 0 {
		return
	}

	b.tokens += tokensToAdd

	if b.tokens >= tb.capacity {
		b.tokens = tb.capacity
		b.lastRefill = now
		return
	}

	b.lastRefill = b.lastRefill.Add(
		time.Duration(tokensToAdd) * tb.refillTime,
	)
}

func (tb *TokenBucket) evictExpiredLoop() {
	defer close(tb.doneChan)

	ticker := time.NewTicker(tb.ttl)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			tb.evictExpired()
		case <-tb.stopChan:
			return
		}
	}
}

func (tb *TokenBucket) evictExpired() {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := time.Now()
	for id, b := range tb.buckets {
		if now.Sub(b.lastSeen) > tb.ttl {
			delete(tb.buckets, id)
		}
	}
}

func (tb *TokenBucket) Stats() Stats {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return tb.stats
}

func (tb *TokenBucket) Stop() {
	tb.stopOnce.Do(func() {
		close(tb.stopChan)
	})
	<-tb.doneChan
}
