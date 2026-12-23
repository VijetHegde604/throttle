package token_bucket

import (
	"hash/maphash"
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

// Shard groups client buckets behind one lock, so unrelated clients can proceed concurrently.
type Shard struct {
	mu           sync.Mutex
	buckets      map[string]*Bucket
	allowedReqs  int
	rejectedReqs int
}

// ShardedTokenBucket keeps per-client token state in independently locked shards.
type ShardedTokenBucket struct {
	shards     []*Shard
	refillTime time.Duration
	capacity   int
	ttl        time.Duration // optional: 0 disables idle eviction
	seed       maphash.Seed
	mask       uint64

	stopChan chan struct{}
	doneChan chan struct{}

	stopOnce sync.Once
}

// New creates a token bucket with the requested shard count, burst capacity,
// refill interval, and optional idle-entry TTL. shardCount must be a power of two.
func New(shardCount int, capacity int, refillTime time.Duration, ttl time.Duration) *ShardedTokenBucket {
	if refillTime <= 0 {
		panic("time must be positive")
	}
	if capacity <= 0 {
		panic("capacity must be more than 0")
	}

	if ttl < 0 {
		panic("ttl must be non-negative")
	}

	if shardCount&(shardCount-1) != 0 {
		panic("number of shards must be a power of two")
	}

	if shardCount <= 0 {
		panic("shards must be more than zero")
	}

	shards := make([]*Shard, shardCount)
	for i := range shardCount {
		shards[i] = &Shard{
			buckets: make(map[string]*Bucket),
		}
	}

	stb := &ShardedTokenBucket{
		shards:     shards,
		refillTime: refillTime,
		capacity:   capacity,
		ttl:        ttl,
		seed:       maphash.MakeSeed(),
		mask:       uint64(shardCount - 1),

		stopChan: make(chan struct{}),
		doneChan: make(chan struct{}),
	}

	if stb.ttl > 0 {
		go stb.evictExpiredLoop()
	} else {
		close(stb.doneChan)
	}

	return stb
}

func (stb *ShardedTokenBucket) getShard(id string) *Shard {
	hash := maphash.String(stb.seed, id)
	// Power-of-two shard counts let the mask replace a modulo operation.
	return stb.shards[hash&stb.mask]
}

func (stb *ShardedTokenBucket) Allow(id string) bool {
	s := stb.getShard(id)
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	b, exists := s.buckets[id]
	if !exists {
		s.buckets[id] = &Bucket{
			tokens:     stb.capacity - 1,
			lastRefill: now,
			lastSeen:   now,
		}
		s.allowedReqs++
		return true
	}

	b.lastSeen = now
	stb.lazyRefill(b, now)

	if b.tokens > 0 {
		b.tokens--
		s.allowedReqs++
		return true
	}

	s.rejectedReqs++
	return false
}

// lazyRefill adds one token for each elapsed interval, up to capacity.
func (stb *ShardedTokenBucket) lazyRefill(b *Bucket, now time.Time) {
	if b.tokens >= stb.capacity {
		b.lastRefill = now
		return
	}

	elapsed := now.Sub(b.lastRefill)
	if elapsed <= 0 {
		return
	}

	// Add full refill intervals while preserving any fractional remainder.
	tokensToAdd := int(elapsed / stb.refillTime)
	if tokensToAdd <= 0 {
		return
	}

	b.tokens += tokensToAdd
	if b.tokens >= stb.capacity {
		b.tokens = stb.capacity
		b.lastRefill = now
		return
	}

	b.lastRefill = b.lastRefill.Add(time.Duration(tokensToAdd) * stb.refillTime)
}

func (stb *ShardedTokenBucket) evictExpiredLoop() {
	defer close(stb.doneChan)

	ticker := time.NewTicker(stb.ttl)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			stb.evictExpired()
		case <-stb.stopChan:
			return
		}
	}
}

// evictExpired removes client entries that have been idle longer than the TTL.
func (stb *ShardedTokenBucket) evictExpired() {
	now := time.Now()

	for _, shard := range stb.shards {
		shard.mu.Lock()

		for id, b := range shard.buckets {
			if now.Sub(b.lastSeen) > stb.ttl {
				delete(shard.buckets, id)
			}
		}

		shard.mu.Unlock()
	}
}

// Stats aggregates per-shard totals. It is intended for observation, not the hot path.
func (stb *ShardedTokenBucket) Stats() Stats {
	var result Stats

	for _, shard := range stb.shards {
		shard.mu.Lock()

		result.AllowedReqs += shard.allowedReqs
		result.RejectedReqs += shard.rejectedReqs

		shard.mu.Unlock()
	}

	return result
}

// Stop stops the eviction goroutine and is safe to call more than once.
func (stb *ShardedTokenBucket) Stop() {
	stb.stopOnce.Do(func() {
		close(stb.stopChan)
	})
	<-stb.doneChan
}
