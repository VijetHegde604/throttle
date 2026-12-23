package token_bucket

import (
	"fmt"
	"testing"
	"time"
)

// Run with: go test ./limiter/token_bucket -run '^$' -bench BenchmarkAllow -benchmem -count 5
func BenchmarkAllow(b *testing.B) {
	// Keep per-client contention and shard-lock contention visible as separate cases.
	for _, shards := range []int{1, 2, 4, 8, 16, 32, 64} {
		for _, workload := range []struct {
			name    string
			clients int
		}{{"high_contention", 10}, {"low_contention", 100_000}} {
			b.Run(fmt.Sprintf("shards=%d/%s", shards, workload.name), func(b *testing.B) {
				limiter := New(shards, 100, time.Hour, 0)
				defer limiter.Stop()
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					id := 0
					for pb.Next() {
						client := (id % workload.clients)
						limiter.Allow(fmt.Sprintf("client-%d", client))
						id++
					}
				})
			})
		}
	}
}
