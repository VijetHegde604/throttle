package fixed_window

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

var benchmarkClientIDs = func() []string {
	ids := make([]string, 1024)
	for i := range ids {
		ids[i] = fmt.Sprintf("client-%d", i)
	}
	return ids
}()

func BenchmarkAllow(b *testing.B) {
	workloads := []struct {
		name string
		id   func(worker, iteration int) string
	}{
		{name: "single_client", id: func(_, _ int) string { return "client-0" }},
		{name: "shared_clients", id: func(_, iteration int) string {
			return benchmarkClientIDs[iteration%10]
		}},
		{name: "independent_clients", id: func(worker, _ int) string {
			return benchmarkClientIDs[worker%len(benchmarkClientIDs)]
		}},
	}

	for _, workload := range workloads {
		b.Run(workload.name, func(b *testing.B) {
			limiter := New(100, time.Hour)
			defer limiter.Stop()

			var workerCounter atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				worker := int(workerCounter.Add(1))
				iteration := 0
				for pb.Next() {
					limiter.Allow(workload.id(worker, iteration))
					iteration++
				}
			})
		})
	}
}
