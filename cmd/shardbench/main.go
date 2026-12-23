// shardbench builds and runs the HTTP server at several shard counts, then
// writes the measurements to sharding_go_benchmark.csv.
package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VijetHegde604/throttle/limiter/token_bucket"
)

var shardCounts = []int{1, 2, 4, 8, 16, 32, 64}
var tests = []struct{ requests, workers int }{{10_000, 50}, {50_000, 100}, {100_000, 100}, {100_000, 250}}
var workloads = []struct {
	name    string
	clients int
}{{"high_contention", 10}, {"low_contention", 10_000}}

const repetitions = 3

type result struct {
	ok, limited, other int64
	total              time.Duration
}

func main() {
	ctx := context.Background()
	build := exec.CommandContext(ctx, "go", "build", "-o", "./shardbench-server", ".")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		fatal(err)
	}
	defer os.Remove("./shardbench-server")

	f, err := os.Create("sharding_go_benchmark.csv")
	if err != nil {
		fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	_ = w.Write([]string{"mode", "repeat", "shards", "workload", "clients", "requests", "workers", "seconds", "rps", "200", "429", "errors"})

	order := append([]int(nil), shardCounts...)
	rand.New(rand.NewSource(time.Now().UnixNano())).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	for _, shards := range order {
		for repeat := 1; repeat <= repetitions; repeat++ {
			for _, workload := range workloads {
				for _, test := range tests {
					stats := direct(shards, test.requests, test.workers, workload.clients)
					writeRow(w, "direct", repeat, shards, workload.name, workload.clients, test.requests, test.workers, stats)
				}
			}
		}
		port := 18000 + shards
		cmd := exec.Command("./shardbench-server")
		cmd.Env = append(os.Environ(), "SHARD_COUNT="+strconv.Itoa(shards), "PORT="+strconv.Itoa(port), "TRUST_CLIENT_ID_HEADER=true")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			fatal(err)
		}
		if err := waitReady(port, 10*time.Second); err != nil {
			stop(cmd)
			fatal(err)
		}

		for repeat := 1; repeat <= repetitions; repeat++ {
			for _, workload := range workloads {
				for _, test := range tests {
					for _, mode := range []string{"http_plain", "http_limited"} {
						path := "/plain"
						if mode == "http_limited" {
							path = "/"
						}
						stats := benchmark(fmt.Sprintf("http://127.0.0.1:%d%s", port, path), test.requests, test.workers, workload.clients)
						writeRow(w, mode, repeat, shards, workload.name, workload.clients, test.requests, test.workers, stats)
					}
				}
			}
		}
		stop(cmd)
	}
}

func direct(shards, total, workers, clients int) result {
	// Keep HTTP parsing and response work out of this measurement.
	limiter := token_bucket.New(shards, 100, 20*time.Millisecond, 10*time.Second)
	defer limiter.Stop()
	start := time.Now()
	var wg sync.WaitGroup
	var ok, limited atomic.Int64
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for id := offset; id < total; id += workers {
				if limiter.Allow(fmt.Sprintf("client-%d", id%clients)) {
					ok.Add(1)
				} else {
					limited.Add(1)
				}
			}
		}(worker)
	}
	wg.Wait()
	return result{ok: ok.Load(), limited: limited.Load(), total: time.Since(start)}
}

func writeRow(w *csv.Writer, mode string, repeat, shards int, workload string, clients, requests, workers int, stats result) {
	seconds := stats.total.Seconds()
	fmt.Printf("mode=%s repeat=%d shards=%d workload=%s workers=%d rps=%.0f\n", mode, repeat, shards, workload, workers, float64(requests)/seconds)
	_ = w.Write([]string{mode, strconv.Itoa(repeat), strconv.Itoa(shards), workload, strconv.Itoa(clients), strconv.Itoa(requests), strconv.Itoa(workers), fmt.Sprintf("%.4f", seconds), fmt.Sprintf("%.2f", float64(requests)/seconds), strconv.FormatInt(stats.ok, 10), strconv.FormatInt(stats.limited, 10), strconv.FormatInt(stats.other, 10)})
	w.Flush()
}

func benchmark(url string, total, workers, clients int) result {
	// Reuse TCP connections so connection setup does not dominate each request.
	transport := &http.Transport{MaxIdleConns: workers, MaxIdleConnsPerHost: workers, MaxConnsPerHost: workers, DisableCompression: true}
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	jobs := make(chan int)
	var wg sync.WaitGroup
	var ok, limited, other atomic.Int64
	start := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				req, _ := http.NewRequest(http.MethodGet, url, nil)
				req.Header.Set("X-Client-ID", fmt.Sprintf("client-%d", id%clients))
				resp, err := client.Do(req)
				if err != nil {
					other.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				switch resp.StatusCode {
				case 200:
					ok.Add(1)
				case 429:
					limited.Add(1)
				default:
					other.Add(1)
				}
			}
		}()
	}
	for i := 0; i < total; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)
	transport.CloseIdleConnections()
	return result{ok: ok.Load(), limited: limited.Load(), other: other.Load(), total: elapsed}
}

func waitReady(port int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	address := fmt.Sprintf("127.0.0.1:%d", port)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("server did not start on %s", address)
}
func stop(cmd *exec.Cmd) {
	if cmd.Process == nil {
		return
	}
	_ = cmd.Process.Signal(os.Interrupt)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
}
func fatal(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
