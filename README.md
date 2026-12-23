# Throttle

Throttle is a small Go HTTP service with a sharded, in-memory token bucket
rate limiter. Each client ID has its own bucket; a hash maps that bucket to
one of several independently locked shards.

## Run the server

```bash
go run .
```

By default it listens on port `8064` and creates 64 shards. Override these
settings with `PORT` and `SHARD_COUNT`:

```bash
PORT=8080 SHARD_COUNT=16 go run .
```

Shard count must be a positive power of two. The default limiter has a burst
capacity of 100 tokens, adds one token every 20 ms, and evicts client entries
idle for 10 seconds. Clients are identified by remote IP. Requests that
exceed the bucket receive an empty `429 Too Many Requests` response. IP-based
limits can group users who share a NAT address.

Client-supplied identity headers are ignored by default. For a trusted
gateway that overwrites a client ID header, use
`MiddlewareWithClientIDHeader` in your application. The server supports
`TRUST_CLIENT_ID_HEADER=true` for the local benchmark driver; do not enable
that setting on a public server because clients could change the header to
avoid their existing bucket. Forwarded IP headers are not trusted by default.

The `/plain` route returns the same sample response without rate limiting. It
exists as a baseline for the HTTP benchmark; do not use it for protected
application routes.

## Benchmark sharding

The benchmark driver builds the server, starts each shard configuration on a
local port, runs the workloads, then stops the process:

```bash
go run ./cmd/shardbench
```

It writes `sharding_go_benchmark.csv`. Rows use `direct` for calls to the
limiter without HTTP, `http_plain` for the baseline route, and `http_limited`
for the middleware route. It tests 1, 2, 4, 8, 16, 32, and 64 shards, three
repetitions, two client-count workloads, and several request/worker sizes.
Compare medians for rows with the same mode, workload, requests, and workers.

For a longer limiter-only benchmark, run:

```bash
go test ./limiter/token_bucket -run '^$' -bench BenchmarkAllow -benchmem -benchtime=2s -count=3
```

`BenchmarkAllow` uses Go's parallel benchmark runner and reports allocation
and time-per-operation data for 10-client and 100,000-client workloads.

### Sample results

On Linux/amd64 with an Intel Core i5-12500H, one run of the limiter-only
benchmark measured these median values:

| Clients | Shards | Median ns/op | Approx. calls/sec | Relative to 1 shard |
| --- | ---: | ---: | ---: | ---: |
| 10 | 1 | 305.1 | 3.28 million | 1.0× |
| 10 | 64 | 93.43 | 10.71 million | 3.3× |
| 100,000 | 1 | 389.9 | 2.56 million | 1.0× |
| 100,000 | 64 | 56.82 | 17.60 million | 6.9× |

In a separate HTTP run (100,000 requests, 250 workers, low contention), median
throughput was 107,475 req/s plain and 104,075 req/s limited at one shard; at
64 shards it was 108,837 and 113,222 req/s respectively. These HTTP results
vary and do not establish a consistent end-to-end gain. They show why the
limiter-only benchmark is useful: HTTP handling dominates this local request
path once the limiter is fast.

Results are machine-dependent examples, not performance guarantees.

## Tests

```bash
go test ./...
```

The tests cover constructor validation, token capacity and refill behavior,
client isolation, shard distribution and locking, TTL eviction, concurrent
requests and stats, and shutdown behavior.

## Design notes

- Limiter state is in memory and is not shared across server processes.
- Each shard owns a map and mutex; the same client always maps to the same
  shard within one limiter instance.
- TTL zero disables eviction. Stopping the eviction loop does not disable
  `Allow` or clear the current counters.
- The middleware identifies clients by remote IP unless the application
  explicitly configures a trusted client-ID header. Forwarded headers need a
  trusted proxy policy before they can be used safely.
