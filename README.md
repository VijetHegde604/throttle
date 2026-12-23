# Throttle

Throttle is a lightweight Go HTTP service with in-memory token bucket and fixed window rate limiters. The HTTP server currently uses the sharded token bucket limiter.

Each client ID gets independent limiter state. The token bucket hashes each client to one of several independently locked shards, allowing requests from different clients to be processed concurrently with less lock contention. The fixed window implementation uses one mutex for its per-client counters.

## Run the server

Start the server with the default configuration:

```bash
go run .
```

By default, it listens on port `8064` and uses 64 shards.

Override the configuration with environment variables:

```bash
PORT=8080 SHARD_COUNT=16 go run .
```

The shard count must be a positive power of two.

### Default configuration

| Setting | Default |
|---|---:|
| Port | `8064` |
| Shards | `64` |
| Bucket capacity | `100` tokens |
| Refill interval | `20 ms` |
| Idle eviction timeout | `10 seconds` |
| Client identity | Remote IP |

Each client starts with a burst capacity of 100 tokens and receives one token every 20 milliseconds. The fixed window limiter is available as a Go package and allows a configured number of requests per client during each periodically reset window.

When a client exceeds its available tokens, the server responds with an empty `429 Too Many Requests` response.

### Client identification

By default, clients are identified by their remote IP address. Users sharing a NAT address may therefore share the same rate limit.

Client-supplied identity headers are ignored by default. Applications behind a trusted gateway that overwrites a client ID header can use `MiddlewareWithClientIDHeader`.

The `TRUST_CLIENT_ID_HEADER=true` setting is available for the local benchmark driver. Do not enable it on a public server: clients could change the header to bypass their existing rate-limit buckets.

Forwarded IP headers are not trusted by default. Only use them with an explicit trusted-proxy policy.

## Benchmarking

Throttle includes a benchmark driver that compares limiter performance across different shard counts and HTTP configurations.

Run it with:

```bash
go run ./cmd/shardbench
```

The driver:

1. Builds the server.
2. Starts server instances with different shard counts.
3. Runs the configured workloads.
4. Stops the server processes.
5. Writes the results to `sharding_go_benchmark.csv`.

### Benchmark configurations

| Mode | Description |
|---|---|
| `direct` | Calls the token bucket limiter without HTTP. |
| `http_plain` | Measures the HTTP server without rate-limiting middleware. |
| `http_limited` | Measures the HTTP server with rate-limiting middleware. |

The driver tests:

- **Shard counts:** 1, 2, 4, 8, 16, 32 and 64.
- **Repetitions:** 3 per configuration.
- **Workloads:** High-contention and low-contention client distributions.
- **Request sizes:** Multiple request counts and worker counts.

For meaningful comparisons, compare medians from rows with the same mode, workload, request count and worker count.

The `/plain` endpoint returns the same sample response without rate limiting. It exists exclusively as an HTTP benchmark baseline and should not be used for protected application routes.

### Token bucket limiter benchmark

To isolate the rate limiter from HTTP overhead, use Go's built-in benchmark runner:

```bash
go test ./limiter/token_bucket \
  -run '^$' \
  -bench BenchmarkAllow \
  -benchmem \
  -benchtime=2s \
  -count=5
```

The benchmark uses Go's parallel benchmark runner and tests three client distributions:

| Workload | Description |
|---|---|
| `single_client` | All workers access the same client bucket. |
| `shared_clients` | All workers share a pool of 10 client IDs. |
| `independent_clients` | Each parallel worker uses its own client ID. |

It tests 1, 2, 4, 8, 16, 32 and 64 shards.

### Token bucket limiter results

One benchmark run on Linux/amd64 with an Intel Core i5-12500H produced these median results:

| Workload | Shards | Median ns/op | Relative throughput |
|---|---:|---:|---:|
| Single client | 1 | 194.6 | 1.00× |
| Single client | 64 | 185.7 | 1.05× |
| Shared 10 clients | 1 | 202.5 | 1.00× |
| Shared 10 clients | 64 | 56.98 | 3.55× |
| Independent clients | 1 | 189.5 | 1.00× |
| Independent clients | 64 | 9.779 | 19.38× |

All benchmark configurations reported **0 B/op and 0 allocs/op**.

The results show that sharding has different effects depending on client distribution:

- **Single client:** Little improvement because all requests still contend on the same shard.
- **Shared clients:** Significant improvement as requests can be distributed across multiple shards.
- **Independent clients:** The largest improvement because contention between different clients is reduced substantially.

The 64-shard configuration performed best in these tested workloads. This does not automatically make 64 shards the optimal production configuration; memory usage, eviction overhead and actual client distribution should also be considered.

**Understanding ns/op:** These measurements come from Go's parallel benchmark runner. They represent aggregate throughput converted into time per operation, not the individual latency experienced by one `Allow()` call. For example, 9.779 ns/op does not mean an individual request takes 9.779 nanoseconds.

### HTTP benchmark results

A separate HTTP benchmark with 100,000 requests, 250 workers and a low-contention workload produced these median throughput figures:

| Shards | Plain HTTP | HTTP with limiter |
|---:|---:|---:|
| 1 | 107,475 req/s | 104,075 req/s |
| 64 | 108,837 req/s | 113,222 req/s |

The HTTP results vary between runs and do not establish a consistent end-to-end performance improvement from sharding.

They also illustrate why direct limiter benchmarks are useful: HTTP handling and client-side request generation can contribute substantial overhead, making improvements inside the limiter less visible in end-to-end measurements.

These results are examples from one machine, not performance guarantees. Actual throughput depends on hardware, Go runtime settings, workload distribution and network conditions.

### Fixed window limiter benchmark

Run the fixed window benchmark with:

```bash
go test ./limiter/fixed_window \
  -run '^$' \
  -bench BenchmarkAllow \
  -benchmem \
  -benchtime=2s \
  -count=5
```

It uses Go's parallel benchmark runner and the same client distributions as the token bucket benchmark: one hot client, a shared pool of 10 clients, and independent client IDs per worker. The request limit is 100 and the window is one hour, so the background reset does not run during the measurement. This keeps each benchmark focused on `Allow()` and its synchronization and map access. The fixed window limiter has a single mutex, so this benchmark does not vary shard counts.

One run on Linux/amd64 with an Intel Core i5-12500H produced these median results across five repetitions:

| Workload | Median ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Single client | 111.3 | 0 | 0 |
| Shared 10 clients | 119.7 | 0 | 0 |
| Independent clients | 116.6 | 0 | 0 |

These are direct limiter throughput measurements from Go's parallel benchmark runner, not individual request latency. Results are machine and workload dependent and should not be treated as performance guarantees. Compare the two limiter implementations using matching workloads and benchmark settings.

## Tests

Run the complete test suite:

```bash
go test ./...
```

The tests cover:

- Constructor validation.
- Token bucket capacity and refill behavior.
- Fixed window request limits and reset behavior.
- Client isolation.
- Shard distribution and locking.
- TTL-based idle client eviction.
- Concurrent requests and statistics.
- Shutdown behavior.

## Design notes

- **In-memory state:** Limiter state is not shared between server processes. Running multiple instances creates independent rate limits.
- **Shard ownership:** Each shard owns its own client map and mutex. A client always maps to the same shard within a limiter instance.
- **Power-of-two shard count:** Shard counts must be positive powers of two.
- **Idle eviction:** Client entries are removed after the configured idle timeout. Setting TTL to zero disables eviction.
- **Shutdown:** Stopping the eviction loop does not disable `Allow()` or clear existing counters.
- **Client identity:** The middleware uses remote IP addresses by default. Applications can explicitly configure a trusted client-ID header.
- **Proxy awareness:** Forwarded IP headers are not trusted automatically. Configure trusted proxies before relying on forwarded client addresses.

## Project goals

This project explores Go concurrency and synchronization through a practical rate-limiting service, with a focus on:

- Token bucket and fixed window rate-limiting algorithms.
- Mutex contention and lock sharding.
- Concurrent request handling.
- Benchmarking and performance analysis.
- HTTP middleware design.
