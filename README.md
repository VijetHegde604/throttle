# Throttle

Throttle is a small Go project for learning how HTTP rate limiters work. It
uses an in-memory fixed-window limiter with standard `net/http` middleware.

## Features

- Concurrent, in-memory fixed-window rate limiting
- Independent request counters for each client IP
- Configurable request limit and window duration
- HTTP middleware for `net/http` applications
- `429 Too Many Requests` responses when a client exceeds its limit
- Lifetime allowed, rejected, and total request statistics
- Graceful limiter shutdown and HTTP server shutdown
- A concurrent Python load-testing script

## How it works

The server creates a limiter with a request limit and window duration:

```go
limiter := limiter.NewLimiter(100, 2*time.Second)
defer limiter.Stop()
```

Each client is identified by its remote IP address. The middleware calls
`Limiter.Allow(ip)` for every request:

- Requests are allowed while the client count is below the configured limit.
- The client count is incremented for each allowed request.
- Requests beyond the limit receive `429 Too Many Requests`.
- A background ticker clears all client counters when the fixed window expires.

For example, `NewLimiter(100, 2*time.Second)` allows up to 100 requests per
client during each 2-second window.

> Fixed-window limits reset all counters at the window boundary. This means a
> burst is possible near the end of one window and the beginning of the next.

## Project structure

```text
.
├── main.go                  # HTTP server, graceful shutdown, and sample route
├── limiter/
│   ├── limiter.go           # Fixed-window limiter implementation
│   └── limiter_test.go      # Limiter unit and concurrency tests
├── middleware/
│   ├── middleware.go        # HTTP middleware
│   └── middleware_test.go   # Middleware tests
├── load_test.py             # Concurrent HTTP load generator
├── go.mod                   # Go module definition
└── flake.nix                # Nix development shell
```

## Requirements

- Go 1.27 or newer
- Python 3, only for the load test

## Run the server

From the repository root:

```bash
go run .
```

The server listens on `http://localhost:8080`.

Its default response is:

```text
Hello! Your request was accepted.
```

Requests beyond the default limit of 100 requests every 2 seconds receive:

```text
Limit exceeded!!
```

with HTTP status `429 Too Many Requests`.

Stop the server with `Ctrl+C`. On shutdown, Throttle prints lifetime allowed,
rejected, and total request counts.

## Configuration

The limit and window are configured in `main.go`:

```go
rateLimiter := limiter.NewLimiter(100, 2*time.Second)
```

Change the first argument to set the maximum number of requests allowed per
client in each window. Change the second argument to set the window duration.
The window must be positive; non-positive values panic.

## Using the middleware

```go
rateLimiter := limiter.NewLimiter(100, time.Second)
defer rateLimiter.Stop()

mux := http.NewServeMux()
mux.HandleFunc("GET /", handler)

serverHandler := middleware.Middleware(rateLimiter, mux)
```

The middleware currently identifies clients using `r.RemoteAddr`. It uses
`net.SplitHostPort` to extract the IP address.

## Load testing

With the server running:

```bash
python3 load_test.py
```

The script sends 10,000 requests using 50 worker threads and reports the HTTP
status distribution, request count, elapsed time, and requests per second.
These values can be changed in `load_test.py`.

## Tests

Run the Go test suite:

```bash
go test ./...
```

The tests cover request limits, multiple clients, concurrent requests,
window resets, request statistics, middleware responses, and limiter shutdown.

## Learning notes

- State is stored only in memory and is not shared across server instances.
- Restarting the process resets counters and statistics.
- All counters are reset at fixed intervals rather than tracked independently
  over a rolling time duration.
- The current middleware relies on `RemoteAddr`, so proxy support must be
  implemented before `X-Forwarded-For`, or another trusted forwarded-header
  mechanism, is used for client identification.

## Next steps

- [ ] Sliding-window rate limiting based on request timestamps or weighted
      fixed-window buckets
- [ ] Reverse proxy support with trusted proxy configuration
- [ ] Correctly forwarded client-IP resolution behind proxies
- [ ] Configurable limit and window duration through environment variables or
      CLI flags
- [ ] Standard rate-limit response headers
- [ ] Redis or another shared backend for multi-instance deployments
