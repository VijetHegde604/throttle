package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/VijetHegde604/throttle/limiter/token_bucket"
	"github.com/VijetHegde604/throttle/middleware"
)

func main() {
	shardCount := envInt("SHARD_COUNT", 64)
	port := strings.TrimPrefix(os.Getenv("PORT"), ":")
	if port == "" {
		port = "8064"
	}

	// Create a rate limiter: capacity 100, refilling one token every 20ms.
	rateLimiter := token_bucket.New(shardCount, 100, 20*time.Millisecond, 10*time.Second)
	defer rateLimiter.Stop()

	// Register the HTTP routes.
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "Hello! Your request was accepted.")
	})

	// Keep /plain as an HTTP-only benchmark baseline. All other routes pass
	// through the rate limiter middleware.
	limited := middleware.Middleware(rateLimiter, mux)
	if os.Getenv("TRUST_CLIENT_ID_HEADER") == "true" {
		limited = middleware.MiddlewareWithClientIDHeader(rateLimiter, mux, "X-Client-ID")
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/plain" {
			mux.ServeHTTP(w, r)
			return
		}
		limited.ServeHTTP(w, r)
	})

	// Listen for an interrupt signal to trigger graceful shutdown.
	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, os.Interrupt, syscall.SIGTERM)

	// Configure and start the HTTP server.
	server := &http.Server{
		Addr:    ":" + port,
		Handler: handler,
	}

	fmt.Printf("Server listening on %s", server.Addr)

	go func() {
		if err := server.ListenAndServe(); err != nil &&
			err != http.ErrServerClosed {
			fmt.Println("Server error:", err)
		}
	}()

	// Wait until an interrupt signal is received.
	<-stopCh

	// Shut down the server gracefully with a 5-second timeout.
	fmt.Println("Shutting down Server...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		fmt.Println("Server shutdown error:", err)
	}

	// Print request statistics before exiting.
	// stats := rateLimiter.Stats()
	// fmt.Println("Allowed Req:", stats.AllowedRequests)
	// fmt.Println("Rejected Req:", stats.TotalRequests-stats.AllowedRequests)
	// fmt.Println("Total Req:", stats.TotalRequests)
}

func envInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		panic(fmt.Sprintf("invalid %s: %q", name, value))
	}
	return parsed
}
