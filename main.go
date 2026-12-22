package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/VijetHegde604/throttle/limiter/token_bucket"
	"github.com/VijetHegde604/throttle/middleware"
)

func main() {
	// Create a rate limiter: 100 requests per client every 2 seconds.
	rateLimiter := token_bucket.New(100, 20*time.Millisecond, 10*time.Second)
	defer rateLimiter.Stop()

	// Register the HTTP routes.
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "Hello! Your request was accepted.")
	})

	// Apply rate limiting to all registered routes.
	handler := middleware.Middleware(rateLimiter, mux)

	// Listen for an interrupt signal to trigger graceful shutdown.
	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, os.Interrupt)

	fmt.Println("Server listening on :8080")

	// Configure and start the HTTP server.
	server := &http.Server{
		Addr:    ":8080",
		Handler: handler,
	}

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
