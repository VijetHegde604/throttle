package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/VijetHegde604/throttle/limiter"
)

func TestMiddlewareAllowsRequest(t *testing.T) {
	limiter := limiter.NewLimiter(5, time.Hour)
	defer limiter.Stop()

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Hello"))
	})

	handler := Middleware(limiter, next)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "192.168.1.123:54321"

	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusOK)
	}

	if rec.Body.String() != "Hello" {
		t.Errorf("got body %q, want %q", rec.Body.String(), "Hello")
	}
}
