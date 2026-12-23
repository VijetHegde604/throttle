package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/VijetHegde604/throttle/limiter/fixed_window"
)

func TestMiddlewareAllowsRequest(t *testing.T) {
	limiter := fixed_window.New(5, time.Hour)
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

func TestMiddlewareRejectRequest(t *testing.T) {
	limiter := fixed_window.New(1, time.Hour)
	defer limiter.Stop()

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Hello"))
	})

	handler := Middleware(limiter, next)

	req1 := httptest.NewRequest(http.MethodGet, "/", nil)
	req1.RemoteAddr = "192.168.1.123:54321"

	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	req2.RemoteAddr = "192.168.1.123:54321"

	rec1 := httptest.NewRecorder()
	rec2 := httptest.NewRecorder()

	handler.ServeHTTP(rec1, req1)
	handler.ServeHTTP(rec2, req2)

	if rec1.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec1.Code, http.StatusOK)
	}

	if rec2.Code != http.StatusTooManyRequests {
		t.Errorf("got status %d, want %d", rec2.Code, http.StatusOK)
	}
}

func TestMiddlewareMultipleClients(t *testing.T) {
	limiter := fixed_window.New(1, time.Hour)
	defer limiter.Stop()

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Hello"))
	})

	handler := Middleware(limiter, next)

	req1 := httptest.NewRequest(http.MethodGet, "/", nil)
	req1.RemoteAddr = "192.168.1.123:54321"

	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	req2.RemoteAddr = "192.168.1.123:54321"

	req3 := httptest.NewRequest(http.MethodGet, "/", nil)
	req3.RemoteAddr = "192.168.1.124:54321"

	rec1 := httptest.NewRecorder()
	rec2 := httptest.NewRecorder()
	rec3 := httptest.NewRecorder()

	handler.ServeHTTP(rec1, req1)
	handler.ServeHTTP(rec2, req2)
	handler.ServeHTTP(rec3, req3)

	if rec1.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec1.Code, http.StatusOK)
	}

	if rec3.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec1.Code, http.StatusOK)
	}

	if rec2.Code != http.StatusTooManyRequests {
		t.Errorf("got status %d, want %d", rec2.Code, http.StatusOK)
	}
}

func TestMiddlewareInvalidRemoteAddr(t *testing.T) {
	limiter := fixed_window.New(1, time.Hour)
	defer limiter.Stop()

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Hello"))
	})

	handler := Middleware(limiter, next)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "192.168.1.124.54321"

	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestMiddlewareIgnoresUntrustedClientIDHeader(t *testing.T) {
	limiter := fixed_window.New(1, time.Hour)
	defer limiter.Stop()
	handler := Middleware(limiter, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = "192.168.1.123:54321"
		req.Header.Set("X-Client-ID", "spoofed-"+string(rune('a'+i)))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		want := http.StatusOK
		if i == 1 {
			want = http.StatusTooManyRequests
		}
		if rec.Code != want {
			t.Fatalf("request %d got %d, want %d", i+1, rec.Code, want)
		}
	}
}

func TestMiddlewareWithTrustedClientIDHeader(t *testing.T) {
	limiter := fixed_window.New(1, time.Hour)
	defer limiter.Stop()
	handler := MiddlewareWithClientIDHeader(limiter, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), "X-Client-ID")

	for i, id := range []string{"client-a", "client-b"} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = "192.168.1.123:54321"
		req.Header.Set("X-Client-ID", id)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d got %d, want %d", i+1, rec.Code, http.StatusOK)
		}
	}
}
