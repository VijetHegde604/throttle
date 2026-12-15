package middleware

import (
	"net"
	"net/http"

	"github.com/VijetHegde604/throttle/limiter"
)

func Middleware(l *limiter.Limiter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			http.Error(w, "Unable to identify client!", http.StatusBadRequest)
			return
		}

		if !l.Allow(ip) {
			http.Error(w, "Limit exceeded!!", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}
