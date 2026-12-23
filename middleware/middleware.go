package middleware

import (
	"net"
	"net/http"

	"github.com/VijetHegde604/throttle/limiter"
)

func Middleware(l limiter.Limiter, next http.Handler) http.Handler {
	return middleware(l, next, nil)
}

// MiddlewareWithClientIDHeader enables an explicit client ID header. Only use
// this when a trusted upstream overwrites the header; clients can otherwise
// evade per-client limits by changing its value.
func MiddlewareWithClientIDHeader(l limiter.Limiter, next http.Handler, header string) http.Handler {
	return middleware(l, next, func(r *http.Request) string { return r.Header.Get(header) })
}

func middleware(l limiter.Limiter, next http.Handler, headerID func(*http.Request) string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientID := ""
		if headerID != nil {
			clientID = headerID(r)
		}

		if clientID == "" {
			ip, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				http.Error(w, "Unable to identify client", http.StatusBadRequest)
				return
			}

			clientID = ip
		}

		if !l.Allow(clientID) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}
