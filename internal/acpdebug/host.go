package acpdebug

import (
	"net"
	"net/http"
	"strings"
)

// LoopbackOnly rejects requests whose Host header is not a loopback name or
// address. A server listening on loopback should wrap its handler with it:
// otherwise a web page can rebind its own hostname to 127.0.0.1 and read
// /debug/messages (unredacted MCP secrets) as a same-origin request.
func LoopbackOnly(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !loopbackHost(r.Host) {
			http.Error(w, "acp-debug-server only answers requests addressed to localhost", http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func loopbackHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.Trim(host, "[]"), ".")
	if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
