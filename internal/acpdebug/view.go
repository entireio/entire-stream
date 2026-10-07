package acpdebug

import (
	_ "embed"
	"net/http"
)

//go:embed view.html
var viewHTML []byte

// handleView serves the self-contained live session page.
func (s *Server) handleView(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
	w.Header().Set("X-Frame-Options", "DENY") // older browsers; frame-ancestors covers the rest
	w.Write(viewHTML)
}
