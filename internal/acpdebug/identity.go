package acpdebug

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"
	"unicode"
)

// identity describes who made a request. The raw credential is never kept.
type identity struct {
	// Key compares identities: "iss|sub" for a JWT, the fingerprint for an
	// opaque token, "anonymous" when there is no credential. JWT claims in it
	// are raw and unbounded: compare or serialize it, never print it in the
	// pretty log (print Label).
	Key string `json:"key"`
	// Label is what the log shows, e.g. "@peyton" or "token#1a2b3c".
	Label   string `json:"label"`
	Expired bool   `json:"expired,omitempty"`
}

var anonymous = identity{Key: "anonymous", Label: "anonymous"}

// maxClaimRunes bounds each unverified claim shown in a Label.
const maxClaimRunes = 64

// sanitizeClaim makes an unverified claim safe to print on one log line:
// non-printable characters (controls, line/paragraph separators, bidi
// overrides, zero-width and non-ASCII spaces) become '?' and the result is
// capped at maxClaimRunes.
func sanitizeClaim(s string) string {
	out := make([]rune, 0, len(s))
	for _, c := range s {
		if len(out) == maxClaimRunes {
			return string(out) + "…"
		}
		if !unicode.IsPrint(c) {
			c = '?'
		}
		out = append(out, c)
	}
	return string(out)
}

// identify derives the caller from the Authorization header. Entire tokens
// are JWTs; their claims are decoded WITHOUT verifying the signature, which
// is fine for display in a local debug tool and nothing else.
func identify(r *http.Request, now time.Time) identity {
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return anonymous
	}
	// Split on the first whitespace run; the auth scheme is
	// case-insensitive (RFC 9110 §11.1).
	scheme, token := auth, ""
	if i := strings.IndexFunc(auth, unicode.IsSpace); i >= 0 {
		scheme, token = auth[:i], strings.TrimSpace(auth[i:])
	}
	if !strings.EqualFold(scheme, "Bearer") {
		// All non-bearer callers share one Key by design: no per-user
		// distinction for non-bearer schemes.
		return identity{Key: "non-bearer", Label: "non-bearer credential"}
	}
	if token == "" {
		return identity{Key: "malformed-bearer", Label: "malformed bearer"}
	}
	if id, ok := identifyJWT(token, now); ok {
		return id
	}
	sum := sha256.Sum256([]byte(token))
	fp := "token#" + hex.EncodeToString(sum[:3])
	return identity{Key: fp, Label: fp}
}

func identifyJWT(token string, now time.Time) (identity, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return identity{}, false
	}
	// Tolerate padded base64url payloads.
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return identity{}, false
	}
	var c struct {
		Iss    string  `json:"iss"`
		Sub    string  `json:"sub"`
		Handle string  `json:"handle"`
		Exp    float64 `json:"exp"` // RFC 7519 NumericDate may be fractional
	}
	if json.Unmarshal(payload, &c) != nil || c.Sub == "" {
		return identity{}, false
	}
	// Claims are unsigned and caller-controlled: sanitize before display.
	label := "sub=" + sanitizeClaim(c.Sub)
	if c.Handle != "" {
		label = "@" + sanitizeClaim(c.Handle)
	}
	if c.Iss != "" {
		label += " (iss=" + sanitizeClaim(c.Iss) + ")"
	}
	expired := c.Exp != 0 && float64(now.UnixNano())/1e9 >= c.Exp
	return identity{Key: c.Iss + "|" + c.Sub, Label: label, Expired: expired}, true
}
