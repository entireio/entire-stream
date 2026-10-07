package acpdebug

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// identity describes who made a request. The raw credential is never kept.
type identity struct {
	// Key compares identities: "iss|sub" for a JWT, the fingerprint for an
	// opaque token, "anonymous" when there is no credential.
	Key string `json:"key"`
	// Label is what the log shows, e.g. "@peyton" or "token#1a2b3c".
	Label   string `json:"label"`
	Expired bool   `json:"expired,omitempty"`
}

var anonymous = identity{Key: "anonymous", Label: "anonymous"}

// identify derives the caller from the Authorization header. Entire tokens
// are JWTs; their claims are decoded WITHOUT verifying the signature, which
// is fine for display in a local debug tool and nothing else.
func identify(r *http.Request, now time.Time) identity {
	// The auth scheme is case-insensitive (RFC 9110 §11.1).
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	token = strings.TrimSpace(token)
	if !strings.EqualFold(scheme, "Bearer") || token == "" {
		if r.Header.Get("Authorization") != "" {
			return identity{Key: "non-bearer", Label: "non-bearer credential"}
		}
		return anonymous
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
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return identity{}, false
	}
	var c struct {
		Iss    string `json:"iss"`
		Sub    string `json:"sub"`
		Handle string `json:"handle"`
		Exp    int64  `json:"exp"`
	}
	if json.Unmarshal(payload, &c) != nil || c.Sub == "" {
		return identity{}, false
	}
	label := "sub=" + c.Sub
	if c.Handle != "" {
		label = "@" + c.Handle
	}
	if c.Iss != "" {
		label += fmt.Sprintf(" (iss=%s)", c.Iss)
	}
	expired := c.Exp != 0 && now.Unix() >= c.Exp
	return identity{Key: c.Iss + "|" + c.Sub, Label: label, Expired: expired}, true
}
