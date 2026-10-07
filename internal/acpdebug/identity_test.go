package acpdebug

import (
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// makeJWT builds an unsigned-looking JWT; identify never verifies signatures.
func makeJWT(claims map[string]any) string {
	enc := func(v any) string {
		b, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(b)
	}
	return enc(map[string]string{"alg": "RS256"}) + "." + enc(claims) + ".sig"
}

func TestIdentify(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	future, past := now.Add(time.Hour).Unix(), now.Add(-time.Hour).Unix()
	cases := []struct {
		name, auth, wantLabel string
		wantExpired           bool
	}{
		{"no credential", "", "anonymous", false},
		{"entire jwt with handle", "Bearer " + makeJWT(map[string]any{"iss": "https://entire.io", "sub": "u1", "handle": "peyton", "exp": future}), "@peyton (iss=https://entire.io)", false},
		{"jwt without handle", "Bearer " + makeJWT(map[string]any{"sub": "u2", "exp": future}), "sub=u2", false},
		{"expired jwt", "Bearer " + makeJWT(map[string]any{"sub": "u3", "handle": "old", "exp": past}), "@old", true},
		{"opaque token", "Bearer secret-token", "token#", false},
		{"non-bearer", "Basic dXNlcjpwYXNz", "non-bearer credential", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/acp", nil)
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			id := identify(r, now)
			if !strings.HasPrefix(id.Label, tc.wantLabel) || id.Expired != tc.wantExpired {
				t.Fatalf("got %+v, want label prefix %q expired=%v", id, tc.wantLabel, tc.wantExpired)
			}
			if strings.Contains(id.Label+id.Key, "secret-token") {
				t.Fatal("credential leaked into identity")
			}
		})
	}
}

func TestIdentifyOpaqueTokenIsStable(t *testing.T) {
	r := httptest.NewRequest("POST", "/acp", nil)
	r.Header.Set("Authorization", "Bearer a")
	a1, a2 := identify(r, time.Now()), identify(r, time.Now())
	r.Header.Set("Authorization", "Bearer b")
	b := identify(r, time.Now())
	if a1 != a2 || a1.Key == b.Key {
		t.Fatalf("fingerprints: a=%v a=%v b=%v", a1, a2, b)
	}
}

func TestIdentifyBearerSchemeIsCaseInsensitive(t *testing.T) {
	r := httptest.NewRequest("POST", "/acp", nil)
	r.Header.Set("Authorization", "bearer "+makeJWT(map[string]any{"sub": "u1", "handle": "lower"}))
	if id := identify(r, time.Now()); id.Label != "@lower" {
		t.Fatalf("got %+v", id)
	}
}
