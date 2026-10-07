package acpdebug

import (
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode"
)

var fingerprintRE = regexp.MustCompile(`^token#[0-9a-f]{6}$`)

// rawJWT builds a JWT whose payload segment is exactly the given string.
func rawJWT(payload string) string {
	return "e30." + payload + ".sig"
}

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

func TestIdentifyKeys(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	cases := []struct{ name, auth, wantKey string }{
		{"iss and sub", "Bearer " + makeJWT(map[string]any{"iss": "https://entire.io", "sub": "u1", "handle": "p"}), "https://entire.io|u1"},
		{"sub only", "Bearer " + makeJWT(map[string]any{"sub": "u2"}), "|u2"},
		{"anonymous", "", "anonymous"},
		{"non-bearer", "Basic dXNlcjpwYXNz", "non-bearer"},
		{"empty bearer", "Bearer", "malformed-bearer"},
		{"empty bearer trailing space", "Bearer ", "malformed-bearer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/acp", nil)
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			if got := identify(r, now).Key; got != tc.wantKey {
				t.Fatalf("Key = %q, want %q", got, tc.wantKey)
			}
		})
	}
}

func TestIdentifyFingerprintFallbacks(t *testing.T) {
	b64 := base64.RawURLEncoding.EncodeToString
	cases := []struct{ name, token string }{
		{"opaque", "secret-token"},
		{"jwt without sub", makeJWT(map[string]any{"handle": "x"})},
		{"payload not base64", rawJWT("!!!not-base64!!!")},
		{"payload not json", rawJWT(b64([]byte("hello")))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/acp", nil)
			r.Header.Set("Authorization", "Bearer "+tc.token)
			id := identify(r, time.Now())
			if !fingerprintRE.MatchString(id.Label) || id.Key != id.Label {
				t.Fatalf("got %+v, want token#xxxxxx label==key", id)
			}
			if strings.Contains(id.Label+id.Key, tc.token) {
				t.Fatal("full token leaked into identity")
			}
		})
	}
}

func TestIdentifyJWTDoesNotLeakToken(t *testing.T) {
	tok := makeJWT(map[string]any{"iss": "https://entire.io", "sub": "u1", "handle": "peyton"})
	r := httptest.NewRequest("POST", "/acp", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	id := identify(r, time.Now())
	if strings.Contains(id.Label+id.Key, tok) {
		t.Fatal("full JWT leaked into identity")
	}
}

func TestIdentifyJWTWithoutExpIsNotExpired(t *testing.T) {
	r := httptest.NewRequest("POST", "/acp", nil)
	r.Header.Set("Authorization", "Bearer "+makeJWT(map[string]any{"sub": "u1"}))
	if id := identify(r, time.Unix(1_800_000_000, 0)); id.Expired {
		t.Fatalf("got %+v, want not expired", id)
	}
}

func TestIdentifyFractionalExp(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	cases := []struct {
		name        string
		exp         float64
		wantExpired bool
	}{
		{"fractional future", 1_800_000_000.5, false},
		{"fractional past", 1_799_999_999.5, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/acp", nil)
			r.Header.Set("Authorization", "Bearer "+makeJWT(map[string]any{"sub": "u1", "handle": "h", "exp": tc.exp}))
			id := identify(r, now)
			if id.Label != "@h" || id.Expired != tc.wantExpired {
				t.Fatalf("got %+v, want label @h expired=%v", id, tc.wantExpired)
			}
		})
	}
}

func TestIdentifyPaddedPayload(t *testing.T) {
	payload := base64.URLEncoding.EncodeToString([]byte(`{"sub":"u1","handle":"padded1"}`))
	if !strings.HasSuffix(payload, "=") {
		t.Fatal("test payload should be padded")
	}
	r := httptest.NewRequest("POST", "/acp", nil)
	r.Header.Set("Authorization", "Bearer "+rawJWT(payload))
	if id := identify(r, time.Now()); id.Label != "@padded1" {
		t.Fatalf("got %+v", id)
	}
}

func TestIdentifyMalformedBearer(t *testing.T) {
	cases := []struct{ name, auth, wantLabel string }{
		{"empty token", "Bearer", "malformed bearer"},
		{"trailing space", "Bearer ", "malformed bearer"},
		{"only spaces", "Bearer    ", "malformed bearer"},
		{"tab separator", "Bearer\tsecret-token", "token#"},
		{"tab empty", "Bearer\t", "malformed bearer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/acp", nil)
			r.Header["Authorization"] = []string{tc.auth} // bypass Set's trimming
			id := identify(r, time.Now())
			if !strings.HasPrefix(id.Label, tc.wantLabel) {
				t.Fatalf("got %+v, want label prefix %q", id, tc.wantLabel)
			}
		})
	}
}

func TestIdentifyLabelSanitizesClaims(t *testing.T) {
	long := strings.Repeat("a", 700)
	cases := []struct {
		name   string
		claims map[string]any
	}{
		{"newline in handle", map[string]any{"sub": "u1", "handle": "evil\nwho=admin"}},
		{"escape sequence in handle", map[string]any{"sub": "u1", "handle": "\x1b[2Jhi"}},
		{"control chars in sub", map[string]any{"sub": "a\r\tb\x00c"}},
		{"control chars in iss", map[string]any{"iss": "x\ny", "sub": "u1"}},
		{"long handle", map[string]any{"sub": "u1", "handle": long}},
		{"long sub", map[string]any{"sub": long}},
		{"long iss", map[string]any{"iss": long, "sub": "u1"}},
		{"all long", map[string]any{"iss": long, "sub": long, "handle": long}},
		{"line separator in handle", map[string]any{"sub": "u1", "handle": "a\u2028b\u2029c"}},
		{"bidi override in handle", map[string]any{"sub": "u1", "handle": "admin\u202egnp.exe"}},
		{"zero-width in sub", map[string]any{"sub": "u\u200b1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/acp", nil)
			r.Header.Set("Authorization", "Bearer "+makeJWT(tc.claims))
			id := identify(r, time.Now())
			for _, c := range id.Label {
				if !unicode.IsPrint(c) {
					t.Fatalf("non-printable char %q in label %q", c, id.Label)
				}
			}
			if n := len([]rune(id.Label)); n > 220 {
				t.Fatalf("label too long: %d runes", n)
			}
		})
	}
}

func TestIdentifyLabelTruncatesWithEllipsis(t *testing.T) {
	r := httptest.NewRequest("POST", "/acp", nil)
	r.Header.Set("Authorization", "Bearer "+makeJWT(map[string]any{"sub": "u1", "handle": strings.Repeat("a", 700)}))
	want := "@" + strings.Repeat("a", 64) + "…"
	if id := identify(r, time.Now()); id.Label != want {
		t.Fatalf("got %q, want %q", id.Label, want)
	}
}
