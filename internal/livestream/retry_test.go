package livestream

import (
	"testing"
	"time"
)

// Each retry delay lies between MinBackoff and the backoff, which doubles
// up to MaxBackoff; Retry-After sets a floor, with a random part on top of
// up to as much again (or the backoff, if shorter), and is capped.
func TestRetryDelayBounds(t *testing.T) {
	c := NewClient(Config{MinBackoff: 250 * time.Millisecond, MaxBackoff: 10 * time.Second})
	defer c.Close()
	for _, tc := range []struct {
		n            int
		after        time.Duration
		lowest, most time.Duration
	}{
		{1, 0, 250 * time.Millisecond, 250 * time.Millisecond},
		{2, 0, 250 * time.Millisecond, 500 * time.Millisecond},
		{4, 0, 250 * time.Millisecond, 2 * time.Second},
		{20, 0, 250 * time.Millisecond, 10 * time.Second},
		{1, 3 * time.Second, 3 * time.Second, 3250 * time.Millisecond},
		{20, 3 * time.Second, 3 * time.Second, 6 * time.Second},
		{20, time.Hour, time.Minute, time.Minute + 10*time.Second},
	} {
		c.randN = func(time.Duration) time.Duration { return 0 }
		if got := c.retryDelay(tc.n, tc.after); got != tc.lowest {
			t.Errorf("retry %d, Retry-After %v, lowest draw: %v, want %v", tc.n, tc.after, got, tc.lowest)
		}
		c.randN = func(n time.Duration) time.Duration { return n - 1 }
		if got := c.retryDelay(tc.n, tc.after); got != tc.most {
			t.Errorf("retry %d, Retry-After %v, highest draw: %v, want %v", tc.n, tc.after, got, tc.most)
		}
	}
}

// Streams failing together draw different delays: with the real random
// source, 50 draws at the cap are not all one value.
func TestRetryDelaysSpread(t *testing.T) {
	c := NewClient(Config{MinBackoff: 250 * time.Millisecond, MaxBackoff: 10 * time.Second})
	defer c.Close()
	seen := map[time.Duration]bool{}
	for range 50 {
		seen[c.retryDelay(10, 0)] = true
	}
	if len(seen) < 10 {
		t.Errorf("50 retry delays took %d values, want them spread", len(seen))
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	for h, want := range map[string]time.Duration{
		"":                              0,
		"5":                             5 * time.Second,
		" 2 ":                           2 * time.Second,
		"0":                             0,
		"-3":                            0,
		"99999999999999":                maxRetryAfter,
		"soon":                          0,
		"Wed, 11 Nov 2026 12:00:07 GMT": 7 * time.Second,
		"Wed, 11 Nov 2026 11:59:00 GMT": 0,
		"Wed, 11 Nov 2026 13:00:00 GMT": maxRetryAfter,
	} {
		if got := parseRetryAfter(h, now); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", h, got, want)
		}
	}
}
