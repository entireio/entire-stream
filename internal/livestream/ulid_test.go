package livestream

import (
	"strings"
	"testing"
	"time"
)

func TestULIDsAreValidAndMonotonic(t *testing.T) {
	var g ulidGenerator
	now := time.UnixMilli(1_760_000_000_123)
	prev := ""
	// Same millisecond, then the clock stepping back, then forward.
	times := []time.Time{now, now, now, now.Add(-time.Second), now.Add(time.Millisecond)}
	for _, at := range times {
		id, err := g.next(at)
		if err != nil {
			t.Fatal(err)
		}
		if len(id) != ulidLen || strings.Trim(id, crockford) != "" || id[0] > '7' {
			t.Fatalf("invalid ULID %q", id)
		}
		if id <= prev {
			t.Fatalf("ULID %q does not sort after %q", id, prev)
		}
		prev = id
	}
	// The first 10 characters are the time in milliseconds.
	id, err := g.next(now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	var ms int64
	for _, c := range id[:10] {
		ms = ms<<5 | int64(strings.IndexRune(crockford, c))
	}
	if want := now.Add(time.Hour).UnixMilli(); ms != want {
		t.Errorf("ULID time %d, want %d", ms, want)
	}
}

func TestEncodeULID(t *testing.T) {
	if got := encodeULID(0, 0); got != "00000000000000000000000000" {
		t.Errorf("zero = %q", got)
	}
	if got := encodeULID(^uint64(0), ^uint64(0)); got != "7ZZZZZZZZZZZZZZZZZZZZZZZZZ" {
		t.Errorf("max = %q", got)
	}
	// Bits 60-64 share one character, across the two words.
	for _, tt := range []struct {
		hi, lo uint64
		char   byte
	}{{0, 1 << 60, '1'}, {0, 1 << 62, '4'}, {1, 0, 'G'}, {1, 1 << 63, 'R'}} {
		want := strings.Repeat("0", 13) + string(tt.char) + strings.Repeat("0", 12)
		if got := encodeULID(tt.hi, tt.lo); got != want {
			t.Errorf("encodeULID(%#x, %#x) = %q, want %q", tt.hi, tt.lo, got, want)
		}
	}
}

func TestNewIDSorts(t *testing.T) {
	t.Parallel()
	a, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != ulidLen || a >= b {
		t.Fatalf("NewID gave %q then %q, want two ULIDs in order", a, b)
	}
}
