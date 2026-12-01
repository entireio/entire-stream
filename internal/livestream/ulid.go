package livestream

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"time"
)

// crockford is Crockford's base32 alphabet, which ULIDs are written in.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// ulidLen is the length of a ULID string: 128 bits in 5-bit characters.
const ulidLen = 26

// ulids generates this process's ULIDs. They are monotonic: each one sorts
// after the previous one, also within one millisecond or if the clock steps
// back, so a new stream always supersedes the one it replaces.
var ulids ulidGenerator

type ulidGenerator struct {
	mu     sync.Mutex
	ms     uint64 // time part of the last ULID
	randHi uint16 // top 16 of its 80 random bits
	randLo uint64 // low 64 of its 80 random bits
}

// next returns a new ULID: 48 bits of Unix milliseconds, then 80 random bits.
// Within the same millisecond the random part of the previous ULID is
// incremented instead.
func (g *ulidGenerator) next(now time.Time) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ms := uint64(max(now.UnixMilli(), 0))
	if ms > g.ms {
		var b [10]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", fmt.Errorf("generate stream id: %w", err)
		}
		g.ms = ms
		g.randHi = binary.BigEndian.Uint16(b[:2])
		g.randLo = binary.BigEndian.Uint64(b[2:])
	} else {
		g.randLo++
		if g.randLo == 0 {
			g.randHi++
			if g.randHi == 0 {
				g.ms++ // 2^80 ULIDs in one millisecond: borrow the next one
			}
		}
	}
	return encodeULID(g.ms<<16|uint64(g.randHi), g.randLo), nil
}

// encodeULID writes the 128-bit value hi:lo as 26 Crockford base32
// characters, most significant first (the top 2 of the 130 bits are zero).
func encodeULID(hi, lo uint64) string {
	var out [ulidLen]byte
	for i := range out {
		shift := uint(125 - 5*i)
		var v uint64
		if shift >= 64 {
			v = hi >> (shift - 64)
		} else {
			v = lo>>shift | hi<<(64-shift)
		}
		out[i] = crockford[v&31]
	}
	return string(out[:])
}

// ulidTime returns the Unix milliseconds of ULID s, and false when s is not a
// ULID in Crockford base32 upper case.
func ulidTime(s string) (uint64, bool) {
	if len(s) != ulidLen || s[0] > '7' {
		return 0, false
	}
	var ms uint64
	for i := range len(s) {
		v := strings.IndexByte(crockford, s[i])
		if v < 0 {
			return 0, false
		}
		if i < 10 {
			ms = ms<<5 | uint64(v)
		}
	}
	return ms >> 2, true // 10 characters are 50 bits; the time is the top 48
}

// nextAfter returns a new ULID that sorts after prev (a ULID or ""), even
// when prev was made by an earlier process whose clock was ahead: a new
// stream must supersede the one it replaces.
func (g *ulidGenerator) nextAfter(now time.Time, prev string) (string, error) {
	if ms, ok := ulidTime(prev); ok && ms >= uint64(max(now.UnixMilli(), 0)) {
		now = time.UnixMilli(int64(ms) + 1) //nolint:gosec // ms is at most 2^48
	}
	return g.next(now)
}

// NewID is a new ULID of this process, sorting after every earlier one:
// the console's turn IDs and its control events' idempotency keys.
func NewID() (string, error) { return ulids.next(time.Now()) }
