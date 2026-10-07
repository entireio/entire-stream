package acpdebug

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func TestAbbreviateJSONPreservesOrderAndValues(t *testing.T) {
	long := strings.Repeat("A", longString+50)
	raw := `{"z":1,"a":{"y":12345678901234567890,"b":[0.045,true,null,"<tag>&"],"x":"` + long + `"},"m":"short","` + long + `":"key stays"}`
	got, cut := abbreviateJSON(json.RawMessage(raw))
	if cut != 1 {
		t.Fatalf("cut = %d, want 1 (keys are never abbreviated)", cut)
	}
	if !json.Valid(got) {
		t.Fatalf("invalid JSON: %s", got)
	}
	want := `{"z":1,"a":{"y":12345678901234567890,"b":[0.045,true,null,"<tag>&"],"x":"` + long[:longString] + `…(` + "450" + ` bytes total)"},"m":"short","` + long + `":"key stays"}`
	if string(got) != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestAbbreviateJSONLeavesShortMessagesAlone(t *testing.T) {
	raw := json.RawMessage(`{"b":1,"a":2}`)
	if got, cut := abbreviateJSON(raw); string(got) != string(raw) || cut != 0 {
		t.Fatalf("got %s cut=%d", got, cut)
	}
	long := json.RawMessage(`{"b":"` + strings.Repeat("x", 300) + `","a":"` + strings.Repeat("y", 300) + `"}`)
	if got, cut := abbreviateJSON(long); !bytes.Equal(got, long) || cut != 0 {
		t.Fatalf("message with no long string changed: cut=%d", cut)
	}
}

func TestFullOptionDisablesAbbreviation(t *testing.T) {
	var out syncBuffer
	l := &logger{out: &out, full: true}
	big := strings.Repeat("Z", 5000)
	l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(`{"jsonrpc":"2.0","method":"x","params":{"t":"` + big + `"}}`)})
	mustContain(t, out.String(), big)
	mustNotContain(t, out.String(), "abbreviated")
}

// syncBuffer is a goroutine-safe log sink for assertions.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
