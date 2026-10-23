package pi

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

var foldOpts = transcript.Options{Agent: "pi", CLIVersion: "0.1"}

const hdr = `{"type":"session","version":3,"id":"s1","timestamp":"2026-01-01T00:00:00Z","cwd":"/w"}`

func par(p string) string {
	if p == "" {
		return "null"
	}
	return fmt.Sprintf("%q", p)
}

func userEntry(id, p, text string) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%s,"timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":%q}]}}`, id, par(p), text)
}

func assistantEntry(id, p, text string) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%s,"timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":%q}],"usage":{"input":7,"output":2},"model":"m1"}}`, id, par(p), text)
}

func toolCallEntry(id, p, call string) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%s,"timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"<run>"},{"type":"toolCall","id":%q,"name":"read","arguments":{"path":"x","n":1}}],"usage":{"input":9,"output":3}}}`, id, par(p), call)
}

func toolResultEntry(id, p, call, out string, isErr bool) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%s,"timestamp":"2026-01-01T00:00:03Z","message":{"role":"toolResult","toolCallId":%q,"toolName":"read","content":[{"type":"text","text":%q}],"isError":%v}}`, id, par(p), call, out, isErr)
}

func emptyAssistantEntry(id, p string) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%s,"timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[],"stopReason":"aborted"}}`, id, par(p))
}

// requireFoldEqualsConvert feeds data to a new adapter in chunks (nil rng:
// one line at a time; else 1 to 40 bytes) and checks, after every complete
// line, that folding every record so far equals transcript.Convert of the
// bytes so far (the spec's promise).
func requireFoldEqualsConvert(t *testing.T, data []byte, rng *rand.Rand) {
	t.Helper()
	a := NewAdapter()
	f := transcript.NewFolder(foldOpts)
	for fed := 0; fed < len(data); {
		n := bytes.IndexByte(data[fed:], '\n') + 1
		if n == 0 {
			n = len(data) - fed
		}
		if rng != nil {
			n = min(len(data)-fed, 1+rng.IntN(40))
		}
		records := a.Feed(data[fed : fed+n])
		fed += n
		if _, err := f.Apply(records); err != nil {
			t.Fatalf("apply after byte %d: %v", fed, err)
		}
		if data[fed-1] != '\n' {
			continue
		}
		want, err := transcript.Convert(data[:fed], foldOpts)
		if err != nil {
			t.Fatalf("Convert: %v", err)
		}
		if got := f.Lines(); !bytes.Equal(got, want) {
			t.Fatalf("after line %d:\n got:\n%s\nwant:\n%s", bytes.Count(data[:fed], []byte("\n")), got, want)
		}
	}
}

func lines(ls ...string) []byte { return []byte(strings.Join(ls, "\n") + "\n") }

// adapterCases are the spec's cases (section "Testing", adapter).
var adapterCases = []struct {
	name string
	data []byte
}{
	{"linear with tool call and error result", lines(hdr, userEntry("u1", "", "hi"), toolCallEntry("a1", "u1", "c1"), toolResultEntry("t1", "a1", "c1", "boom", true), assistantEntry("a2", "t1", "done"))},
	{"tree switch", lines(hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), userEntry("u2", "a1", "two"), assistantEntry("a2", "u2", "2"), `{"type":"label","id":"l1","parentId":"a2","timestamp":"t","targetId":"a2","label":"x"}`, userEntry("u3", "a1", "three"), assistantEntry("a3", "u3", "3"))},
	{"return to earlier branch", lines(hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), userEntry("u2", "a1", "two"), assistantEntry("a2", "u2", "2"), userEntry("u3", "a1", "three"), assistantEntry("a3", "u3", "3"), userEntry("u4", "a2", "four"), assistantEntry("a4", "u4", "4"))},
	{"switch to assistant, toolResult left behind", lines(hdr, userEntry("u1", "", "hi"), toolCallEntry("a1", "u1", "c1"), toolResultEntry("t1", "a1", "c1", "out", false), assistantEntry("a2", "t1", "done"), userEntry("u2", "a1", "again"), assistantEntry("a3", "u2", "ok"))},
	{"return to branch with result", lines(hdr, userEntry("u1", "", "hi"), toolCallEntry("a1", "u1", "c1"), toolResultEntry("t1", "a1", "c1", "out", false), assistantEntry("a2", "t1", "done"), userEntry("u2", "a1", "again"), assistantEntry("a3", "u2", "ok"), userEntry("u3", "a2", "back"), assistantEntry("a4", "u3", "fin"))},
	{"empty assistant and branch summary", lines(hdr, userEntry("u1", "", "hi"), emptyAssistantEntry("a1", "u1"), userEntry("u2", "a1", "retry"), assistantEntry("a2", "u2", "ok"), `{"type":"branch_summary","id":"b1","parentId":"u1","timestamp":"t","fromId":"u1","summary":"s"}`, userEntry("u3", "b1", "alt"), assistantEntry("a3", "u3", "ok3"))},
	{"model and thinking entries in the chain", lines(hdr, `{"type":"model_change","id":"m0","parentId":null,"timestamp":"t","provider":"p","modelId":"m1"}`, `{"type":"thinking_level_change","id":"k0","parentId":"m0","timestamp":"t","thinkingLevel":"off"}`, userEntry("u1", "k0", "hi"), assistantEntry("a1", "u1", "x"), `{"type":"model_change","id":"m1","parentId":"a1","timestamp":"t","provider":"p","modelId":"m2"}`, userEntry("u2", "m1", "y"), assistantEntry("a2", "u2", "z"))},
	{"new root", lines(hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), userEntry("u2", "", "one again"), assistantEntry("a2", "u2", "2"))},
	{"no tree yet: two roots before a reply", lines(hdr, userEntry("u1", "", "one"), userEntry("u2", "", "two"), assistantEntry("a2", "u2", "2"))},
	{"a valid node but not a valid entry moves the tip", lines(hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), userEntry("u2", "a1", "two"), assistantEntry("a2", "u2", "2"), `{"type":"message","id":"x","parentId":"a1","timestamp":5,"message":{"role":"user","content":"bad ts"}}`)},
	{"invalid JSON", lines(hdr, userEntry("u1", "", "one"), `{not json`, assistantEntry("a1", "u1", "1"))},
	{"string and empty user content", lines(hdr, `{"type":"message","id":"u1","parentId":null,"timestamp":"t","message":{"role":"user","content":"plain"}}`, `{"type":"message","id":"u0","parentId":"u1","timestamp":"t","message":{"role":"user","content":""}}`, assistantEntry("a1", "u0", "1"))},
	{"another role moves the tip", lines(hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), userEntry("u2", "a1", "two"), assistantEntry("a2", "u2", "2"), `{"type":"message","id":"bx","parentId":"a1","timestamp":"t","message":{"role":"bashExecution","command":"ls","output":"x"}}`)},
}

func TestAdapterFoldEqualsConvert(t *testing.T) {
	t.Parallel()
	for _, c := range adapterCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			requireFoldEqualsConvert(t, c.data, nil)
			for seed := range uint64(20) {
				requireFoldEqualsConvert(t, c.data, rand.New(rand.NewPCG(seed, 1)))
			}
		})
	}
}

func TestAdapterFixtures(t *testing.T) {
	t.Parallel()
	paths, err := filepath.Glob("testdata/*.jsonl")
	if err != nil || len(paths) < 3 {
		t.Fatalf("fixtures %v: %v", paths, err)
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			requireFoldEqualsConvert(t, data, nil)
			for seed := range uint64(20) {
				requireFoldEqualsConvert(t, data, rand.New(rand.NewPCG(seed, 2)))
			}
		})
	}
}

// Random Pi-like trees: appends to the leaf, /tree jumps to any earlier
// entry, new roots, tool calls (IDs may repeat) with results on any branch,
// empty assistants, model changes. For the adapter's fast path's guards
// also: labels hung off any earlier entry (the leaf stays), messages under
// an entry just above the leaf (as under a chain of model changes), parents
// a later line defines, and entries with no parentId.
func TestAdapterGeneratedTrees(t *testing.T) {
	t.Parallel()
	n := uint64(1000)
	if testing.Short() {
		n = 200
	}
	for seed := range n {
		rng := rand.New(rand.NewPCG(seed, 7))
		ls := []string{hdr}
		var ids, calls []string
		leaf := ""
		count := 4 + rng.IntN(25)
		for i := range count {
			switch {
			case len(ids) > 0 && rng.IntN(5) == 0:
				leaf = ids[rng.IntN(len(ids))]
				if rng.IntN(6) == 0 {
					leaf = ""
				}
			case len(ids) > 2 && rng.IntN(6) == 0:
				leaf = ids[len(ids)-1-rng.IntN(3)]
			case i+1 < count && rng.IntN(12) == 0:
				leaf = fmt.Sprintf("e%d", i+1+rng.IntN(count-i-1)) // defined later
			}
			id := fmt.Sprintf("e%d", i)
			var l string
			switch k := rng.IntN(9); {
			case k == 1:
				l = assistantEntry(id, leaf, fmt.Sprint("r", i))
			case k == 2:
				c := fmt.Sprintf("c%d", rng.IntN(4))
				calls = append(calls, c)
				l = toolCallEntry(id, leaf, c)
			case k == 3 && len(calls) > 0:
				l = toolResultEntry(id, leaf, calls[rng.IntN(len(calls))], fmt.Sprint("o", i), rng.IntN(2) == 0)
			case k == 4:
				l = emptyAssistantEntry(id, leaf)
			case k == 5:
				l = fmt.Sprintf(`{"type":"model_change","id":%q,"parentId":%s,"timestamp":"t","provider":"p","modelId":"m%d"}`, id, par(leaf), i)
			case k == 6 && len(ids) > 0:
				target := ids[rng.IntN(len(ids))]
				ls = append(ls, fmt.Sprintf(`{"type":"label","id":%q,"parentId":%q,"timestamp":"t","targetId":%q,"label":"x"}`, id, target, target))
				ids = append(ids, id)
				continue // the leaf stays
			default:
				l = userEntry(id, leaf, fmt.Sprint("q", i))
			}
			if rng.IntN(15) == 0 {
				l = strings.Replace(l, `"parentId":`+par(leaf)+`,`, "", 1)
			}
			ls = append(ls, l)
			ids = append(ids, id)
			leaf = id
		}
		data := lines(ls...)
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			requireFoldEqualsConvert(t, data, nil)
		})
	}
}

// A line over 10 MiB is skipped whole (outside the promise: Convert fails
// on it); the lines around it still stream.
func TestAdapterSkipsLinesOverTheLimit(t *testing.T) {
	t.Parallel()
	big := fmt.Sprintf(`{"type":"message","id":"big","parentId":"a1","timestamp":"t","message":{"role":"user","content":%q}}`, strings.Repeat("x", maxLine))
	a := NewAdapter()
	var ops []string
	for _, l := range []string{hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), big, userEntry("u2", "a1", "two")} {
		for _, r := range a.Feed([]byte(l + "\n")) {
			ops = append(ops, string(r.Op)+" "+r.ID)
		}
	}
	if got, want := strings.Join(ops, ","), "message u1,message a1,message u2"; got != want {
		t.Fatalf("records %s, want %s", got, want)
	}
	// The same, with the long line fed in 3 MiB pieces, and one exactly at
	// the limit (Convert fails on it too).
	exact := fmt.Sprintf(`{"type":"message","id":"big","parentId":"a1","timestamp":"t","message":{"role":"user","content":%q}}`, strings.Repeat("x", 100))
	exact += strings.Repeat(" ", maxLine-len(exact))
	for _, long := range []string{big, exact} {
		a := NewAdapter()
		ops = nil
		data := []byte(strings.Join([]string{hdr, userEntry("u1", "", "one"), assistantEntry("a1", "u1", "1"), long, userEntry("u2", "a1", "two")}, "\n") + "\n")
		for len(data) > 0 {
			n := min(len(data), 3<<20)
			for _, r := range a.Feed(data[:n]) {
				ops = append(ops, string(r.Op)+" "+r.ID)
			}
			data = data[n:]
		}
		if got, want := strings.Join(ops, ","), "message u1,message a1,message u2"; got != want {
			t.Fatalf("chunked: records %s, want %s", got, want)
		}
	}
}

// Attaching to a long session reads it all at once: it must stay fast
// (linear in the lines while the session only grows). 3,000 lines took
// 0.6 s and 9,000 took 5.6 s when every line reconciled the whole tree; the
// three sizes show the time now grows with the lines, not their square, and
// that 10,000 lines (a long session) attach well under a second.
func BenchmarkAdapterLongSession(b *testing.B) {
	for _, n := range []int{3_000, 9_000, 10_000} {
		ls := []string{hdr}
		prev := ""
		for i := 0; len(ls)+3 <= n; i++ {
			u, c, r := fmt.Sprint("u", i), fmt.Sprint("a", i), fmt.Sprint("t", i)
			call := fmt.Sprint("c", i)
			ls = append(ls, userEntry(u, prev, "q"), toolCallEntry(c, u, call), toolResultEntry(r, c, call, strings.Repeat("o", 1000), false))
			prev = r
		}
		for i := 0; len(ls) < n; i++ {
			ls = append(ls, assistantEntry(fmt.Sprint("x", i), prev, "x"))
			prev = fmt.Sprint("x", i)
		}
		data := lines(ls...)
		b.Run(strconv.Itoa(len(ls))+"lines", func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			for b.Loop() {
				NewAdapter().Feed(data)
			}
		})
	}
}
