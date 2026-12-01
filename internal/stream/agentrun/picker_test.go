//nolint:goconst // test values
package agentrun

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"
)

var pickerHosts = []HostEntry{
	{Session: "s-new", Program: "claude", Checkout: "/home/dev/widgets", Terminals: 1},
	{Session: "s-old", Program: "claude", Checkout: "/home/dev/other"},
}

func pickerNow() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) }

func init() { //nolint:gochecknoinits // the fixtures' start times, from one clock
	pickerHosts[0].Started = pickerNow().Add(-time.Minute)
	pickerHosts[1].Started = pickerNow().Add(-2 * time.Hour)
}

// Without a terminal, entire stream lists the running sessions with how
// to reattach, and picks none.
func TestPickerListsHosts(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	listed, err := pick(t.Context(), pickerHosts, pickerNow(), strings.NewReader(""), &out, false, func(context.Context, HostEntry) error {
		t.Fatal("attached without a terminal")
		return nil
	})
	want := "Running console sessions on this machine:\n" +
		"  1) claude:s-new  /home/dev/widgets  started 1m ago  1 terminal\n" +
		"  2) claude:s-old  /home/dev/other    started 2h ago  detached\n" +
		"Reattach: entire stream claude:<session-id>\n"
	if err != nil || !listed || out.String() != want {
		t.Fatalf("pick = %v, %v; printed\n%s\nwant\n%s", listed, err, out.String(), want)
	}
}

// With a terminal, a number attaches to that session; nothing quits.
func TestPickerAttachesTheChosenOne(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"2\n": "s-old", "\n": ""} {
		var got string
		var out bytes.Buffer
		listed, err := pick(t.Context(), pickerHosts, pickerNow(), strings.NewReader(in), &out, true, func(_ context.Context, e HostEntry) error {
			got = e.Session
			return nil
		})
		if err != nil || !listed || got != want || !strings.HasSuffix(out.String(), "Attach which? [1-2] ") {
			t.Fatalf("input %q: listed %v, attached %q, %v; printed\n%s", in, listed, got, err, out.String())
		}
	}
}

// The choice is read without reading past it: what follows is the
// attached terminal's input.
func TestPickerLeavesTheRestOfTheInput(t *testing.T) {
	t.Parallel()
	in := strings.NewReader("1\nhello\n")
	var rest string
	if _, err := pick(t.Context(), pickerHosts, pickerNow(), in, io.Discard, true, func(context.Context, HostEntry) error {
		data, err := io.ReadAll(in)
		rest = string(data)
		return err
	}); err != nil || rest != "hello\n" {
		t.Fatalf("the attached terminal read %q (%v), want hello", rest, err)
	}
}
