package acpdebug

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTailReplaysThenStreams(t *testing.T) {
	tl := newTail()
	tl.add(logLine{Seq: 1, Text: "a"})
	tl.add(logLine{Seq: 2, Text: "b"})
	replay, sub := tl.subscribe()
	defer tl.unsubscribe(sub)
	if len(replay) != 2 || replay[0].Text != "a" || replay[1].Text != "b" {
		t.Fatalf("replay = %+v", replay)
	}
	tl.add(logLine{Seq: 3, Text: "c"})
	select {
	case l := <-sub.ch:
		if l.Text != "c" {
			t.Errorf("live = %+v", l)
		}
	case <-time.After(time.Second):
		t.Fatal("no live line")
	}
}

func TestTailIsBounded(t *testing.T) {
	defer func(n, b int) { tailLines, tailBytes = n, b }(tailLines, tailBytes)
	tailLines, tailBytes = 3, 1<<20
	tl := newTail()
	for i := 1; i <= 5; i++ {
		tl.add(logLine{Seq: i, Text: fmt.Sprint(i)})
	}
	replay, sub := tl.subscribe()
	tl.unsubscribe(sub)
	if len(replay) != 3 || replay[0].Text != "3" || replay[2].Text != "5" {
		t.Fatalf("replay = %+v, want 3..5", replay)
	}

	tailLines, tailBytes = 100, 10
	tl = newTail()
	tl.add(logLine{Text: "12345"})
	tl.add(logLine{Text: "67890"})
	tl.add(logLine{Text: "abc"})
	replay, sub = tl.subscribe()
	tl.unsubscribe(sub)
	if len(replay) != 2 || replay[0].Text != "67890" {
		t.Fatalf("byte-bounded replay = %+v", replay)
	}
}

// Every line is delivered exactly once, in the replay or live, even when
// lines are added while subscribing.
func TestTailExactlyOnceUnderRace(t *testing.T) {
	tl := newTail()
	const n = 500
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i++ {
			tl.add(logLine{Seq: i})
		}
	}()
	replay, sub := tl.subscribe()
	defer tl.unsubscribe(sub)
	seen := map[int]int{}
	for _, l := range replay {
		seen[l.Seq]++
	}
	wg.Wait()
	for len(seen) < n {
		select {
		case l := <-sub.ch:
			seen[l.Seq]++
		case <-time.After(time.Second):
			t.Fatalf("got %d of %d lines", len(seen), n)
		}
	}
	for seq, c := range seen {
		if c != 1 {
			t.Errorf("#%d delivered %d times", seq, c)
		}
	}
}

func TestTailSlowSubscriberCountsDrops(t *testing.T) {
	defer func(n int) { tailSubBuffer = n }(tailSubBuffer)
	tailSubBuffer = 2
	tl := newTail()
	_, sub := tl.subscribe()
	defer tl.unsubscribe(sub)
	for i := 0; i < 5; i++ {
		tl.add(logLine{Seq: i})
	}
	if d := tl.takeDropped(sub); d != 3 {
		t.Errorf("dropped = %d, want 3", d)
	}
	if d := tl.takeDropped(sub); d != 0 {
		t.Errorf("dropped after take = %d, want 0", d)
	}
}

// The logger feeds the tail with the same text the terminal shows: the
// --compact part as Text and the message body separately.
func TestLoggerFeedsTail(t *testing.T) {
	var out strings.Builder
	l := &logger{out: &out, tail: newTail()}
	l.log(entry{Time: time.Now(), Dir: dirIn, HTTP: "POST", Session: "s1", Note: "hello",
		Msg: json.RawMessage(`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s1"}}`)})
	replay, sub := l.tail.subscribe()
	l.tail.unsubscribe(sub)
	if len(replay) != 1 {
		t.Fatalf("replay = %+v", replay)
	}
	got := replay[0]
	if got.Seq != 1 || got.Session != "s1" {
		t.Errorf("line = %+v", got)
	}
	if !strings.Contains(got.Text, "notification session/cancel") || !strings.Contains(got.Text, "hello") || strings.Contains(got.Text, `"jsonrpc"`) {
		t.Errorf("text = %q", got.Text)
	}
	if !strings.Contains(got.Body, `"jsonrpc": "2.0"`) {
		t.Errorf("body = %q", got.Body)
	}
	if out.String() != got.Text+got.Body {
		t.Errorf("terminal %q != text+body %q", out.String(), got.Text+got.Body)
	}
}

func TestLogEndpointStreams(t *testing.T) {
	h := newLiveHarness(t)
	h.initialize() // logs at least one entry before the log view opens
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(h.debugURL, "/live")+"/log", nil)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	lines := make(chan logLine, 64)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			if d, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				var l logLine
				if json.Unmarshal([]byte(d), &l) == nil {
					lines <- l
				}
			}
		}
		close(lines)
	}()
	waitFor := func(substr string) {
		t.Helper()
		for {
			select {
			case l, ok := <-lines:
				if !ok {
					t.Fatalf("stream ended before %q", substr)
				}
				if strings.Contains(l.Text, substr) {
					return
				}
			case <-ctx.Done():
				t.Fatalf("no line containing %q", substr)
			}
		}
	}
	waitFor("opened by") // replayed: the initialize entry
	h.srv.log.log(entry{Time: time.Now(), Dir: dirIn, HTTP: "-", Note: "live-marker"})
	waitFor("live-marker")
}

func TestLogEndpointEndsOnClose(t *testing.T) {
	h := newLiveHarness(t)
	resp, err := h.client.Get(strings.TrimSuffix(h.debugURL, "/live") + "/log")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	done := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
		}
		close(done)
	}()
	h.srv.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("log stream did not end on Close")
	}
}
