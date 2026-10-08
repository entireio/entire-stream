package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func serve(t *testing.T, h http.Handler, timeout time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hs := newHTTPServer(h, timeout)
	go hs.Serve(ln)
	t.Cleanup(func() { hs.Close() })
	return ln.Addr().String()
}

// An SSE stream over h2c outlives the header timeout: the deadline Go keeps
// for the whole h2c connection is cleared once it is active.
func TestH2CStreamOutlivesHeaderTimeout(t *testing.T) {
	const timeout = 300 * time.Millisecond
	addr := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < 6; i++ {
			fmt.Fprintf(w, "data: %d\n\n", i)
			w.(http.Flusher).Flush()
			time.Sleep(timeout / 2)
		}
	}), timeout)
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: &http.Transport{Protocols: p}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.Proto != "HTTP/2.0" {
		t.Fatalf("proto %s", resp.Proto)
	}
	n := 0
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "data: ") {
			n++
		}
	}
	if n != 6 {
		t.Errorf("got %d events, want 6 (err %v): the stream died early", n, sc.Err())
	}
}

// A client that never finishes its HTTP/1.1 headers is cut off.
func TestSlowHeadersAreCutOff(t *testing.T) {
	const timeout = 300 * time.Millisecond
	addr := serve(t, http.NotFoundHandler(), timeout)
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n") // never ends the headers
	start := time.Now()
	c.SetReadDeadline(time.Now().Add(10 * timeout))
	_, err = c.Read(make([]byte, 64))
	if err == nil || time.Since(start) > 5*timeout {
		t.Errorf("connection not cut off after %v (err %v)", time.Since(start), err)
	}
}

// The JSONL file holds full message bodies (secrets included), so only its
// owner may read it, also when it already existed with wider permissions.
func TestJSONLFileIsPrivate(t *testing.T) {
	dir := t.TempDir()
	for _, existing := range []bool{false, true} {
		path := filepath.Join(dir, fmt.Sprintf("out-%v.jsonl", existing))
		if existing {
			if err := os.WriteFile(path, []byte("old\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		f, err := openJSONL(path)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if perm := st.Mode().Perm(); perm != 0o600 {
			t.Errorf("existing=%v: mode %o, want 600", existing, perm)
		}
		if st.Size() != 0 {
			t.Errorf("existing=%v: not truncated (%d bytes)", existing, st.Size())
		}
	}
}
