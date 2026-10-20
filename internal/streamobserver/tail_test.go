package streamobserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestTailSafetyAndOffsets(t *testing.T) {
	t.Parallel()
	const (
		deliveryFailure = "delivery failure"
		oversize        = "oversize"
		partial         = "partial"
		symlink         = "symlink"
	)
	for _, scenario := range []string{partial, "truncated", "replaced", symlink, oversize, deliveryFailure} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			dir := store.dir
			path := filepath.Join(dir, testTranscriptName)
			record := "{\"type\":\"assistant\",\"message\":{\"content\":\"hi\"}}\n"
			writeTest(t, path, record)
			var mu sync.Mutex
			var bodies []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				bodies = append(bodies, string(body))
				mu.Unlock()
				if scenario == deliveryFailure {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusAccepted)
			}))
			defer srv.Close()
			out := &sink{url: srv.URL, conn: "c", client: srv.Client()}
			watch := &watched{id: "s", name: testTranscriptName, store: store, decode: decodeLine}
			if scenario == partial {
				writeTest(t, path, strings.TrimSuffix(record, "\n"))
			}
			skipped := 0
			watch.skip = func(context.Context) error { skipped++; return nil }
			if scenario == oversize {
				// Over the limit, then still unfinished: skipped across reads.
				writeTest(t, path, strings.Repeat("x", 2*maxLineBytes))
			}
			if scenario == symlink {
				target := filepath.Join(dir, "target")
				if err := os.Rename(path, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("target", path); err != nil {
					t.Skipf("symlinks unavailable: %v", err)
				}
			}
			_, err := watch.readChanges(t.Context(), out)
			switch scenario {
			case oversize:
				for range 3 {
					if _, err := watch.readChanges(t.Context(), out); err != nil {
						t.Fatal(err)
					}
				}
				appendTest(t, path, "x\n"+record)
				for range 2 {
					if _, err := watch.readChanges(t.Context(), out); err != nil {
						t.Fatal(err)
					}
				}
				mu.Lock()
				defer mu.Unlock()
				if skipped != 1 || len(bodies) != 1 || watch.offset != int64(2*maxLineBytes+2+len(record)) {
					t.Fatalf("skipped %d, offset %d, updates %v", skipped, watch.offset, bodies)
				}
			case symlink, deliveryFailure:
				if err == nil {
					t.Fatal("expected refusal")
				}
				if watch.offset != 0 {
					t.Fatal("offset advanced despite failure")
				}
			case partial:
				if err != nil || watch.offset != 0 {
					t.Fatalf("partial advanced: %d, %v", watch.offset, err)
				}
				writeTest(t, path, record)
				if _, err := watch.readChanges(t.Context(), out); err != nil {
					t.Fatal(err)
				}
				if _, err := watch.readChanges(t.Context(), out); err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				defer mu.Unlock()
				if len(bodies) != 1 {
					t.Fatalf("want exactly one update; got %v", bodies)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
				if scenario == "truncated" {
					writeTest(t, path, "")
				} else {
					if err := os.Rename(path, path+".old"); err != nil {
						t.Fatal(err)
					}
					writeTest(t, path, record)
				}
				if _, err := watch.readChanges(t.Context(), out); err == nil {
					t.Fatal("silently replayed changed transcript")
				}
			}
		})
	}
}
