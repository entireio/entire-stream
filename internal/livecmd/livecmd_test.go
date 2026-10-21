package livecmd

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/claude"
)

// errReader fails the test if the hook reads stdin.
type errReader struct{ t *testing.T }

func (r errReader) Read([]byte) (int, error) {
	r.t.Error("the hook read stdin")
	return 0, os.ErrClosed
}

// `entire live hook` sends a Claude hook's identity to the live stream's
// receiver and prints nothing; it ignores a value set for the ACP
// prototype's observer (path /hook) and, without ENTIRE_STREAM, doesn't read
// stdin.
func TestHookSendsOnlyToTheLiveReceiver(t *testing.T) {
	type delivery struct{ path, kind string }
	got := make(chan delivery, 4)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			Kind string `json:"kind"`
		}
		_ = json.NewDecoder(r.Body).Decode(&e) //nolint:errcheck // an empty kind fails the test
		got <- delivery{r.URL.Path, e.Kind}
		w.WriteHeader(http.StatusAccepted)
	})}
	go func() { _ = srv.Serve(ln) }() //nolint:errcheck // closed below
	defer srv.Close()
	token := strings.Repeat("a", 64)
	payload := `{"session_id":"s1","transcript_path":"/t/s1.jsonl","cwd":"/repo","hook_event_name":"UserPromptSubmit","prompt":"PRIVATE"}`
	run := func(env string, in io.Reader) {
		t.Helper()
		t.Setenv(claude.Env, env)
		var out, errout bytes.Buffer
		if err := Run(t.Context(), []string{"hook"}, in, &out, &errout, false); err != nil || out.Len()+errout.Len() != 0 {
			t.Fatalf("%q: err %v, output %q %q", env, err, out.String(), errout.String())
		}
	}

	run("http://"+ln.Addr().String()+claude.HookPath+"#"+token, strings.NewReader(payload))
	select {
	case d := <-got:
		if d.path != claude.HookPath || d.kind != "UserPromptSubmit" {
			t.Fatalf("delivered %+v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nothing delivered")
	}
	run("http://"+ln.Addr().String()+"/hook#"+token, strings.NewReader(payload))
	run("", errReader{t})
	select {
	case d := <-got:
		t.Fatalf("delivered %+v for an ACP or empty value", d)
	case <-time.After(300 * time.Millisecond):
	}
}

// `entire live hooks install|uninstall` writes and removes `entire live
// hook`.
func TestHooksInstallUninstall(t *testing.T) {
	dir := checkout(t)
	settings := filepath.Join(dir, ".claude", "settings.local.json")
	for _, verb := range []string{"install", "uninstall"} {
		var out bytes.Buffer
		if err := Run(t.Context(), []string{"hooks", verb, cwdFlag, dir}, strings.NewReader(""), &out, &out, false); err != nil {
			t.Fatalf("%s: %v (%s)", verb, err, out.String())
		}
		data, err := os.ReadFile(settings)
		if err != nil {
			t.Fatal(err)
		}
		if has := strings.Contains(string(data), `"command": "entire live hook"`); has != (verb == "install") {
			t.Fatalf("after %s: %s", verb, data)
		}
	}
	if err := Run(t.Context(), []string{"hooks", "remove"}, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}, false); err == nil {
		t.Fatal("accepted hooks remove")
	}
}

// Missing hooks fail without a terminal, are installed on yes at the
// prompt, and nothing changes on no.
func TestHooksConsent(t *testing.T) {
	for _, tc := range []struct {
		name, answer       string
		interactive, allow bool
	}{
		{name: "no terminal"},
		{name: "declined", answer: "n\n", interactive: true},
		{name: "accepted", answer: "y\n", interactive: true, allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := checkout(t)
			c, err := claude.ResolveCheckout(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			var errout bytes.Buffer
			install, err := hooksConsent(t.Context(), c, false, tc.interactive, strings.NewReader(tc.answer), &errout)
			if install != tc.allow || (err == nil) != tc.allow {
				t.Fatalf("install %v, err %v", install, err)
			}
			if !tc.interactive && !strings.Contains(err.Error(), "entire live hooks install") {
				t.Fatalf("err = %v, want what to do", err)
			}
			if tc.interactive && !strings.Contains(errout.String(), claude.HookCommand) {
				t.Fatalf("prompt = %q", errout.String())
			}
			if _, err := os.Stat(filepath.Join(dir, ".claude")); !os.IsNotExist(err) {
				t.Fatal("consent alone changed the checkout")
			}
		})
	}
}
