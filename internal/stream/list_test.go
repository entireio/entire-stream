package stream

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// list prints the checkout's sessions newest first, as claude:<id>
// references that attach accepts, with their folder, last write, size and
// stream; it writes nothing and needs no login.
func TestListPrintsReferencesAttachAccepts(t *testing.T) {
	e := newAttachEnv(t)
	sub := filepath.Join(e.repo, "sub")
	const (
		oldID  = "77777777-7777-4777-8777-777777777777"
		farID  = "88888888-8888-4888-8888-888888888888"
		listed = "list"
	)
	now := time.Now()
	for _, s := range []struct {
		dir, id string
		age     time.Duration
	}{{e.repo, oldID, time.Hour}, {sub, attachedID, time.Minute}, {"/elsewhere", farID, 0}} {
		path := e.transcript(s.dir, s.id)
		streamtest.AppendTo(t, path, streamtest.ClaudeLine(s.dir, s.id, 1))
		if err := os.Chtimes(path, now.Add(-s.age), now.Add(-s.age)); err != nil {
			t.Fatal(err)
		}
	}
	list := func() string {
		var out, errout bytes.Buffer
		if err := Run(t.Context(), []string{listed}, strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("list: %v\n%s", err, errout.String())
		}
		return out.String()
	}
	out := list()
	if _, err := os.Stat(filepath.Join(e.repo, ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("list wrote .entire: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("list printed\n%s\nwant the checkout's two sessions", out)
	}
	for i, want := range []struct{ id, dir string }{{attachedID, "sub"}, {oldID, "."}} {
		f := strings.Fields(lines[i])
		if len(f) != 6 || f[0] != "claude:"+want.id || f[1] != want.dir || f[5] != "B" {
			t.Fatalf("line %d = %q, want claude:%s in %s with its size", i, lines[i], want.id, want.dir)
		}
		if wantTime := now.Add(-time.Minute).Local().Format("2006-01-02"); i == 0 && f[2] != wantTime {
			t.Errorf("line %d's date %q, want %q", i, f[2], wantTime)
		}
	}

	// Its first reference attaches, shows as streaming now while attached,
	// and then as its stream open.
	stop := e.attach(t, strings.Fields(lines[0])[0])
	streamtest.WaitFor(t, "the attached session", func() bool { return len(e.in.Stored(attachedID)) == 2 })
	if out := list(); !strings.Contains(strings.Split(out, "\n")[0], fmt.Sprintf("streaming now (pid %d)", os.Getpid())) {
		t.Errorf("list while attached:\n%s\nwant the first marked streaming now", out)
	}
	if stderr, err := stop(); err != nil {
		t.Fatalf("attach %s: %v\n%s", strings.Fields(lines[0])[0], err, stderr)
	}
	if out := list(); !strings.Contains(strings.Split(out, "\n")[0], "stream open") || strings.Contains(strings.Split(out, "\n")[1], "stream") {
		t.Fatalf("list after attach:\n%s\nwant only the first marked stream open", out)
	}
}

// With no session, list says so.
func TestListEmpty(t *testing.T) {
	dir := streamtest.Checkout(t)
	t.Setenv(streamtest.ClaudeHomeEnv, filepath.Join(t.TempDir(), "none"))
	t.Setenv(streamtest.PiHomeEnv, filepath.Join(t.TempDir(), "none"))
	t.Setenv(streamtest.DroidHomeEnv, filepath.Join(t.TempDir(), "none"))
	streamtest.CursorEnv(t)
	t.Chdir(dir)
	var out bytes.Buffer
	if err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &out, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(out.String(), "no Claude, Pi, Droid or Cursor sessions in this checkout") {
		t.Fatalf("list = %q", out.String())
	}
}

// list shows Claude and Pi sessions together, newest first.
func TestListBothAgents(t *testing.T) {
	e := newAttachEnv(t)
	now := time.Now()
	claudeFile := e.transcript(e.repo, attachedID)
	streamtest.AppendTo(t, claudeFile, streamtest.ClaudeLine(e.repo, attachedID, 1))
	piFile := streamtest.WritePiSession(t, e.piHome, e.repo)
	for file, age := range map[string]time.Duration{claudeFile: time.Hour, piFile: time.Minute} {
		if err := os.Chtimes(file, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 || strings.Fields(lines[0])[0] != "pi:"+streamtest.FakePiID || strings.Fields(lines[1])[0] != "claude:"+attachedID {
		t.Fatalf("list printed\n%s\nwant pi:%s, then claude:%s\n%s", out.String(), streamtest.FakePiID, attachedID, errout.String())
	}
}

// The list flags the parse tests name.
const (
	contextFlagArg = "--context"
	jsonFlagArg    = "--json"
)

// The list flags come before or after the paths; -- ends them, unless
// it is --context's value.
func TestParseInterleaved(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		args, paths []string
		context     string
		json        bool
	}{
		{[]string{"--live", "--touching", "notes.txt", contextFlagArg, "ctx-a"}, []string{"notes.txt"}, "ctx-a", false},
		{[]string{"a", jsonFlagArg, "b", "--context=c", "d"}, []string{"a", "b", "d"}, "c", true},
		{[]string{"a", "--", jsonFlagArg, "-"}, []string{"a", jsonFlagArg, "-"}, "", false},
		{[]string{"-", "a"}, []string{"-", "a"}, "", false},
		// -- as --context's value doesn't end the flags.
		{[]string{"a", contextFlagArg, "--", jsonFlagArg, "b"}, []string{"a", "b"}, "--", true},
		{[]string{"a", jsonFlagArg, "--", contextFlagArg}, []string{"a", contextFlagArg}, "", true},
	} {
		var o listOptions
		flags := listFlags(&o, io.Discard)
		paths, err := parseInterleaved(flags, c.args)
		if err != nil || !slices.Equal(paths, c.paths) || o.Context != c.context || o.JSON != c.json {
			t.Errorf("%q: paths %q, context %q, json %v, %v", c.args, paths, o.Context, o.JSON, err)
		}
	}
}
