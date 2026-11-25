//go:build unix

package opencode

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// A Ctrl-C at the terminal reaches every process of its foreground group.
// After opencode quits, the user may press it again while the session's last
// export runs (a Ctrl-C within agentrun.InterruptGrace is taken for one of
// those that quit opencode, and the session is still closed): that export,
// and every other opencode command the stream runs, is in a process group of
// its own, so the Ctrl-C can't kill it and lose the session's last messages.
func TestOpenCodeCommandsAreOutOfTheTerminalsReach(t *testing.T) {
	repo := t.TempDir()
	groups := filepath.Join(t.TempDir(), "groups")
	bin := filepath.Join(t.TempDir(), "opencode")
	script := "#!/bin/sh\nps -o pgid= -p $$ >> '" + groups + "'\necho 1.19.6\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	settleExecutable(t, bin)
	if err := os.Remove(groups); err != nil { // settleExecutable's run
		t.Fatal(err)
	}
	if v := DetectVersion(t.Context(), bin); v.Raw != "v1.19.6" {
		t.Fatalf("DetectVersion = %+v", v)
	}
	if _, err := run(t.Context(), Config{Repo: repo, Bin: bin}, repo, maxExport, exportArgs(true, "ses_1")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(groups)
	if err != nil {
		t.Fatal(err)
	}
	ours := syscall.Getpgrp()
	lines := strings.Fields(string(data))
	if len(lines) != 2 {
		t.Fatalf("opencode recorded %q, want its group twice (--version, export)", data)
	}
	for i, field := range lines {
		pgid, err := strconv.Atoi(field)
		if err != nil {
			t.Fatalf("group %q: %v", field, err)
		}
		if pgid == ours {
			t.Errorf("command %d ran in this process's group (%d): a terminal Ctrl-C reaches it", i, ours)
		}
	}
}
