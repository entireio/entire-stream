package claude

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const (
	newID    = "11111111-1111-4111-8111-111111111111"
	givenID  = "22222222-2222-4222-8222-222222222222"
	latestID = "33333333-3333-4333-8333-333333333333"
	printArg = "-p"
	promptX  = "x"

	continueOption = "--continue"
	forkOption     = "--fork-session"
	pickerRefusal  = "session picker"
	badID          = "abc"
)

// chooseSession reads claude's options as claude does: attached and
// separate values, combined short options, other options' values (which
// may look like options) and arguments after "--".
func TestChooseSession(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		args    []string
		id      string
		want    []string // nil: unchanged
		refused string   // a part of the refusal
	}{
		{args: nil, id: newID, want: []string{sessionIDOption, newID}},
		{args: []string{printArg, "hi"}, id: newID, want: []string{sessionIDOption, newID, printArg, "hi"}},
		{args: []string{sessionIDOption, givenID, printArg, promptX}, id: givenID},
		{args: []string{"--session-id=" + givenID}, id: givenID},
		{args: []string{sessionIDOption, "not-a-uuid"}, refused: "not a UUID"},
		{args: []string{resumeOption, givenID, printArg, promptX}, id: givenID},
		{args: []string{"-r", givenID}, id: givenID},
		{args: []string{"--resume=" + givenID}, id: givenID},
		{args: []string{"-r" + givenID}, id: givenID},
		{args: []string{"-pr", givenID}, id: givenID},
		{args: []string{continueOption, printArg, promptX}, id: latestID, want: []string{resumeOption, latestID, printArg, promptX}},
		{args: []string{"-c"}, id: latestID, want: []string{resumeOption, latestID}},
		// -c in a group: --resume <id> goes before the rest of the group,
		// whose last option may take the next argument as its value.
		{args: []string{"-pc", promptX}, id: latestID, want: []string{resumeOption, latestID, printArg, promptX}},
		{args: []string{"-cp", promptX}, id: latestID, want: []string{resumeOption, latestID, printArg, promptX}},
		{args: []string{"-cn", "myname", printArg, promptX}, id: latestID, want: []string{resumeOption, latestID, "-n", "myname", printArg, promptX}},
		{args: []string{"-cd", "api"}, id: latestID, want: []string{resumeOption, latestID, "-d", "api"}},
		{args: []string{"-cnfoo"}, id: latestID, want: []string{resumeOption, latestID, "-nfoo"}},
		{args: []string{"--allowedTools", "Bash", "Read", "-c"}, id: latestID, want: []string{"--allowedTools", "Bash", "Read", resumeOption, latestID}},
		{args: []string{forkOption, continueOption, sessionIDOption, givenID}, id: givenID},
		// Values of other options are not options.
		{args: []string{"--append-system-prompt", resumeOption, printArg, promptX}, id: newID, want: []string{sessionIDOption, newID, "--append-system-prompt", resumeOption, printArg, promptX}},
		{args: []string{"--model", "-c"}, id: newID, want: []string{sessionIDOption, newID, "--model", "-c"}},
		{args: []string{"-nc"}, id: newID, want: []string{sessionIDOption, newID, "-nc"}},
		{args: []string{"--", resumeOption}, id: newID, want: []string{sessionIDOption, newID, "--", resumeOption}},
		// The picker and an unknown new ID are refused.
		{args: []string{resumeOption}, refused: pickerRefusal},
		{args: []string{"-r", printArg, promptX}, refused: pickerRefusal},
		{args: []string{"--resume="}, refused: pickerRefusal},
		{args: []string{resumeOption, "my old chat"}, refused: "not a session ID"},
		{args: []string{forkOption, resumeOption, givenID}, refused: forkOption},
		{args: []string{resumeOption, givenID, "-c"}, refused: "not both"},
	} {
		id, got, _, err := chooseSession(tt.args, func() (string, error) { return latestID, nil }, func() (string, error) { return newID, nil })
		if tt.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tt.refused) {
				t.Errorf("%q: err = %v, want a refusal with %q", tt.args, err, tt.refused)
			}
			continue
		}
		want := tt.want
		if want == nil {
			want = tt.args
		}
		if err != nil || id != tt.id || !slices.Equal(got, want) {
			t.Errorf("%q: %q %q %v, want %q %q", tt.args, id, got, err, tt.id, want)
		}
	}
	_, _, _, err := chooseSession([]string{"-c"}, func() (string, error) { return "", errors.New("none here") }, nil)
	if err == nil || !strings.Contains(err.Error(), "none here") {
		t.Fatalf("--continue without a session: %v", err)
	}
}

// With a fake claude: claude runs with the session's ID, and that session
// is streamed and closed; a refusal runs no claude and writes no state.
func TestClaudeLaunchesTheChosenSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	for _, tt := range []struct {
		name     string
		args     []string
		previous string // a session already in the checkout root's store
		want     func(args []string) (id string, ok bool)
	}{
		{name: "new", args: []string{printArg, promptX}, want: func(a []string) (string, bool) {
			return a[1], len(a) == 4 && a[0] == sessionIDOption && uuid.MatchString(a[1]) && a[2] == printArg
		}},
		{name: "session-id", args: []string{sessionIDOption, givenID, printArg, promptX}, want: func(a []string) (string, bool) {
			return givenID, slices.Equal(a, []string{sessionIDOption, givenID, printArg, promptX})
		}},
		{name: "resume", args: []string{"--resume=" + givenID}, previous: givenID, want: func(a []string) (string, bool) {
			return givenID, slices.Equal(a, []string{"--resume=" + givenID})
		}},
		{name: "continue", args: []string{"-c", printArg, promptX}, previous: latestID, want: func(a []string) (string, bool) {
			return latestID, slices.Equal(a, []string{resumeOption, latestID, printArg, promptX})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in, api := streamtest.NewIngest(t)
			r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" >> "$TRANSCRIPT"`+"\n")
			if tt.previous != "" {
				store := filepath.Join(r.Home, "projects", streamtest.ClaudeProjectDir(repo))
				if err := os.MkdirAll(store, 0o700); err != nil {
					t.Fatal(err)
				}
				line := strings.Replace(streamtest.ClaudeUserLine, `"cwd":"/repo"`, `"cwd":"`+repo+`"`, 1) // it ran in the checkout
				if err := os.WriteFile(filepath.Join(store, tt.previous+".jsonl"), []byte(line), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var term streamtest.SyncBuffer
			err := Run(t.Context(), append(r.Args, append([]string{"--"}, tt.args...)...), strings.NewReader(""), &term, &term)
			got := r.AgentArgs(t)
			id, ok := tt.want(got)
			if !ok {
				t.Fatalf("claude ran with %q (err %v)\n%s", got, err, term.String())
			}
			if err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if kinds := in.Stored(id); len(kinds) < 2 || kinds[0] != streamtest.KindOpen || kinds[len(kinds)-1] != streamtest.KindClose {
				t.Fatalf("session %s stored %v, want it opened and closed (sessions %v)\n%s", id, kinds, in.IDs(), term.String())
			}
			streamtest.NoClaudeWrites(t, repo, r.Home, filepath.Join(r.Home, "projects", streamtest.ClaudeProjectDir(repo), id+".jsonl"))
		})
	}
}

// The picker, an ID-less fork, --continue with no session and an invalid
// --session-id are refused before claude runs, and nothing is written.
func TestClaudeRefusesAnUnknownSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	for _, tt := range []struct {
		name, want string
		args       []string
	}{
		{name: "picker", args: []string{resumeOption}, want: pickerRefusal},
		{name: "picker search", args: []string{"-r", "old chat"}, want: "not a session ID"},
		{name: "fork", args: []string{resumeOption, givenID, forkOption}, want: "--session-id <uuid>"},
		{name: "continue nothing", args: []string{continueOption}, want: "no Claude session to continue"},
		{name: "invalid session-id", args: []string{sessionIDOption, badID}, want: "not a UUID"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := streamtest.WritingClaude(t, dir, "http://127.0.0.1:1", "")
			var stderr bytes.Buffer
			err := Run(t.Context(), append(r.Args, append([]string{"--"}, tt.args...)...), strings.NewReader(""), &stderr, &stderr)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := r.AgentArgs(t); got != nil {
				t.Errorf("claude ran with %q", got)
			}
			if _, err := os.Stat(filepath.Join(dir, agentrun.StateDir)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a refusal created %s: %v", agentrun.StateDir, err)
			}
		})
	}
}
