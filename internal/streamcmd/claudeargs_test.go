package streamcmd

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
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

// With a fake claude: claude runs with the session's ID, and that session
// is streamed and closed; a refusal runs no claude and writes no state.
func TestClaudeLaunchesTheChosenSession(t *testing.T) {
	dir := checkout(t)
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
			in, api := newIngest(t)
			r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" >> "$TRANSCRIPT"`+"\n")
			if tt.previous != "" {
				store := filepath.Join(r.home, "projects", encode(repo))
				if err := os.MkdirAll(store, 0o700); err != nil {
					t.Fatal(err)
				}
				line := strings.Replace(userLine, `"cwd":"/repo"`, `"cwd":"`+repo+`"`, 1) // it ran in the checkout
				if err := os.WriteFile(filepath.Join(store, tt.previous+".jsonl"), []byte(line), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var term syncBuffer
			err := Run(t.Context(), append(r.args, append([]string{"--"}, tt.args...)...), strings.NewReader(""), &term, &term)
			got := r.agentArgs(t)
			id, ok := tt.want(got)
			if !ok {
				t.Fatalf("claude ran with %q (err %v)\n%s", got, err, term.String())
			}
			if err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if kinds := in.stored(id); len(kinds) < 2 || kinds[0] != kindOpen || kinds[len(kinds)-1] != kindClose {
				t.Fatalf("session %s stored %v, want it opened and closed (sessions %v)\n%s", id, kinds, in.ids(), term.String())
			}
			noClaudeWrites(t, repo, r.home, filepath.Join(r.home, "projects", encode(repo), id+".jsonl"))
		})
	}
}

// The picker, an ID-less fork, --continue with no session and an invalid
// --session-id are refused before claude runs, and nothing is written.
func TestClaudeRefusesAnUnknownSession(t *testing.T) {
	dir := checkout(t)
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
			r := writingClaude(t, dir, "http://127.0.0.1:1", "")
			var stderr bytes.Buffer
			err := Run(t.Context(), append(r.args, append([]string{"--"}, tt.args...)...), strings.NewReader(""), &stderr, &stderr)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := r.agentArgs(t); got != nil {
				t.Errorf("claude ran with %q", got)
			}
			if _, err := os.Stat(filepath.Join(dir, stateDir)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a refusal created %s: %v", stateDir, err)
			}
		})
	}
}

// encode is Claude's project store name of a launch folder.
func encode(dir string) string { return regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(dir, "-") }
