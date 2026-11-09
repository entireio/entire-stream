package cursor

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

const (
	cursorPicker   = "picker"
	cursorModel    = "--model"
	cursorResume   = "resume"
	cursorPrint    = "--print"
	cursorWorktree = "--worktree"
	cursorPersist  = "persist"
	cursorGoOn     = "go on"
	cursorFixIt    = "fix it"
	cursorLogin    = "login"
	// cursorSubcommand is in the refusal of a cursor-agent subcommand.
	cursorSubcommand = "subcommand"
	cursorID         = "11111111-1111-4111-8111-111111111111"
	cursorNewID      = "22222222-2222-4222-8222-222222222222"
	cursorLatest     = "33333333-3333-4333-8333-333333333333"
	cursorUpperID    = "ABCDEFAB-1111-4111-8111-111111111111"
	cursorLowerID    = "abcdefab-1111-4111-8111-111111111111"
)

// chooseCursorSession reads cursor-agent's arguments as its parser does and
// launches the session they name, by an ID known before launch.
func TestChooseCursorSession(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		args []string
		want []string // cursor-agent's arguments
		got  string   // what the resolver was asked: "new <id>", "resume <id>", "latest"
	}{
		{"new", nil, []string{cursorNewSessionOption, cursorNewID}, "new " + cursorNewID},
		{"new with a prompt and options", []string{cursorModel, "gpt-5", "-f", cursorFixIt},
			[]string{cursorNewSessionOption, cursorNewID, cursorModel, "gpt-5", "-f", cursorFixIt}, "new " + cursorNewID},
		{"agent subcommand", []string{"agent", cursorFixIt}, []string{cursorNewSessionOption, cursorNewID, "agent", cursorFixIt}, "new " + cursorNewID},
		{"a given new ID", []string{cursorNewSessionOption, cursorID}, []string{cursorNewSessionOption, cursorID}, "new " + cursorID},
		{"a given new ID, joined", []string{cursorNewSessionOption + "=" + cursorID}, []string{cursorNewSessionOption + "=" + cursorID}, "new " + cursorID},
		{"resume", []string{cursorResumeOption, cursorID, cursorGoOn}, []string{cursorResumeOption, cursorID, cursorGoOn}, "resume " + cursorID},
		{"resume=", []string{cursorResumeOption + "=" + cursorID}, []string{cursorResumeOption + "=" + cursorID}, "resume " + cursorID},
		{"the last resume wins", []string{cursorResumeOption, "x", cursorResumeOption, cursorID}, []string{cursorResumeOption, "x", cursorResumeOption, cursorID}, "resume " + cursorID},
		// IDs in upper case are given to cursor-agent, and streamed, in
		// lower case, as Cursor names the session's files.
		{"an upper-case new ID", []string{cursorNewSessionOption, cursorUpperID}, []string{cursorNewSessionOption, cursorLowerID}, "new " + cursorLowerID},
		{"an upper-case new ID, joined", []string{cursorNewSessionOption + "=" + cursorUpperID}, []string{cursorNewSessionOption + "=" + cursorLowerID}, "new " + cursorLowerID},
		{"an upper-case resume", []string{cursorResumeOption, cursorUpperID, cursorGoOn}, []string{cursorResumeOption, cursorLowerID, cursorGoOn}, "resume " + cursorLowerID},
		{"an upper-case resume=", []string{cursorResumeOption + "=" + cursorUpperID}, []string{cursorResumeOption + "=" + cursorLowerID}, "resume " + cursorLowerID},
		{"continue", []string{cursorModel, "m", cursorContinueOption, cursorGoOn}, []string{cursorResumeOption, cursorLatest, cursorModel, "m", cursorGoOn}, "latest"},
		{"resume subcommand", []string{cursorModel, "m", cursorResume}, []string{cursorResumeOption, cursorLatest, cursorModel, "m"}, "latest"},
		// -c is the deprecated --cloud, refused below; a value that looks like
		// an option is still a value.
		{"--continue as a value", []string{cursorModel, cursorContinueOption}, []string{cursorNewSessionOption, cursorNewID, cursorModel, cursorContinueOption}, "new " + cursorNewID},
		{"a value joined to -H", []string{"-Hx: --print"}, []string{cursorNewSessionOption, cursorNewID, "-Hx: --print"}, "new " + cursorNewID},
		{"after --, a prompt", []string{"--", cursorPrint}, []string{cursorNewSessionOption, cursorNewID, "--", cursorPrint}, "new " + cursorNewID},
		{"a subcommand name later is a prompt", []string{"fix", cursorLogin}, []string{cursorNewSessionOption, cursorNewID, "fix", cursorLogin}, "new " + cursorNewID},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var asked []string
			r := cursorResolver{
				newSession: func(id string) error { asked = append(asked, "new "+id); return nil },
				resume:     func(id string) error { asked = append(asked, "resume "+id); return nil },
				latest:     func() (string, error) { asked = append(asked, "latest"); return cursorLatest, nil },
			}
			got, err := chooseCursorSession(tt.args, r, func() (string, error) { return cursorNewID, nil })
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("cursor-agent %q, want %q", got, tt.want)
			}
			if !slices.Equal(asked, []string{tt.got}) {
				t.Errorf("asked %q, want %q", asked, tt.got)
			}
		})
	}
}

// What has no session ID before launch, isn't an interactive local session
// in the default folders, or runs no session is refused before
// cursor-agent runs.
func TestChooseCursorSessionRefuses(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		args []string
		want string
	}{
		{[]string{"ls"}, cursorPicker},
		{[]string{cursorResumeOption}, cursorPicker},
		{[]string{cursorResumeOption, cursorModel, "m"}, cursorPicker},
		{[]string{cursorResumeOption + "="}, cursorPicker},
		{[]string{cursorResumeOption, "-2"}, "by its age"},
		{[]string{cursorResumeOption + "=-1"}, "by its age"},
		{[]string{"-p", "hi"}, cursorPrint},
		{[]string{"-fp", "hi"}, cursorPrint},
		{[]string{"--output-format", "text"}, "--output-format"},
		{[]string{"--stream-partial-output"}, "--stream-partial-output"},
		{[]string{"--workspace", "/x"}, "--workspace"},
		{[]string{"-w"}, cursorWorktree},
		{[]string{"-wname"}, cursorWorktree},
		{[]string{"--worktree=name"}, cursorWorktree},
		{[]string{"--worktree-base", "main"}, "--worktree-base"},
		{[]string{"--data-dir", "/x"}, "--data-dir"},
		{[]string{"-c"}, "--cloud"},
		{[]string{"-b", "hi"}, "--background"},
		{[]string{cursorPersist}, cursorSubcommand},
		{[]string{"worker"}, cursorSubcommand},
		{[]string{cursorModel, "m", cursorLogin}, cursorSubcommand},
		{[]string{"whoami"}, cursorSubcommand},
		{[]string{"-v"}, "runs no session"},
		{[]string{"--list-models"}, "runs no session"},
		{[]string{cursorResume, "now"}, "takes no prompt"},
		{[]string{cursorNewSessionOption, cursorID, cursorContinueOption}, "cannot be combined"},
		{[]string{cursorNewSessionOption, cursorID, cursorResume}, "cannot be combined"},
		{[]string{cursorResumeOption, cursorID, cursorContinueOption}, "not both"},
	} {
		r := cursorResolver{
			newSession: func(string) error { return errors.New("asked for a new session") },
			resume:     func(string) error { return errors.New("asked to resume") },
			latest:     func() (string, error) { return "", errors.New("asked for the latest") },
		}
		_, err := chooseCursorSession(tt.args, r, func() (string, error) { return cursorNewID, nil })
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("cursor-agent %q: err = %v, want %q", tt.args, err, tt.want)
		}
	}
}
