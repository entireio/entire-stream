package streamcmd

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

const (
	droidLatestID = "latest-id"
	droidPrompt   = "fix it"
	droidNew      = "new"
	droidPicker   = "picker"
	droidLow      = "low"
	droidPrefix   = "0d1e"
	droidFull     = droidPrefix + "-full"
)

// chooseDroidSession reads droid's arguments as Commander does and gives
// droid the session's full ID: an ID prefix is completed and --last becomes
// the newest session's ID.
func TestChooseDroidSession(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		args    []string
		want    []string // droid's arguments
		session string   // "new", or the ID resolved
		refused string   // a part of the refusal
	}{
		{args: nil, session: droidNew},
		{args: []string{droidPrompt}, session: droidNew},
		{args: []string{droidAutoOption, "high", droidPrompt}, session: droidNew},
		{args: []string{"--settings", droidResumeCmd}, session: droidNew}, // resume is --settings' value
		{args: []string{"--worktree-dir", "/w", droidPrompt}, session: droidNew},
		{args: []string{"-r", droidPrefix}, want: []string{"-r", droidFull}, session: droidFull},
		{args: []string{"--resume=" + droidPrefix, droidPrompt}, want: []string{"--resume=" + droidFull, droidPrompt}, session: droidFull},
		{args: []string{droidResumeCmd, droidPrefix, droidPrompt}, want: []string{droidResumeCmd, droidFull, droidPrompt}, session: droidFull},
		{args: []string{droidResumeOption, droidLastOption, droidPrompt}, want: []string{droidResumeOption, droidLatestID, droidPrompt}, session: droidLatestID},
		{args: []string{droidLastOption, "-r"}, want: []string{"-r", droidLatestID}, session: droidLatestID},
		{args: []string{"--resume=", droidLastOption}, want: []string{droidResumeOption, droidLatestID}, session: droidLatestID},
		{args: []string{droidResumeCmd, droidLastOption}, want: []string{droidResumeCmd, droidLatestID}, session: droidLatestID},
		{args: []string{droidResumeCmd, droidAutoOption, droidLow, droidLastOption}, want: []string{droidResumeCmd, droidLatestID, droidAutoOption, droidLow}, session: droidLatestID},

		{args: []string{"-r"}, refused: droidPicker},
		{args: []string{"-r", droidAutoOption, droidLow}, refused: droidPicker},
		{args: []string{droidResumeCmd}, refused: droidPicker},
		{args: []string{droidForkOption, droidPrefix}, refused: droidForkOption},
		{args: []string{droidResumeCmd, droidPrefix, droidForkOption}, refused: droidForkOption},
		{args: []string{droidCwdOption, "/x"}, refused: droidCwdOption},
		{args: []string{"--cwd=/x"}, refused: droidCwdOption},
		{args: []string{"-w"}, refused: droidWorktreeOption},
		{args: []string{"-wname"}, refused: droidWorktreeOption},
		{args: []string{droidWorktreeOption, "name"}, refused: droidWorktreeOption},
		{args: []string{"-rabc"}, refused: "two arguments"},
		{args: []string{"exec", droidPrompt}, refused: "droid exec"},
		{args: []string{droidAutoOption, droidLow, "daemon"}, refused: "droid daemon is a droid subcommand"},
		{args: []string{"find", "q"}, refused: "droid find is a droid subcommand"},
		{args: []string{"help"}, refused: "droid help is a droid subcommand"},
		{args: []string{"--help"}, refused: "starts no session"},
		{args: []string{"-v"}, refused: "starts no session"},
		{args: []string{"-r", "https://app.factory.ai/sessions/abc"}, refused: "session link"},
		{args: []string{droidResumeCmd, "app.factory.ai/s/abc"}, refused: "session link"},
		{args: []string{droidLastOption}, refused: "--last goes with --resume"},
		{args: []string{"-r", droidPrefix, droidLastOption}, refused: "either a session ID or --last"},
		{args: []string{droidResumeCmd, droidPrefix, "-r", "def"}, refused: "either droid resume or --resume"},
	} {
		session := ""
		r := droidResolver{
			newSession: func() error { session = droidNew; return nil },
			byID:       func(id string) (string, error) { session = id + "-full"; return session, nil },
			latest:     func() (string, error) { session = droidLatestID; return session, nil },
		}
		got, err := chooseDroidSession(tt.args, r)
		if tt.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tt.refused) {
				t.Errorf("droid %q: err = %v, want a refusal with %q", tt.args, err, tt.refused)
			}
			if session != "" {
				t.Errorf("droid %q: refused, but looked up the %s session", tt.args, session)
			}
			continue
		}
		want := tt.want
		if want == nil {
			want = tt.args
		}
		if err != nil || !slices.Equal(got, want) || session != tt.session {
			t.Errorf("droid %q = %q, %v (session %q); want %q (session %q)", tt.args, got, err, session, want, tt.session)
		}
	}
}

// Each of droid 1.1.0's subcommands (and their aliases, find and sf) is
// refused: none starts a session to stream, and exec runs without the UI.
func TestChooseDroidSessionRefusesSubcommands(t *testing.T) {
	t.Parallel()
	for cmd := range strings.FieldsSeq(`computer daemon dataset deployment doctor exec experiments find
		help mcp plugin pull-request record-triage-input rules search sf software-factory space
		statusline-probe update wiki-read wiki-search wiki-upload`) {
		r := droidResolver{
			newSession: func() error { return errors.New("looked up a session") },
			byID:       func(string) (string, error) { return "", errors.New("looked up a session") },
			latest:     func() (string, error) { return "", errors.New("looked up a session") },
		}
		if _, err := chooseDroidSession(strings.Fields(cmd+" x"), r); err == nil || !strings.Contains(err.Error(), "droid "+cmd) {
			t.Errorf("droid %s: err = %v, want it refused", cmd, err)
		}
	}
}
