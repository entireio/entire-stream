package devin

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestChooseSession(t *testing.T) {
	t.Parallel()
	const (
		named  = "a-b"
		latest = "latest-one"
		noID   = "needs a session ID"
	)
	for _, c := range []struct {
		args    string // split at spaces
		want    string // the arguments devin gets
		resumed string // the session looked up, "" for a new one
		err     string
	}{
		{args: "", want: ""},
		{args: "-- fix the bug", want: "-- fix the bug"},
		{args: "-- --resume x", want: "-- --resume x"}, // the prompt
		{args: "--model opus --permission-mode normal", want: "--model opus --permission-mode normal"},
		{args: "-p hello", want: "-p hello"},
		{args: "-p -- list", want: "-p -- list"},
		{args: "--prompt-file --continue", want: "--prompt-file --continue"}, // its value
		{args: "--export out.json --sandbox", want: "--export out.json --sandbox"},
		{args: "--from-the-future value", want: "--from-the-future value"},
		{args: "--resume a-b", want: "--resume a-b", resumed: named},
		{args: "--resume=a-b -- go", want: "--resume=a-b -- go", resumed: named},
		{args: "--model opus -r a-b", want: "--model opus -r a-b", resumed: named},
		{args: "--continue", want: "--resume latest-one", resumed: latest},
		{args: "--model opus -c -- go on", want: "--resume latest-one --model opus -- go on", resumed: latest},
		{args: "-p -c", want: "--resume latest-one -p", resumed: latest},

		{args: "--resume", err: noID},
		{args: "-r --model opus", err: noID},
		{args: "-r -- go", err: noID},
		{args: "--resume=", err: noID},
		{args: "-r a -r b", err: "once"},
		{args: "-r a -c", err: "not both"},
		{args: "-ra-b", err: "on their own"},
		{args: "-pc", err: "on their own"},
		{args: "--cloud", err: "Devin's machines"},
		{args: "--cloud --resume a", err: "Devin's machines"},
		{args: "--version", err: "runs no session"},
		{args: "-V", err: "runs no session"},
		{args: "list", err: "subcommand"},
		{args: "--model opus acp", err: "subcommand"},
		{args: "./src", err: "opens Devin Desktop"},
	} {
		resumed := ""
		out, fresh, err := chooseSession(strings.Fields(c.args), resolver{
			resume: func(id string) error { resumed = id; return nil },
			latest: func() (string, error) { resumed = latest; return latest, nil },
		})
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) || resumed != "" {
				t.Errorf("%q: looked up %q, error %v; want %q", c.args, resumed, err, c.err)
			}
			continue
		}
		if err != nil || !slices.Equal(out, strings.Fields(c.want)) || resumed != c.resumed || fresh != (resumed == "") {
			t.Errorf("%q: devin %q, looked up %q, fresh %v, %v", c.args, out, resumed, fresh, err)
		}
	}
	failed := errors.New("none")
	r := resolver{resume: func(string) error { return failed }, latest: func() (string, error) { return "", failed }}
	for _, args := range [][]string{{resumeOption, "x"}, {continueOption}} {
		if _, _, err := chooseSession(args, r); !errors.Is(err, failed) {
			t.Errorf("%q: %v, want the lookup's error", args, err)
		}
	}
}
