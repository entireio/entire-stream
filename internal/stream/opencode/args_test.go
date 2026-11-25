package opencode

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// chooseOpenCodeSession reads opencode's arguments as each version does:
// option values are never operands, and the session comes from -s, --session
// or --continue.
func TestChooseOpenCodeSession(t *testing.T) {
	const sesA, sesLatest = "ses_a", "ses_latest"
	t.Parallel()
	for _, tt := range []struct {
		name    string
		spec    openCodeArgs
		args    []string
		want    []string // the arguments opencode runs with
		fresh   bool
		resumed string
		err     string
	}{
		{name: "none", spec: openCode1Args, args: nil, fresh: true},
		{name: "values", spec: openCode1Args, args: []string{openCodePromptOption, "run", "-m", "p/m", "--cors", "x", "y", "--auto"}, want: []string{openCodePromptOption, "run", "-m", "p/m", "--cors", "x", "y", "--auto"}, fresh: true},
		{name: "session", spec: openCode2Args, args: []string{"--standalone", "-s", sesA}, want: []string{"--standalone", "-s", sesA}, resumed: sesA},
		{name: "session=", spec: openCode1Args, args: []string{openCodeSessionOption + "=" + sesA}, want: []string{openCodeSessionOption + "=" + sesA}, resumed: sesA},
		{name: "-c", spec: openCode2Args, args: []string{openCodePromptOption, "go", "-c"}, want: []string{openCodeSessionOption, sesLatest, openCodePromptOption, "go"}, resumed: sesLatest},
		{name: "fork", spec: openCode1Args, args: []string{"-c", openCodeForkOption}, want: []string{openCodeSessionOption, sesLatest, openCodeForkOption}, fresh: true, resumed: sesLatest},
		{name: "2.x has no fork", spec: openCode2Args, args: []string{openCodeForkOption}, want: []string{openCodeForkOption}, fresh: true},
		{name: "empty session", spec: openCode1Args, args: []string{"--session="}, err: "needs a session ID"},
		{name: "twice", spec: openCode1Args, args: []string{"-s", sesA, "-s", "ses_b"}, err: "once"},
		{name: "after an unknown option", spec: openCode1Args, args: []string{"--new-option", "value"}, want: []string{"--new-option", "value"}, fresh: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			resumed := ""
			r := openCodeResolver{
				resume: func(id string) error { resumed = id; return nil },
				latest: func() (string, error) { resumed = sesLatest; return resumed, nil },
			}
			got, fresh, err := chooseOpenCodeSession(tt.args, tt.spec, r)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("err = %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil || !slices.Equal(got, tt.want) || fresh != tt.fresh || resumed != tt.resumed {
				t.Fatalf("= %q, fresh %v, resumed %q, %v; want %q, %v, %q", got, fresh, resumed, err, tt.want, tt.fresh, tt.resumed)
			}
		})
	}
	if _, _, err := chooseOpenCodeSession([]string{"-s", "ses_x"}, openCode1Args, openCodeResolver{resume: func(string) error { return errors.New("refused") }}); err == nil {
		t.Error("a refused session was taken")
	}
}

// The arguments entire stream opencode:<id> gives (ResumeArgs) resume that
// session, with the user's arguments after them, in either version.
func TestResumeArgsChooseTheSession(t *testing.T) {
	t.Parallel()
	const id = "ses_a"
	args := append(ResumeArgs(id), openCodePromptOption, "go on")
	for _, spec := range []openCodeArgs{openCode1Args, openCode2Args} {
		resumed := ""
		got, fresh, err := chooseOpenCodeSession(args, spec, openCodeResolver{resume: func(id string) error { resumed = id; return nil }})
		if err != nil || fresh || resumed != id || !slices.Equal(got, args) {
			t.Fatalf("%q: %q fresh %v resumed %q %v, want %s, the arguments unchanged", args, got, fresh, resumed, err, id)
		}
	}
}
