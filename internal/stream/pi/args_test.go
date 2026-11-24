package pi

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	piSessionDir = "/h/sessions/f/"
	piNewFile    = piSessionDir + "new.jsonl"
	piLatestFile = piSessionDir + "latest.jsonl"
	piIDPrefix   = "0199ab"
	piIDFile     = piSessionDir + piIDPrefix + ".jsonl"
	piXFile      = "x.jsonl"
	piNoSession  = "--no-session"
	piModeOption = "--mode"
	printArg     = "-p"
	promptX      = "x"

	continueOption = "--continue"
	resumeOption   = "--resume"
	pickerRefusal  = "session picker"
)

// fakePiResolver resolves to files under piSessionDir; latest is
// --continue's answer.
func fakePiResolver(latest string) piResolver {
	return piResolver{
		newFile: func() (string, error) { return piNewFile, nil },
		byPath:  func(p string) (string, error) { return piSessionDir + filepath.Base(p), nil },
		byID:    func(x string) (string, error) { return piSessionDir + x + ".jsonl", nil },
		latest:  func() (string, error) { return latest, nil },
	}
}

// choosePiSession reads the options that choose Pi's session as Pi does:
// exact tokens, --session's value taken only when there is a next argument,
// the last --session winning, and nothing after "--".
func TestChoosePiSession(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		args    []string
		latest  string // --continue's newest session ("" for none)
		file    string
		want    []string
		refused string // a part of the refusal
	}{
		{args: nil, file: piNewFile, want: []string{piSessionOption, piNewFile}},
		{args: []string{printArg, "hi"}, file: piNewFile, want: []string{piSessionOption, piNewFile, printArg, "hi"}},
		// A trailing --session takes no value: Pi ignores it.
		{args: []string{printArg, piSessionOption}, file: piNewFile, want: []string{piSessionOption, piNewFile, printArg, piSessionOption}},
		{args: []string{piSessionOption, piXFile, printArg, promptX}, file: piSessionDir + piXFile, want: []string{piSessionOption, piSessionDir + piXFile, printArg, promptX}},
		{args: []string{printArg, piSessionOption, "a/b"}, file: piSessionDir + "b", want: []string{printArg, piSessionOption, piSessionDir + "b"}},
		{args: []string{piSessionOption, piIDPrefix}, file: piIDFile, want: []string{piSessionOption, piIDFile}},
		{args: []string{piSessionOption, "a.jsonl", printArg, piSessionOption, piIDPrefix, promptX}, file: piIDFile, want: []string{printArg, piSessionOption, piIDFile, promptX}},
		{args: []string{"-c", printArg, promptX}, latest: piLatestFile, file: piLatestFile, want: []string{piSessionOption, piLatestFile, printArg, promptX}},
		{args: []string{continueOption}, latest: piLatestFile, file: piLatestFile, want: []string{piSessionOption, piLatestFile}},
		{args: []string{"-c"}, file: piNewFile, want: []string{piSessionOption, piNewFile}},
		// An empty --session is none, for Pi: every --session is dropped.
		{args: []string{piSessionOption, ""}, file: piNewFile, want: []string{piSessionOption, piNewFile}},
		{args: []string{piSessionOption, "a.jsonl", printArg, piSessionOption, ""}, file: piNewFile, want: []string{piSessionOption, piNewFile, printArg}},
		{args: []string{piSessionOption, "", "-c"}, latest: piLatestFile, file: piLatestFile, want: []string{piSessionOption, piLatestFile}},
		// After "--" everything is message text, options included.
		{args: []string{"--", "-c"}, latest: piLatestFile, file: piNewFile, want: []string{piSessionOption, piNewFile, "--", "-c"}},
		{args: []string{printArg, "--", resumeOption, piNoSession}, file: piNewFile, want: []string{piSessionOption, piNewFile, printArg, "--", resumeOption, piNoSession}},
		// Other options are passed on as they are.
		{args: []string{piModeOption, "json", "-c"}, latest: piLatestFile, file: piLatestFile, want: []string{piSessionOption, piLatestFile, piModeOption, "json"}},
		// Refused: the session file is unknown, missing or elsewhere.
		{args: []string{resumeOption}, refused: pickerRefusal},
		{args: []string{"-r"}, refused: pickerRefusal},
		{args: []string{"--fork", "x"}, refused: "--fork"},
		{args: []string{"install", "npm:x"}, refused: "pi install is a pi subcommand"},
		{args: []string{"config"}, refused: "pi config is a pi subcommand"},
		{args: []string{piSessionIDOption, "x"}, refused: piSessionIDOption},
		{args: []string{piNoSession}, refused: piNoSession},
		{args: []string{"--session-dir", "/d"}, refused: "--session-dir"},
		{args: []string{piSessionOption, "a", "-c"}, latest: piLatestFile, refused: "either"},
	} {
		file, got, err := choosePiSession(tt.args, fakePiResolver(tt.latest))
		if tt.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tt.refused) {
				t.Errorf("%q: err = %v, want a refusal with %q", tt.args, err, tt.refused)
			}
			continue
		}
		if err != nil || file != tt.file || !slices.Equal(got, tt.want) {
			t.Errorf("%q: %q %q %v, want %q %q", tt.args, file, got, err, tt.file, tt.want)
		}
	}
	// A resolver's error is returned.
	r := fakePiResolver("")
	errNone := errors.New("no such session")
	r.byID = func(string) (string, error) { return "", errNone }
	if _, _, err := choosePiSession([]string{piSessionOption, piIDPrefix}, r); !errors.Is(err, errNone) {
		t.Errorf("byID failing: err = %v, want %v", err, errNone)
	}
}

// The arguments entire stream pi:<id> gives (ResumeArgs) resume that
// session, with the user's arguments after them.
func TestResumeArgsChooseTheSession(t *testing.T) {
	t.Parallel()
	args := append(ResumeArgs(piIDPrefix), printArg, promptX)
	file, got, err := choosePiSession(args, fakePiResolver(""))
	if want := []string{piSessionOption, piIDFile, printArg, promptX}; err != nil || file != piIDFile || !slices.Equal(got, want) {
		t.Fatalf("%q: %q %q %v, want %s, %q", args, file, got, err, piIDFile, want)
	}
}
