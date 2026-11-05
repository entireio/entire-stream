package claude

import (
	"errors"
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
	readTool       = "Read"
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
		{args: []string{"--allowedTools", "Bash", readTool, "-c"}, id: latestID, want: []string{"--allowedTools", "Bash", readTool, resumeOption, latestID}},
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
