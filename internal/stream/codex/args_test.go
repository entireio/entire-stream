package codex

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	agent "github.com/entireio/entire-stream/internal/codex"
)

const (
	codexID         = "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"
	codexOtherID    = "01a17007-0000-7000-8000-00000000000b"
	codexResume     = "resume"
	codexModel      = "-m"
	codexImage      = "a.png"
	approvalNever   = "never"
	sandboxReadOnly = "read-only"
)

// fakeCodexResolver: expect gives a pending session in the launch folder;
// resume knows codexID (cwd: the folder sub); latest is codexID when last
// is set.
func fakeCodexResolver(sub string, last bool) (codexResolver, *[]string) {
	var calls []string
	return codexResolver{
		expect: func(dir string) (agent.Session, error) {
			calls = append(calls, "expect "+dir)
			return agent.Session{Dir: dir}, nil
		},
		resume: func(id string) (agent.Session, error) {
			calls = append(calls, "resume "+id)
			if id == codexID {
				return agent.Session{ID: id, Dir: sub}, nil
			}
			return agent.Session{}, fmt.Errorf("codex: %w: no session %s", agent.ErrUnknownSession, id)
		},
		latest: func(dir string) (agent.Listed, error) {
			calls = append(calls, "latest "+dir)
			if !last {
				return agent.Listed{}, fmt.Errorf("codex: %w", agent.ErrUnknownSession)
			}
			return agent.Listed{ID: codexID, Dir: dir}, nil
		},
	}, &calls
}

func TestChooseCodexSession(t *testing.T) {
	t.Parallel()
	launch := t.TempDir()
	sub := t.TempDir()
	// A new session's arguments pass unchanged.
	unchanged := func(args ...string) []string { return args }
	resumed := func(pre []string, rest ...string) []string {
		return append(append(slices.Clone(pre), codexResume), rest...)
	}
	for _, tt := range []struct {
		args    []string
		last    bool // resume --last finds codexID
		id      string
		want    []string
		refused string // a part of the refusal
	}{
		// A new session.
		// Permission options pass as they are; the flags take no value.
		{args: []string{"-a", approvalNever, "-s", sandboxReadOnly, "hi"}, want: unchanged("-a", approvalNever, "-s", sandboxReadOnly, "hi")},
		{args: []string{"--approve-for-me", "hi"}, want: unchanged("--approve-for-me", "hi")},
		{args: nil, want: nil},
		{args: []string{"fix the bug"}, want: unchanged("fix the bug")},
		{args: []string{codexModel, "o3", "hi"}, want: unchanged(codexModel, "o3", "hi")},
		{args: []string{"--model=o3", "hi"}, want: unchanged("--model=o3", "hi")},
		// An option's value is not a subcommand.
		{args: []string{codexModel, codexExecCmd}, want: unchanged(codexModel, codexExecCmd)},
		{args: []string{"-c", "model=x", "--enable", "f", "--disable", "g", "--add-dir", "/d", "-p", "p", "-s", sandboxReadOnly, "-a", approvalNever,
			"--local-provider", "ollama", "--remote-auth-token-env", "T", "--profile", "q"},
			want: unchanged("-c", "model=x", "--enable", "f", "--disable", "g", "--add-dir", "/d", "-p", "p", "-s", sandboxReadOnly, "-a", approvalNever,
				"--local-provider", "ollama", "--remote-auth-token-env", "T", "--profile", "q")},
		// -i takes values until the next option: "resume" is an image here.
		{args: []string{"-i", codexImage, "b.png", codexModel, "x"}, want: unchanged("-i", codexImage, "b.png", codexModel, "x")},
		{args: []string{"-i", codexImage, codexResume}, want: unchanged("-i", codexImage, codexResume)},
		// After --, everything is the prompt.
		{args: []string{"--", codexResume}, want: unchanged("--", codexResume)},
		{args: []string{"--search", "--oss", "hi"}, want: unchanged("--search", "--oss", "hi")},

		// resume <uuid>: unchanged.
		{args: []string{codexResume, codexID}, id: codexID, want: resumed(nil, codexID)},
		{args: []string{codexModel, "x", codexResume, codexID, "go on"}, id: codexID, want: resumed([]string{codexModel, "x"}, codexID, "go on")},
		{args: []string{codexResume, codexModel, "x", codexID}, id: codexID, want: resumed(nil, codexModel, "x", codexID)},
		{args: []string{codexResume, "--model=x", codexID}, id: codexID, want: resumed(nil, "--model=x", codexID)},
		// resume --last: the folder's newest session, as resume <uuid>.
		{args: []string{codexResume, codexLastOption}, last: true, id: codexID, want: resumed(nil, codexID)},
		{args: []string{"-p", "q", codexResume, codexLastOption, "go on"}, last: true, id: codexID, want: resumed([]string{"-p", "q"}, codexID, "go on")},
		{args: []string{codexResume, codexModel, "x", codexLastOption}, last: true, id: codexID, want: resumed(nil, codexID, codexModel, "x")},

		// --image=… is one word: --last can still be rewritten.
		{args: []string{codexResume, codexLastOption, "--image=a.png"}, last: true, id: codexID, want: resumed(nil, codexID, "--image=a.png")},
		// Only a --last before -- is the option.
		{args: []string{codexResume, codexLastOption, "--", codexLastOption}, last: true, id: codexID, want: resumed(nil, codexID, "--", codexLastOption)},
		// An upper-case ID is taken lower-cased.
		{args: []string{codexResume, strings.ToUpper(codexID), "go"}, id: codexID, want: resumed(nil, codexID, "go")},

		// Permission overrides pass on resume too (plain codex takes them).
		{args: []string{"-a", approvalNever, codexResume, codexID}, id: codexID, want: resumed([]string{"-a", approvalNever}, codexID)},
		{args: []string{"--sandbox=danger-full-access", codexResume, codexLastOption}, last: true, id: codexID, want: resumed([]string{"--sandbox=danger-full-access"}, codexID)},
		{args: []string{codexResume, codexID, "--dangerously-bypass-approvals-and-sandbox"}, id: codexID, want: resumed(nil, codexID, "--dangerously-bypass-approvals-and-sandbox")},
		// --no-daemon passes: the session is saved all the same.
		{args: []string{"--no-daemon", "hi"}, want: unchanged("--no-daemon", "hi")},

		// Refused.
		{args: []string{codexResume, codexLastOption, "-i", codexImage, "look"}, last: true, refused: "pass the session ID instead of --last when attaching images"},
		{args: []string{codexResume, "--image", codexImage, codexLastOption}, last: true, refused: "instead of --last"},
		// --last ends -i's values here; after the rewrite, "look" would be an image.
		{args: []string{codexResume, "-i", codexImage, codexLastOption, "look"}, last: true, refused: "instead of --last"},
		{args: []string{"-h"}, refused: "run `codex --help` directly"},
		{args: []string{"--help"}, refused: "run `codex --help` directly"},
		{args: []string{"-V"}, refused: "run `codex --version` directly"},
		{args: []string{codexResume, codexID, "--version"}, refused: "run `codex --version` directly"},
		{args: []string{codexResume, codexLastOption}, refused: "no Codex session in this folder to resume"},
		{args: []string{codexResume}, refused: "resume needs a session ID"},
		{args: []string{codexResume, "my-session"}, refused: "my-session\": not a session"},
		{args: []string{codexResume, codexOtherID}, refused: "no session " + codexOtherID},
		{args: []string{codexResume, codexID, codexLastOption}, last: true, refused: "either"},
		{args: []string{codexResume, "--all"}, refused: "--all"},
		{args: []string{codexResume, codexID, "--include-non-interactive"}, refused: "--include-non-interactive"},
		{args: []string{codexExecCmd, "hi"}, refused: "codex exec"},
		{args: []string{"e", "hi"}, refused: "codex e"},
		{args: []string{"--model=o3", "fork"}, refused: "codex fork"},
		{args: []string{"review"}, refused: "codex review"},
		{args: []string{"agents"}, refused: "codex agents"},
		{args: []string{"a"}, refused: "codex a"},
		{args: []string{codexHelpCmd}, refused: "codex help"},
		{args: []string{"cloud-tasks"}, refused: "codex cloud-tasks"},
		{args: []string{"execpolicy", "check"}, refused: "codex execpolicy"},
		{args: []string{"stdio-to-uds", "/s"}, refused: "codex stdio-to-uds"},
		{args: []string{"responses-api-proxy"}, refused: "codex responses-api-proxy"},
		{args: []string{"migrate-nfs-db"}, refused: "codex migrate-nfs-db"},
		{args: []string{"tcp-tunnel"}, refused: "codex tcp-tunnel"},
		// A remote thread store keeps no local rollout, in every -c form.
		{args: []string{"-c", "experimental_thread_store={type=\"remote\"}"}, refused: codexThreadStore},
		{args: []string{"--config=experimental_thread_store.type=x", "hi"}, refused: codexThreadStore},
		{args: []string{"-cexperimental_thread_store=x"}, refused: codexThreadStore},
		{args: []string{codexResume, codexID, "--config", "experimental_thread_store=x"}, refused: codexThreadStore},
		{args: []string{codexRemoteOption, "ws://h:1"}, refused: codexRemoteOption},
		{args: []string{"--remote=unix://"}, refused: codexRemoteOption},
		{args: []string{"-C", "/d"}, refused: "-C"},
		{args: []string{"--cd=/d"}, refused: "--cd"},
		{args: []string{"-C/d"}, refused: "-C"},
		{args: []string{codexWorktreeOption}, refused: codexWorktreeOption},
		{args: []string{codexResume, codexID, codexWorktreeOption}, refused: codexWorktreeOption},
	} {
		r, calls := fakeCodexResolver(sub, tt.last)
		s, got, err := chooseCodexSession(tt.args, launch, r)
		if tt.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tt.refused) {
				t.Errorf("%q: err = %v, want a refusal with %q", tt.args, err, tt.refused)
			}
			if slices.ContainsFunc(*calls, func(c string) bool { return strings.HasPrefix(c, "expect") }) {
				t.Errorf("%q: refused after Expect", tt.args)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", tt.args, err)
			continue
		}
		if !slices.Equal(got, tt.want) {
			t.Errorf("%q:\n got  %q\n want %q", tt.args, got, tt.want)
		}
		if s.ID != tt.id {
			t.Errorf("%q: session %q, want %q", tt.args, s.ID, tt.id)
		}
		if tt.id == "" && s.Dir != launch {
			t.Errorf("%q: new session in %q", tt.args, s.Dir)
		}
	}
}

// Resume's refusals reach the caller as they are.
func TestChooseCodexSessionResumeError(t *testing.T) {
	t.Parallel()
	r, _ := fakeCodexResolver(t.TempDir(), false)
	r.resume = func(string) (agent.Session, error) {
		return agent.Session{}, fmt.Errorf("codex: %w: outside", agent.ErrOutsideCheckout)
	}
	if _, _, err := chooseCodexSession([]string{codexResume, codexID}, filepath.Clean(t.TempDir()), r); !errors.Is(err, agent.ErrOutsideCheckout) {
		t.Fatalf("err = %v", err)
	}
}

// The arguments entire stream codex:<id> gives (ResumeArgs) resume that
// session, with the user's arguments after them.
func TestResumeArgsChooseTheSession(t *testing.T) {
	t.Parallel()
	sub := t.TempDir()
	r, _ := fakeCodexResolver(sub, false)
	args := append(ResumeArgs(codexID), "go on")
	s, got, err := chooseCodexSession(args, t.TempDir(), r)
	if err != nil || s.ID != codexID || !slices.Equal(got, args) {
		t.Fatalf("%q: %q %q %v, want %s, the arguments unchanged", args, s.ID, got, err, codexID)
	}
}
