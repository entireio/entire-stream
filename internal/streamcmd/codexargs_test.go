package streamcmd

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/codex"
)

const (
	codexID           = "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"
	codexOtherID      = "01a17007-0000-7000-8000-00000000000b"
	codexGoneID       = "01a17007-0000-7000-8000-00000000000c" // its cwd no longer exists
	codexResume       = "resume"
	codexModel        = "-m"
	codexExecCmd      = "exec"
	codexImage        = "a.png"
	approvalNever     = "never"
	sandboxReadOnly   = "read-only"
	permissionRefusal = "permission overrides"
)

// fakeCodexResolver: expect gives a pending session in the launch folder;
// locate knows codexID (cwd: the folder sub, existing) and codexGoneID (cwd
// gone); latest is codexID when last is set.
func fakeCodexResolver(sub string, last bool) (codexResolver, *[]string) {
	var calls []string
	return codexResolver{
		expect: func(dir string) (codex.Session, error) {
			calls = append(calls, "expect "+dir)
			return codex.Session{Dir: dir}, nil
		},
		locate: func(id string) (codex.Session, error) {
			calls = append(calls, "locate "+id)
			switch id {
			case codexID:
				return codex.Session{ID: id, Dir: sub, CWD: sub}, nil
			case codexGoneID:
				return codex.Session{ID: id, Dir: "/gone", CWD: "/gone"}, nil
			}
			return codex.Session{}, fmt.Errorf("codex: %w: no session %s", codex.ErrUnknownSession, id)
		},
		latest: func(dir string) (codex.Listed, error) {
			calls = append(calls, "latest "+dir)
			if !last {
				return codex.Listed{}, fmt.Errorf("codex: %w", codex.ErrUnknownSession)
			}
			return codex.Listed{ID: codexID, Dir: dir}, nil
		},
	}, &calls
}

func TestChooseCodexSession(t *testing.T) {
	t.Parallel()
	launch := t.TempDir()
	sub := t.TempDir()
	remote := func(dir string) []string { return []string{codexRemoteOption, codexRemoteAddr, "-C", dir} }
	newArgs := func(rest ...string) []string { return append(remote(launch), rest...) }
	resumed := func(pre []string, dir string, rest ...string) []string {
		out := append(slices.Clone(pre), codexResume)
		out = append(out, remote(dir)...)
		return append(out, rest...)
	}
	for _, tt := range []struct {
		args    []string
		last    bool // resume --last finds codexID
		id      string
		want    []string
		refused string // a part of the refusal
	}{
		// A new session.
		// Permission options are fine on a new session; the flags take no value.
		{args: []string{"-a", approvalNever, "-s", sandboxReadOnly, "hi"}, want: newArgs("-a", approvalNever, "-s", sandboxReadOnly, "hi")},
		{args: []string{"--approve-for-me", "hi"}, want: newArgs("--approve-for-me", "hi")},
		{args: []string{"--dangerously-bypass-approvals-and-sandbox", codexResume, codexID}, refused: permissionRefusal},
		{args: nil, want: newArgs()},
		{args: []string{"fix the bug"}, want: newArgs("fix the bug")},
		{args: []string{codexModel, "o3", "hi"}, want: newArgs(codexModel, "o3", "hi")},
		{args: []string{"--model=o3", "hi"}, want: newArgs("--model=o3", "hi")},
		// An option's value is not a subcommand.
		{args: []string{codexModel, codexExecCmd}, want: newArgs(codexModel, codexExecCmd)},
		{args: []string{"-c", "model=x", "--enable", "f", "--disable", "g", "--add-dir", "/d", "-p", "p", "-s", sandboxReadOnly, "-a", approvalNever,
			"--local-provider", "ollama", "--remote-auth-token-env", "T", "--profile", "q"},
			want: newArgs("-c", "model=x", "--enable", "f", "--disable", "g", "--add-dir", "/d", "-p", "p", "-s", sandboxReadOnly, "-a", approvalNever,
				"--local-provider", "ollama", "--remote-auth-token-env", "T", "--profile", "q")},
		// -i takes values until the next option: "resume" is an image here.
		{args: []string{"-i", codexImage, "b.png", codexModel, "x"}, want: newArgs("-i", codexImage, "b.png", codexModel, "x")},
		{args: []string{"-i", codexImage, codexResume}, want: newArgs("-i", codexImage, codexResume)},
		// After --, everything is the prompt.
		{args: []string{"--", codexResume}, want: newArgs("--", codexResume)},
		{args: []string{"--search", "--oss", "hi"}, want: newArgs("--search", "--oss", "hi")},

		// resume <uuid>: --remote and -C go after resume, in the thread's cwd.
		{args: []string{codexResume, codexID}, id: codexID, want: resumed(nil, sub, codexID)},
		{args: []string{codexModel, "x", codexResume, codexID, "go on"}, id: codexID, want: resumed([]string{codexModel, "x"}, sub, codexID, "go on")},
		{args: []string{codexResume, codexModel, "x", codexID}, id: codexID, want: resumed(nil, sub, codexModel, "x", codexID)},
		{args: []string{codexResume, "--model=x", codexID}, id: codexID, want: resumed(nil, sub, "--model=x", codexID)},
		// A cwd that no longer exists: the launch folder.
		{args: []string{codexResume, codexGoneID}, id: codexGoneID, want: resumed(nil, launch, codexGoneID)},
		// resume --last: the folder's newest thread, as resume <uuid>.
		{args: []string{codexResume, codexLastOption}, last: true, id: codexID, want: resumed(nil, sub, codexID)},
		{args: []string{"-p", "q", codexResume, codexLastOption, "go on"}, last: true, id: codexID, want: resumed([]string{"-p", "q"}, sub, codexID, "go on")},
		{args: []string{codexResume, codexModel, "x", codexLastOption}, last: true, id: codexID, want: resumed(nil, sub, codexID, codexModel, "x")},

		// --image=… is one word: --last can still be rewritten.
		{args: []string{codexResume, codexLastOption, "--image=a.png"}, last: true, id: codexID, want: resumed(nil, sub, codexID, "--image=a.png")},
		// Only a --last before -- is the option.
		{args: []string{codexResume, codexLastOption, "--", codexLastOption}, last: true, id: codexID, want: resumed(nil, sub, codexID, "--", codexLastOption)},
		// An upper-case ID is taken lower-cased.
		{args: []string{codexResume, strings.ToUpper(codexID), "go"}, id: codexID, want: resumed(nil, sub, codexID, "go")},

		// Refused.
		{args: []string{codexResume, codexLastOption, "-i", codexImage, "look"}, last: true, refused: "pass the session ID instead of --last when attaching images"},
		{args: []string{codexResume, "--image", codexImage, codexLastOption}, last: true, refused: "instead of --last"},
		// --last ends -i's values here; after the rewrite, "look" would be an image.
		{args: []string{codexResume, "-i", codexImage, codexLastOption, "look"}, last: true, refused: "instead of --last"},
		// Permission overrides on resume, before or after it, in every form.
		{args: []string{"-a", approvalNever, codexResume, codexID}, refused: permissionRefusal},
		{args: []string{codexResume, codexID, "--ask-for-approval", approvalNever}, refused: permissionRefusal},
		{args: []string{"--ask-for-approval=never", codexResume, codexLastOption}, last: true, refused: permissionRefusal},
		{args: []string{codexResume, "-s", sandboxReadOnly, codexID}, refused: permissionRefusal},
		{args: []string{"--sandbox=danger-full-access", codexResume, codexID}, refused: permissionRefusal},
		{args: []string{"-sread-only", codexResume, codexID}, refused: permissionRefusal},
		{args: []string{"--approve-for-me", codexResume, codexID}, refused: permissionRefusal},
		{args: []string{codexResume, codexID, "--dangerously-bypass-approvals-and-sandbox"}, refused: permissionRefusal},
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
		{args: []string{codexNoDaemonOption}, refused: codexNoDaemonOption},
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
				t.Errorf("%q: refused after Expect (its connection would leak)", tt.args)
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

// Locate's refusals reach the caller as they are.
func TestChooseCodexSessionLocateError(t *testing.T) {
	t.Parallel()
	r, _ := fakeCodexResolver(t.TempDir(), false)
	r.locate = func(string) (codex.Session, error) {
		return codex.Session{}, fmt.Errorf("codex: %w: outside", codex.ErrOutsideCheckout)
	}
	if _, _, err := chooseCodexSession([]string{codexResume, codexID}, filepath.Clean(t.TempDir()), r); !errors.Is(err, codex.ErrOutsideCheckout) {
		t.Fatalf("err = %v", err)
	}
}
