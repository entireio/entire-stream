//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"testing"
)

// fakeEntire is an entire CLI that prints a token for `entire auth token`.
func fakeEntire(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "entire")
	body := `#!/bin/sh
for a in "$@"; do [ "$a" = token ] && { echo tok-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2
`
	if err := os.WriteFile(path, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}
