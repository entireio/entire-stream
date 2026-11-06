//go:build !windows

package streamcmd

import (
	"os"
	"path/filepath"
	"testing"
)

// script writes an executable shell script into a new directory.
func script(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}
