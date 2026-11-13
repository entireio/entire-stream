//go:build !windows

package streamtest

import "testing"

// skipShellScripts does nothing: the fake agents and entire run here.
func skipShellScripts(*testing.T) {}
