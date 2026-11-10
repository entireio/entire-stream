package streamcmd

import (
	"context"
	"os"
	"testing"
)

// TestMain keeps tests from showing desktop notifications.
func TestMain(m *testing.M) {
	notifyRun = func(context.Context, string, ...string) error { return nil }

	os.Exit(m.Run())
}
