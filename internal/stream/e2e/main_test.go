//go:build unix

package e2e

import (
	"fmt"
	"os"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// streamBin is the entire stream binary built for this run.
var streamBin string

func TestMain(m *testing.M) {
	streamtest.RunFake() // as claude or entire, this binary plays the fake and exits
	dir, err := os.MkdirTemp("", "entire-stream-e2e")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	streamBin, err = streamtest.BuildStream(dir)
	code := 1
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	} else {
		code = m.Run()
	}
	_ = os.RemoveAll(dir)
	os.Exit(code)
}
