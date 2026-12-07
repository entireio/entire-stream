package console

import (
	"testing"

	"golang.org/x/sys/windows"
)

// The job's limit is Windows' own constant.
func TestJobLimitsKillOnClose(t *testing.T) {
	t.Parallel()
	if jobLimits != windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE {
		t.Fatalf("jobLimits = %#x, want %#x", jobLimits, windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)
	}
}
