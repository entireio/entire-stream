package streamcmd

import "github.com/entireio/entire-stream/internal/pi"

// Agent options and arguments the launch tests pass.
const (
	claudeBinName   = "claude"
	sessionIDOption = "--session-id"
	resumeOption    = "--resume"

	piSessionOption = "--session"
	piListCmd       = "list"
	piSessionDirEnv = pi.SessionDirEnv

	droidResumeOption = "--resume"
	droidResumeCmd    = "resume"
	droidLastOption   = "--last"
	droidForkOption   = "--fork"
	droidCwdOption    = "--cwd"
	droidAutoOption   = "--auto"
	droidPrompt       = "fix it"
)
