package opencode

// RunByAgent reports whether OpenCode runs this command, from its shell tool:
// it sets OPENCODE in the commands it runs.
func RunByAgent(getenv func(string) string) bool { return getenv(openCodeEnv) != "" }
