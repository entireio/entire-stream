package claude

// RunByAgent reports whether Claude Code runs this command, from its shell tool:
// it sets CLAUDECODE in the commands it runs.
func RunByAgent(getenv func(string) string) bool { return getenv(claudeCodeEnv) != "" }
