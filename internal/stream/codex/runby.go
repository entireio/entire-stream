package codex

// RunByAgent reports whether Codex runs this command, from its shell tool:
// it sets CODEX_THREAD_ID in the commands it runs.
func RunByAgent(getenv func(string) string) bool { return getenv("CODEX_THREAD_ID") != "" }
