package pi

// RunByAgent reports whether Pi runs this command, from its shell tool:
// it sets PI_CODING_AGENT in the commands it runs.
func RunByAgent(getenv func(string) string) bool { return getenv("PI_CODING_AGENT") != "" }
