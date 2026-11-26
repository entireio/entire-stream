//go:build !unix

package agentguide

// alive: the plugin's process-group kill is POSIX only (the test skips
// elsewhere).
func alive(int) bool { return false }
