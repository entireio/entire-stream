//go:build !windows

package droid

// folderNameCases are working directories and their session folders, by
// Droid's rule and the Entire CLI's.
var folderNameCases = []struct{ dir, droid, cli string }{
	{"/Users/me/repo", "-Users-me-repo", "-Users-me-repo"},
	{"/Users/me/my.repo_x", "-Users-me-my.repo_x", "-Users-me-my-repo-x"},
	{"//a//b/", "-a-b", "--a--b-"},
}

// linkedCWD is the cwd Droid reports when launched through link, a link to
// repo: getcwd resolves it.
func linkedCWD(_, repo string) string { return repo }
