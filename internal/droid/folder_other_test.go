//go:build !windows

package droid

// folderNameCases are working directories and their session folders, by
// Droid's rule and the Entire CLI's.
var folderNameCases = []struct{ dir, droid, cli string }{
	{"/Users/me/repo", "-Users-me-repo", "-Users-me-repo"},
	{"/Users/me/my.repo_x", "-Users-me-my.repo_x", "-Users-me-my-repo-x"},
	{"//a//b/", "-a-b", "--a--b-"},
}
