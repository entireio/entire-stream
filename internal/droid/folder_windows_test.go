package droid

// folderNameCases are working directories and their session folders, by
// Droid's rule and the Entire CLI's. The first is what Droid 1.5.0 wrote on
// Windows Server 2025 for a checkout in the temp folder.
var folderNameCases = []struct{ dir, droid, cli string }{
	{
		`C:\Users\victor\AppData\Local\Temp\2\claude-1\checkout-droid`,
		"-C-Users-victor-AppData-Local-Temp-2-claude-1-checkout-droid",
		"C--Users-victor-AppData-Local-Temp-2-claude-1-checkout-droid",
	},
	{`c:\my.repo_x\`, "-c-my.repo_x", "c--my-repo-x-"},
	{`D:/a//b\c`, "-D-a-b-c", "D--a--b-c"},
	{`\\server\share\repo`, "--server-share-repo", "--server-share-repo"},
}
