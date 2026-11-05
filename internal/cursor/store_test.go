package cursor

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Cursor's folder names (workspace-paths.js): runs of anything but ASCII
// letters and digits become one -, the ends are trimmed, and long names
// are kept whole.
func TestFolderName(t *testing.T) {
	t.Parallel()
	long := "/Users/x/" + strings.Repeat("long_folder/", 20)
	for dir, want := range map[string]string{
		"/Users/x/dev/repo":            "Users-x-dev-repo",
		"/Users/x/dev/my.repo_v2":      "Users-x-dev-my-repo-v2",
		"/a/.b":                        "a-b",
		"/a//b--c/":                    "a-b-c",
		"/private/tmp/x":               "private-tmp-x",
		"/Users/x/dév/repo":            "Users-x-d-v-repo",
		"/repo-other":                  "repo-other",
		"/repo/other":                  "repo-other", // the naming is lossy
		long:                           "Users-x" + strings.Repeat("-long-folder", 20),
		`C:\Users\x\repo`:              "C-Users-x-repo",
		"/Users/x/dev/repo (copy) #2/": "Users-x-dev-repo-copy-2",
	} {
		if got := folderName(dir); got != want {
			t.Errorf("folderName(%q) = %q, want %q", dir, got, want)
		}
	}
}

// The chats bucket is the hex MD5 of the folder's path.
func TestBucketName(t *testing.T) {
	t.Parallel()
	for dir, want := range map[string]string{
		"/Users/x/dev/repo": "8f1e310685c40192d8dfe29f95f7bb18",
		"/a/b":              "aee31d71a4dce5fe24481547cc863476",
	} {
		if got := bucketName(dir); got != want {
			t.Errorf("bucketName(%q) = %q, want %q", dir, got, want)
		}
	}
}

// meta.json is read as Cursor reads it: without a numeric createdAtMs it is
// not valid, and only true booleans and a positive updatedAtMs count.
func TestReadMeta(t *testing.T) {
	t.Parallel()
	const id = "11111111-1111-4111-8111-111111111111"
	for _, tt := range []struct {
		name, json string
		want       meta
	}{
		{"full", `{"schemaVersion":1,"createdAtMs":1,"updatedAtMs":1761580800000.7,"hasConversation":true,"cwd":"/r","title":"t"}`,
			meta{valid: true, CWD: "/r", HasConversation: true, Updated: time.UnixMilli(1761580800000)}},
		{"subagent", `{"createdAtMs":1,"hasConversation":true,"isSubagent":true}`, meta{valid: true, HasConversation: true, IsSubagent: true}},
		{"no createdAtMs", `{"updatedAtMs":5,"hasConversation":true,"cwd":"/r"}`, meta{}},
		{"string createdAtMs", `{"createdAtMs":"1","hasConversation":true}`, meta{}},
		{"truthy, not true", `{"createdAtMs":1,"hasConversation":1,"isSubagent":"yes","updatedAtMs":0,"cwd":7}`, meta{valid: true}},
		{"not JSON", `{`, meta{}},
		{"missing", "", meta{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			bucket := t.TempDir()
			if err := os.Mkdir(filepath.Join(bucket, id), 0o700); err != nil {
				t.Fatal(err)
			}
			if tt.json != "" {
				if err := os.WriteFile(filepath.Join(bucket, id, metaFile), []byte(tt.json), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			root, err := os.OpenRoot(bucket)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			if got := readMeta(root, id); fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Errorf("readMeta = %+v, want %+v", got, tt.want)
			}
		})
	}
}
