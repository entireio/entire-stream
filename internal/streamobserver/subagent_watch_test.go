package streamobserver

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/fsnotify/fsnotify"
)

func TestSubagentAncestorReplacementReattaches(t *testing.T) {
	t.Parallel()
	o, _ := newSubagentObserver(t)
	childFile(t, o, "root", "a", childRecord)
	if err := o.handle(t.Context(), parentEvent(o, "root", eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	target := o.dirs.targets[o.children["root"]]
	if !target.location.atStore {
		t.Fatal("child store not watched")
	}
	parentPath := filepath.Dir(target.location.fullPath)
	if err := os.Rename(parentPath, parentPath+"-old"); err != nil {
		t.Fatal(err)
	}
	// inotify need not send any event on the subagents directory when its
	// ancestor moves. Its ancestor's entry event in the main store must suffice.
	changes, err := o.dirs.changed(fsnotify.Event{Name: parentPath, Op: fsnotify.Rename})
	if err != nil {
		t.Fatal(err)
	}
	if target.location.atStore {
		t.Fatal("watch remained attached through renamed ancestor")
	}
	if err := o.reconcile(t.Context(), changes); err != nil {
		t.Fatal(err)
	}
	childFile(t, o, "root", "b", childRecord)
	changes, err = o.dirs.changed(fsnotify.Event{Name: parentPath, Op: fsnotify.Create})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.reconcile(t.Context(), changes); err != nil {
		t.Fatal(err)
	}
	if !target.location.atStore || o.sessions[sessionKey(agentClaude, childSessionID("root", "b"))] == nil {
		t.Fatal("replacement store was not discovered and watched")
	}
	readChild(t, o, o.sessions[sessionKey(agentClaude, childSessionID("root", "b"))])
}
