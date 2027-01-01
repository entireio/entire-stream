package grok

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

// Grok 2 runs on Cursor's agent host and keeps its sessions below
// <home>/agent-host:
//
//	projects/<project>/agent-transcripts/<id>/<id>.jsonl
//	sessions/<id>/meta.json
//
// The transcript is in Cursor's format. A subagent's is in a folder below its
// parent's, so it is never taken for a session. A Grok 1 session resumed in
// Grok 2 keeps its ID and continues there.
const (
	hostFolder        = "agent-host"
	projectsFolder    = "projects"
	transcriptsFolder = "agent-transcripts"
	hostMetaFile      = "meta.json"
)

var grok2Version = regexp.MustCompile(`^grok ([2-9]|\d{2,})\.`)

// Version is 2 when the grok at bin is Grok 2 or later, else 1.
func Version(ctx context.Context, bin string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return 0, fmt.Errorf("run grok --version: %w", err)
	}
	if grok2Version.Match(out) {
		return 2, nil
	}
	return 1, nil
}

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]+`)

// projectName is Grok 2's name for the projects folder of the sessions
// started in dir. One over maxGroupName bytes Grok shortens, with a hash.
func projectName(dir string) string {
	return strings.Trim(nonAlnum.ReplaceAllString(resolved(dir), "-"), "-")
}

func projectsPlace(cfg Config) place { return place{cfg.Home, []string{hostFolder, projectsFolder}} }

func hostPlace(project place, id string) place { return project.child(transcriptsFolder).child(id) }

func hostSession(p place, id, cwd string) Session {
	name := id + ".jsonl"
	return Session{ID: id, CWD: cwd, File: p.path(name), place: p, name: name, grok2: true}
}

// expectHost is where Grok 2 writes session id, started or resumed in cwd.
func expectHost(cfg Config, cwd, id string) (Session, error) {
	project := projectName(cwd)
	if len(project) > maxGroupName {
		return Session{}, fmt.Errorf("grok: %w: start grok, then stream it with 'entire stream attach grok:<session-id>'", ErrLongPath)
	}
	return hostSession(hostPlace(projectsPlace(cfg).child(project), id), id, resolved(cwd)), nil
}

// hostProjects is the projects folders; a home Grok 2 never ran with has none.
func hostProjects(cfg Config) ([]place, error) {
	all := projectsPlace(cfg)
	names, more, err := all.folders()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("grok: %w", err)
	}
	if more {
		return nil, fmt.Errorf("grok: %s has more than %d entries; not searching them", all.path(""), maxEntries)
	}
	places := make([]place, 0, len(names))
	for _, name := range names {
		places = append(places, all.child(name))
	}
	return places, nil
}

// hostCWD is the folder Grok 2's session id was started in, or "".
func hostCWD(cfg Config, id string) string {
	data, err := place{cfg.Home, []string{hostFolder, sessionsFolder, id}}.readSmall(hostMetaFile)
	if err != nil {
		return ""
	}
	var meta struct {
		Folders []string `json:"workspacePaths"`
	}
	if json.Unmarshal(data, &meta) != nil || len(meta.Folders) == 0 {
		return ""
	}
	return meta.Folders[0]
}

// foundHost is session id in project, if it has a transcript there and ran in
// the checkout.
func foundHost(cfg Config, project place, id string) (found, bool, error) {
	s := hostSession(hostPlace(project, id), id, "")
	info, ok, err := s.place.stat(s.name)
	if err != nil || !ok {
		return found{}, false, err
	}
	if s.CWD = hostCWD(cfg, id); !within(cfg.Repo, s.CWD) {
		return found{}, false, nil
	}
	return found{s, info}, true, nil
}

// scanHost is Grok 2's sessions that ran in the checkout.
func scanHost(cfg Config) ([]found, error) {
	projects, err := hostProjects(cfg)
	if err != nil {
		return nil, err
	}
	var all []found
	for _, project := range projects {
		ids, _, err := project.child(transcriptsFolder).folders()
		if errors.Is(err, fs.ErrNotExist) {
			continue // no session yet
		}
		if err != nil {
			return nil, fmt.Errorf("grok: %w", err)
		}
		for _, id := range ids {
			if !ValidID(id) {
				continue
			}
			if f, ok, err := foundHost(cfg, project, id); err == nil && ok {
				all = append(all, f)
			}
		}
	}
	return all, nil
}

// unfinished reports whether line, the transcript's last, can still change:
// Grok 2 writes a step's tool calls first and rewrites the line with the
// step's text and further calls until they finish.
func unfinished(line []byte) bool {
	var l struct {
		Message struct {
			Content []struct {
				Type string `json:"type"`
			} `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &l) != nil {
		return false
	}
	for _, block := range l.Message.Content {
		if block.Type == "tool_use" {
			return true
		}
	}
	return false
}
