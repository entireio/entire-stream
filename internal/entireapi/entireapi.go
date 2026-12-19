// Package entireapi gets the bearer token and the repo's entire-api target
// (repo ID and cell URL) from the entire CLI, and caches them until they are
// refreshed.
//
// It owns running `entire auth token` and `entire repo view --json` and turning
// their failures into clear errors. It must not know the live stream protocol,
// agents or transcripts; it satisfies livestream.Credentials structurally,
// without importing it.
package entireapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

// ErrNotLoggedIn means `entire auth token` reported that there is no login for
// the selected context.
var ErrNotLoggedIn = errors.New("not logged in to Entire")

// ErrUnknownContext means `entire auth token` reported that the selected login
// context (--context, or ENTIRE_CONTEXT) is not saved: a typo, or a login
// made on another machine. Retrying does not change it.
var ErrUnknownContext = errors.New("unknown Entire login context")

// ErrRepoNotOnboarded means `entire repo view --json` could not resolve the
// checkout to an entire-api repo: the repo is not onboarded, it has no origin
// remote, or its origin remote is not a GitHub or Entire repository.
var ErrRepoNotOnboarded = errors.New("repo not onboarded to Entire")

// ErrAPIURLRefused means the API URL (ENTIRE_STREAM_API, or the apiUrl
// `entire repo view --json` reports) is not one the token may be sent to:
// not an http(s) URL, or plain http to a host other than localhost,
// 127.0.0.1 or ::1. Retrying does not change it.
var ErrAPIURLRefused = errors.New("API URL refused")

// onboardHint says what to do about ErrRepoNotOnboarded.
const onboardHint = "only a GitHub origin remote resolves; onboard it with 'entire repo mirror add /gh/OWNER/REPO'"

// notOnboarded are the stderr phrases of a failed `entire repo view --json`
// that retrying cannot fix: the login sees no such repo, or the checkout has
// no origin remote to name one.
var notOnboarded = []string{"no repo matching", `remote "origin" not found`}

// CommandError is a failed run of the entire binary. It carries the arguments
// and the tail of stderr, never stdout, so it cannot carry the token.
type CommandError struct {
	Command string // the binary and its arguments, space-separated
	Stderr  string // the last few KiB of stderr, trimmed
	Err     error  // the exec, exit or context error
}

// Error describes the command, its failure and its stderr.
func (e *CommandError) Error() string {
	msg := fmt.Sprintf("%s: %v", e.Command, e.Err)
	if e.Stderr != "" {
		msg += ": " + e.Stderr
	}
	return msg
}

// Unwrap returns the underlying exec, exit or context error.
func (e *CommandError) Unwrap() error { return e.Err }

const (
	// defaultTimeout bounds one run of entire, under the caller's context.
	defaultTimeout = 15 * time.Second
	// maxStdout bounds what is read from entire's stdout.
	maxStdout = 1 << 20
	// maxStderr is how much of the end of stderr an error keeps.
	maxStderr = 4 << 10
)

// Option configures a Resolver.
type Option func(*Resolver)

// WithAPIURL makes Target return apiURL (trailing slashes dropped) instead of
// the cell URL `entire repo view` reports; the repo ID still comes from entire.
// It is `entire stream`'s ENTIRE_STREAM_API override, for local development. An
// empty apiURL is ignored.
func WithAPIURL(apiURL string) Option {
	return func(r *Resolver) { r.apiURL = strings.TrimRight(strings.TrimSpace(apiURL), "/") }
}

// WithRepoID makes Target return repoID instead of the repo ID `entire repo
// view` reports. It is `entire stream`'s ENTIRE_STREAM_REPO_ID override, for local
// development, for a core whose `repo view` cannot resolve the checkout. With WithAPIURL as well,
// Target never runs entire and RefreshTarget keeps both. repoID must be a ULID
// (26 Crockford base32 characters); Target fails otherwise. An empty repoID is
// ignored.
func WithRepoID(repoID string) Option {
	return func(r *Resolver) { r.repoID = strings.TrimSpace(repoID) }
}

// Resolver resolves credentials through the entire binary. It is safe for
// concurrent use; concurrent calls share one run of entire.
type Resolver struct {
	bin     string
	context string
	repoDir string
	apiURL  string
	repoID  string
	timeout time.Duration // defaultTimeout; tests shorten it

	token  cache[string]
	target cache[target]
}

type target struct{ apiURL, repoID, repo string }

// New returns a Resolver that runs bin (the entire CLI) with login context
// contextName ("" for the active one) in repoDir.
func New(bin, contextName, repoDir string, opts ...Option) *Resolver {
	r := &Resolver{bin: bin, context: contextName, repoDir: repoDir, timeout: defaultTimeout}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Token returns the bearer token, running `entire auth token` when none is
// cached. A missing login gives an error matching ErrNotLoggedIn.
func (r *Resolver) Token(ctx context.Context) (string, error) {
	return r.token.get(ctx, r.fetchToken)
}

// Target returns the cell URL hosting the repo and the repo's ID, running
// `entire repo view --json` in the checkout when none is cached. A repo that
// does not resolve gives an error matching ErrRepoNotOnboarded.
func (r *Resolver) Target(ctx context.Context) (apiURL, repoID string, err error) {
	if r.repoID != "" && !isULID(r.repoID) {
		return "", "", fmt.Errorf("repo ID override %q is not a ULID (26 Crockford base32 characters)", r.repoID)
	}
	if r.repoID != "" && r.apiURL != "" {
		if err := checkAPIURL(r.apiURL); err != nil {
			return "", "", err
		}
		return r.apiURL, r.repoID, nil
	}
	t, err := r.target.get(ctx, r.fetchTarget)
	if err != nil {
		return "", "", err
	}
	return t.apiURL, t.repoID, nil
}

// Repo returns the repo's path on Entire as `entire repo view --json` reports
// it ("/gh/OWNER/REPO"), for links into the web app, from the same cached run
// as Target. It is "" when Target never runs entire (both overrides) or entire
// reported none.
func (r *Resolver) Repo(ctx context.Context) (string, error) {
	if r.repoID != "" && r.apiURL != "" {
		return "", nil
	}
	t, err := r.target.get(ctx, r.fetchTarget)
	if err != nil {
		return "", err
	}
	return t.repo, nil
}

// maxAccountID bounds the account ID AccountID accepts.
const maxAccountID = 128

// AccountID is the account the token is for: its "sub" claim, which
// entire-api keeps as a live session's owner (the owner's
// identity.account_id in the list). The token is a JWT, read without
// checking its signature: the ID only marks which listed sessions are the
// caller's own, it grants nothing. ok is false when the token isn't a JWT
// with a plain "sub"; err is Token's.
func (r *Resolver) AccountID(ctx context.Context) (id string, ok bool, err error) {
	token, err := r.Token(ctx)
	if err != nil {
		return "", false, err
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", false, nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return "", false, nil //nolint:nilerr // not a JWT: no account to tell
	}
	var claims struct {
		Sub string `json:"sub"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", false, nil //nolint:nilerr // not a JWT's claims: no account to tell
	}
	if claims.Sub == "" || len(claims.Sub) > maxAccountID || strings.ContainsFunc(claims.Sub, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return "", false, nil
	}
	// An automation's token says "automation:<id>"; the server renders the
	// owner's account_id without the prefix.
	id = strings.TrimPrefix(claims.Sub, automationSubjectPrefix)
	return id, id != "", nil
}

// automationSubjectPrefix starts an automation principal's JWT sub
// (entire-api's internal/auth); owners in the live list carry the ID after it.
const automationSubjectPrefix = "automation:"

// RefreshToken drops the cached token; the next Token runs entire again.
func (r *Resolver) RefreshToken(_ context.Context) error { //nolint:unparam // the error is livestream.Credentials' signature
	r.token.drop()
	return nil
}

// RefreshTarget drops the cached target; the next Target runs entire again.
func (r *Resolver) RefreshTarget(_ context.Context) error { //nolint:unparam // the error is livestream.Credentials' signature
	r.target.drop()
	return nil
}

// cliVersionPrefix starts the first line `entire version` prints.
const cliVersionPrefix = "Entire CLI "

// CLIVersion returns the entire CLI's version, as `entire version` prints it
// on its first line ("Entire CLI <version>"). It is not cached.
func (r *Resolver) CLIVersion(ctx context.Context) (string, error) {
	out, err := r.run(ctx, "", "version")
	if err != nil {
		return "", fmt.Errorf("get the Entire CLI version: %w", err)
	}
	first, _, _ := strings.Cut(string(out), "\n")
	v, ok := strings.CutPrefix(strings.TrimSpace(first), cliVersionPrefix)
	if v = strings.TrimSpace(v); !ok || v == "" || strings.ContainsAny(v, " \t") {
		return "", fmt.Errorf("get the Entire CLI version: %s printed no %q line", r.command("version"), cliVersionPrefix+"<version>")
	}
	return v, nil
}

func (r *Resolver) fetchToken(ctx context.Context) (string, error) {
	out, err := r.run(ctx, "", "auth", "token")
	if err != nil {
		var cerr *CommandError
		if errors.As(err, &cerr) && strings.Contains(strings.ToLower(cerr.Stderr), "not logged in") {
			return "", fmt.Errorf("%w (%w); run '%s', then start again", ErrNotLoggedIn, err, r.command("login"))
		}
		if errors.As(err, &cerr) && strings.Contains(cerr.Stderr, "which is not saved") {
			// The CLI's own words name the saved contexts and how to list
			// them.
			return "", fmt.Errorf("%w: %s", ErrUnknownContext, strings.TrimSpace(cerr.Stderr))
		}
		return "", fmt.Errorf("get Entire token: %w", err)
	}
	token := strings.TrimSpace(string(out))
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		// Never echo the output: it may be a token.
		return "", fmt.Errorf("get Entire token: %s printed no single token", r.command("auth", "token"))
	}
	return token, nil
}

func (r *Resolver) fetchTarget(ctx context.Context) (target, error) {
	args := []string{"repo", "view", "--json"}
	out, err := r.run(ctx, r.repoDir, args...)
	if err != nil {
		var cerr *CommandError
		if errors.As(err, &cerr) && slices.ContainsFunc(notOnboarded, func(s string) bool { return strings.Contains(cerr.Stderr, s) }) {
			return target{}, fmt.Errorf("%w (%w); %s", ErrRepoNotOnboarded, err, onboardHint)
		}
		return target{}, fmt.Errorf("resolve Entire repo: %w", err)
	}
	var view struct {
		RepoID string `json:"repoId"`
		APIURL string `json:"apiUrl"`
		Repo   string `json:"repo"`
	}
	if err := json.Unmarshal(out, &view); err != nil {
		return target{}, fmt.Errorf("resolve Entire repo: decode %s output: %w", r.command(args...), err)
	}
	t := target{
		apiURL: strings.TrimRight(strings.TrimSpace(view.APIURL), "/"),
		repoID: strings.TrimSpace(view.RepoID),
		repo:   strings.TrimSpace(view.Repo),
	}
	if r.repoID != "" && !strings.EqualFold(r.repoID, t.repoID) {
		// Streaming to another repo than the checkout's: its path is not
		// this repo's, so there is none to link to.
		t.repoID, t.repo = r.repoID, ""
	}
	if t.repoID == "" || t.apiURL == "" {
		return target{}, fmt.Errorf("%w (%s in %s gave no repoId/apiUrl); %s", ErrRepoNotOnboarded, r.command(args...), r.repoDir, onboardHint)
	}
	if r.apiURL != "" {
		t.apiURL = r.apiURL
	}
	if err := checkAPIURL(t.apiURL); err != nil {
		return target{}, err
	}
	return t, nil
}

// checkAPIURL is the one check of the URL every request carrying the token
// goes to: an https URL, or plain http only to this machine (the same three
// hosts as the entire CLI's isLoopbackHTTP), so the token never crosses the
// network in clear text.
func checkAPIURL(apiURL string) error {
	u, err := url.Parse(apiURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return fmt.Errorf("%w: %q is not an http(s) URL", ErrAPIURLRefused, apiURL)
	}
	if host := u.Hostname(); u.Scheme == "http" && host != "localhost" && host != "127.0.0.1" && host != "::1" {
		return fmt.Errorf("%w: %q uses plain http: only https, or http to localhost, 127.0.0.1 or ::1, is allowed", ErrAPIURLRefused, apiURL)
	}
	return nil
}

// isULID reports whether s is 26 Crockford base32 characters (no I, L, O or
// U) whose first character keeps the value within 128 bits.
func isULID(s string) bool {
	if len(s) != 26 || s[0] > '7' {
		return false
	}
	for _, c := range strings.ToUpper(s) {
		if !strings.ContainsRune("0123456789ABCDEFGHJKMNPQRSTVWXYZ", c) {
			return false
		}
	}
	return true
}

// run runs entire with the context flag and args in dir ("" for the current
// directory) and returns its stdout.
func (r *Resolver) run(ctx context.Context, dir string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	full := r.args(args...)
	cmd := exec.CommandContext(ctx, r.bin, full...) //nolint:gosec // runs the entire binary the caller chose, with fixed arguments and no shell
	cmd.Dir = dir
	// Don't wait on a grandchild holding the pipes open after entire exits.
	cmd.WaitDelay = time.Second
	stdout := &limitedBuffer{max: maxStdout}
	stderr := &tailBuffer{max: maxStderr}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := cmd.Run()
	if err == nil && stdout.overflow {
		err = fmt.Errorf("stdout exceeds %d bytes", maxStdout)
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%w)", ctxErr, err)
		}
		return nil, &CommandError{
			Command: r.command(args...),
			Stderr:  strings.TrimSpace(stderr.String()),
			Err:     err,
		}
	}
	return stdout.Bytes(), nil
}

func (r *Resolver) args(args ...string) []string {
	if r.context == "" {
		return args
	}
	return append([]string{"--context", r.context}, args...)
}

func (r *Resolver) command(args ...string) string {
	return strings.Join(append([]string{r.bin}, r.args(args...)...), " ")
}

// cache holds one value fetched on demand. Concurrent gets share one fetch; a
// drop during a fetch keeps that fetch's result out of the cache.
type cache[T any] struct {
	mu       sync.Mutex
	val      T
	ok       bool
	gen      uint64
	inflight chan struct{} // closed when the running fetch ends; nil if none
}

func (c *cache[T]) get(ctx context.Context, fetch func(context.Context) (T, error)) (T, error) {
	for {
		c.mu.Lock()
		if c.ok {
			v := c.val
			c.mu.Unlock()
			return v, nil
		}
		if wait := c.inflight; wait != nil {
			c.mu.Unlock()
			select {
			case <-wait:
				// Use its result, or fetch again if it failed or was dropped.
				continue
			case <-ctx.Done():
				var zero T
				return zero, fmt.Errorf("wait for entire: %w", context.Cause(ctx))
			}
		}
		done := make(chan struct{})
		c.inflight = done
		gen := c.gen
		c.mu.Unlock()

		v, err := fetch(ctx)

		c.mu.Lock()
		c.inflight = nil
		close(done)
		if err == nil && gen == c.gen {
			c.val, c.ok = v, true
		}
		c.mu.Unlock()
		return v, err
	}
}

func (c *cache[T]) drop() {
	c.mu.Lock()
	var zero T
	c.val, c.ok = zero, false
	c.gen++
	c.mu.Unlock()
}

// limitedBuffer keeps the first max bytes written and notes any overflow.
type limitedBuffer struct {
	buf      bytes.Buffer
	max      int
	overflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	keep := p
	if room := b.max - b.buf.Len(); len(p) > room {
		b.overflow = true
		keep = p[:max(room, 0)]
	}
	b.buf.Write(keep) // a bytes.Buffer write only fails by panicking
	return len(p), nil
}

// Bytes returns what was kept.
func (b *limitedBuffer) Bytes() []byte { return b.buf.Bytes() }

// tailBuffer keeps the last max bytes written.
type tailBuffer struct {
	buf []byte
	max int
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.buf = append(b.buf, p...)
	if over := len(b.buf) - b.max; over > 0 {
		b.buf = append(b.buf[:0], b.buf[over:]...)
	}
	return len(p), nil
}

// String returns the tail, with any rune cut by the trim replaced.
func (b *tailBuffer) String() string { return strings.ToValidUTF8(string(b.buf), "\uFFFD") }
