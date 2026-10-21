// Package entireapi gets the bearer token and the repo's entire-api target
// (repo ID and cell URL) from the entire CLI, and caches them until they are
// refreshed.
package entireapi

import (
	"context"
	"errors"
)

// errNotImplemented marks the phase-0 skeleton.
var errNotImplemented = errors.New("entireapi: not implemented")

// Resolver resolves credentials through the entire binary.
type Resolver struct {
	bin     string
	context string
	repoDir string
}

// New returns a Resolver that runs bin (the entire CLI) with login context
// contextName ("" for the active one) in repoDir.
func New(bin, contextName, repoDir string) *Resolver {
	return &Resolver{bin: bin, context: contextName, repoDir: repoDir}
}

// Token returns the bearer token.
func (r *Resolver) Token(_ context.Context) (string, error) {
	return "", errNotImplemented
}

// Target returns the cell URL hosting the repo and the repo's ID.
func (r *Resolver) Target(_ context.Context) (apiURL, repoID string, err error) {
	return "", "", errNotImplemented
}

// RefreshToken drops the cached token.
func (r *Resolver) RefreshToken(_ context.Context) error {
	return errNotImplemented
}

// RefreshTarget drops the cached target.
func (r *Resolver) RefreshTarget(_ context.Context) error {
	return errNotImplemented
}
