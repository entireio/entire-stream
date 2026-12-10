// Package e2e runs the built `entire stream` binary as a person would, with
// a fake claude and entire on PATH and an httptest model of entire-api
// (internal/stream/streamtest): the console's flows end to end. It has no
// code of its own: only its tests.
package e2e
