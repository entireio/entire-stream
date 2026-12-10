# Console wire fixtures

Request/response flows for the agent console's host routes and the page's
writes, replayed against the real handlers by
`TestIntegrationConsoleWireFixtures`
(`internal/httpapi/live_session_console_wire_test.go`). entire-stream copies
this directory byte for byte into
`internal/stream/streamtest/testdata/console_wire/` (with a `SOURCE` file
naming the entire-api commit) and replays the same flows against its
`httptest` model of entire-api, so the model and the server answer alike.
Change a fixture here first; entire-stream re-copies it.

Each file is one flow:

```json
{
  "name": "…",
  "doc": "what the flow promises",
  "session": "open",
  "steps": [
    {"advance_s": 46},
    {"as": "owner", "request": {"method": "POST", "path": "host/register", "body": {…}},
     "response": {"status": 200, "body": {…}}}
  ]
}
```

- `session`: `open` (default: the owner has opened the session's stream) or
  `absent` (no stream yet).
- `advance_s`: moves the server's clock (seconds) before the next step.
- `as`: `owner` (default), `teammate` (pull and push on the repo, not the
  owner), `no_push` (pull only).
- `request.path` is relative to
  `/api/v0/repos/{repo_group_id}/stream/sessions/{session_id}/`, where
  `{repo_group_id}` is the repo's public id, `repo_` followed by its group
  ULID (a placement ULID is refused there: 400 `repo_group_id_required`).
- A stream step, `{"stream": {"path": "console/events"}, "snapshot": {…}}`,
  opens the page's stream (SSE, as the step's principal), checks its first
  frame, the snapshot, against `snapshot` (the same matching as a body) and
  closes it. The stream writes nothing, so a stream step changes no later
  answer: a silent host shows offline in it before any write records it.
- `request.method` is any method; `GET` steps carry no `body`. `request.path`
  may carry a query string. The host polls with
  `POST host/commands/claim {"host_id": …, "after": n, "wait": 0}`:
  fixtures poll with `wait` 0, so every answer is immediate; the long-poll's
  waiting is pinned by `live_session_console_commands_route_test.go`.
- `request.headers` (optional) are sent as given (`{"Idempotency-Key": "k1"}`
  on `console/prompts`). `response.headers` (optional) must each match the
  response's exactly; `""` means the header is absent
  (`{"Idempotency-Replayed": "true"}` on a replayed prompt).
- Page routes (`console/prompts`, `console/stop`,
  `console/permissions/{request_id}/propose`, `console/end`) default to the owner, like every step without `as` (the
  page's BFF forwards the owner's token).
- `null` in an expected body matches only `null` (`{"seq": null}`).
- Variables, substituted everywhere: `{{host_a}}` (a host ULID minted an
  hour ahead of the server's clock), `{{host_b}}` (an hour behind),
  `{{host_c}}` (on time).
- In an expected body, `"{{string}}"`, `"{{number}}"`, `"{{timestamp}}"`
  (RFC 3339) and `"{{any}}"` match any value of that kind. Objects must have
  exactly the expected keys, besides huma's `"$schema"` link, which every
  success body carries and the matcher ignores (a client must still ignore
  unknown fields).
  A missing `response.body` is not checked; a 204's body must be empty.
- Error bodies are `application/problem+json`: `type`
  (`https://entire.com/errors/<code>`), `title` (the status's reason phrase),
  `status`, `detail`, `code` and `request_id`, plus `machine` on 409
  `already_running` and `host_offline`, `reason` on 409 `web_off`. `detail` is prose (`"{{string}}"`), except
  `invalid_event`'s, which names the refused event (`events[i]`).
