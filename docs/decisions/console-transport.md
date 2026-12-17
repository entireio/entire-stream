# Proposal for Console transport review

This is an unapproved design proposal. The existing passive attach contract and review rules remain in force. Adoption requires a separate maintainer decision and corresponding specification and architecture updates.

The original Console plan starts Claude headless and reconnects terminals over a per-user socket. Continuing an existing interactive Claude session requires keeping its terminal, editor state and native permission prompts. For this use case we propose a plugin that owns one child process and two private pipes for the duration of the attachment. No local listener, terminal input injection or settings edits are needed.

## Boundaries to verify

- Ordinary attach and the watch tool cannot enable control. Only an explicit local Console action can start the plugin bridge. Verify the server binds writes to the authenticated owner, repository, session and current host. Pipes identify the local endpoints only.
- Keep the control pipes separate from terminal input and diagnostic output. Require bounded messages, queues, deadlines and shutdown. Reject stale decisions and mismatched turn or request IDs. Verify the active host cannot be impersonated after reconnect.
- A missing control route can fall back to watch-only streaming. An access or ownership refusal must fail closed. When the bridge disappears, permission decisions return to the terminal. Preserve the last acknowledged event on detach. Explicit End must drain the final transcript and notify the plugin.
- Validate commands at the point of execution. A native command that saves a preference counts as a settings write. A model query must be read-only. Treat transcript content as sensitive regardless of redaction. Verify redaction before transmission. Send transcripts only to the configured ingest and keep them out of diagnostics, status lines and logs.
- If a socket is introduced, require owner-only directories and socket permissions plus peer identity checks. Never expose a TCP listener.

## Review and rollout

Review the plugin and bridge independently of this proposal. Check the real bridge against the plugin with a simulated engine, then verify the live terminal separately. A successful simulated run does not establish native behavior. Check host authorization in the API review. Keep remote-control changes in the session-interference risk band. This proposal changes no score bands or merge requirements.
