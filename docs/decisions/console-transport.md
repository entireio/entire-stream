# Proposal for Console transport review

This proposal supplements the Console checks in the confidence, drift, review,
risk and security runners. Each runner receives its own copy of the safety
requirements so an implementation branch cannot redefine them through its
documentation. Adoption requires independent maintainer review. The scoring
bands, output schemas, merge rules and runtime behavior stay unchanged.

The reference baseline remains a headless Claude host with a peer-checked per-user socket. Applying these additional checks does not authorize a transport or agent change. Continuing an existing interactive Claude Code or Pi session requires keeping its terminal, editor state and native permission prompts. For this use case we propose a plugin that owns one child process and two private pipes for the duration of the attachment. Review that proposal for equivalent isolation. Reject any TCP listener, terminal input injection or settings edits. Keep all owner-only and peer checks for sockets.

## Boundaries to verify

- Ordinary attach and the watch tool cannot enable control. Only an explicit local Console action can start the plugin bridge. Verify the server binds writes to the authenticated owner, repository, session and current host. Pipes identify the local endpoints only.
- Keep the control pipes separate from terminal input and diagnostic output. Require bounded messages, queues, deadlines and shutdown. Reject stale decisions and mismatched turn or request IDs. Verify the active host cannot be impersonated after reconnect.
- A missing control route can fall back to watch-only streaming. An access or ownership refusal must fail closed. When the bridge disappears, permission decisions return to the terminal. Preserve the last acknowledged event on detach. Explicit End must drain the final transcript and notify the plugin.
- Stop and End can interrupt only a web turn. Require a pending sequence and matching read receipt in the bridge plus agent-native evidence in the adapter. Test the same text entered locally, a replacement turn and an old plugin that lacks targeted shutdown. A local turn must continue after disconnect. Pi tool approvals stay local.
- Validate commands at the point of execution. A native command that saves a preference counts as a settings write. A model query must be read-only. Treat transcript content as sensitive regardless of redaction. Verify redaction before transmission. Send transcripts only to the configured ingest and keep them out of diagnostics, status lines and logs.
- If a socket is introduced, require owner-only directories and socket permissions plus peer identity checks. Never expose a TCP listener.

## Review and rollout

Review the plugin and bridge independently of this proposal. Check the real bridge against the plugin with a simulated engine, exercise the native SDK offline and verify the live terminal separately. A successful simulated run does not establish native behavior. Check host authorization in the API review. Keep remote-control changes in the session-interference risk band. This proposal changes no score bands or merge requirements.
