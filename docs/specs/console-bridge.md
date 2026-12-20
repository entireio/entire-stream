# Console bridge contract

`internal/stream/console.RunStdio` connects one local plugin to one session through the authenticated host client. Importing the package starts nothing. Its caller must opt in, supply dedicated input and output pipes, configure redaction, and own the transcript follower. The bridge opens no listener. Diagnostics go to the reporting callback. Only NDJSON belongs on the output pipe.

## Registration and identity

The service authenticates the owner and binds the active host to a session. The local child reports the session ID in its startup message. A plugin should check it against the session it launched before processing commands. The pipes do not prove web ownership.

Registration uses the same host ID across temporary failures and a 15-second budget. A missing route or a retry beyond that budget yields `console.unavailable`. The caller can keep streaming while controls remain local. An ownership refusal fails startup. A permanent command poll refusal ends the bridge. Host supersession stops reporting for the old host.

## Page prompts

A plugin must treat each `cmd.prompt` as one message. Only the beginning of the whole message can select a supported built-in command. For ordinary prompts the Claude plugin calls `$.prompt.submit({ text })` once with the original text, including newlines. A later line beginning with `/` or `!` is literal content. Never split prompts into commands, simulate keystrokes, or paste into a terminal.

## Ordering and shutdown

The bridge keeps the current state, permission requests and events in an ordered queue. It retains up to 1,000 waiting events and reports dropped events after recovery. The 2,048-call limit bounds the whole queue. Overflow disconnects the bridge. The plugin must resolve local permissions when the pipe disappears.

Stop and End can interrupt only a turn tied to a pending web submission by
a matching `prompt.read`. The bridge clears that association on every turn
boundary. The plugin independently checks the turn ID and native origin.
End sends `cmd.finish` with a target only for a confirmed web turn. Older
plugins ignore this frame and disconnect on EOF. A legacy `cmd.end` closes
a new plugin’s attachment without aborting a turn.

An explicit End signals the follower to finish. Losing input detaches without closing the transcript. The bridge allows up to three seconds for pending API reports and up to a second for output to drain. A caller must let both the follower and the bridge return before closing their shared client.

## Verification

Run `go test -race ./internal/stream/console ./internal/archtest`. Tests cover HTTP refusals and retry budgets, command expiry, permission correlation, concurrent Stop, queue limits and stalled pipes. The API routes, command integration and native plugin have separate tests.

## Page capabilities

The Claude bridge sends agent.capabilities on registration and state reports. It advertises prompt, stop, decision and end, plus commands from the same slash-command list the bridge enforces. These are upper bounds. The current permission mode and owner checks still apply. Pi advertises prompt, stop, end and `/model`. The bridge refuses arguments before dispatch, and tool decisions stay local. OpenCode advertises prompt and end only. Other agents use watch-only attach.

## Sharing controls between adapters

Attach selects one control policy before launching a host. The bridge uses its
command list for registration, state reports and dispatch. It retains only
the normalized command name and whether arguments were present. Only a matching
turnless receipt can carry structured measurements. An invalid or unrelated
result is discarded without dropping the acknowledgement.

Remote decisions require explicit opt-in in both directions. For a pending
prompt the bridge sends `cmd.withdraw` by sequence. A plugin holding that
prompt outside its engine must respect the Stop deadline and report `prompt.cancelled` with reason `stopped` if withdrawn.
The next claim request acknowledges the Stop command through its `after`
cursor. The separate cancellation event settles the prompt. There is no
second success event for Stop. If submission wins, the bridge uses the accepted turn ID for Stop and
checks the original deadline. Adapters own native submission, correlation
and consent. An agent without a control policy stays watch-only.

## Turn ownership

An adapter without native turn IDs can request `bind_prompt_turns` on its
first `permission.mode` frame. The bridge checks permissions and reserves an
ID for each ordinary prompt under the same lock. It sends that ID in
`cmd.prompt`. A receipt must match the reservation and the active turn before
Stop or End can target it. Read-only queries reserve no turn. Adapters that
supply their own IDs, including Claude Code, keep the original behavior.

## Pi extension

The extension requires a stream binary with Pi attach support. Until the host registers and confirms the session, web controls stay off. End interrupts only a confirmed web turn on this connection, discards any held follow-up and leaves Pi running locally.

The user starts `/entire console` from an interactive idle session and confirms locally. The extension owns the child pipes, verifies the ready session ID, then enables the default mode with a local prompt before each web-originated tool call. A missing UI or a disconnected host denies those tools. The watch-only tool cannot start Console.

Pi requests [turn ownership](#turn-ownership) before accepting prompts. Update the stream binary before installing the extension, since Pi refuses unbound submissions.

Pi receives a single `sendUserMessage` invocation per accepted sequence. The extension remembers the highest sequence per session for its lifetime, including reconnects. A replay from an earlier connection releases the new bridge’s pending sequence with `prompt.forgotten` without retrying or claiming delivery. Only a correlated user `message_start` reports a prompt read. A swallowed input times out and disconnects without claiming success. One follow-up can wait outside Pi until the turn succeeds or the original command expires. The bridge sends `cmd.withdraw` with the prompt sequence when Stop races delivery. A withdrawn prompt reports `prompt.cancelled` with reason `stopped`. If Pi already accepted it, Stop targets the correlated agent run by ID. Ending the web session leaves Pi open.

The read-only `/model` command works during a turn without entering Pi’s input queue. It returns the current model ID or `unavailable` when it cannot be represented by the API. Pi's selection API persists a default, so the adapter refuses arguments and never invokes it.

Each web turn retains its delivery (connection and prompt sequence) until agent end. Pi requires extension-sourced input, the same async invocation at agent start and user message start, and the reserved turn ID. Until confirmed, a candidate turn cannot use tools or be interrupted from the web. A missing match while a submission is pending blocks tools. A timed-out or disconnected submission can still resume inside Pi, so the extension requires local approval for unattributed tools in that session until reload. A known disconnected web turn cannot use tools.

Run `mise run test:pi-console` to check the Go round trip and the installed
extension. CI uses the same task. It type-checks the extension in strict
mode against both Pi SDK generations in separate temporary checkouts.
Each SDK loads the extension through its own loader. An offline model
exercises real input, abort and tool dispatch, including local approval,
withdrawal, reconnect replay and a read-only model query during a local turn.

## OpenCode terminal Console

The [optional TUI module](../../plugins/opencode/README.md#optional-terminal-console)
reuses the watch-only plugin’s child lifecycle and the same private bridge as Pi.
The server plugin alone cannot start a Console. Each web prompt requires local
confirmation in the original idle session and directory before its deadline.
The adapter sends one text part, leaves tool policy to OpenCode and never
calls the session-wide abort API. Stop, remote permission decisions and
slash commands are unavailable. End finishes the attachment.

The bridge reserves a turn ID. The TUI correlates a new user message ID with
the same session’s user event or the assistant reply’s parent before emitting
`prompt.read`. The adapter remembers sequences across reattachment for the
TUI module’s lifetime. An unrelated reply or missing receipt disconnects
without retrying or asserting rejection. A request already submitted may
continue locally after disconnection.
