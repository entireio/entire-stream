// Shared by the Node tests and Go's runPlugin stdio harness.
import Console from "./console.ts";

export async function fakeTerminal(directory, sessionID) {
  let dispose, toggle, onClose;
  const events = {};
  const calls = [];
  const toasts = [];
  const dialog = {
    open: false,
    replace(render, close) { this.open = true; this.props = render(); onClose = close; },
    clear() { this.open = false; onClose?.(); },
  };
  const api = {
    command: { register(fn) { toggle = fn()[0].onSelect; return () => {}; } },
    event: { on(name, fn) { events[name] = fn; return () => delete events[name]; } },
    lifecycle: { signal: new AbortController().signal, onDispose(fn) { dispose = fn; } },
    route: { current: { name: "session", params: { sessionID } } },
    state: { path: { directory }, session: { get: () => ({ directory }), status: () => undefined } },
    ui: { dialog, DialogConfirm: props => props, toast: body => toasts.push(body) },
    client: { session: { prompt: async args => {
      calls.push(args);
      return { data: { info: { role: "assistant", sessionID: args.sessionID, parentID: args.messageID } } };
    } } },
  };
  await Console.tui(api);
  return { api, toggle, dispose, calls, dialog, toasts, events };
}
