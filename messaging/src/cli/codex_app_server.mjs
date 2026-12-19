// A short JSON-RPC session with `codex app-server` (ac-8v19). Codex owns its config.toml: tldr asks
// Codex to read and write it instead of parsing TOML itself.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

export const APP_SERVER_TIMEOUT_MS = 120_000;

/** Why a session could not finish: source is "absent" (no codex binary) or "unavailable". */
export class CodexUnavailable extends Error {
  constructor(source, reason) {
    super(reason);
    this.source = source;
  }
}

/**
 * Runs `work(call)` against one `codex app-server`, after initialize. `call(method, params)`
 * resolves to the JSON-RPC message ({ result } or { error }). Rejects with CodexUnavailable when
 * codex is missing, exits, closes its input, or runs past `timeoutMs`. Always stops the child.
 */
export function withCodexAppServer(
  work,
  {
    codexHome,
    timeoutMs = APP_SERVER_TIMEOUT_MS,
    spawner = spawn,
    env = process.env,
  } = {},
) {
  return new Promise((resolve, reject) => {
    const pending = new Map();
    let nextId = 0;
    let child = null;
    const stop = (error) => {
      if (!child) return;
      const done = child;
      child = null;
      clearTimeout(timer);
      done.kill?.();
      for (const settle of pending.values()) settle.reject(error);
      if (error) reject(error);
    };
    const unavailable = (reason) =>
      stop(new CodexUnavailable("unavailable", reason));
    const timer = setTimeout(
      () => unavailable(`codex app-server timed out after ${timeoutMs} ms`),
      timeoutMs,
    );
    const write = (message) =>
      child?.stdin.write(`${JSON.stringify(message)}\n`);
    const call = (method, params) =>
      new Promise((settleResolve, settleReject) => {
        if (!child) {
          settleReject(new CodexUnavailable("unavailable", "session ended"));
          return;
        }
        const id = ++nextId;
        pending.set(id, { resolve: settleResolve, reject: settleReject });
        write({ id, method, params });
      });
    child = spawner("codex", ["app-server"], {
      stdio: ["pipe", "pipe", "ignore"],
      env: codexHome ? { ...env, CODEX_HOME: codexHome } : env,
    });
    child.on("error", (error) =>
      error.code === "ENOENT"
        ? stop(
            new CodexUnavailable("absent", "the codex command was not found"),
          )
        : unavailable(`codex app-server failed: ${error.message}`),
    );
    child.on("exit", (code) =>
      unavailable(`codex app-server exited early (code ${code})`),
    );
    // A codex that exits before reading its stdin makes the write fail (EPIPE) on the stream.
    child.stdin.on("error", (error) =>
      unavailable(`codex app-server closed its input: ${error.message}`),
    );
    createInterface({ input: child.stdout }).on("line", (line) => {
      let message = null;
      try {
        message = JSON.parse(line);
      } catch {
        // Not a JSON-RPC line; wait for the next one.
      }
      const settle = pending.get(message?.id);
      if (!settle) return;
      pending.delete(message.id);
      settle.resolve(message);
    });
    (async () => {
      const init = await call("initialize", {
        clientInfo: { name: "tldr-agents", version: "0" },
      });
      if (init.error)
        throw new CodexUnavailable(
          "unavailable",
          `codex error: ${init.error.message}`,
        );
      write({ method: "initialized" });
      return work(call);
    })().then(
      (value) => {
        stop(null);
        resolve(value);
      },
      (error) =>
        stop(
          error instanceof CodexUnavailable
            ? error
            : new CodexUnavailable("unavailable", error.message),
        ),
    );
  });
}
