// The waker hook: execFile (no shell), JSON on stdin, one JSON line on stdout.
import { execFile } from "node:child_process";
import { WAKER_TIMEOUT_MS } from "../../messaging/src/protocol/relay_wire.mjs";

const hookError = (code, message) =>
  Object.assign(new Error(message), { code });

function classify(err) {
  if (err.killed || err.signal)
    return hookError("hook_timeout", "hook timed out");
  if (typeof err.code === "number")
    return hookError("hook_exit", `hook exit ${err.code}`);
  return hookError("hook_spawn_failed", String(err.code ?? err.message));
}

// Resolves stdout; rejects with code hook_timeout | hook_exit | hook_spawn_failed.
// `run` is a test seam for the exec function.
export function execHook(
  cmd,
  { timeoutMs = WAKER_TIMEOUT_MS, run = execFile } = {},
) {
  return (input) =>
    new Promise((resolve, reject) => {
      const child = run(
        cmd,
        [],
        {
          timeout: timeoutMs,
          killSignal: "SIGKILL",
          maxBuffer: 64 * 1024,
          encoding: "utf8",
          shell: false,
        },
        (err, stdout) => (err ? reject(classify(err)) : resolve(stdout)),
      );
      child.stdin?.on("error", () => {}); // the hook may exit without reading
      child.stdin?.end(JSON.stringify(input));
    });
}
