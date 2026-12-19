import { spawn } from "node:child_process";
import { constants } from "node:os";
import { basename } from "node:path";
import { fileURLToPath } from "node:url";

import { MIN_LINKS_BUDGET_MS, threadLinksFor } from "./operator_show_links.mjs";
import { tldrAgentHomeFor } from "./store.mjs";

// `tldr-agents messaging agent show ... --operator --json` (ac-3d5.166): runs
// Tightbeam's own verb, then adds `thread_links` ([{channel, url}]) to its
// result. Anything but a successful show passes through unchanged, and a
// failed link lookup is [] and a warn: it never fails `show`.

const TIGHTBEAM = fileURLToPath(
  new URL("../../libexec/tightbeam", import.meta.url),
);

// Child stdout is captured; stderr and stdin stay the caller's. Termination
// signals go on to the child, and a signal-killed child exits 128+signal, as `exec` did.
export const runTightbeam = (args, { script = TIGHTBEAM } = {}) =>
  new Promise((resolve) => {
    const child = spawn("/bin/sh", [script, ...args], {
      stdio: ["inherit", "pipe", "inherit"],
    });
    const chunks = [];
    child.stdout.on("data", (chunk) => chunks.push(chunk));
    const forwards = ["SIGTERM", "SIGINT", "SIGHUP"].map((signal) => {
      const forward = () => child.kill(signal);
      process.on(signal, forward);
      return [signal, forward];
    });
    const finish = (code, stdout = "") => {
      for (const [signal, forward] of forwards) process.off(signal, forward);
      resolve({ code, stdout });
    };
    child.on("error", () => finish(127));
    child.on("close", (code, signal) =>
      finish(
        code ?? 128 + (constants.signals[signal] ?? 0),
        Buffer.concat(chunks).toString("utf8"),
      ),
    );
  });

// `--timeout <ms>` or `--timeout=<ms>`: Academy's budget for the whole show.
const timeoutMsOf = (args) => {
  const at = args.findIndex(
    (arg) => arg === "--timeout" || arg.startsWith("--timeout="),
  );
  const raw = args[at]?.startsWith("--timeout=")
    ? args[at].slice("--timeout=".length)
    : args[at + 1];
  return at >= 0 && /^\d+$/u.test(raw ?? "") ? Number(raw) : undefined;
};

// Warns always; the boundary info event only under the debug flag, as Tightbeam's own operator log.
const stderrLog = ({ level, ...fields }) => {
  if (level === "warn" || process.env.TIGHTBEAM_HOOK_DEBUG)
    process.stderr.write(
      `${JSON.stringify({ ts: new Date().toISOString(), component: "operator-show-links", level, ...fields })}\n`,
    );
};

export async function runOperatorShow(
  args,
  { run = runTightbeam, links = threadLinksFor, home, log = stderrLog } = {},
) {
  const startedAt = Date.now();
  const timeoutMs = timeoutMsOf(args);
  const { code, stdout } = await run(args);
  let envelope = null;
  try {
    envelope = JSON.parse(stdout);
  } catch {
    // not JSON: pass through below
  }
  const result = envelope?.ok === true ? envelope.result : null;
  if (code !== 0 || typeof result?.conversation_id !== "string")
    return { code, stdout };
  let thread_links = [];
  const budgetMs =
    timeoutMs === undefined ? undefined : timeoutMs - (Date.now() - startedAt);
  if (budgetMs !== undefined && budgetMs < MIN_LINKS_BUDGET_MS)
    log({
      level: "warn",
      event: "links_skipped_deadline",
      params: { message_id: result.message_id, budget_ms: budgetMs },
      status: "skipped",
    });
  else
    try {
      thread_links = await links({
        home: home ?? tldrAgentHomeFor(),
        messageId: result.message_id,
        conversationId: result.conversation_id,
        budgetMs,
        log,
      });
    } catch (error) {
      log({
        level: "warn",
        event: "operator_show_links",
        params: { message_id: result.message_id },
        result: { code: error?.code ?? "error", message: error?.message },
        status: "error",
      });
    }
  return {
    code,
    stdout: `${JSON.stringify({ ...envelope, result: { ...result, thread_links } })}\n`,
  };
}

if (
  process.argv[1] &&
  basename(process.argv[1]) === "operator_show_links_entry.mjs"
) {
  const { code, stdout } = await runOperatorShow(process.argv.slice(2));
  process.stdout.write(stdout);
  process.exitCode = code;
}
