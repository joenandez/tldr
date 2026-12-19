// tldr-27: reads session memory (session_memory.mjs) in a child process the listing kills at its budget. The
// reader is synchronous file I/O; a slow disk, a huge tree, or a stalled mount must never hold the session list,
// and a thread blocked in native I/O cannot be stopped (a worker thread keeps the process alive), so only a
// child process with SIGKILL is a hard bound. A failure or timeout reads as status "budget_exceeded" or "error"
// (memory unknown), never as sessions with no memory.
//
// tldr-33: the read budget starts when the child is ready (its first stdout byte), not at spawn: at load ~100 node
// alone took 0.2-0.8 s to start, and a budget that counted startup killed half the reads of a one-line file.
// Startup has its own, wider bound.

import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";

const BUDGET_MS = 400;
// Node start to the child's ready byte. Wide: a loaded host (load 100-300) starts node in up to ~1 s; a hung
// start (a stalled module read) still ends here.
const START_MS = 3_000;
// The child stops reading this much before the budget, so a normal run answers before it is killed.
const READ_MARGIN_MS = 120;
const SCRIPT = fileURLToPath(
  new URL("./session_memory_worker.mjs", import.meta.url),
);

// After the kill, how long the listing still waits for the child to exit before it walks away from it.
const EXIT_GRACE_MS = 100;

/**
 * {status, entries}: entries maps session id -> {now, note, at, source} for the sessions memory has observations
 * for. status "ok" means entries is the whole answer; "budget_exceeded" or "error" means memory is unknown (entries
 * empty). `cwd` (the agent home) narrows the stores read. One boundary log per call.
 */
export function readSessionMemory(
  sessionIds,
  {
    env = process.env,
    now = Date.now(),
    cwd,
    budgetMs = BUDGET_MS,
    startMs = START_MS,
    log = () => {},
    script = SCRIPT,
    run = execFile,
  } = {},
) {
  const started = Date.now();
  const entry = {
    event: "agent_sessions.memory",
    params: { sessions: sessionIds.length },
  };
  const finish = (status, entries, fields = {}) => {
    log({
      ...entry,
      result: { matched: entries.size, ...fields },
      status,
      latency_ms: Date.now() - started,
    });
    return { status, entries };
  };
  if (sessionIds.length === 0)
    return Promise.resolve({ status: "ok", entries: new Map() });
  // On stdin, not argv: a long roster must not hit the argument-size limit.
  const input = JSON.stringify({
    sessionIds,
    now,
    cwd,
    readMs: Math.max(0, budgetMs - READ_MARGIN_MS),
  });
  const childEnv = {
    HOME: env.HOME ?? "",
    ...(env.BACKSTORY_HOME ? { BACKSTORY_HOME: env.BACKSTORY_HOME } : {}),
  };
  return new Promise((resolve) => {
    let child = null;
    let settled = false;
    let phase = "start";
    let walkAway = null;
    const settle = (status, entries, fields) => {
      if (settled) return;
      settled = true;
      clearTimeout(bound);
      clearTimeout(walkAway);
      resolve(
        finish(
          status,
          entries,
          status === "budget_exceeded" ? { ...fields, phase } : fields,
        ),
      );
    };
    // A child stuck in uninterruptible I/O may outlive SIGKILL; the listing never waits on its exit.
    const kill = () => {
      walkAway = setTimeout(() => {
        child?.stdin?.destroy();
        child?.stdout?.destroy();
        child?.stderr?.destroy();
        child?.unref();
        settle("budget_exceeded", new Map(), { killed: true, abandoned: true });
      }, EXIT_GRACE_MS);
      child?.kill("SIGKILL");
    };
    let bound = setTimeout(kill, startMs);
    try {
      child = run(
        process.execPath,
        [script],
        {
          env: childEnv,
          killSignal: "SIGKILL",
          maxBuffer: 4 * 1024 * 1024,
        },
        (error, stdout) => settle(...outcome(error, stdout)),
      );
      child.stdout.once("data", () => {
        // A ready byte that lands after the start kill must not relabel it a read timeout.
        if (phase !== "start" || walkAway || settled) return;
        phase = "read";
        clearTimeout(bound);
        bound = setTimeout(kill, budgetMs);
      });
      child.stdin.on("error", () => {}); // A child killed before reading its input: the callback reports it.
      child.stdin.end(input);
    } catch (error) {
      settle("error", new Map(), {
        code: error.code ?? "spawn_failed",
        message: error.message?.slice(0, 200),
      });
    }
  });
}

// The child's result as [status, entries, log fields]. Its stdout is the ready byte, then one JSON document.
function outcome(error, stdout) {
  if (error?.killed) return ["budget_exceeded", new Map(), { killed: true }];
  const failed = (code, message) => [
    "error",
    new Map(),
    { code, message: message?.slice(0, 200) },
  ];
  if (error) return failed(error.code ?? "error", error.message);
  let read = null;
  try {
    read = JSON.parse(stdout);
  } catch (parseError) {
    read = { parseError };
  }
  return read.parseError
    ? failed("bad_output", read.parseError.message)
    : [
        read.timedOut ? "budget_exceeded" : "ok",
        new Map(read.entries),
        read.counts,
      ];
}
