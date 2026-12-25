#!/usr/bin/env node
import { Worker } from "node:worker_threads";
import { appendPerfEvent } from "./resource_sampler.mjs";
import { hydrateRegisteredScopes } from "./scopes.mjs";

function output(ok, data = {}, errors = []) {
  process.stdout.write(
    `${JSON.stringify({
      ok,
      command: "daemon-maintenance",
      timestamp: new Date().toISOString(),
      data,
      errors,
    })}\n`,
  );
}

// Ends this process at the deadline, also when the daemon that would have is
// gone: a hung sweep would hold the sweep lock forever. The work is synchronous
// and would block a timer here, so the timer has its own thread. A minute past
// the daemon's own limit, which reports the timeout.
const DEADLINE_MS = 11 * 60 * 1000;

function dieAtDeadline(deadlineMs) {
  new Worker(
    `setTimeout(() => process.kill(process.pid, "SIGKILL"), ${deadlineMs})`,
    { eval: true },
  ).unref();
}

function argValue(name) {
  const index = process.argv.indexOf(name);
  return index >= 0 ? process.argv[index + 1] : null;
}

async function main() {
  dieAtDeadline(Number(argValue("--deadline-ms")) || DEADLINE_MS);
  const command = process.argv[2] || null;
  const daemonInstanceId =
    process.env.HELM_DAEMON_INSTANCE_ID ||
    argValue("--daemon-instance-id") ||
    null;
  if (command === "due-reconcile") {
    const { runDueProjectionReconcile } = await import(
      "./dispatch_due_reconcile.mjs"
    );
    const result = runDueProjectionReconcile({
      scopes: hydrateRegisteredScopes(),
      daemonInstanceId,
      sink: appendPerfEvent,
    });
    output(true, { result });
    return;
  }
  if (command === "retention-gc") {
    const { runScheduledRetention } = await import("./retention_service.mjs");
    const result = runScheduledRetention();
    output(true, { result });
    return;
  }
  output(false, {}, [
    {
      code: "unknown_command",
      message: `unknown daemon maintenance command: ${command || ""}`,
    },
  ]);
  process.exit(2);
}

main().catch((err) => {
  output(false, {}, [
    {
      code: err?.code || "runtime_error",
      message: err?.message || String(err),
    },
  ]);
  process.exit(1);
});
