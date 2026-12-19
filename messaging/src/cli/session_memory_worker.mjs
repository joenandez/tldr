// Child entry for session_memory_read.mjs: one synchronous memory read, printed as JSON on stdout.
// stdin: {sessionIds, now, cwd, readMs}; the environment carries only HOME and BACKSTORY_HOME.
// stdout: one ready byte once loaded (the parent starts the read budget there), then the JSON.

import fs from "node:fs";

import { collectSessionMemory } from "./session_memory.mjs";

fs.writeSync(1, "\n"); // Synchronous: a pipe write on macOS is async and a blocked read would hold it.
const { sessionIds, now, cwd, readMs } = JSON.parse(fs.readFileSync(0, "utf8"));
process.stdout.write(
  JSON.stringify(
    collectSessionMemory(sessionIds, {
      env: process.env,
      now,
      cwd: cwd ?? undefined,
      deadline: Date.now() + readMs,
    }),
  ),
);
