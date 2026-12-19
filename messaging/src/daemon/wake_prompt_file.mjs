// A wake's full brief (message body included) travels to Academy in a private file, never
// argv (a process listing must not show a user's text). Academy reads it from the path named by
// ACADEMY_PROMPT_FILE and unlinks it; the daemon also removes it when the child exits.

import { randomBytes } from "node:crypto";
import fs from "node:fs";
import path from "node:path";

export const PROMPT_FILE_ENV = "ACADEMY_PROMPT_FILE";

/** Writes `text` to a fresh <stateRoot>/wake-prompts/<32 hex>.md (dir 0700, file 0600, exclusive). Returns the absolute path. */
export function writeWakePromptFile(stateRoot, text) {
  const dir = path.join(stateRoot, "wake-prompts");
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  fs.chmodSync(dir, 0o700);
  const file = path.join(dir, `${randomBytes(16).toString("hex")}.md`);
  fs.writeFileSync(file, text, { flag: "wx", mode: 0o600 });
  return file;
}

// shortcut: no startup sweep; a file outlives its wake only if the daemon dies before the child exits. Add a sweep of
// wake-prompts/ if one is ever seen.
/** Removes the file if it still exists (Academy normally already did). */
export function removeWakePromptFile(file) {
  if (file) fs.rmSync(file, { force: true });
}

/**
 * The wake brief.s private file, or null: no body shown, or the file could not be written (the
 * wake then shows the bodyless brief, as an old Academy would). Never throws and never logs the text.
 */
export function writeWakeBriefFile({ stateRoot, logger, requestId, text }) {
  if (!text || !stateRoot) return null;
  try {
    return writeWakePromptFile(stateRoot, text);
  } catch (err) {
    logger?.warn({
      event: "resume_brief_file_failed",
      resume_request_id: requestId,
      message: err.message,
    });
    return null;
  }
}

/** The child env naming this wake's file, and no inherited one (it would name a stale or foreign file). */
export function withBriefFile(env, file) {
  delete env[PROMPT_FILE_ENV];
  if (file) env[PROMPT_FILE_ENV] = file;
  return env;
}
