import { createInterface } from "node:readline";
import { Writable } from "node:stream";

import {
  ownerCredentialsPath,
  readOwnerCredentials,
  writeOwnerCredentials,
} from "./owner_credentials.mjs";

// Owner (AgentMail) credentials for Linux/WSL setup. Email is optional: an
// empty key leaves it off. Never log or return the key.

function log(level, event, fields = {}) {
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level, event, ...fields })}\n`,
  );
}

// Secret answers are not echoed on a TTY; piped input is one answer per line
// and shows no question text.
export function createPrompt({
  input = process.stdin,
  output = process.stderr,
} = {}) {
  let muted = false;
  const sink = new Writable({
    write(chunk, _encoding, done) {
      if (!muted) output.write(chunk);
      done();
    },
  });
  const rl = createInterface({ input, output: sink, terminal: !!input.isTTY });
  const lines = input.isTTY ? null : rl[Symbol.asyncIterator]();
  const ask = async (question, { secret = false } = {}) => {
    if (!lines) {
      // Show the question first; mute only the typed answer.
      if (secret) output.write(question);
      muted = secret;
      const answer = await new Promise((done) =>
        rl.question(secret ? "" : question, done),
      );
      if (secret) output.write("\n");
      muted = false;
      return answer.trim();
    }
    const next = await lines.next();
    return next.done ? "" : String(next.value).trim();
  };
  return { ask, close: () => rl.close() };
}

// An empty key means no AgentMail account: email stays off (null).
async function collectCredentials(prompt, given) {
  const apiKey = await prompt.ask(
    "AgentMail API key (hidden; press Enter to skip email): ",
    { secret: true },
  );
  if (!apiKey) return null;
  return {
    apiKey,
    inboxId: given.inboxId || (await prompt.ask("AgentMail inbox id: ")),
    ownerAddress: given.ownerAddress || (await prompt.ask("Owner email: ")),
  };
}

export function readCredentials(home) {
  try {
    return { valid: true, credentials: readOwnerCredentials({ home }) };
  } catch (error) {
    return { valid: false, code: error.code ?? "owner_credentials_invalid" };
  }
}

const optOutBlocked = (code, home) =>
  code === "owner_credentials_missing"
    ? "Enter the AgentMail key, or run setup without --inbox and --owner to leave email off."
    : `Fix ${ownerCredentialsPath({ home })} (run tldr-agents status for the reason), or delete it to leave email off, then run tldr-agents setup.`;

// Returns whether email is on. Only a missing owner.json with no key entered
// (and no --inbox/--owner given) leaves email off; a refused file or a
// half-given account still fails, as before.
export async function ensureCredentials({ home, given, prompt }) {
  const current = readCredentials(home);
  if (current.valid) return true;
  log("info", "linux_setup_prompt", { reason: current.code });
  const p = prompt ?? createPrompt();
  try {
    const credentials = await collectCredentials(p, given);
    const optOut =
      current.code === "owner_credentials_missing" &&
      !given.inboxId &&
      !given.ownerAddress;
    if (!credentials && optOut) {
      log("info", "linux_setup_email_skipped", { reason: current.code });
      return false;
    }
    if (!credentials)
      throw Object.assign(new Error("AgentMail key is required"), {
        code: current.code,
        remediation: optOutBlocked(current.code, home),
      });
    writeOwnerCredentials(credentials, { home });
    return true;
  } finally {
    if (!prompt) p.close();
  }
}
