// Imported first by messaging/bin/tightbeam-daemon: whoever started the daemon (ensureDaemon from any
// client, an install on a trimmed PATH or from `npm run`), it and its children get the daemon env, not
// the starter's (ac-wp3la, ac-z7drh). Helm's daemons set the PATH at their shared boundary, runDaemonCommand.
import { daemonEnv } from "./session_env.mjs";

// Both forms bin/tightbeam-daemon accepts: `--state-root X` and `--state-root=X`.
const flag = process.argv.indexOf("--state-root");
const joined = process.argv.find((arg) => arg.startsWith("--state-root="));
const stateRoot =
  flag > 0
    ? process.argv[flag + 1]
    : (joined?.slice("--state-root=".length) ??
      process.env.TIGHTBEAM_STATE_ROOT);
const clean = daemonEnv(process.env, stateRoot);
for (const name of Object.keys(process.env))
  if (!(name in clean)) delete process.env[name];
process.env.PATH = clean.PATH;
