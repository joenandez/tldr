// `tldr-relay serve --db <path> --listen 127.0.0.1:8787 [--waker <cmd>] [--durable-cmd <exe>] [--key-file <0600 file, 32 raw bytes>] [--client-ip-header <name>]`
import { openStore } from "./store.mjs";
import { createRelay } from "./server.mjs";
import { installGuards } from "./guards.mjs";
import { dirname } from "node:path";
import { jsonLog } from "./log.mjs";
import { logStateFsCheck } from "../../messaging/src/protocol/state_fs_check.mjs";
import { durableFromCmd } from "./durable.mjs";
import { loadKey } from "./seal.mjs";
import { execHook } from "./waker_hook.mjs";

export function parseListen(text = "127.0.0.1:8787") {
  const i = text.lastIndexOf(":");
  const port = Number(text.slice(i + 1));
  if (i < 1 || !Number.isInteger(port) || port < 0 || port > 65535) {
    throw Object.assign(new Error(`bad --listen: ${text}`), { exitCode: 2 });
  }
  return { host: text.slice(0, i), port };
}

export async function serve(opts) {
  if (!opts.db)
    throw Object.assign(new Error("--db is required"), { exitCode: 2 });
  const { host, port } = parseListen(opts.listen);
  const log = jsonLog();
  installGuards(log);
  const key = opts["key-file"] ? loadKey(opts["key-file"]) : null;
  const store = openStore(opts.db, { key, log });
  logStateFsCheck({
    log: (level, { event, ...fields }) => log(event, { level, ...fields }),
    stateDir: dirname(opts.db),
  });
  // A wrong key would set every stored body aside: refuse to start instead.
  if (key && store.keyMatches() === false)
    throw Object.assign(
      new Error("--key-file does not open the bodies in --db (wrong key?)"),
      { exitCode: 2 },
    );
  const relay = createRelay({
    store,
    hook: opts.waker ? execHook(opts.waker) : null,
    durable: opts["durable-cmd"] ? durableFromCmd(opts["durable-cmd"]) : null,
    ...(opts["client-ip-header"]
      ? { clientIpHeader: opts["client-ip-header"] }
      : {}),
  });
  await relay.listen(port, host);
  const stop = async (signal) => {
    process.stderr.write(
      `${JSON.stringify({ event: "relay_stopping", signal })}\n`,
    );
    await relay.close();
    store.close();
    process.exit(0);
  };
  process.once("SIGTERM", () => stop("SIGTERM"));
  process.once("SIGINT", () => stop("SIGINT"));
}
