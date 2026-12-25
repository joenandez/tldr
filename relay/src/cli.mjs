// tldr-relay CLI dispatch.
import { parseArgs } from "node:util";
import {
  homesList,
  hostsList,
  hostsRevoke,
  hostsWake,
  tokenCreate,
} from "./cli_admin.mjs";
import { restored } from "./restore_floor.mjs";
import { serve } from "./cli_serve.mjs";

const OPTIONS = {
  db: { type: "string" },
  listen: { type: "string" },
  waker: { type: "string" },
  "durable-cmd": { type: "string" },
  "key-file": { type: "string" },
  "client-ip-header": { type: "string" },
  "issuer-keys": { type: "string" },
  audience: { type: "string" },
  "issuer-feed": { type: "string" },
  "issuer-feed-secret-file": { type: "string" },
  label: { type: "string" },
  out: { type: "string" },
  replaces: { type: "string" },
};

const COMMANDS = {
  serve: (o) => serve(o),
  restored: (o) => restored(o),
  "token create": (o) => tokenCreate(o),
  "hosts list": (o) => hostsList(o),
  "hosts revoke": (o, ref) => hostsRevoke(o, ref),
  "hosts wake": (o, ref) => hostsWake(o, ref),
  "homes list": (o) => homesList(o),
};

export async function main(argv) {
  const { values, positionals } = parseArgs({
    args: argv,
    options: OPTIONS,
    allowPositionals: true,
  });
  const two = positionals.slice(0, 2).join(" ");
  const key = Object.hasOwn(COMMANDS, two) ? two : positionals[0];
  if (!Object.hasOwn(COMMANDS, key ?? "")) {
    throw Object.assign(
      new Error(
        `usage: tldr-relay serve|restored|token create [--replaces <host>]|hosts list|hosts revoke <host>|hosts wake <host>|homes list`,
      ),
      { exitCode: 2 },
    );
  }
  const rest = positionals.slice(key.split(" ").length);
  return COMMANDS[key](values, rest[0]);
}
