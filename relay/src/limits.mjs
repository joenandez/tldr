// Bounds on sockets that have not said hello (abuse limits; see docs/cross-host.md section 10).
import { isIPv6 } from "node:net";

export const MAX_UNHELLOED_PER_CLIENT = 8; // sockets one client may hold that have not said hello
export const MAX_UNHELLOED = 1_024; // hard ceiling on all of them: a memory bound
const LOG_EVERY_MS = 60_000;
const CLOSE_GRACE_MS = 500; // a refused socket gets this long to answer the close frame, then it is cut
const LOOPBACK = new Set(["127.0.0.1", "::1", "::ffff:127.0.0.1"]);

export const DEFAULT_CLIENT_IP_HEADER = "cf-connecting-ip";

// Eight 16-bit groups of an IPv6 address (no zone, no embedded IPv4 other than ::ffff:a.b.c.d).
function groupsOf(address) {
  const [head, tail = ""] = address.split("::");
  const side = (text) => (text === "" ? [] : text.split(":"));
  const left = side(head);
  const right = address.includes("::") ? side(tail) : [];
  const zeros = Array(8 - left.length - right.length).fill("0");
  return [...left, ...zeros, ...right].map((g) =>
    Number.parseInt(g, 16).toString(16),
  );
}

// One key per client: IPv4-mapped IPv6 is the IPv4 address, and an IPv6 client is its /64 (a single host owns
// a whole /64, so keying by full address would let it open a cap's worth of sockets per address).
function keyOf(text) {
  const address = text.split("%")[0];
  const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(address);
  if (mapped) return mapped[1];
  if (!isIPv6(address) || address.includes(".")) return address;
  return `${groupsOf(address).slice(0, 4).join(":")}::/64`;
}

// The client behind a reverse proxy on loopback (cloudflared by default). The proxy's header (`header`) is
// believed only from a loopback remote; from anywhere else it is client-supplied, so the remote address is the
// key. x-forwarded-for takes its right-most entry (the one the trusted proxy appended). A loopback socket with
// no such header has no client key (null): it counts toward the global ceiling only, because every client
// behind a proxy that sends no header looks alike.
export function clientOf(req, header = DEFAULT_CLIENT_IP_HEADER) {
  const remote = String(req.socket.remoteAddress);
  if (!LOOPBACK.has(remote)) return keyOf(remote).slice(0, 80);
  const value = String(req.headers[header.toLowerCase()] ?? "");
  const entry =
    header.toLowerCase() === "x-forwarded-for"
      ? value.split(",").at(-1)
      : value;
  const ip = entry.trim().slice(0, 80);
  return ip ? keyOf(ip) : null;
}

// Logs `event` at most once a minute; the line says how many were left out since the last one.
export function logLimited(ctx, event, fields) {
  const seen = (ctx.limitLogs ??= new Map());
  const entry = seen.get(event) ?? { at: -Infinity, suppressed: 0 };
  seen.set(event, entry);
  const now = ctx.clock.now();
  if (now - entry.at < LOG_EVERY_MS) {
    entry.suppressed += 1;
    return;
  }
  ctx.log(event, { ...fields, suppressed: entry.suppressed });
  Object.assign(entry, { at: now, suppressed: 0 });
}

// Refuses (1013) a socket past the per-client cap or the global ceiling; true when it did. The close frame is
// sent, and the socket is cut after a short grace even if the client never answers it (else it would linger
// outside both caps until the close timeout).
export function refused(ws, s) {
  const { ctx } = s;
  const count =
    s.client === null
      ? 0
      : [...ctx.unhelloed].filter((o) => o.client === s.client).length;
  if (count >= MAX_UNHELLOED_PER_CLIENT)
    logLimited(ctx, "relay_hello_peer_cap_refused", {
      status: "warn",
      peer: s.client,
      count,
    });
  else if (ctx.unhelloed.size >= ctx.maxUnhelloed)
    logLimited(ctx, "relay_hello_ceiling_refused", {
      status: "warn",
      peer: s.client ?? s.peer,
      unhelloed: ctx.unhelloed.size,
    });
  else return false;
  ws.close(1013); // try again later
  setTimeout(() => ws.terminate(), CLOSE_GRACE_MS).unref();
  return true;
}
