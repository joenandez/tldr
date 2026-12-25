// Relay server: HTTP (/healthz, /v0/enroll) + WebSocket (/v0/ws) on one port.
import { createServer } from "node:http";
import { WebSocketServer } from "ws";
import { MAX_FRAME_BYTES } from "../../messaging/src/protocol/relay_wire.mjs";
import { httpHandler } from "./enroll_http.mjs";
import { createHeld } from "./held.mjs";
import { createHub } from "./hub.mjs";
import { jsonLog, realClock } from "./log.mjs";
import { DEFAULT_CLIENT_IP_HEADER, MAX_UNHELLOED } from "./limits.mjs";
import { createIssuers } from "./issuers.mjs";
import { createPoller } from "./revocations.mjs";
import { handleConnection } from "./session.mjs";
import { createWaker } from "./waker.mjs";

const MAINTENANCE_MS = 5000;
const PURGE_EVERY = 720; // maintenance ticks: hourly
// Unacked messages one host may have queued: a host that never comes back cannot grow the file without bound.
const MAX_PENDING = 10_000;

export function createRelay({
  store,
  hook = null,
  durable = null,
  clock = realClock,
  log = jsonLog(),
  holdMs,
  graceMs,
  maxPending = MAX_PENDING,
  maxUnhelloed = MAX_UNHELLOED,
  clientIpHeader = DEFAULT_CLIENT_IP_HEADER,
  issuers = createIssuers({ now: clock.now }), // No keys = signed tokens refused
  feed = null, // { url, secretFile, iss, fetch? }; null = no revocation poll
}) {
  const hub = createHub(store);
  const held = createHeld({ store, nudge: hub.nudge });
  const waker = createWaker({
    store,
    clock,
    hook,
    log,
    isOnline: hub.online,
    onRefused: held.holdAll,
    holdMs,
    graceMs,
  });
  const ctx = {
    store,
    clock,
    log,
    hub,
    held,
    waker,
    durable,
    maxPending,
    homeElsewhere: new Map(), // "<agent>|<host>" -> "<home host>|<epoch>" last logged as elsewhere
    leaseDenied: new Map(), // "<key>|<host>" -> owner epoch last logged as denied
    unhelloed: new Set(),
    maxUnhelloed,
    clientIpHeader,
    issuers,
  };
  const poller = feed ? createPoller(ctx, feed) : null;
  const server = createServer(httpHandler(ctx));
  const wss = new WebSocketServer({
    noServer: true,
    maxPayload: MAX_FRAME_BYTES,
    perMessageDeflate: false,
  });
  let maint = null;
  let ticks = 0;

  server.on("upgrade", (req, socket, head) => {
    if ((req.url ?? "").split("?")[0] === "/v0/ws")
      wss.handleUpgrade(req, socket, head, (ws) =>
        handleConnection(ws, req, ctx),
      );
    else socket.destroy();
  });

  const maintenance = () => {
    waker.rescan();
    if (++ticks % PURGE_EVERY === 0)
      log("relay_purge", { purged: store.purge() });
    maint = clock.setTimeout(maintenance, MAINTENANCE_MS);
  };

  async function listen(port = 8787, host = "127.0.0.1") {
    await new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, host, resolve);
    });
    log("relay_purge", { purged: store.purge() });
    waker.start();
    maint = clock.setTimeout(maintenance, MAINTENANCE_MS);
    const bound = server.address().port;
    log("relay_listening", {
      host,
      port: bound,
      waker: Boolean(hook),
      durable: Boolean(durable),
      issuer_feed: Boolean(feed),
    });
    await poller?.start(); // the first poll is a full fetch; a down feed costs at most its timeout
    return { port: bound };
  }

  async function close() {
    clock.clearTimeout(maint);
    poller?.stop();
    waker.stop();
    for (const ws of wss.clients) ws.terminate(); // including sockets that never said hello
    wss.close();
    await new Promise((resolve) => server.close(resolve));
    server.closeAllConnections();
  }

  return { listen, close, hub, waker, held, server, poller };
}
