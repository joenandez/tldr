// Daemon lifecycle wiring: state root, exclusive lock, database + schema,
// operation table, UDS server, and structured logging. the architecture contract
// §2, §3; the state ownership contract "State root layout".

import fs from 'node:fs';
import path from 'node:path';
import { DAEMON_DRAIN_DEADLINE_MS, DAEMON_EXIT_MARGIN_MS } from '../protocol/daemon_stop_policy.mjs';
import { monitorEventLoopDelay } from 'node:perf_hooks';

import { DAEMON_VERSION, PROTOCOL_VERSION } from '../protocol/envelope.mjs';
import { resolveStateRoot, ensureStateRoot, acquireDaemonLock } from './state_root.mjs';
import { openDatabase } from './db.mjs';
import { startIdleCheckpoint } from '../protocol/sqlite_idle_checkpoint.mjs';
import { logStateFsCheck } from '../protocol/state_fs_check.mjs';
import { openSchema } from './schema.mjs';
import { createRuntimeSnapshot, loadPersistedRuntimeEntries } from './runtime_store.mjs';
import { buildOpTable } from './ops/index.mjs';
import { createServer } from './server.mjs';
import { createEventBus } from './event_bus.mjs';
import { installEndpointChangeFeed } from './endpoint_change_feed.mjs';
import { startResumer, resolveResumerSettings } from './resumer.mjs';
import { startListenerReconciler } from './listener_reconciler.mjs';
import { startListenerWatchdog } from './listener_watchdog.mjs';
import { resolveResumeStaleAfterMs } from './ops/message_shared.mjs';
import { registerUserRouteSignal, signalUserRouteDelivery } from '../protocol/user_route_signal.mjs';

const LOG_LEVELS = { error: 0, warn: 1, info: 2, debug: 3 };

/**
 * Structured JSON-line logger. One line per lifecycle event or request
 * boundary: {event, ...fields}. Never logs payload contents or secrets —
 * callers are responsible for only passing safe, structural fields.
 */
export function createLogger({ level = 'info', stream } = {}) {
  const threshold = LOG_LEVELS[level] ?? LOG_LEVELS.info;
  function write(lvl, fields) {
    if (LOG_LEVELS[lvl] > threshold) return;
    if (!stream || !stream.writable) return;
    stream.write(JSON.stringify({ level: lvl, ts: new Date().toISOString(), ...fields }) + '\n');
  }
  return {
    debug: (fields) => write('debug', fields),
    info: (fields) => write('info', fields),
    warn: (fields) => write('warn', fields),
    error: (fields) => write('error', fields),
  };
}

const EVENT_LOOP_LAG_WINDOW_MS = 60_000;
const EVENT_LOOP_LAG_WARN_MS = 1_000;

/**
 * Starts the daemon against stateRoot: creates the root layout, acquires
 * the exclusive daemon lock (throws with err.code === 'DAEMON_LOCK_HELD'
 * if another live daemon already owns this root), opens the database and
 * schema v1, builds the operation table, and starts listening on the UDS
 * socket. Returns a handle with stop() for graceful shutdown.
 */
export async function startDaemon({
  stateRoot = resolveStateRoot(),
  logLevel = process.env.TIGHTBEAM_LOG_LEVEL || 'info',
  // A test-construction seam, not an operational mode. bin/tightbeam-daemon
  // never passes it, so a shipped daemon always runs the resume tick — the
  // resumer is required behavior and no environment value turns it off.
  // A fixture that registers a `claude-code` endpoint and sends it a
  // message would otherwise start a real `claude` process, so
  // test/conformance/helpers/daemon_process.mjs constructs its daemon with
  // `withResumer: false`.
  withResumer = true,
  // How long stop() waits for in-flight reconcile passes; tests pass a short one.
  drainDeadlineMs = DAEMON_DRAIN_DEADLINE_MS,
  // Idle WAL checkpoint timing ({ idleMs, tickMs }); tests pass short ones.
  idleCheckpoint = {},
} = {}) {
  const paths = ensureStateRoot(stateRoot);
  const lock = acquireDaemonLock(stateRoot);

  const logStream = fs.createWriteStream(paths.log, { flags: 'a' });
  const logger = createLogger({ level: logLevel, stream: logStream });

  let db;
  let handle;
  let resumer;
  let listenerReconciler;
  let loopDelay;
  let loopLagTimer;
  try {
    db = openDatabase(paths.db);
    const log = (level, entry) => logger[level](entry);
    logStateFsCheck({ log, stateDir: stateRoot });
    startIdleCheckpoint(db, paths.db, { log, ...idleCheckpoint }); // db.close() stops it
    db.logger = logger; // read by settleThreadOwners
    const schemaVersion = openSchema(db);

    // Runtime manifests are execution configuration: load and validate
    // every persisted file BEFORE the socket exists, so an invalid manifest
    // aborts startup (naming its path) instead of serving requests against
    // config the daemon cannot parse. The loaded snapshot is frozen and
    // becomes the initial `context.runtimeRegistry`; runtime.register swaps
    // whole new snapshots onto this reference in-process.
    const persistedEntries = loadPersistedRuntimeEntries({ runtimesDir: paths.runtimesDir });
    const runtimeRegistry = createRuntimeSnapshot({ stateRoot, runtimesDir: paths.runtimesDir, entries: persistedEntries });
    logger.info({
      event: 'runtime_registry_loaded',
      params: { manifest_count: persistedEntries.length },
      result: { runtime_count: runtimeRegistry.list().length },
      status: 'ok',
    });

    const context = {
      db,
      // The hook watermark path is derived from this (message_shared.mjs
      // refreshSessionWatermark, src/protocol/session_paths.mjs).
      stateRoot,
      adminNoncePath: paths.adminNonce,
      runtimesDir: paths.runtimesDir,
      runtimeRegistry,
      startedAt: Date.now(),
      daemonVersion: DAEMON_VERSION,
      protocolVersion: PROTOCOL_VERSION,
      schemaVersion,
      eventBus: createEventBus(),
      logger,
      // Item 44: endpoints with a provider session and no activity inside
      // this window are never resume candidates (message_shared.mjs).
      resumeStaleAfterMs: resolveResumeStaleAfterMs(process.env),
    };

    // After openSchema: a table-rebuild migration drops TEMP triggers.
    installEndpointChangeFeed(context);

    registerUserRouteSignal(db, { stateRoot, logger });
    const opTable = buildOpTable();
    handle = createServer({ opTable, context, logger });
    await handle.listen(paths.socket);
    signalUserRouteDelivery(db); // deliveries committed before a restart wait for no lane's fallback
    // Also listen on tmpfs, which a lazy restore never serves; clients prefer it
    // (protocol/socket_connect.mjs). Without it the legacy socket alone still serves every client.
    let runtimeSocket = null;
    if (paths.runtimeSocket) {
      try {
        fs.mkdirSync(path.dirname(paths.runtimeSocket), { recursive: true, mode: 0o700 });
        await handle.listen(paths.runtimeSocket);
        runtimeSocket = paths.runtimeSocket;
        logger.info({ event: 'runtime_socket_bound', params: { path: runtimeSocket }, status: 'ok' });
      } catch (err) {
        logger.warn({ event: 'runtime_socket_unavailable', params: { path: paths.runtimeSocket }, result: { code: err.code, error: err.message }, status: 'legacy_only' });
      }
    }

    // The resume tick (src/daemon/resumer.mjs): the daemon's own pass over
    // the durable resume-request queue, and the only place Tightbeam
    // starts a process. Not a scheduler — it plans nothing for a future
    // time, it asks whether the queue has anything in it now.
    // Listener recovery is always on: it closes socketless startup rows and
    // bounds missed live handoffs before the daemon starts serving work.
    listenerReconciler = startListenerReconciler(context);
    resumer = withResumer ? startResumer(context, { env: process.env }) : { settings: resolveResumerSettings(process.env), stop() {} };

    // 74.2: one blocked event loop starves every client, so report a stall
    // once per window when the worst delay crosses the bound.
    loopDelay = monitorEventLoopDelay({ resolution: 50 });
    loopDelay.enable();
    loopLagTimer = setInterval(() => {
      const maxMs = Math.round(loopDelay.max / 1e6);
      if (maxMs >= EVENT_LOOP_LAG_WARN_MS) {
        logger.warn({
          event: 'event_loop_lag',
          params: { window_ms: EVENT_LOOP_LAG_WINDOW_MS },
          result: { max_ms: maxMs, p99_ms: Math.round(loopDelay.percentile(99) / 1e6), mean_ms: Math.round(loopDelay.mean / 1e6) },
          status: 'warn',
        });
      }
      loopDelay.reset();
    }, EVENT_LOOP_LAG_WINDOW_MS);
    loopLagTimer.unref();

    logger.info({
      event: 'daemon_started',
      pid: process.pid,
      state_root: stateRoot,
      // Differs from state_root only through a symlink, such as the
      // ~/.tightbeam compatibility link kept until item 36.
      state_root_realpath: fs.realpathSync(stateRoot),
      protocol_version: PROTOCOL_VERSION,
      schema_version: schemaVersion,
      resume_stale_after_days: context.resumeStaleAfterMs / (24 * 60 * 60 * 1000),
    });

    let stopping = null;
    const stop = () => {
      if (stopping) return stopping;
      stopping = (async () => {
        logger.info({ event: 'daemon_stopping' });
        const startedAt = Date.now();
        clearInterval(loopLagTimer);
        loopDelay.disable();
        // A reconcile pass ran p90 54 s, max 93 s under load, and stop() used to wait for
        // it with no bound, past launchd's kill. Past the drain deadline the pass is abandoned: it
        // is re-runnable work the next daemon redoes. The database stays open under it
        // (no teardown under a pass); the process exit right after this stop ends both.
        let deadline;
        const drained = await Promise.race([
          listenerReconciler.stop().then(() => true),
          new Promise((resolve) => { deadline = setTimeout(() => resolve(false), drainDeadlineMs); }),
        ]);
        clearTimeout(deadline);
        if (!drained) {
          logger.warn({ event: 'daemon_stop_drain_deadline', params: { deadline_ms: drainDeadlineMs }, result: { abandoned: 'reconcile_pass' }, status: 'abandoned', latency_ms: Date.now() - startedAt });
        }
        resumer.stop();
        await handle.close();
        for (const socketPath of [paths.socket, runtimeSocket].filter(Boolean)) {
          try {
            fs.unlinkSync(socketPath);
          } catch (err) {
            if (err.code !== 'ENOENT') logger.warn({ event: 'socket_unlink_failed', params: { path: socketPath }, message: err.message });
          }
        }
        if (drained) db.close();
        lock.release();
        logger.info({ event: 'daemon_stopped', params: { drained }, latency_ms: Date.now() - startedAt });
        await new Promise((resolve) => logStream.end(resolve));
      })();
      return stopping;
    };

    return { stateRoot, paths, runtimeSocket, context, logger, resumer, listenerReconciler, stop };
  } catch (err) {
    // Startup failed after the lock was acquired: release everything we
    // opened so a retry (or the caller's own cleanup) is not blocked by a
    // lock this process no longer holds meaningfully.
    clearInterval(loopLagTimer);
    loopDelay?.disable();
    if (resumer) resumer.stop();
    if (listenerReconciler) await listenerReconciler.stop();
    if (handle) {
      try {
        await handle.close();
      } catch {
        // best-effort cleanup after an already-failed startup
      }
    }
    if (db) db.close();
    lock.release();
    logStream.end();
    throw err;
  }
}

/**
 * Wires SIGINT/SIGTERM to a graceful stop() + process.exit(0), and logs an
 * uncaughtException / unhandledRejection as a lifecycle error before
 * re-throwing. Also starts the listener watchdog: a daemon whose
 * own socket stopped answering while its event loop is healthy stops the
 * same way and exits 1, so systemd (Restart=always) starts a fresh one; on
 * macOS the next client's ensureDaemon does. Kept separate from startDaemon
 * so the daemon lifecycle itself stays testable without touching
 * process-global signal state. `exit` and `listener` (probe settings) are
 * test seams.
 */
export function attachProcessLifecycle(daemon, { exit = process.exit, listener = {} } = {}) {
  const shutdown = (signal, code = 0) => {
    watchdog.stop();
    daemon.logger.info({ event: 'signal_received', signal });
    daemon
      .stop()
      .then(() => exit(code))
      .catch((err) => {
        daemon.logger.error({ event: 'shutdown_failed', message: err.message });
        exit(1);
      });
  };
  const watchdog = startListenerWatchdog({
    // The socket clients use: a deaf legacy socket beside a live runtime one is not a dead daemon.
    socketPath: daemon.runtimeSocket ?? daemon.paths.socket,
    logger: daemon.logger,
    ...listener,
    onDead: () => {
      // A stop stuck past its own bounds must not keep a deaf daemon alive.
      setTimeout(() => exit(1), DAEMON_DRAIN_DEADLINE_MS + DAEMON_EXIT_MARGIN_MS).unref();
      shutdown('LISTENER_DEAD', 1);
    },
  });
  process.once('SIGINT', () => shutdown('SIGINT'));
  process.once('SIGTERM', () => shutdown('SIGTERM'));

  // Test-only lifetime bound; inert unless TIGHTBEAM_EXIT_WITH_PID is set.
  const ownerPid = Number(process.env.TIGHTBEAM_EXIT_WITH_PID);
  if (Number.isInteger(ownerPid) && ownerPid > 0) {
    const probe = setInterval(() => {
      try {
        process.kill(ownerPid, 0);
      } catch (err) {
        if (err.code !== 'ESRCH') return; // EPERM: owner is alive
        clearInterval(probe);
        daemon.logger.info({ event: 'daemon_owner_pid_gone', params: { pid: ownerPid } });
        shutdown('OWNER_PID_GONE');
      }
    }, 2000);
    probe.unref();
  }
}
