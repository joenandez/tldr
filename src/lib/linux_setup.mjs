import { execFile } from "node:child_process";
import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { maskDestination } from "./owner_credentials.mjs";
import {
  createPrompt,
  ensureCredentials,
  readCredentials,
} from "./linux_setup_credentials.mjs";
import { EMAIL_ROUTE } from "./starport_email_route.mjs";
import { createEmailDisconnectMarker } from "./email_disconnect_marker.mjs";
import { tldrAgentHomeFor } from "./store.mjs";
import {
  detectWsl,
  wslPlatformSteps,
  wslPlatformStatus,
} from "./wsl_setup.mjs";
import { lingerStep, unitActive, unitsStatus } from "./linux_units.mjs";
import { registerOwnCopilotRuntime } from "./copilot_runtime_registration.mjs";
import { projectCapabilities } from "./tldr_capabilities.mjs";
import {
  probeColdCapabilities,
  readSlackCapabilityState,
} from "./tldr_capability_readers.mjs";

// Linux/WSL `tldr-agents setup|status|repair`. There is no signed app and no
// Aegis helper here, so email is "connected" when the owner credential file
// reads clean (the local client answers status "ready") and an email route is
// active. This never runs install/tldr-agent-bootstrap.sh.

const execFileAsync = promisify(execFile);
const PACKAGE_ROOT = dirname(dirname(dirname(fileURLToPath(import.meta.url))));
const UNIT = "helm-tasks.service";
const KEY_FLAGS = /^--(api-?key|key|agentmail-key)(=|$)/;

const fail = (code, message) => Object.assign(new Error(message), { code });

// Written when setup or repair finishes every step, removed when one starts:
// with no email, it is the proof that the last run completed.
const completeMarker = (env, home) =>
  join(tldrAgentHomeFor({ env, userHome: home }), "linux-setup.complete");

function log(level, event, fields = {}) {
  // stderr: stdout carries the JSON result. Never put the key in `fields`.
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level, event, ...fields })}\n`,
  );
}

async function defaultRun(command, args) {
  try {
    const { stdout } = await execFileAsync(command, args, {
      encoding: "utf8",
      timeout: 120_000,
    });
    return { ok: true, stdout };
  } catch (error) {
    return { ok: false, stdout: error.stdout ?? "", code: error.code };
  }
}

export { createPrompt };

const agents = (run, args) =>
  run(join(PACKAGE_ROOT, "bin", "tldr-agents"), args);
const tasks = (run, args) => agents(run, ["tasks", ...args]);

async function defaultPoller() {
  return import("./linux_email_poller.mjs");
}

async function defaultTightbeam(env, home) {
  const { createTightbeamChannel } = await import("./tightbeam_channel.mjs");
  return createTightbeamChannel({
    home: tldrAgentHomeFor({ env, userHome: home }),
  });
}

async function readRoutes(tightbeam) {
  try {
    return await tightbeam.listEmailRoutes();
  } catch {
    return { ok: false };
  }
}

function linuxState({
  connected,
  nativeStatus,
  platformUp,
  pollerRunnable,
  setupComplete,
  servicesHealthy,
}) {
  if (connected)
    return platformUp && pollerRunnable ? "ready" : "repair-required";
  // Email is optional: with no owner.json, ready needs a completed setup
  // (marker) and live health; "not started" reads healthy, hence the marker.
  const emailOff = nativeStatus === "unconfigured";
  if (emailOff && !setupComplete) return "setup-required";
  return emailOff && platformUp && servicesHealthy
    ? "ready"
    : "repair-required";
}

export async function linuxStatus({
  env = process.env,
  home = homedir(),
  platform = process.platform,
  run = defaultRun,
  probe = probeColdCapabilities,
  poller = defaultPoller,
  tightbeam,
  wsl = detectWsl({ env }),
} = {}) {
  const cold = await probe();
  const credential = readCredentials(home);
  const [active, up, pollerState, routes] = await Promise.all([
    unitActive(run, UNIT),
    unitsStatus({ run, env, home, wsl }),
    poller()
      .then((mod) => mod.linuxEmailPollerStatus({ env, platform }))
      .catch(() => ({ present: false })),
    readRoutes(tightbeam ?? (await defaultTightbeam(env, home))),
  ]);
  const pending = createEmailDisconnectMarker({
    home: tldrAgentHomeFor({ env, userHome: home }),
  }).isPending();
  const previous = cold.data.capabilities;
  const nativeStatus = credential.valid
    ? "ready"
    : credential.code === "owner_credentials_missing"
      ? "unconfigured"
      : "unavailable";
  const capabilities = projectCapabilities({
    messaging: { ok: previous.messaging.state === "ready" },
    tasks: { ok: previous.tasks.state === "ready" },
    nativeStatus,
    appInstalled: true,
    emailRoutes: routes,
    emailDisconnectPending: pending,
    slack: readSlackCapabilityState(),
  });
  const wslState = wsl ? await wslPlatformStatus({ env, run, ...wsl }) : null;
  const connected = capabilities.email.state === "connected";
  const platformUp = active && up.up && !wslState?.missing.length;
  const state = linuxState({
    connected,
    nativeStatus,
    platformUp,
    pollerRunnable: pollerState.runnable === true,
    setupComplete: existsSync(completeMarker(env, home)),
    servicesHealthy:
      capabilities.messaging.state === "ready" &&
      capabilities.tasks.state === "ready",
  });
  log("info", "linux_status", { state, email: capabilities.email.state });
  return {
    ok: true,
    data: {
      state,
      next_action:
        state === "ready"
          ? null
          : state === "setup-required"
            ? "setup"
            : "repair",
      capabilities,
      warnings: up.warnings,
      linux: {
        credential: credential.valid
          ? { valid: true }
          : { valid: false, code: credential.code },
        destination_masked: credential.valid
          ? maskDestination(credential.credentials.ownerAddress)
          : null,
        unit: { name: UNIT, active },
        units: up.units,
        skipped: up.skipped,
        relay: up.relay,
        linger: up.linger,
        poller: pollerState,
        wsl: wslState,
      },
    },
    error: null,
  };
}

const EMAIL_OFF_LINE =
  "Email is off. Messaging and tasks work without it. To add it later, run: tldr-agents setup\n";

const setupFailure = (operation, error) => ({
  ok: false,
  data: null,
  error: {
    code: error.code ?? "LINUX_SETUP_FAILED",
    message: `${operation} stopped at step ${error.step ?? "unknown"}`,
    retryable: true,
    remediation: error.remediation ?? "tldr-agents repair --json",
  },
});

// Setup and repair are the same idempotent steps; the key is asked for only
// when owner.json is missing or refused.
export async function linuxSetup({
  operation = "setup",
  env = process.env,
  home = homedir(),
  platform = process.platform,
  given = {},
  prompt,
  run = defaultRun,
  poller = defaultPoller,
  tightbeam,
  status = linuxStatus,
  probe = probeColdCapabilities,
  wsl = detectWsl({ env }),
  copilotRuntime = registerOwnCopilotRuntime,
} = {}) {
  const steps = [];
  let copilot = null;
  let email = false;
  const step = async (name, fn) => {
    log("info", "linux_setup_step", { operation, step: name });
    try {
      await fn();
      steps.push({ name, ok: true });
    } catch (error) {
      log("error", "linux_setup_step_failed", {
        operation,
        step: name,
        code: error.code ?? null,
        stack: error.stack,
      });
      throw Object.assign(error, { step: name, steps });
    }
  };
  const checked = async (name, result) => {
    if (!result.ok) throw fail(`${name}_failed`, `${name} failed`);
  };
  try {
    // Windows settings and systemd come first: one WSL restart applies them all.
    const stop =
      wsl && (await wslPlatformSteps({ step, steps, env, run, ...wsl }));
    if (stop) return stop;
    rmSync(completeMarker(env, home), { force: true });
    await step("credentials", async () => {
      email = await ensureCredentials({ home, given, prompt });
    });
    await step("desired_state", async () =>
      checked(
        "desired_state",
        await tasks(run, [
          "desired-state",
          "set",
          "--mode",
          "live",
          "--outbound-mode",
          "live",
        ]),
      ),
    );
    await lingerStep({ wsl, step, env, home, run });
    await step("service", async () =>
      checked("service", await tasks(run, ["service", "update"])),
    );
    // A fresh install has no Tightbeam daemon; the route needs it. Idempotent.
    await step("messaging_bootstrap", async () =>
      checked(
        "messaging_bootstrap",
        await agents(run, ["messaging", "bootstrap"]),
      ),
    );
    // The daemon is up: register tldr's own Copilot runtime (A2).
    await step("copilot_runtime", async () => {
      copilot = await copilotRuntime({
        packageRoot: PACKAGE_ROOT,
        home,
        messaging: (args) => agents(run, ["messaging", ...args]),
      });
    });
    if (email) {
      await step("email_route", async () => {
        const channel = tightbeam ?? (await defaultTightbeam(env, home));
        const preflight = await channel.preflight();
        if (preflight?.ok === false)
          throw fail(
            "tightbeam_preflight_failed",
            "tightbeam preflight failed",
          );
        const route = await channel.registerEmailChannel(EMAIL_ROUTE);
        if (route?.ok === false)
          throw fail("email_route_failed", "email route registration failed");
      });
      await step("poller", async () => {
        const mod = await poller();
        await mod.installLinuxEmailPoller({ env, platform });
      });
    } else {
      // Plain text for the person running setup; stdout stays JSON.
      process.stderr.write(EMAIL_OFF_LINE);
    }
    await step("complete", async () => {
      const marker = completeMarker(env, home);
      mkdirSync(dirname(marker), { recursive: true, mode: 0o700 });
      writeFileSync(marker, `${new Date().toISOString()}\n`);
    });
  } catch (error) {
    return setupFailure(operation, error);
  }
  const final = await status({
    env,
    home,
    platform,
    run,
    probe,
    poller,
    tightbeam,
    wsl,
  });
  final.data.steps = steps;
  final.data.copilot_runtime = copilot;
  return final;
}

export async function main(args = process.argv.slice(2)) {
  const [operation, ...rest] = args;
  const given = {};
  for (let i = 0; i < rest.length; i += 1) {
    const arg = rest[i];
    if (KEY_FLAGS.test(arg)) {
      log("error", "linux_setup_key_argument_refused");
      process.stdout.write(
        `${JSON.stringify({ ok: false, data: null, error: { code: "KEY_ARGUMENT_REFUSED", message: "The AgentMail key is never taken as an argument. Run setup and enter it at the prompt, or pipe it on stdin.", retryable: false, remediation: "tldr-agents setup" } })}\n`,
      );
      process.exitCode = 2;
      return;
    }
    if (arg === "--inbox") given.inboxId = rest[++i];
    else if (arg === "--owner") given.ownerAddress = rest[++i];
    else if (arg !== "--json") {
      process.stdout.write(
        `${JSON.stringify({ ok: false, data: null, error: { code: "STARPORT_OPERATION_UNSUPPORTED", message: `unknown argument ${arg}`, retryable: false, remediation: "Check tldr;" } })}\n`,
      );
      process.exitCode = 2;
      return;
    }
  }
  const result =
    operation === "status"
      ? await linuxStatus()
      : operation === "setup" || operation === "repair"
        ? await linuxSetup({ operation, given })
        : {
            ok: false,
            data: null,
            error: {
              code: "STARPORT_OPERATION_UNSUPPORTED",
              message: `tldr-agents ${operation} needs the signed tldr; app, which Linux does not have. Linux supports setup, status, and repair.`,
              retryable: false,
              remediation: "tldr-agents status",
            },
          };
  process.stdout.write(`${JSON.stringify(result)}\n`);
  if (!result.ok) process.exitCode = 1;
}

if (process.argv[1] && basename(process.argv[1]) === "linux_setup.mjs")
  await main();
