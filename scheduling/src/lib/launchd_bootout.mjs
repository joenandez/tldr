import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";

// launchd's `bootout` returns while the job is still draining: `launchctl
// print` keeps reporting it (state = SIGTERMed, old pid listed) until the
// process exits. A bootstrap in that window fails with EIO (5) and a kickstart
// with EALREADY (37), and a status read mistakes the dying pid for a running
// service. A slow-exiting daemon (for example one mid-tick under load) made a
// live `helm service update` fail this way, so every stop waits for release.
// launchd sends SIGKILL after its default 20 s exit timeout; allow margin.
export const LAUNCHD_RELEASE_TIMEOUT_MS = 30_000;
const LAUNCHD_RELEASE_POLL_MS = 250;

function sleepMs(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

export function logLaunchd(level, event, params) {
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level, event, params })}\n`,
  );
}

export function waitForLaunchdRelease(
  target,
  {
    timeoutMs = LAUNCHD_RELEASE_TIMEOUT_MS,
    run = spawnSync,
    sleep = sleepMs,
    now = Date.now,
  } = {},
) {
  const startedAt = now();
  let polls = 0;
  for (;;) {
    polls += 1;
    const printed = run("launchctl", ["print", target], { encoding: "utf8" });
    if (printed.status !== 0) {
      // Only log waits; an immediate release is the normal fast path.
      if (polls > 1) {
        logLaunchd("info", "launchd_bootout_released", {
          target,
          polls,
          latency_ms: now() - startedAt,
        });
      }
      return { released: true, polls, latency_ms: now() - startedAt };
    }
    if (now() - startedAt >= timeoutMs) {
      const state =
        /state = (\S+)/.exec(`${printed.stdout || ""}`)?.[1] || null;
      logLaunchd("error", "launchd_bootout_release_timeout", {
        target,
        polls,
        state,
        latency_ms: now() - startedAt,
      });
      const err = new Error(
        `launchd_bootout_release_timeout: ${target} was still ${state || "loaded"} ${timeoutMs} ms after bootout`,
      );
      err.code = "launchd_bootout_release_timeout";
      throw err;
    }
    sleep(LAUNCHD_RELEASE_POLL_MS);
  }
}

// Boot the job out (a missing job, status 3, is already stopped) and return
// only once launchd has released it, so a following bootstrap cannot race.
export function bootoutLaunchdJob(target, options = {}) {
  const run = options.run || spawnSync;
  const result = run("launchctl", ["bootout", target], { encoding: "utf8" });
  if (result.status !== 0 && result.status !== 3) {
    throw new Error(
      (result.stderr || result.stdout || "launchctl failed").trim(),
    );
  }
  return waitForLaunchdRelease(target, options);
}

const LAUNCHD_EIO = 5;
const ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'" };

function programArguments(plistPath) {
  const plist = readFileSync(plistPath, "utf8");
  const list = /<key>ProgramArguments<\/key>\s*<array>([\s\S]*?)<\/array>/.exec(
    plist,
  )?.[1];
  return [...(list || "").matchAll(/<string>([\s\S]*?)<\/string>/g)].map(
    ([, value]) =>
      value.replace(/&(amp|lt|gt|quot|apos);/g, (_all, name) => ENTITIES[name]),
  );
}

// Whether the loaded job is the one this plist defines. Its script path names the build.
function loadedFrom(printed, plistPath) {
  const output = `${printed.stdout || ""}`;
  const expected = programArguments(plistPath);
  return (
    expected.length > 0 &&
    expected.every((argument) => output.includes(argument))
  );
}

// The job loaded now, or null when it is unloaded or on its way out: launchd only needs time then.
function loadedJob(run, target) {
  const printed = run("launchctl", ["print", target], { encoding: "utf8" });
  const settled =
    Number(printed?.status ?? 1) === 0 &&
    !/state = SIG/.test(`${printed.stdout || ""}`);
  return settled ? printed : null;
}

function bootstrapOnce(run, target, plistPath) {
  const domain = target.slice(0, target.lastIndexOf("/"));
  const { status, stderr, stdout } = run(
    "launchctl",
    ["bootstrap", domain, plistPath],
    { encoding: "utf8" },
  );
  if (status === 0) return { result: "bootstrapped" };
  const loaded = status === LAUNCHD_EIO ? loadedJob(run, target) : null;
  if (loaded && loadedFrom(loaded, plistPath)) {
    return { result: "already_loaded" };
  }
  return {
    status,
    loaded_from_another_definition: Boolean(loaded),
    message: `${stderr || stdout || "launchctl bootstrap failed"}`.trim(),
  };
}

// Error 5 (EIO) from bootstrap has two causes. launchd is still releasing the old job: try again.
// Or another client (the sentinel) loaded the job first: keep it if it runs this plist's program,
// else boot it out and try again.
export function bootstrapLaunchdJob(target, plistPath, options = {}) {
  const {
    timeoutMs = LAUNCHD_RELEASE_TIMEOUT_MS,
    run = spawnSync,
    sleep = sleepMs,
    now = Date.now,
  } = options;
  const startedAt = now();
  for (let attempts = 1; ; attempts += 1) {
    const { message, ...outcome } = bootstrapOnce(run, target, plistPath);
    const latency_ms = now() - startedAt;
    const params = { target, ...outcome, attempts, latency_ms };
    if (outcome.result) {
      logLaunchd("info", "launchd_bootstrap_settled", params);
      return { result: outcome.result, attempts };
    }
    if (outcome.status !== LAUNCHD_EIO || latency_ms >= timeoutMs) {
      logLaunchd("error", "launchd_bootstrap_failed", params);
      throw new Error(message);
    }
    if (outcome.loaded_from_another_definition) {
      bootoutLaunchdJob(target, options);
    }
    sleep(LAUNCHD_RELEASE_POLL_MS);
  }
}
