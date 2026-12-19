import { join } from "node:path";
import { HELM_LAUNCHD_LABELS } from "./tldr_agent_product_removal.mjs";
import { SOURCE_ROOT } from "./tldr_agent_source_plist.mjs";

const HELM_SERVICE_START_TIMEOUT_MS = 45_000;
const HELM_SERVICE_POLL_INTERVAL_MS = 1_000;

// launchctl often reports a freshly bootstrapped service before the
// ThrottleInterval restart loop has settled, so the source lifecycle
// waits across the retained service window before accepting Helm.
export async function waitForHelmLaunchdServices({
  commandRunner,
  nodePath,
  now,
  sleep,
  log,
}) {
  const deadline = now() + HELM_SERVICE_START_TIMEOUT_MS;
  for (const { label, script } of HELM_LAUNCHD_LABELS) {
    const target = `gui/${process.getuid()}/${label}`;
    const expectedScript = join(SOURCE_ROOT, script);
    const startedAt = now();
    let attempts = 0;
    for (;;) {
      attempts += 1;
      const status = commandRunner("launchctl", ["print", target], {
        encoding: "utf8",
      });
      const output = `${status?.stdout || ""}${status?.stderr || ""}`;
      const running =
        Number(status?.status ?? 1) === 0 &&
        /state = running\b/u.test(output) &&
        /pid = [1-9]\d*\b/u.test(output);
      if (
        running &&
        output.includes(nodePath) &&
        output.includes(expectedScript)
      ) {
        if (attempts > 1) {
          log("info", "helm_service_start_waited", {
            label,
            attempts,
            latency_ms: now() - startedAt,
          });
        }
        break;
      }
      if (now() >= deadline) {
        log("error", "helm_service_start_timeout", {
          label,
          attempts,
          running,
          latency_ms: now() - startedAt,
        });
        throw new Error(
          `Helm launchd service ${label} is not running from the active source and packaged Node`,
        );
      }
      // eslint-disable-next-line no-await-in-loop -- launchd restart polling is sequential.
      await sleep(HELM_SERVICE_POLL_INTERVAL_MS);
    }
  }
}

export const HELM_ACTIVE_RUNS_WAIT_MS = 10 * 60_000;
export const HELM_ACTIVE_RUNS_RETRY_MS = 15_000;

// Helm refuses while runs it launched are live, and on a busy host heartbeats start every few
// minutes, so one try keeps losing. A refusal changes nothing: wait and retry to a deadline (ac-8xmoh).
const ACTIVE_RUNS = "active_runs_in_progress";
const mayWaitForRuns = (error, waited) =>
  error.refusal_code === ACTIVE_RUNS &&
  waited + HELM_ACTIVE_RUNS_RETRY_MS <= HELM_ACTIVE_RUNS_WAIT_MS;

function withWait(error, attempt, waited) {
  if (error.refusal_code === ACTIVE_RUNS && attempt > 1) {
    error.message += ` (still refused after waiting ${waited} ms)`;
  }
  return error;
}

export async function retryHelmActiveRunsRefusal({ run, now, sleep, log }) {
  const started = now();
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await run();
    } catch (error) {
      const waited = now() - started;
      if (!mayWaitForRuns(error, waited))
        throw withWait(error, attempt, waited);
      log("warn", "helm_service_update_waiting_for_runs", {
        attempt,
        retry_in_ms: HELM_ACTIVE_RUNS_RETRY_MS,
        remaining_ms: HELM_ACTIVE_RUNS_WAIT_MS - waited,
      });
      await sleep(HELM_ACTIVE_RUNS_RETRY_MS);
    }
  }
}
