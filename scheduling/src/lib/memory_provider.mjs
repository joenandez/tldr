// MemoryProvider — the seam between Helm's job launch and an optional job-memory integration.
//
// A provider is `{ detect, plan, afterRun, serviceEnv }`:
//   detect({ env, requestedMode, wrapperPath }) -> boolean   is the integration present for this launch
//   plan({ command, args, cwd, env, requestedMode, wrapperPath }) -> { command, args, env, memory }
//   scrubEnv(env) -> env                                     optional: drop inherited env this integration owns, applied on every launch
//   afterRun(memory, stderr) -> memory                       refine the evidence from the run's stderr
//   serviceEnv(env) -> { env, activity }                     env to bake into the service, and an activity event
// Integrations register in ./integrations/index.mjs. With none present, the no-op
// provider runs the command directly, silently: nothing is read, nothing is logged,
// and only the inherited env that integrations own is dropped.

import { memoryProviders } from "./integrations/index.mjs";
import { memoryEvidence } from "./memory_evidence.mjs";

// Every integration names the inherited env it owns (`scrubEnv`); the no-op launch drops it too.
const scrubInheritedMemoryEnv = (env) =>
  memoryProviders.reduce(
    (current, provider) => provider.scrubEnv?.(current) ?? current,
    env,
  );

export const NO_OP_MEMORY_PROVIDER = Object.freeze({
  name: "none",
  detect: () => true,
  plan({ command, args = [], cwd, env = {}, requestedMode = "read+write" }) {
    return {
      command,
      args,
      env: scrubInheritedMemoryEnv(env),
      memory: memoryEvidence({
        requestedMode,
        effectiveMode: "off",
        reason: requestedMode === "off" ? "operator_off" : "no_provider",
        cwd,
      }),
    };
  },
  afterRun: (memory) => memory,
  serviceEnv: () => ({ env: {}, activity: null }),
});

export function selectMemoryProvider(launch) {
  return (
    memoryProviders.find((provider) => provider.detect(launch)) ||
    NO_OP_MEMORY_PROVIDER
  );
}

export function refineMemoryAfterRun(memory, stderr = "") {
  return memoryProviders.reduce(
    (current, provider) => provider.afterRun(current, stderr),
    memory,
  );
}

// Env to bake into the installed service, and the activity events to record, from every provider.
export function memoryServiceEnv(env = process.env) {
  const baked = {};
  const activity = [];
  for (const provider of memoryProviders) {
    const result = provider.serviceEnv(env);
    Object.assign(baked, result.env);
    if (result.activity) activity.push(result.activity);
  }
  return { env: baked, activity };
}
