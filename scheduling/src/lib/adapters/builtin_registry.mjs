import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createAdapterRegistry } from "./registry.mjs";

// Helm's own manifests (src/adapters), then HELM_ADAPTERS_DIR, whose manifests override by name.
const BUILTIN_ADAPTERS_DIR = resolve(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "..",
  "adapters",
);

let cachedRegistry = null;
let cachedRegistryKey = null;

export function getRegistry() {
  const override = process.env.HELM_ADAPTERS_DIR || "";
  const key = `${BUILTIN_ADAPTERS_DIR}::${override}`;
  if (cachedRegistry && cachedRegistryKey === key) return cachedRegistry;
  const dirs = [BUILTIN_ADAPTERS_DIR];
  if (override) dirs.push(override);
  cachedRegistry = createAdapterRegistry({ dirs });
  cachedRegistryKey = key;
  return cachedRegistry;
}

// Helm's own manifests only: the fallback for an override that predates a manifest block.
let cachedBuiltin = null;
export function getBuiltinRegistry() {
  cachedBuiltin ||= createAdapterRegistry({ dirs: [BUILTIN_ADAPTERS_DIR] });
  return cachedBuiltin;
}

export function resolveAdapter(job) {
  const provider = job.execution_hints?.provider;
  if (!provider) return null;
  return getRegistry().get(provider) || null;
}

/** The startup window the job's provider manifest declares (timeouts.startup_sec), in ms, or null. */
export function providerStartupWindowMs(job) {
  const sec = resolveAdapter(job)?.raw?.timeouts?.startup_sec;
  return Number.isInteger(sec) && sec > 0 ? sec * 1000 : null;
}
