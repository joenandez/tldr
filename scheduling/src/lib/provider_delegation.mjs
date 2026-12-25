// provider_delegation — facts about providers that launch another runtime.
//
// A provider adapter declares them in its manifest's `delegates` block: the
// provider_config key that names the delegated runtime, the default and the
// allowed runtimes, the provider_config field that names the agent to run, and
// strict option specs for runtimes that need their own. Core reads them here
// instead of naming any provider.

import {
  getBuiltinRegistry,
  getRegistry,
} from "./adapters/builtin_registry.mjs";
import { RUNTIME_ONLY_SPECS } from "./runtime_option_catalog.mjs";

const compiled = new WeakMap();

const isObject = (value) =>
  Boolean(value) && typeof value === "object" && !Array.isArray(value);

function validateRuntimeOptionSpecs(runtimeOptions) {
  if (!isObject(runtimeOptions)) {
    throw new Error("manifest: delegates.runtime_options must be an object");
  }
  for (const [runtime, options] of Object.entries(runtimeOptions)) {
    if (!isObject(options)) {
      throw new Error(
        `manifest: delegates.runtime_options.${runtime} must be an object`,
      );
    }
    for (const [field, option] of Object.entries(options)) {
      const listed = isObject(option) && [option.values, option.argv];
      if (!listed || !listed.every(Array.isArray)) {
        throw new Error(
          `manifest: delegates.runtime_options.${runtime}.${field} needs values and argv lists`,
        );
      }
    }
  }
}

// Throws when a manifest's `delegates` block is malformed.
export function validateDelegates(delegates) {
  if (!isObject(delegates)) {
    throw new Error("manifest: delegates must be an object");
  }
  for (const key of ["config_key", "default", "required_config"]) {
    if (typeof delegates[key] !== "string" || !delegates[key]) {
      throw new Error(`manifest: delegates.${key} must be a non-empty string`);
    }
  }
  const { runtimes } = delegates;
  if (
    !Array.isArray(runtimes) ||
    runtimes.length === 0 ||
    !runtimes.every((runtime) => typeof runtime === "string")
  ) {
    throw new Error(
      "manifest: delegates.runtimes must be a non-empty list of strings",
    );
  }
  if (!runtimes.includes(delegates.default)) {
    throw new Error(
      "manifest: delegates.default must be one of delegates.runtimes",
    );
  }
  validateRuntimeOptionSpecs(delegates.runtime_options ?? {});
}

function compileOptionSpec(option) {
  const argv = option.argv;
  return {
    values: Object.freeze([...option.values]),
    free_form: false,
    default: null,
    render: (value) => argv.map((arg) => (arg === "{value}" ? value : arg)),
  };
}

// Builds {config_key, default, runtimes, required_config, specs, rules} from a manifest `delegates` block.
export function compileDelegation(provider, delegates) {
  if (!delegates || typeof delegates !== "object") return null;
  if (compiled.has(delegates)) return compiled.get(delegates);
  const specs = Object.create(null);
  const rules = Object.create(null);
  for (const [runtime, options] of Object.entries(
    delegates.runtime_options || {},
  )) {
    specs[runtime] = Object.create(null);
    rules[runtime] = Object.create(null);
    for (const [field, option] of Object.entries(options)) {
      specs[runtime][field] = compileOptionSpec(option);
      rules[runtime][field] = {
        required: option.required === true,
        slug: option.error_slug || field,
      };
    }
  }
  // A runtime with no direct provider brings its own strict specs unless the manifest declares them.
  for (const runtime of delegates.runtimes) {
    const own = RUNTIME_ONLY_SPECS[runtime];
    if (!own || specs[runtime]) continue;
    specs[runtime] = own;
    rules[runtime] = Object.fromEntries(
      Object.entries(own).map(([field, option]) => [
        field,
        { required: option.required === true, slug: option.slug || field },
      ]),
    );
  }
  const delegation = Object.freeze({
    provider,
    config_key: delegates.config_key,
    default: delegates.default,
    runtimes: Object.freeze([...delegates.runtimes]),
    required_config: delegates.required_config,
    specs,
    rules,
  });
  compiled.set(delegates, delegation);
  return delegation;
}

// A HELM_ADAPTERS_DIR manifest written before `delegates:` existed keeps the
// built-in manifest's block for the same provider name.
function delegatesOf(name, raw) {
  return raw?.delegates ?? getBuiltinRegistry().get(name)?.raw?.delegates;
}

export function delegationOf(doc) {
  return compileDelegation(doc.name, delegatesOf(doc.name, doc));
}

export function delegationFor(provider) {
  if (!provider) return null;
  return delegationOf({
    name: provider,
    ...getRegistry().get(provider)?.raw,
  });
}

export function delegatingProviders() {
  return getRegistry()
    .list()
    .map((adapter) => delegationOf(adapter.raw))
    .filter(Boolean);
}

export function isKnownProvider(provider) {
  return getRegistry().has(provider);
}

// The runtime a job delegates to: the stored value when allowed, else the default.
export function delegatedRuntime(delegation, providerConfig) {
  const runtime = providerConfig?.[delegation.config_key];
  return delegation.runtimes.includes(runtime) ? runtime : delegation.default;
}

// The capture spec a delegating provider's manifest variant declares for a delegated runtime, or null.
// An override that omits the start-event signature keeps the built-in manifest's.
export function delegatedCaptureSpec(agent) {
  const captureOf = (raw) => raw?.variants?.[agent]?.session_id?.capture;
  for (const adapter of getRegistry().list()) {
    if (!delegationOf(adapter.raw)) continue;
    const own = captureOf(adapter.raw);
    const builtin = captureOf(getBuiltinRegistry().get(adapter.name)?.raw);
    if (own || builtin) {
      return { ...builtin, ...own, match: own?.match ?? builtin?.match };
    }
  }
  return null;
}
