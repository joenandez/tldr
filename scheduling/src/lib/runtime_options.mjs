// runtime_options — per-provider agent runtime options for scheduled work.
//
// The runtime option catalog drives validation, published capabilities and
// launch arguments. Reject unsupported values instead of silently dropping them.
//
// Stored under `execution_hints.provider_config.runtime_options`. Assignment
// creation requires permission_mode; the other launch argv only changes for
// jobs that explicitly opt in. `execution_hints.model` is mirrored alongside
// it because that is Helm's canonical model field.

import { ASSIGNMENTS_COMMAND } from "./helm_context.mjs";
import { modelFits, PROVIDER_SPECS } from "./runtime_option_catalog.mjs";
import {
  delegationOf,
  delegatingProviders,
  delegationFor,
} from "./provider_delegation.mjs";

export const RUNTIME_OPTION_FIELDS = Object.freeze([
  "model",
  "reasoning_effort",
  "permission_mode",
]);

export const ASSIGNMENTS_CONTRACT_VERSION = "1.9";
export const ASSIGNMENTS_CAPABILITIES = Object.freeze([
  "assignments.list.all-scopes",
  "assignments.runs.all-scopes",
  "assignments.all-scopes.partial",
  "assignments.skill.read",
  "assignments.run-contract.v1",
  "assignments.completion-delivery",
  "assignments.logs.json",
  "tasks.events.daemon",
  "assignments.academy-copilot-start.v1",
  "assignments.update.skill-path",
  "assignments.list.include-tasks",
  "assignments.runtime-catalog.v2",
  "sessions.origin.read",
  "messaging.sender-cwd",
  "assignments.list.tags",
  "assignments.list.metadata",
  "helm.next-work-check.v1",
  "assignments.academy-pi.v1",
]);

export const RUNTIME_OPTION_FLAGS = Object.freeze({
  model: "model",
  reasoning_effort: "reasoning-effort",
  permission_mode: "permission-mode",
});

export function resolveOptionTarget(provider, providerConfig = null) {
  const delegate = delegationFor(provider);
  if (!delegate) {
    return { provider, runtime: null, spec: PROVIDER_SPECS[provider] || null };
  }
  const runtime = providerConfig?.[delegate.config_key] || delegate.default;
  return {
    provider,
    runtime,
    spec: delegate.runtimes.includes(runtime)
      ? delegate.specs[runtime] || PROVIDER_SPECS[runtime] || null
      : null,
  };
}

function supportedOptionsFor(spec) {
  return RUNTIME_OPTION_FIELDS.filter((field) => Boolean(spec?.[field]));
}

function describeOptions(spec) {
  const described = {};
  for (const field of RUNTIME_OPTION_FIELDS) {
    const option = spec?.[field];
    described[field] = option
      ? {
          supported: true,
          values: option.values,
          default: option.default || null,
          free_form: option.free_form,
        }
      : { supported: false, values: null, default: null, free_form: false };
  }
  return described;
}

// Published discovery payload: every provider/runtime pair a client can target,
// with all three option fields always present so rendering is table-driven.
export function runtimeOptionCapabilities() {
  const entries = Object.keys(PROVIDER_SPECS).map((provider) => ({
    provider,
    runtime: null,
    options: describeOptions(PROVIDER_SPECS[provider]),
  }));
  for (const delegate of delegatingProviders()) {
    for (const runtime of delegate.runtimes) {
      entries.push({
        provider: delegate.provider,
        runtime,
        options: describeOptions(
          delegate.specs[runtime] || PROVIDER_SPECS[runtime],
        ),
        delegates_via: delegate.config_key,
      });
    }
  }
  entries.sort((a, b) => {
    const left = `${a.provider} ${a.runtime || ""}`;
    const right = `${b.provider} ${b.runtime || ""}`;
    return left < right ? -1 : left > right ? 1 : 0;
  });
  return {
    contract_version: ASSIGNMENTS_CONTRACT_VERSION,
    providers: entries,
    capabilities: ASSIGNMENTS_CAPABILITIES,
  };
}

// Reads the three flags. `null` (the string) clears a stored value, matching the
// existing convention on this CLI's provider flags.
export function readRuntimeOptionFlags(flags = {}, permissionRequired = false) {
  const permission = flags[RUNTIME_OPTION_FLAGS.permission_mode];
  if (
    permissionRequired &&
    (permission === undefined || permission === true || permission === "null")
  ) {
    return {
      error: {
        code: "permission_mode_required",
        message: `--permission-mode is required and must be non-null; inspect provider-native choices with '${ASSIGNMENTS_COMMAND} runtime-options'`,
      },
    };
  }
  const patch = {};
  for (const field of RUNTIME_OPTION_FIELDS) {
    const raw = flags[RUNTIME_OPTION_FLAGS[field]];
    if (raw === undefined) continue;
    if (raw === true) {
      return {
        error: {
          code: "runtime_option_invalid_value",
          message: `--${RUNTIME_OPTION_FLAGS[field]} requires a value`,
          details: { option: field },
        },
      };
    }
    patch[field] = raw === "null" ? null : String(raw);
  }
  return { patch, present: Object.keys(patch).length > 0 };
}

// A free-form value becomes one argv element, so it only has to be a single
// token that no CLI could read as a flag: no leading dash, no whitespace.
const WELL_FORMED_ID = /^[^\s-][^\s]*$/;

function unsupportedError(field, target) {
  const supported = supportedOptionsFor(target.spec);
  const label = target.runtime
    ? `${target.provider} (runtime ${target.runtime})`
    : target.provider;
  return {
    code: "runtime_option_unsupported",
    message: `provider ${label} does not accept --${RUNTIME_OPTION_FLAGS[field]}; it accepts: ${supported.length ? supported.join(", ") : "no runtime options"}`,
    details: {
      option: field,
      provider: target.provider,
      runtime: target.runtime,
      supported_options: supported,
    },
  };
}

// Validates a patch against the provider it will run under. Returns
// {options} on success or {error} — never a silently narrowed patch.
export function validateRuntimeOptions({
  provider,
  providerConfig = null,
  patch = {},
  existing = null,
}) {
  const fields = RUNTIME_OPTION_FIELDS.filter(
    (field) => patch[field] !== undefined,
  );
  if (fields.length === 0) return { options: existing || null };
  if (!provider) {
    return {
      error: {
        code: "runtime_options_require_provider",
        message: `runtime options need a provider; pass --provider (accepted values: ${ASSIGNMENTS_COMMAND} runtime-options)`,
        details: { options: fields },
      },
    };
  }
  const target = resolveOptionTarget(provider, providerConfig);
  for (const field of fields) {
    const value = patch[field];
    if (value === null) continue;
    const option = target.spec?.[field];
    if (!option) return { error: unsupportedError(field, target) };
    if (option.free_form && !WELL_FORMED_ID.test(value)) {
      return {
        error: {
          code: "runtime_option_invalid_value",
          message: `--${RUNTIME_OPTION_FLAGS[field]}=${value} is not a well-formed id; suggested values: ${option.values.join(", ")}`,
          details: {
            option: field,
            value,
            provider: target.provider,
            runtime: target.runtime,
          },
        },
      };
    }
    if (!option.free_form && option.values && !option.values.includes(value)) {
      return {
        error: {
          code: "runtime_option_invalid_value",
          message: `--${RUNTIME_OPTION_FLAGS[field]}=${value} is not accepted by ${target.runtime || target.provider}; accepted values: ${option.values.join(", ")}`,
          details: {
            option: field,
            value,
            provider: target.provider,
            runtime: target.runtime,
            accepted_values: option.values,
          },
        },
      };
    }
  }
  const merged = { ...(existing || {}) };
  for (const field of fields) {
    if (patch[field] === null) delete merged[field];
    else merged[field] = patch[field];
  }
  return { options: Object.keys(merged).length > 0 ? merged : null };
}

export function storedRuntimeOptions(providerConfig) {
  const stored = providerConfig?.runtime_options;
  if (!stored || typeof stored !== "object" || Array.isArray(stored))
    return null;
  return stored;
}

// A model is pinned in two places: execution_hints.model (Helm's canonical field; `helm-tasks --model` writes only
// this) and provider_config.runtime_options.model (`assignments --model` writes both). Where they differ, only a direct
// write to the canonical field can have made them differ, and it is the later one, so it wins; the typed option is the
// fallback. Launch, the model fit and the resume binding all read the model here, once.
export function effectiveModel(job) {
  const hints = job?.execution_hints;
  return (
    hints?.model ??
    job?.execution?.model ??
    storedRuntimeOptions(hints?.provider_config)?.model ??
    null
  );
}

// The stored options with the effective model resolved in: what a launch renders and a binding stamps.
export function effectiveRuntimeOptions(job) {
  const stored = storedRuntimeOptions(job?.execution_hints?.provider_config);
  const model = effectiveModel(job);
  return model === null ? stored : { ...stored, model };
}

// Problems with the declared options: a missing required value, or one outside the manifest's values.
function declaredOptionErrors({ prefix, rules, specs, options }) {
  const errors = [];
  for (const [field, rule] of Object.entries(rules)) {
    const value = options?.[field];
    if (value === undefined || value === null) {
      if (rule.required) errors.push(`${prefix}_${rule.slug}_required`);
    } else if (
      !specs[field].free_form &&
      !specs[field].values.includes(value)
    ) {
      errors.push(`${prefix}_${rule.slug}_invalid`);
    }
  }
  return errors;
}

// Errors for a delegating provider's runtime that declares its own strict option
// specs in the manifest. Codes keep the stored `execution_hints_<provider>_<runtime>_<option>_<problem>` shape.
// `manifest` is the adapter's parsed manifest when the caller already holds it.
export function delegatedRuntimeOptionErrors(job, manifest = null) {
  const hints = job?.execution_hints;
  const delegate = manifest
    ? delegationOf(manifest)
    : delegationFor(hints?.provider);
  const runtime = hints?.provider_config?.[delegate?.config_key];
  const rules = delegate && delegate.rules[runtime];
  if (!rules || hints.provider !== delegate.provider) return [];
  const prefix = `execution_hints_${delegate.provider}_${runtime}`;
  const options = hints.provider_config.runtime_options;
  const errors = [];
  if (!rules.model && hints.model !== undefined && hints.model !== null) {
    errors.push(`${prefix}_model_unsupported`);
  }
  const model = effectiveModel(job);
  if (
    delegate.provider === "academy" &&
    rules.model &&
    model !== null &&
    !modelFits(model, runtime)
  ) {
    errors.push(`${prefix}_model_invalid`);
  }
  errors.push(
    ...declaredOptionErrors({
      prefix,
      rules,
      specs: delegate.specs[runtime],
      options,
    }),
  );
  for (const field of RUNTIME_OPTION_FIELDS) {
    if (!rules[field] && options?.[field] !== undefined) {
      errors.push(`${prefix}_${field}_unsupported`);
    }
  }
  return errors;
}

export function assertDelegatedRuntimeOptions(job, manifest) {
  const errors = delegatedRuntimeOptionErrors(job, manifest);
  if (errors.length > 0) {
    throw new Error(
      `manifest: invalid ${manifest.name} runtime options: ${errors.join(", ")}`,
    );
  }
}

// Published shape: every field always present, null when unset.
export function publishedRuntimeOptions(job) {
  const stored = storedRuntimeOptions(job?.execution_hints?.provider_config);
  const published = {};
  for (const field of RUNTIME_OPTION_FIELDS) {
    published[field] = stored?.[field] ?? null;
  }
  return published;
}

// Writes validated options into execution_hints, mirroring model into Helm's
// canonical execution_hints.model so every existing model reader still sees it.
//
// `patch` is the caller's raw flag patch. A model set through another path
// (helm-tasks update --model writes execution_hints.model directly) must
// survive an unrelated runtime-option update, so the mirror only clears the
// field when the caller explicitly passed the documented literal `null`.
export function applyRuntimeOptions(executionHints, options, patch = null) {
  const config = { ...(executionHints.provider_config || {}) };
  if (options && Object.keys(options).length > 0) {
    config.runtime_options = options;
  } else {
    delete config.runtime_options;
  }
  const next = { ...executionHints };
  if (Object.keys(config).length > 0) next.provider_config = config;
  else delete next.provider_config;
  if (options?.model !== undefined && options?.model !== null) {
    next.model = options.model;
  } else if (patch && patch.model === null) {
    next.model = null;
  }
  return next;
}

// Renders the launch flags for a job's stored options and splices them in ahead
// of the prompt, where a provider expects its own flags.
export function insertRuntimeOptionArgv({
  argv,
  rawArgv,
  provider,
  providerConfig,
  options = storedRuntimeOptions(providerConfig),
}) {
  if (!options || !Array.isArray(argv)) return argv;
  const target = resolveOptionTarget(provider, providerConfig);
  const rendered = [];
  for (const field of RUNTIME_OPTION_FIELDS) {
    const value = options[field];
    const option = target.spec?.[field];
    if (value === null || value === undefined || !option) continue;
    rendered.push(...option.render(String(value)));
  }
  if (rendered.length === 0) return argv;
  const promptIndex = (rawArgv || []).findIndex(
    (entry) => typeof entry === "string" && entry.includes("{{prompt}}"),
  );
  const at = promptIndex >= 0 ? promptIndex : argv.length;
  return [...argv.slice(0, at), ...rendered, ...argv.slice(at)];
}
