// The wake invocation's typed parts: the saved permission level and the option argv a pinned model or
// effort render to. Nothing here reads report text or `resume_command`.

import { FULL_ACCESS_MODES } from "./runtime_option_catalog.mjs";
import { resumeRuntimeName } from "./scheduled_resume_runtimes.mjs";

// A saved permission value is the wake transport's full-access level, or no level the wake may run at.
export const permissionLevel = (mode) =>
  FULL_ACCESS_MODES.includes(mode) ? "full" : null;

/**
 * Why a wake may not run at the saved permission, or null. The saved level must be full access, and the wake must run
 * at that level: the entry's own wake mode where the request carries one (copilot), else the transport's fixed level.
 */
export function permissionGap(entry, savedMode, input) {
  const saved = permissionLevel(savedMode);
  if (saved !== entry.wakeLevel) return "saved_permission_not_full_access";
  const wake = entry.wakeMode
    ? permissionLevel(entry.wakeMode(input))
    : entry.wakeLevel;
  return wake === saved ? null : "wake_permission_differs";
}

/**
 * A model or effort pinned for one runtime's spec is never rendered into another runtime's argv. Permission is left
 * out: it is compared as a runtime-agnostic level (permissionGap), so an Academy run on Pi keeps its approved bypass.
 */
export function optionsRuntimeGap({ options, options_runtime: by }, runtime) {
  const pinned = [options.model, options.reasoning_effort].some(
    (value) => value !== null && value !== undefined,
  );
  return pinned && resumeRuntimeName(by) !== runtime
    ? "options_runtime_mismatch"
    : null;
}

/** The argv for the pinned model and effort, or null when a saved value does not render for the runtime. */
export function optionArgv(entry, options) {
  const argv = [];
  for (const field of ["model", "reasoning_effort"]) {
    const value = options[field];
    if (value === null) continue;
    const rule = entry.options[field];
    if (!rule?.valid(value)) return null;
    argv.push(...rule.render(value));
  }
  return argv;
}

// The runtime args are the whole argv, or what follows `--` in `academy run <agent> --runtime-once <rt> -- ...`.
// null: the invocation has no place for the argv.
export function insertOptions({ command, args, anchor, argv }) {
  if (argv.length === 0) return args;
  const wrapped = command === "academy" && args[0] === "run";
  const dashes = wrapped ? args.indexOf("--") : -1;
  const at = wrapped && dashes < 0 ? -1 : args.indexOf(anchor, dashes + 1);
  return at < 0 ? null : [...args.slice(0, at), ...argv, ...args.slice(at)];
}
