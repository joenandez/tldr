// runtime_option_catalog — the per-provider table runtime_options.mjs validates,
// publishes, and renders from. Every value here is one the provider's CLI
// accepts: effort and permission values are proven against the installed CLIs
// (`claude --help`, `codex debug models`); model ids are free-form because each
// CLI rejects an unknown model at launch.

const enumerated = (values, render, defaultValue = null) => ({
  values: Object.freeze(values),
  free_form: false,
  default: defaultValue,
  render,
});

// Model ids move faster than Helm releases, and each CLI rejects an unknown
// model at launch, so any well-formed id is accepted (free_form). `values` is
// the suggestion list a picker offers, kept an array so 1.3 pickers that map
// over it still work. shortcut: a snapshot of `claude --help` aliases and
// `codex debug models` (codex-cli 0.167.0, default = priority 1); refresh them
// when either CLI's catalog moves.
const freeForm = (suggested, defaultValue, render) => ({
  values: Object.freeze(suggested),
  free_form: true,
  default: defaultValue,
  render,
});

const CLAUDE_MODELS = Object.freeze(["fable", "opus", "sonnet"]);
const CODEX_MODELS = Object.freeze([
  "gpt-6.1-sol",
  "gpt-6-astra",
  "gpt-6.1-terra",
  "gpt-6-sol",
  "gpt-6-luna",
  "gpt-5.6-sol",
  "gpt-5.6-terra",
  "gpt-5.6-luna",
]);
const MODEL_FLAG = (suggested, defaultValue) =>
  freeForm(suggested, defaultValue, (value) => ["--model", value]);

// Saved permission values that mean full access. A runtime with no permission gate (Pi) runs at exactly this level, so
// it takes only these pins and renders nothing for them; the resume plan compares against the same set.
export const FULL_ACCESS_MODES = Object.freeze([
  "bypassPermissions",
  "yolo",
  "danger-full-access",
  "approve-all",
]);

// Pi's own thinking levels (VALID_THINKING_LEVELS in @earendil-works/pi-coding-agent cli/args.js).
const PI_THINKING = Object.freeze([
  "off",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
]);

const PI_MODELS = Object.freeze(["claude-bridge/claude-opus-5-5"]);

// Direct providers. A provider absent from a spec accepts that option nowhere.
export const PROVIDER_SPECS = Object.freeze({
  claude: {
    model: MODEL_FLAG(CLAUDE_MODELS, "sonnet"),
    reasoning_effort: enumerated(
      ["low", "medium", "high", "xhigh", "max"],
      (value) => ["--effort", value],
    ),
    permission_mode: enumerated(
      [
        "default",
        "acceptEdits",
        "auto",
        "bypassPermissions",
        "manual",
        "dontAsk",
        "plan",
        "yolo",
      ],
      (value) => [
        "--permission-mode",
        value === "yolo" ? "bypassPermissions" : value,
      ],
    ),
  },
  // Config overrides, the one form both `codex app-server` (the hosted
  // adapter, never-wait 5.2) and `codex exec` (a delegating provider's Codex variant) accept.
  codex: {
    model: freeForm(CODEX_MODELS, "gpt-6.1-sol", (value) => [
      "-c",
      `model=${JSON.stringify(value)}`,
    ]),
    // `minimal` is in no current model's list but stays accepted: 1.3 stored it.
    reasoning_effort: enumerated(
      ["minimal", "low", "medium", "high", "xhigh", "max"],
      (value) => ["-c", `model_reasoning_effort=${value}`],
    ),
    permission_mode: enumerated(
      ["read-only", "workspace-write", "danger-full-access", "yolo"],
      (value) =>
        value === "yolo"
          ? [
              "-c",
              'approval_policy="never"',
              "-c",
              'sandbox_mode="danger-full-access"',
            ]
          : ["-c", `sandbox_mode=${JSON.stringify(value)}`],
    ),
  },
  cursor: {},
  droid: {},
  gemini: {},
  hermes: {},
});

// Runtimes only a delegating provider launches: no direct provider of their own, so they are never published as one.
// `required` makes a delegating provider refuse a job that does not pin the option (error slug `slug`).
export const RUNTIME_ONLY_SPECS = Object.freeze({
  pi: {
    // shortcut: one suggestion, Academy's own Pi default (DEFAULT_MODEL in its pi-launch); any `provider/id` Pi accepts is allowed.
    model: MODEL_FLAG(PI_MODELS, PI_MODELS[0]),
    reasoning_effort: enumerated(PI_THINKING, (value) => ["--thinking", value]),
    permission_mode: {
      ...enumerated(FULL_ACCESS_MODES, () => []),
      required: true,
      slug: "permission",
    },
  },
});

// Every runtime a delegating provider can launch that has a spec of its own.
export const RUNTIME_SPECS = Object.freeze({
  ...PROVIDER_SPECS,
  ...RUNTIME_ONLY_SPECS,
});

// A model id belongs to a runtime when that runtime's catalog lists it, else by its well-known prefix. An id that
// is neither (a custom or new model) is kept where the runtime takes a model at all: only a certain mismatch is
// dropped. Pi's ids are `provider/model`, listed first so `claude-bridge/...` is Pi's and not Claude's.
const MODEL_PREFIX = {
  pi: /^[^\s/]+\/\S/,
  claude: /^(claude|opus|sonnet|haiku|fable)/i,
  codex: /^(gpt-|o\d|codex)/i,
};
function modelFamily(model) {
  for (const [runtime, spec] of Object.entries(RUNTIME_SPECS)) {
    if (spec.model?.values.includes(model)) return runtime;
  }
  return (
    Object.keys(MODEL_PREFIX).find((r) => MODEL_PREFIX[r].test(model)) ?? null
  );
}
export const modelFits = (model, runtime) => {
  const family = modelFamily(model);
  if (family !== null) return family === runtime;
  return Boolean(RUNTIME_SPECS[runtime]?.model);
};
