// One identity record: does a parsed line belong to a capture spec, and what
// does it claim? Pure helpers behind the line-buffered parser in identity_capture.mjs.

export function resolveJsonPath(obj, path) {
  if (!path || typeof path !== "string") return undefined;
  const cleaned = path.replace(/^\$\.?/, "");
  return cleaned
    .split(".")
    .filter(Boolean)
    .reduce(
      (cur, part) =>
        cur === null || cur === undefined ? undefined : cur[part],
      obj,
    );
}

export const isObject = (value) =>
  Boolean(value) && typeof value === "object" && !Array.isArray(value);

const matchesPredicate = (record, match) =>
  !isObject(match) ||
  Object.entries(match).every(([key, value]) => record[key] === value);

export function formatValue(value, spec) {
  const text = value === undefined || value === null ? "" : String(value);
  const patternOk =
    !spec.value_pattern || new RegExp(spec.value_pattern).test(text);
  return text.trim() && patternOk ? text : null;
}

const squash = (text) => text.replace(/\s+/g, "");

const lastKey = (path) =>
  String(path || "")
    .split(".")
    .pop();

// Quoted needles of the declared runtime rules: the id key, the runtime key and each
// predicate field as a key:value pair (whitespace squashed).
function ruleNeedles(spec) {
  const rules = Object.values(spec.runtime_rules || {});
  if (!rules.length) return [];
  const pairs = rules.flatMap((rule) =>
    Object.entries(rule.match || {}).map(
      ([key, value]) =>
        `${JSON.stringify(key)}:${squash(JSON.stringify(value))}`,
    ),
  );
  return [
    `"${lastKey(spec.path)}"`,
    `"${lastKey(spec.runtime_path)}"`,
    ...pairs,
  ];
}

// The text ends inside a needle, past its key name (`{"type`, `"type":"sys`): it may still become it.
const endsInside = (flat, needle) => {
  const keyEnd = needle.indexOf('"', 1);
  const min = keyEnd < 0 ? needle.length : keyEnd;
  for (let len = needle.length - 1; len >= min; len -= 1) {
    if (flat.endsWith(needle.slice(0, len))) return true;
  }
  return false;
};

// A line that cannot be parsed but reads like one of this spec's identity records, or
// could still become a runtime's identity event (any rule field or the id key, whole or cut).
export function looksLikeIdentity(text, spec) {
  if (!text.startsWith("{")) return false;
  const flat = squash(text);
  const needles = isObject(spec.match)
    ? Object.entries(spec.match).map(
        ([key, value]) =>
          `${JSON.stringify(key)}:${squash(JSON.stringify(value))}`,
      )
    : [`"${lastKey(spec.path)}"`];
  return (
    needles.every((needle) => flat.includes(needle)) ||
    ruleNeedles(spec).some(
      (needle) => flat.includes(needle) || endsInside(flat, needle),
    )
  );
}

export const failure = (kind, detail) => ({
  status: kind === "conflict" || kind === "foreign" ? kind : "malformed",
  reason: `session_identity_${kind}`,
  detail,
});

// First broken rule of an identity record: [kind, detail], or null.
function recordProblem({ record, id, named, bind, rule }) {
  const foreignKey = ["job_id", "run_id"].find(
    (key) =>
      record[key] !== undefined && bind?.[key] && record[key] !== bind[key],
  );
  const badRuntime =
    named !== undefined && (typeof named !== "string" || !named.trim());
  const hit = [
    [id === null, "malformed", "identity record without a valid id"],
    // A record naming a ruled runtime is that runtime's identity event or nothing.
    [
      Boolean(rule) && !matchesPredicate(record, rule.match),
      "malformed",
      `record names runtime ${named} without its identity event`,
    ],
    [
      Boolean(foreignKey),
      "foreign",
      `identity record names another ${foreignKey}`,
    ],
    [badRuntime, "malformed", "identity record with an invalid runtime"],
  ].find(([broken]) => broken);
  return hit ? hit.slice(1) : null;
}

/**
 * @returns {null | {problem: string[]} | {id: string, runtime: string|null}}
 *   null when the record is not an identity record for this spec.
 */
export function readRecord(record, spec, bind) {
  if (!isObject(record) || !matchesPredicate(record, spec.match)) return null;
  const named = spec.runtime_path
    ? resolveJsonPath(record, spec.runtime_path)
    : undefined;
  // A runtime with a rule always announces an identity: a missing id is malformed too.
  const rule =
    typeof named === "string" ? spec.runtime_rules?.[named.trim()] : null;
  const raw = resolveJsonPath(record, spec.path);
  if (raw === undefined && !isObject(spec.match) && !rule) return null;
  const id = formatValue(raw, { ...spec, ...rule });
  const problem = recordProblem({ record, id, named, bind, rule });
  return problem
    ? { problem }
    : { id, runtime: named === undefined ? null : named.trim() };
}

function wholeValue(spec, text) {
  if (spec.parse === "regex") return text.match(new RegExp(spec.pattern))?.[1];
  try {
    return resolveJsonPath(JSON.parse(text), spec.path);
  } catch {
    return undefined;
  }
}

// A whole text (json or regex parse): none | captured | failed.
export function evaluateWhole(spec, text) {
  const value = wholeValue(spec, text);
  if (value === undefined) return { state: "none" };
  const id = formatValue(value, spec);
  return id === null
    ? { state: "failed", failure: failure("malformed", "invalid session id") }
    : { state: "captured", id };
}
