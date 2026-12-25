import { readFileSync, statSync } from "node:fs";

// Parses the index row by row. A row that does not parse is kept as `{ raw, line }` so the
// caller can tell whether it might concern its session; a missing file is empty, and any
// other read error is null (nothing can be said).
// One read serves every wake while the file is unchanged (path + inode + size + mtime), and a bad line warns once per
// read, not once per wake. shortcut: a rewrite that keeps inode, size and mtime to the ns is not seen; the index is
// append-only, so upgrade only if it is ever rewritten in place.
const cached = new Map();

function parseRows(text) {
  return text.split("\n").flatMap((raw, index) => {
    if (!raw) return [];
    try {
      const row = JSON.parse(raw);
      if (!row || typeof row !== "object") throw new TypeError("not a row");
      return [row];
    } catch {
      return [{ unparsed: true, raw, line: index + 1 }];
    }
  });
}

function statOf(path) {
  try {
    const { ino, size, mtimeMs } = statSync(path);
    return { signature: `${ino}:${size}:${mtimeMs}` };
  } catch (error) {
    return { missing: error?.code === "ENOENT" };
  }
}

const readText = (path) => {
  try {
    return readFileSync(path, "utf8");
  } catch {
    return null;
  }
};

export function readRowsLenient(path) {
  const { signature, missing } = statOf(path);
  const hit = signature ? cached.get(path) : null;
  if (hit && hit.signature === signature) return hit.rows;
  const text = signature ? readText(path) : null;
  if (text === null) return missing ? [] : null;
  const rows = parseRows(text);
  warnUnparsed(rows.filter((row) => row.unparsed));
  cached.set(path, { signature, rows });
  return rows;
}

function warnUnparsed(bad) {
  for (const { line } of bad) {
    process.stderr.write(
      `${JSON.stringify({ component: "helm", level: "warn", event: "identity_index_row_unparseable", line })}\n`,
    );
  }
}

// The index rows of a lookup keyed by `key` (a run id): every parsed row, with unrelated
// corrupt rows skipped and warned. Throws when the index cannot be read, or a corrupt row names `key`. The error's
// `kind` says which: unreadable, torn_tail (the only naming row is the last line: an append may be in progress), or
// corrupt_row.
const unreadable = (kind) =>
  Object.assign(new Error("session_identity_index_unreadable"), { kind });

// A corrupt row that names the key may be an append in progress: only when it is the index's last line and the only
// one naming the key. Any other position is damage that does not heal.
export const corruptKind = (all, naming) =>
  naming.length === 1 && all.at(-1) === naming[0] ? "torn_tail" : "corrupt_row";

export function readRowsFor(path, key) {
  const all = readRowsLenient(path);
  if (all === null) throw unreadable("unreadable");
  const naming = all.filter((row) => row.unparsed && row.raw.includes(key));
  if (naming.length > 0) {
    throw unreadable(corruptKind(all, naming));
  }
  return all.filter((row) => !row.unparsed);
}
