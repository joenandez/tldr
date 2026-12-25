import fs from "node:fs";
import { readHookSettings } from "./hooks_install_io.mjs";
import { isOwned } from "./codex_legacy_hooks_plan.mjs";

export async function verifyCleanup({
  verdict,
  codexHome,
  realFile,
  file,
  before,
  mapping,
}) {
  const after = await verdict({ codexHome });
  if (after.source !== "codex")
    throw new Error(
      `Codex could not verify legacy hook removal: ${after.reason ?? after.source}`,
    );
  const afterSettings = readHookSettings(realFile).value;
  if (
    Object.values(afterSettings.hooks ?? {})
      .flat()
      .some((group) => (group?.hooks ?? []).some(isOwned))
  )
    throw new Error(
      "Codex still lists legacy tldr hook declarations after cleanup",
    );
  for (const [oldKey, mapped] of mapping) {
    if (!oldKey.startsWith("/file:")) continue;
    const [, event, oldGroup, oldHook] = oldKey.split(":");
    const oldStateKey = `${file}:${event}:${oldGroup}:${oldHook}`;
    const prior = before.hooks.find((hook) => hook.key === oldStateKey);
    const [newGroup, newHook] = mapped;
    const newKey = `${file}:${event}:${newGroup}:${newHook}`;
    const current = after.hooks.find((hook) => hook.key === newKey);
    if (prior && current?.trustStatus !== prior.trustStatus)
      throw new Error(
        `Codex trust changed for a surviving hook during cleanup (${newKey})`,
      );
    if (prior && current?.enabled !== prior.enabled)
      throw new Error(
        `Codex enabled state changed for a surviving hook during cleanup (${newKey})`,
      );
  }
}

const canonical = (value) =>
  value && typeof value === "object" && !Array.isArray(value)
    ? Object.fromEntries(
        Object.keys(value)
          .sort()
          .map((key) => [key, canonical(value[key])]),
      )
    : Array.isArray(value)
      ? value.map(canonical)
      : value;
const same = (a, b) =>
  JSON.stringify(canonical(a)) === JSON.stringify(canonical(b));
export { same };

export async function rollbackCleanup({
  error,
  realFile,
  backup,
  originalBytes,
  plannedBytes,
  mode,
  writeSettings,
  configAttempted,
  verdict,
  codexHome,
  editsByKey,
  originalState,
  writeConfig,
}) {
  const currentBytes = fs.readFileSync(realFile, "utf8");
  if (currentBytes !== originalBytes && currentBytes !== plannedBytes)
    throw new Error(
      `legacy hook cleanup failed and settings changed concurrently; backup retained at ${backup}: ${error.message}`,
    );
  if (currentBytes === plannedBytes && originalBytes !== null) {
    writeSettings(realFile, originalBytes, {
      mode,
      expectedContents: plannedBytes,
    });
    fs.chmodSync(realFile, mode);
  }
  if (configAttempted)
    await rollbackConfig({
      backup,
      verdict,
      codexHome,
      editsByKey,
      originalState,
      writeConfig,
    });
  fs.rmSync(backup, { force: true });
}

async function rollbackConfig({
  backup,
  verdict,
  codexHome,
  editsByKey,
  originalState,
  writeConfig,
}) {
  const current = await verdict({ codexHome });
  if (current.source !== "codex")
    throw new Error(
      `legacy hooks file was restored, but Codex trust rollback could not be confirmed; backup retained at ${backup}: ${current.reason ?? current.source}`,
    );
  const currentState = current.userLayer?.config?.hooks?.state ?? {};
  const applied = [];
  for (const [key, desired] of editsByKey) {
    const now = currentState[key] ?? {};
    if (same(now, originalState[key] ?? {})) continue;
    if (same(now, desired)) applied.push(key);
    else
      throw new Error(
        `legacy hooks file was restored, but Codex trust changed concurrently; backup retained at ${backup} (${key})`,
      );
  }
  if (applied.length === 0) return;
  const rollback = applied.map((key) => ({
    keyPath: `hooks.state.${JSON.stringify(key)}`,
    mergeStrategy: "replace",
    value: originalState[key] ?? {},
  }));
  const restored = await writeConfig({
    codexHome,
    edits: rollback,
    expectedVersion: current.userLayer?.version ?? null,
    filePath: current.userLayer?.file ?? null,
  });
  if (!restored.ok)
    throw new Error(
      `legacy hooks file was restored, but Codex trust rollback failed; backup retained at ${backup}: ${restored.reason}`,
    );
}
