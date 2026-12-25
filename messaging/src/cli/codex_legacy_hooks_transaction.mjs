import fs from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { homedir } from "node:os";
import { codexConfigWrite, codexHooksVerdict } from "./codex_hooks_verdict.mjs";
import {
  readHookSettings,
  serializeHookSettings,
  atomicWriteHookSettings,
} from "./hooks_install_io.mjs";
import {
  ownedHookCount,
  planned,
  desiredState,
} from "./codex_legacy_hooks_plan.mjs";
import {
  rollbackCleanup,
  verifyCleanup,
} from "./codex_legacy_hooks_transaction_checks.mjs";

export async function removeLegacyCodexHooks(options = {}) {
  const prepared = await prepareCleanup(options);
  if (!prepared) return { removed: 0 };
  return applyCleanup({ ...options, ...prepared });
}

async function prepareCleanup({
  codexHome = process.env.CODEX_HOME || path.join(homedir(), ".codex"),
  verdict = codexHooksVerdict,
} = {}) {
  const before = await verdict({ codexHome });
  if (before.source !== "absent" && before.source !== "codex")
    throw new Error(
      `could not inspect Codex hooks before legacy cleanup: ${before.reason ?? before.source}`,
    );
  const file = before.hooks?.find(
    (hook) => hook.source === "user" && hook.sourcePath,
  )?.sourcePath;
  let prepared;
  if (before.source === "codex" && file && fs.existsSync(file)) {
    const realFile = fs.realpathSync(file);
    const settings = readHookSettings(realFile);
    const mode = fs.statSync(realFile).mode & 0o777;
    const { next, mapping } = planned(settings.value);
    const removed = ownedHookCount(settings.value);
    if (removed) {
      const userState = structuredClone(
        before.userLayer?.config?.hooks?.state ?? {},
      );
      const editsByKey = desiredState({
        declaredHooks: settings.value.hooks,
        file,
        userState,
        mapping,
      });
      prepared = {
        codexHome,
        before,
        file,
        realFile,
        settings,
        mode,
        next,
        mapping,
        removed,
        editsByKey,
        originalState: userState,
        verdict,
      };
    }
  }
  return prepared;
}

async function applyCleanup({
  codexHome,
  before,
  file,
  realFile,
  settings,
  mode,
  next,
  mapping,
  removed,
  editsByKey,
  originalState,
  verdict,
  writeConfig = codexConfigWrite,
  writeSettings = atomicWriteHookSettings,
  log = () => {},
}) {
  const originalBytes = settings.raw;
  const plannedBytes = serializeHookSettings(next);
  const backup = `${realFile}.bak-tldr-codex-${randomUUID()}`;
  fs.writeFileSync(backup, originalBytes, {
    encoding: "utf8",
    flag: "wx",
    mode: 0o600,
  });
  let configAttempted = false;
  try {
    await writeChanges({
      codexHome,
      before,
      realFile,
      originalBytes,
      plannedBytes,
      editsByKey,
      writeConfig,
      writeSettings,
      mode,
      markConfigAttempted: () => {
        configAttempted = true;
      },
    });
    await verifyCleanup({
      verdict,
      codexHome,
      realFile,
      file,
      before,
      mapping,
    });
    fs.rmSync(backup, { force: true });
    log({ event: "codex_legacy_hooks_removed", removed });
    return { removed };
  } catch (error) {
    await rollbackCleanup({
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
    });
    throw error;
  }
}

async function writeChanges({
  codexHome,
  before,
  realFile,
  originalBytes,
  plannedBytes,
  editsByKey,
  writeConfig,
  writeSettings,
  mode,
  markConfigAttempted,
}) {
  if (fs.readFileSync(realFile, "utf8") !== originalBytes)
    throw new Error("Codex hooks.json changed after cleanup was planned");
  writeSettings(realFile, plannedBytes, {
    mode,
    expectedContents: originalBytes,
  });
  if (fs.readFileSync(realFile, "utf8") !== plannedBytes)
    throw new Error(
      "Codex hooks.json changed concurrently during cleanup write",
    );
  fs.chmodSync(realFile, mode);
  const edits = [...editsByKey].map(([key, value]) => ({
    keyPath: `hooks.state.${JSON.stringify(key)}`,
    mergeStrategy: "replace",
    value,
  }));
  if (edits.length) {
    markConfigAttempted();
    const result = await writeConfig({
      codexHome,
      edits,
      expectedVersion: before.userLayer?.version ?? null,
      filePath: before.userLayer?.file ?? null,
    });
    if (!result.ok)
      throw new Error(
        `Codex refused legacy hook trust migration: ${result.reason}`,
      );
  }
}
