// tldr-27: where session memory lives. Backstory: $BACKSTORY_HOME or ~/.backstory,
// projects/<project>/contexts/<context>/memory/observations. Subspace: ~/.subspace/<project>/<workspace>/memory/observations.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const subdirs = (dir) => {
  try {
    return fs
      .readdirSync(dir, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => path.join(dir, entry.name));
  } catch {
    return [];
  }
};

const readJson = (file) => {
  try {
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {
    return null;
  }
};

// Whether a store folder belongs to the agent home `cwd` (no cwd: every folder). Backstory records it as
// project.json canonicalSource (the folder, or its .git for a git home); Subspace as the workspace's
// memory/metadata.json repoPath.
const ownedBy = (cwd, file, field) =>
  cwd === undefined ||
  [cwd, path.join(cwd, ".git")].includes(readJson(file)?.[field]);

// Observation folders of the stores, narrowed to the agent home so the read stays small on a host with
// hundreds of projects. Subspace is checked for a recent day file before its metadata is read.
export function observationDirs(
  source,
  env = process.env,
  { cwd, days = [] } = {},
) {
  const home = env.HOME || os.homedir();
  if (source === "backstory") {
    const root = env.BACKSTORY_HOME || path.join(home, ".backstory");
    return subdirs(path.join(root, "projects"))
      .filter((project) =>
        ownedBy(cwd, path.join(project, "project.json"), "canonicalSource"),
      )
      .flatMap((project) => subdirs(path.join(project, "contexts")))
      .map((context) => path.join(context, "memory", "observations"));
  }
  return subdirs(path.join(home, ".subspace"))
    .flatMap(subdirs)
    .filter(
      (workspace) =>
        days.length === 0 ||
        days.some((day) =>
          fs.existsSync(
            path.join(workspace, "memory", "observations", `${day}.jsonl`),
          ),
        ),
    )
    .filter((workspace) =>
      ownedBy(cwd, path.join(workspace, "memory", "metadata.json"), "repoPath"),
    )
    .map((workspace) => path.join(workspace, "memory", "observations"));
}
