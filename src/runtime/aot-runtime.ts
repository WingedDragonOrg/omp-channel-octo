import { createHash } from "node:crypto";
import { existsSync, readFileSync, readdirSync, realpathSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";

declare const OMP_CHANNEL_OCTO_AOT: boolean;

export const IS_AOT_BINARY = typeof OMP_CHANNEL_OCTO_AOT === "undefined" ? false : OMP_CHANNEL_OCTO_AOT;
let cachedAgentRuntimeBuildIdentity: string | undefined;

export function getAgentRuntimeBuildIdentity(): string {
  if (cachedAgentRuntimeBuildIdentity !== undefined) return cachedAgentRuntimeBuildIdentity;
  if (IS_AOT_BINARY) {
    const executablePath = realpathSync(process.execPath);
    const versionDir = dirname(executablePath);
    const versionId = basename(versionDir);
    if (basename(dirname(versionDir)) !== "versions" || !/^[0-9a-f]{64}$/u.test(versionId)) {
      throw new Error("AOT executable is not inside a versioned distribution directory");
    }
    const manifest = JSON.parse(readFileSync(join(versionDir, "aot-manifest.json"), "utf8")) as {
      readonly versionId?: unknown;
    };
    if (manifest.versionId !== versionId) throw new Error("AOT runtime version manifest does not match its directory");
    cachedAgentRuntimeBuildIdentity = `aot:${versionId}`;
    return cachedAgentRuntimeBuildIdentity;
  }

  const projectRoot = realpathSync(resolve(import.meta.dir, "../.."));
  const sourceRoot = join(projectRoot, "src");
  const paths = ["package.json", "bun.lock", "tsconfig.json"]
    .filter(relativePath => existsSync(join(projectRoot, relativePath)));
  const visit = (directory: string, relativeDirectory: string): void => {
    const entries = readdirSync(directory, { withFileTypes: true }).sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0);
    for (const entry of entries) {
      const relativePath = relativeDirectory ? `${relativeDirectory}/${entry.name}` : entry.name;
      const absolutePath = join(directory, entry.name);
      if (entry.isDirectory()) visit(absolutePath, relativePath);
      else if (entry.isFile()) paths.push(`src/${relativePath}`);
    }
  };
  visit(sourceRoot, "");
  paths.sort((left, right) => left < right ? -1 : left > right ? 1 : 0);
  const hash = createHash("sha256");
  for (const relativePath of paths) {
    const content = readFileSync(join(projectRoot, relativePath));
    hash.update(relativePath).update("\0").update(String(content.length)).update("\0").update(content).update("\0");
  }
  cachedAgentRuntimeBuildIdentity = `source:${hash.digest("hex")}`;
  return cachedAgentRuntimeBuildIdentity;
}
export function runtimeAssetPath(relativePath: string): string {
  if (IS_AOT_BINARY) return resolve(dirname(realpathSync(process.execPath)), "runtime", relativePath);
  return resolve(import.meta.dir, "..", relativePath);
}

export const OMP_CONTEXT_EXTENSION_PATH = runtimeAssetPath("omp/context-extension.ts");
export const OMP_GOAL_RPC_CONFIG_PATH = runtimeAssetPath("omp/goal-rpc.yml");
export const OMP_RATCHET_RPC_CONFIG_PATH = runtimeAssetPath("omp/ratchet-rpc.yml");
