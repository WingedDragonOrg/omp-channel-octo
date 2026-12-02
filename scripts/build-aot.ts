import { createHash, randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { createReadStream } from "node:fs";
import {
  chmod,
  copyFile,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  readlink,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { assertAotSupported } from "./aot-support.ts";

const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const executablePath = resolve(process.argv[2] ?? join(projectRoot, "dist", "oco"));
const outputDir = dirname(executablePath);
const versionsDir = join(outputDir, "versions");
const compilerPath = process.env.OMP_CHANNEL_OCTO_AOT_COMPILER || process.execPath;
const previewTestSource = join(projectRoot, "tests", "preview-card.acceptance.ts");
const artifactPaths = [
  "oco",
  "oco-agent-runtime",
  "oco-watchdog",
  "runtime/omp/context-extension.ts",
  "runtime/omp/goal-rpc.yml",
  "runtime/omp/ratchet-rpc.yml",
  "tests/preview-card.acceptance.test.ts",
].sort();
const executableArtifacts: Record<string, true> = {
  oco: true,
  "oco-agent-runtime": true,
  "oco-watchdog": true,
};
const manifestName = "aot-manifest.json";

interface ArtifactFile {
  path: string;
  sha256: string;
  size: number;
}

interface ArtifactManifest {
  versionId: string;
  files: ArtifactFile[];
}

function verifyAotSupport(): void {
  const result = spawnSync(compilerPath, ["build", "--help"], {
    cwd: projectRoot,
    encoding: "utf8",
  });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(`bun build --help failed with exit code ${result.status}`);
  }
  assertAotSupported(`${result.stdout ?? ""}\n${result.stderr ?? ""}`);
}

verifyAotSupport();

function runBun(args: string[]): void {
  const result = spawnSync(compilerPath, args, {
    cwd: projectRoot,
    stdio: "inherit",
  });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`bun ${args[0]} failed with exit code ${result.status}`);
}

function errorCode(error: unknown): string | undefined {
  return error && typeof error === "object" && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined;
}

async function lstatIfExists(path: string) {
  try {
    return await lstat(path);
  } catch (error) {
    if (errorCode(error) === "ENOENT") return undefined;
    throw error;
  }
}

async function hashFile(path: string): Promise<string> {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest("hex");
}

async function readManifest(stageDir: string): Promise<{
  manifest: ArtifactManifest;
  contents: string;
}> {
  const files: ArtifactFile[] = [];
  for (const artifactPath of artifactPaths) {
    const path = join(stageDir, artifactPath);
    const info = await lstat(path);
    if (!info.isFile() || info.size === 0) {
      throw new Error(`AOT compiler did not produce a non-empty regular file: ${artifactPath}`);
    }
    files.push({
      path: artifactPath,
      sha256: await hashFile(path),
      size: info.size,
    });
  }
  const versionId = createHash("sha256").update(JSON.stringify(files)).digest("hex");
  const manifest = { versionId, files };
  return {
    manifest,
    contents: `${JSON.stringify(manifest, null, 2)}\n`,
  };
}

async function listRegularFiles(root: string, directory = root): Promise<string[]> {
  const entries = await readdir(directory, { withFileTypes: true });
  const paths: string[] = [];
  for (const entry of entries) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {
      paths.push(...await listRegularFiles(root, path));
    } else if (entry.isFile()) {
      paths.push(relative(root, path).split("\\").join("/"));
    } else {
      throw new Error(`AOT version contains a non-regular artifact: ${relative(root, path)}`);
    }
  }
  return paths;
}

async function verifyVersion(
  versionDir: string,
  expected: ArtifactManifest,
  expectedManifestContents: string,
): Promise<void> {
  const versionInfo = await lstat(versionDir);
  if (!versionInfo.isDirectory()) throw new Error(`AOT version path is not a directory: ${versionDir}`);

  const actualFiles = (await listRegularFiles(versionDir)).sort();
  const expectedFiles = [...artifactPaths, manifestName].sort();
  if (JSON.stringify(actualFiles) !== JSON.stringify(expectedFiles)) {
    throw new Error(`AOT version ${expected.versionId} has an unexpected file set`);
  }
  if (await readFile(join(versionDir, manifestName), "utf8") !== expectedManifestContents) {
    throw new Error(`AOT version ${expected.versionId} has a conflicting manifest`);
  }
  for (const file of expected.files) {
    const path = join(versionDir, file.path);
    const info = await lstat(path);
    if (!info.isFile() || info.size !== file.size || await hashFile(path) !== file.sha256) {
      throw new Error(`AOT version ${expected.versionId} has a conflicting artifact: ${file.path}`);
    }
  }
}

async function makeTreeWritable(directory: string): Promise<void> {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeTreeWritable(join(directory, entry.name));
  }
  await chmod(directory, 0o700);
}

async function removeStagingDirectory(stageDir: string): Promise<void> {
  await makeTreeWritable(stageDir);
  await rm(stageDir, { recursive: true, force: true });
}

async function makeVersionImmutable(stageDir: string, manifestContents: string): Promise<void> {
  await writeFile(join(stageDir, manifestName), manifestContents, { flag: "wx" });
  for (const artifactPath of artifactPaths) {
    await chmod(join(stageDir, artifactPath), executableArtifacts[artifactPath] === true ? 0o555 : 0o444);
  }
  await chmod(join(stageDir, manifestName), 0o444);
  for (const directory of [
    join(stageDir, "runtime", "omp"),
    join(stageDir, "runtime"),
    join(stageDir, "tests"),
  ]) {
    await chmod(directory, 0o555);
  }
}

async function publishCurrent(versionDir: string, versionId: string): Promise<void> {
  const currentInfo = await lstatIfExists(executablePath);
  if (currentInfo?.isDirectory()) {
    throw new Error(`AOT current entry must be a file or symlink, not a directory: ${executablePath}`);
  }

  const target = relative(outputDir, join(versionDir, "oco"));
  try {
    if (await readlink(executablePath) === target) return;
  } catch (error) {
    if (errorCode(error) !== "EINVAL" && errorCode(error) !== "ENOENT") throw error;
  }
  // Rename a sibling link, never truncate the old executable; a running process may still map it.
  const temporaryLink = join(outputDir, `.oco-current-${process.pid}-${randomUUID()}`);
  await symlink(target, temporaryLink);
  try {
    await rename(temporaryLink, executablePath);
  } finally {
    await rm(temporaryLink, { force: true });
  }
  console.log(`Published AOT version ${versionId}: ${executablePath} -> ${target}`);
}

await mkdir(outputDir, { recursive: true });
await mkdir(versionsDir, { recursive: true });
let stageDir: string | undefined = await mkdtemp(join(outputDir, ".oco-aot-stage-"));

try {
  const watchdogPath = join(stageDir, "oco-watchdog");
  const agentRuntimePath = join(stageDir, "oco-agent-runtime");
  const runtimeOmpDir = join(stageDir, "runtime", "omp");
  const runtimeTestDir = join(stageDir, "tests");
  await mkdir(runtimeOmpDir, { recursive: true });
  await mkdir(runtimeTestDir, { recursive: true });

  runBun([
    "build",
    "--compile",
    "--aot",
    "--define",
    "OMP_CHANNEL_OCTO_AOT=true",
    join(projectRoot, "src", "cli.ts"),
    "--outfile",
    join(stageDir, "oco"),
  ]);
  runBun([
    "build",
    "--compile",
    "--aot",
    join(projectRoot, "src", "omp", "watchdog-entry.ts"),
    "--outfile",
    watchdogPath,
  ]);
  runBun([
    "build",
    "--compile",
    "--aot",
    "--define",
    "OMP_CHANNEL_OCTO_AOT=true",
    join(projectRoot, "src", "runtime", "agent-runtime-entry.ts"),
    "--outfile",
    agentRuntimePath,
  ]);
  runBun([
    "build",
    "--target=bun",
    join(projectRoot, "src", "omp", "context-extension.ts"),
    "--outfile",
    join(runtimeOmpDir, "context-extension.ts"),
  ]);
  runBun([
    "build",
    "--target=bun",
    "--external",
    "bun:test",
    previewTestSource,
    "--outfile",
    join(runtimeTestDir, "preview-card.acceptance.test.ts"),
  ]);

  await copyFile(join(projectRoot, "src", "omp", "goal-rpc.yml"), join(runtimeOmpDir, "goal-rpc.yml"));
  await copyFile(join(projectRoot, "src", "omp", "ratchet-rpc.yml"), join(runtimeOmpDir, "ratchet-rpc.yml"));
  await chmod(join(stageDir, "oco"), 0o755);
  await chmod(watchdogPath, 0o755);
  await chmod(agentRuntimePath, 0o755);

  const { manifest, contents } = await readManifest(stageDir);
  await makeVersionImmutable(stageDir, contents);
  const versionDir = join(versionsDir, manifest.versionId);
  let versionCreated = false;

  const versionAlreadyExists = await lstatIfExists(versionDir);
  if (versionAlreadyExists) {
    await verifyVersion(versionDir, manifest, contents);
  } else {
    try {
      await rename(stageDir, versionDir);
      versionCreated = true;
      stageDir = undefined;
    } catch (error) {
      if (errorCode(error) !== "EEXIST" && errorCode(error) !== "ENOTEMPTY") throw error;
      await verifyVersion(versionDir, manifest, contents);
    }
  }
  if (versionCreated) await chmod(versionDir, 0o555);

  await publishCurrent(versionDir, manifest.versionId);
  console.log(`AOT version directory: ${versionDir}`);
  console.log(`AOT watchdog: ${join(versionDir, "oco-watchdog")}`);
  console.log(`AOT agent runtime: ${join(versionDir, "oco-agent-runtime")}`);
  console.log(`External OMP assets: ${join(versionDir, "runtime", "omp")}`);
  console.log(`External preview acceptance test: ${join(versionDir, "tests", "preview-card.acceptance.test.ts")}`);
} finally {
  if (stageDir) await removeStagingDirectory(stageDir);
}
