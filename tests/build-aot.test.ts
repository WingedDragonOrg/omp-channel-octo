import assert from "node:assert/strict";
import { chmod } from "node:fs/promises";
import {
  lstat,
  mkdtemp,
  mkdir,
  open,
  readFile,
  readdir,
  readlink,
  realpath,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { test } from "bun:test";
import { IS_AOT_BINARY, OMP_GOAL_RPC_CONFIG_PATH } from "../src/runtime/aot-runtime.ts";

const projectRoot = resolve(import.meta.dir, "..");
const buildScript = join(projectRoot, "scripts", "build-aot.ts");
const fakeCompilerSource = `#!/bin/sh
if [ "$1" = "build" ] && [ "$2" = "--help" ]; then
  printf '%s\\n' '  --aot'
  exit 0
fi
if [ -n "\${FAKE_AOT_FAIL_MATCH:-}" ]; then
  for argument do
    case "$argument" in
      *"\${FAKE_AOT_FAIL_MATCH}"*) printf '%s\\n' 'injected compiler failure' >&2; exit 23 ;;
    esac
  done
fi
output=""
want_output=0
for argument do
  if [ "$want_output" -eq 1 ]; then
    output="$argument"
    want_output=0
  elif [ "$argument" = "--outfile" ]; then
    want_output=1
  fi
done
if [ -z "$output" ]; then
  printf '%s\\n' 'missing --outfile' >&2
  exit 2
fi
mkdir -p "$(dirname "$output")" || exit
printf '%s' "\${FAKE_AOT_CONTENT:?}" > "$output"
`;

interface BuildResult {
  exitCode: number;
  stdout: string;
  stderr: string;
}

async function makeDirectoriesWritable(directory: string): Promise<void> {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeDirectoriesWritable(join(directory, entry.name));
  }
  await chmod(directory, 0o700);
}

async function runBuild(
  compiler: string,
  output: string,
  content: string,
  failMatch?: string,
): Promise<BuildResult> {
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    OMP_CHANNEL_OCTO_AOT_COMPILER: compiler,
    FAKE_AOT_CONTENT: content,
  };
  delete env.FAKE_AOT_FAIL_MATCH;
  if (failMatch !== undefined) env.FAKE_AOT_FAIL_MATCH = failMatch;

  const child = Bun.spawn([process.execPath, buildScript, output], {
    cwd: projectRoot,
    env,
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  const [exitCode, stdout, stderr] = await Promise.all([
    child.exited,
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ]);
  return { exitCode, stdout, stderr };
}

async function createFixture() {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-aot-build-test-")));
  const outputDir = join(root, "dist");
  const output = join(outputDir, "oco");
  const compiler = join(root, "fake-bun");
  await mkdir(join(outputDir, "runtime", "omp"), { recursive: true });
  await mkdir(join(outputDir, "tests"), { recursive: true });
  await writeFile(compiler, fakeCompilerSource, { mode: 0o755 });
  await writeFile(output, "legacy-channel");
  await writeFile(join(outputDir, "oco-watchdog"), "legacy-watchdog");
  await writeFile(join(outputDir, "oco-agent-runtime"), "legacy-agent-runtime");
  await writeFile(join(outputDir, "runtime", "omp", "goal-rpc.yml"), "legacy-goal-config");
  await writeFile(join(outputDir, "runtime", "omp", "ratchet-rpc.yml"), "legacy-ratchet-config");
  await writeFile(join(outputDir, "runtime", "omp", "context-extension.ts"), "legacy-extension");
  await writeFile(join(outputDir, "tests", "preview-card.acceptance.test.ts"), "legacy-preview-test");
  return { root, outputDir, output, compiler };
}

async function cleanupFixture(root: string): Promise<void> {
  await makeDirectoriesWritable(root);
  await rm(root, { recursive: true, force: true });
}

async function assertLegacyAssetsUnchanged(outputDir: string): Promise<void> {
  assert.equal(await readFile(join(outputDir, "oco-watchdog"), "utf8"), "legacy-watchdog");
  assert.equal(await readFile(join(outputDir, "oco-agent-runtime"), "utf8"), "legacy-agent-runtime");
  assert.equal(await readFile(join(outputDir, "runtime", "omp", "goal-rpc.yml"), "utf8"), "legacy-goal-config");
  assert.equal(await readFile(join(outputDir, "runtime", "omp", "ratchet-rpc.yml"), "utf8"), "legacy-ratchet-config");
  assert.equal(await readFile(join(outputDir, "runtime", "omp", "context-extension.ts"), "utf8"), "legacy-extension");
  assert.equal(await readFile(join(outputDir, "tests", "preview-card.acceptance.test.ts"), "utf8"), "legacy-preview-test");
}

test("AOT build failure preserves the current executable and adjacent assets", async () => {
  const fixture = await createFixture();
  const legacyExecutable = await open(fixture.output, "r");
  try {
    const result = await runBuild(fixture.compiler, fixture.output, "partial", "context-extension.ts");
    assert.notEqual(result.exitCode, 0, "the fake compiler fails after earlier outputs were staged");
    assert.match(result.stderr, /exit code 23/);
    assert.equal(await readFile(fixture.output, "utf8"), "legacy-channel");
    assert.equal(await legacyExecutable.readFile("utf8"), "legacy-channel", "the mapped legacy inode remains intact");
    await assertLegacyAssetsUnchanged(fixture.outputDir);
    assert.deepEqual(await readdir(join(fixture.outputDir, "versions")), []);
  } finally {
    await legacyExecutable.close();
    await cleanupFixture(fixture.root);
  }
});

test("AOT publication is content-versioned, atomic, and keeps prior bundles intact", async () => {
  const fixture = await createFixture();
  const legacyExecutable = await open(fixture.output, "r");
  try {
    const first = await runBuild(fixture.compiler, fixture.output, "version-one");
    assert.equal(first.exitCode, 0, first.stderr);
    const firstExecutable = await realpath(fixture.output);
    const firstDir = dirname(firstExecutable);
    const firstId = basename(firstDir);
    const firstManifest = JSON.parse(await readFile(join(firstDir, "aot-manifest.json"), "utf8")) as { versionId: string };
    assert.match(firstId, /^[0-9a-f]{64}$/);
    assert.equal(firstManifest.versionId, firstId);
    assert.equal(await readlink(fixture.output), join("versions", firstId, "oco"));
    assert.equal(await readFile(firstExecutable, "utf8"), "version-one");
    assert.equal((await stat(firstExecutable)).mode & 0o222, 0, "published binary is read-only");
    assert.equal((await stat(firstDir)).mode & 0o222, 0, "published version directory is read-only");
    for (const relativePath of [
      "oco-watchdog",
      "oco-agent-runtime",
      "runtime/omp/context-extension.ts",
      "runtime/omp/goal-rpc.yml",
      "runtime/omp/ratchet-rpc.yml",
      "tests/preview-card.acceptance.test.ts",
    ]) {
      assert.ok((await lstat(join(firstDir, relativePath))).isFile(), `version bundle includes ${relativePath}`);
    }
    assert.equal(
      await readFile(join(firstDir, "runtime", "omp", "goal-rpc.yml"), "utf8"),
      await readFile(join(projectRoot, "src", "omp", "goal-rpc.yml"), "utf8"),
      "the immutable bundle keeps its external OMP assets adjacent to the executable",
    );
    assert.equal(await legacyExecutable.readFile("utf8"), "legacy-channel", "publishing does not truncate a mapped old executable");
    await assertLegacyAssetsUnchanged(fixture.outputDir);

    const repeated = await runBuild(fixture.compiler, fixture.output, "version-one");
    assert.equal(repeated.exitCode, 0, repeated.stderr);
    assert.equal(await realpath(fixture.output), firstExecutable, "identical artifacts reuse the same version directory");
    assert.deepEqual(await readdir(join(fixture.outputDir, "versions")), [firstId]);
    assert.equal(await readFile(firstExecutable, "utf8"), "version-one");

    const second = await runBuild(fixture.compiler, fixture.output, "version-two");
    assert.equal(second.exitCode, 0, second.stderr);
    const secondExecutable = await realpath(fixture.output);
    const secondDir = dirname(secondExecutable);
    const secondId = basename(secondDir);
    assert.notEqual(secondId, firstId, "changed compiler output receives a new immutable identity");
    assert.equal(await readFile(secondExecutable, "utf8"), "version-two");
    assert.equal(await readFile(firstExecutable, "utf8"), "version-one", "publishing a new version leaves the old binary untouched");
    assert.deepEqual((await readdir(join(fixture.outputDir, "versions"))).sort(), [firstId, secondId].sort());

    const failed = await runBuild(fixture.compiler, fixture.output, "unpublished", "context-extension.ts");
    assert.notEqual(failed.exitCode, 0);
    assert.equal(await realpath(fixture.output), secondExecutable, "a failed build leaves the previous current pointer in place");
    assert.equal(await readFile(firstExecutable, "utf8"), "version-one");
    assert.equal(await readFile(secondExecutable, "utf8"), "version-two");
    await assertLegacyAssetsUnchanged(fixture.outputDir);

    assert.equal(IS_AOT_BINARY, false, "source-mode consumers stay in source mode");
    assert.equal(
      await realpath(OMP_GOAL_RPC_CONFIG_PATH),
      await realpath(join(projectRoot, "src", "omp", "goal-rpc.yml")),
      "source-mode OMP assets still resolve from src rather than the published AOT version",
    );
  } finally {
    await legacyExecutable.close();
    await cleanupFixture(fixture.root);
  }
});
