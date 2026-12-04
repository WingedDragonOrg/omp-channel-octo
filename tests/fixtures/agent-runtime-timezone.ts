import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import {
  agentRuntimeDomainPaths,
  connectAgentRuntime,
  ensureAgentRuntime,
  type EnsureAgentRuntimeResult,
} from "../../src/runtime/agent-runtime.ts";
import { processAlive, queryProcess } from "../../src/omp/process.ts";

async function waitForExit(pid: number): Promise<void> {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (!processAlive(pid)) return;
    await Bun.sleep(10);
  }
  throw new Error(`Agent runtime ${pid} did not exit after managed shutdown`);
}
const fixturePath = fileURLToPath(import.meta.url);

const [mode, ...args] = process.argv.slice(2);

async function stopRuntime(stateDir: string, botUid: string): Promise<void> {
  assert.equal(process.env.TZ, "UTC", "Start this fixture with TZ=UTC");
  const manifestPath = agentRuntimeDomainPaths(stateDir, botUid, "legacy").manifestPath;
  let manifest: { pid: number; processIdentity: string };
  try {
    manifest = JSON.parse(await readFile(manifestPath, "utf8")) as typeof manifest;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
    throw error;
  }
  const actual = await queryProcess(manifest.pid);
  if (!actual) {
    assert.equal(processAlive(manifest.pid), false, "Runtime PID is alive but cannot be inspected for cleanup");
    return;
  }
  assert.equal(actual.identity, manifest.processIdentity, "Cleanup must verify the original runtime identity");
  const connected = await connectAgentRuntime({ stateDir, botUid });
  await connected.client.disconnect().catch(() => {});
  await connected.handle.shutdown();
  await waitForExit(manifest.pid);
}

if (mode === "query-process") {
  const pid = Number(args[0]);
  assert.ok(Number.isSafeInteger(pid) && pid > 1, "A valid process PID is required");
  const snapshot = await queryProcess(pid);
  assert.ok(snapshot, `Process ${pid} is not visible`);
  process.stdout.write(JSON.stringify(snapshot));
} else if (mode === "stop-runtime") {
  const [stateDir, botUid] = args;
  assert.ok(stateDir && botUid, "Runtime state directory and Bot UID are required");
  await stopRuntime(stateDir, botUid);
} else if (mode === "probe-runtime") {
  const [stateDir, botUid] = args;
  assert.ok(stateDir && botUid, "Runtime state directory and Bot UID are required");
  assert.equal(process.env.TZ, "Asia/Shanghai", "Start this probe with TZ=Asia/Shanghai");
  const options = {
    stateDir,
    botUid,
    ompCommand: process.execPath,
    startupTimeoutMs: 15_000,
    cancelTimeoutMs: 500,
  };
  const manifestPath = agentRuntimeDomainPaths(stateDir, botUid, "legacy").manifestPath;
  const manifestBefore = JSON.parse(await readFile(manifestPath, "utf8")) as Record<string, unknown>;
  const pid = manifestBefore.pid as number;
  assert.ok(Number.isSafeInteger(pid) && pid > 1);
  const localSnapshot = await queryProcess(pid);
  assert.ok(localSnapshot, "Could not observe the live UTC runtime from the second timezone");
  assert.notEqual(localSnapshot.identity, manifestBefore.processIdentity, "The probe must observe a timezone-formatted identity mismatch");

  let replacement: EnsureAgentRuntimeResult | undefined;
  let connected: Awaited<ReturnType<typeof connectAgentRuntime>> | undefined;
  try {
    let replacementError: unknown;
    try {
      replacement = await ensureAgentRuntime(options);
    } catch (error) {
      replacementError = error;
    }
    assert.ok(
      replacementError instanceof Error && /refusing to start a replacement/u.test(replacementError.message),
      "A live runtime with an unverified PID identity must not be replaced",
    );
    let connectionError: unknown;
    try {
      connected = await connectAgentRuntime({ stateDir, botUid });
    } catch (error) {
      connectionError = error;
    }
    assert.ok(
      connectionError instanceof Error && /process identity is unknown/u.test(connectionError.message),
      "A caller must not get a shutdown handle for an identity-unverified live runtime",
    );
    assert.equal(processAlive(pid), true, "An identity mismatch must not be treated as process exit");
    assert.deepEqual(JSON.parse(await readFile(manifestPath, "utf8")), manifestBefore);
    process.stdout.write("CROSS_TZ_RECONNECT_REFUSED\\n");
  } finally {
    const runtimes = [connected, replacement].filter(
      (runtime): runtime is EnsureAgentRuntimeResult => runtime !== undefined,
    );
    for (const runtime of runtimes) {
      await runtime.client.disconnect().catch(() => {});
      await runtime.handle.shutdown().catch(() => {});
      await waitForExit(runtime.handle.pid).catch(() => {});
    }
  }
} else if (mode === "runtime-replacement") {
  const [stateDir, botUid] = args;
  assert.ok(stateDir && botUid, "Runtime state directory and Bot UID are required");
  assert.equal(process.env.TZ, "UTC", "Start this fixture with TZ=UTC");
  const options = {
    stateDir,
    botUid,
    ompCommand: process.execPath,
    startupTimeoutMs: 15_000,
    cancelTimeoutMs: 500,
  };
  let started: EnsureAgentRuntimeResult | undefined;
  try {
    const originalRuntime = await ensureAgentRuntime(options);
    started = originalRuntime;
    const pid = originalRuntime.handle.pid;
    const utcSnapshot = await queryProcess(pid);
    assert.ok(utcSnapshot, "Could not verify the UTC runtime process identity");
    const manifestPath = agentRuntimeDomainPaths(stateDir, botUid, "legacy").manifestPath;
    const manifestBefore = JSON.parse(await readFile(manifestPath, "utf8")) as Record<string, unknown>;
    assert.equal(manifestBefore.pid, pid);
    assert.equal(manifestBefore.processIdentity, utcSnapshot.identity);

    const probe = Bun.spawn([process.execPath, fixturePath, "probe-runtime", stateDir, botUid], {
      env: { ...process.env, TZ: "Asia/Shanghai" },
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
    });
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(probe.stdout).text(),
      new Response(probe.stderr).text(),
      probe.exited,
    ]);
    if (exitCode !== 0) throw new Error(`Timezone reconnect probe failed: ${stderr}\\n${stdout}`);
    assert.ok(stdout.includes("CROSS_TZ_RECONNECT_REFUSED"), "The timezone probe did not confirm fail-closed reconnect");
    assert.equal(processAlive(pid), true, "The live runtime must remain alive after the mismatched reconnect");
    assert.deepEqual(JSON.parse(await readFile(manifestPath, "utf8")), manifestBefore);

    await originalRuntime.client.disconnect();
    await originalRuntime.handle.shutdown();
    await waitForExit(pid);
    assert.equal(processAlive(pid), false, "Managed shutdown must wait until the original PID exits");
    process.stdout.write("CROSS_TZ_RUNTIME_REFUSED\\n");
  } finally {
    const cleanup = started ?? await connectAgentRuntime({ stateDir, botUid }).catch(() => undefined);
    if (cleanup) {
      await cleanup.client.disconnect().catch(() => {});
      await cleanup.handle.shutdown();
      await waitForExit(cleanup.handle.pid);
    }
  }
} else {
  throw new Error(`Unknown timezone fixture mode: ${String(mode)}`);
}
