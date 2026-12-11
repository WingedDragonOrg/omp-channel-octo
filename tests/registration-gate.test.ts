import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { lstat, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, test } from "bun:test";
import type { BotRegistrationGuard, BotRegistrationLock } from "../src/contracts.ts";
import { createBotRegistrationGuard } from "../src/runtime/registration-guard.ts";
import { acquireBotLock, botLockDatabasePath, legacyBotLockPath } from "../src/runtime/bot-lock.ts";
import { cliEnvironment } from "./fixtures/cli-process.ts";
import { createIsolatedHome, guardOptions, type IsolatedHome } from "./fixtures/registration-test-home.ts";
import {
  createFixtureRegistrationBarrier,
  createOctoProtocolFixture,
  waitForFixture,
} from "./fixtures/octo-protocol-server.ts";

const CHECKOUT_ROOT = resolve(import.meta.dir, "..");
const REGISTRATION_GUARD_MODULE = new URL("../src/runtime/registration-guard.ts", import.meta.url).href;
const OCTO_TRANSPORT_MODULE = new URL("../src/octo/index.ts", import.meta.url).href;
type GuardHolder = { child: Bun.Subprocess; readyPath: string };

async function startGuardHolder(
  home: IsolatedHome,
  token: string,
  phase: "not-dispatched" | "pending" | "bound",
  botUid?: string,
): Promise<GuardHolder> {
  const readyPath = join(home.path, `registration-${phase}.ready`);
  const childScript = `
    import { writeFile } from "node:fs/promises";
    import { createBotRegistrationGuard } from ${JSON.stringify(REGISTRATION_GUARD_MODULE)};
    const guard = await createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: ${JSON.stringify(token)},
      accountHome: ${JSON.stringify(home.path)},
      botLockDirectory: ${JSON.stringify(home.temporaryDirectory)},
    });
    await guard.prepareRegistration();
    if (${JSON.stringify(phase)} !== "not-dispatched") await guard.beginRegistration();
    if (${JSON.stringify(phase)} === "bound") {
      await guard.acquireBotLock(${JSON.stringify(botUid)});
      await guard.rememberBotUid(${JSON.stringify(botUid)});
    }
    await writeFile(${JSON.stringify(readyPath)}, "ready");
    globalThis.__ocoRegistrationGuard = guard;
    process.stdin.resume();
  `;
  const child = Bun.spawn([process.execPath, "-e", childScript], {
    cwd: CHECKOUT_ROOT,
    env: cliEnvironment(home.path, { TMPDIR: home.temporaryDirectory }),
    stdin: "pipe",
    stdout: "ignore",
    stderr: "ignore",
  });
  await waitForFixture(() => {
    if (existsSync(readyPath)) return true;
    if (child.exitCode !== null) throw new Error(`guard holder exited before ${phase}`);
    return undefined;
  }, 5_000, `guard holder did not reach ${phase}`);
  return { child, readyPath };
}
type GateClaimProcess = {
  child: Bun.Subprocess;
  acquiredPath: string;
  refusedPath: string;
};

function spawnGateClaimer(home: IsolatedHome, token: string, label: string): GateClaimProcess {
  const acquiredPath = join(home.path, `registration-claim-${label}.acquired`);
  const refusedPath = join(home.path, `registration-claim-${label}.refused`);
  const childScript = `
    import { writeFile } from "node:fs/promises";
    import { createBotRegistrationGuard } from ${JSON.stringify(REGISTRATION_GUARD_MODULE)};
    try {
      const guard = await createBotRegistrationGuard({
        apiUrl: "http://127.0.0.1:12345",
        botToken: ${JSON.stringify(token)},
        accountHome: ${JSON.stringify(home.path)},
        botLockDirectory: ${JSON.stringify(home.temporaryDirectory)},
      });
      await writeFile(${JSON.stringify(acquiredPath)}, String(process.pid));
      globalThis.__ocoRegistrationGuard = guard;
      process.stdin.resume();
    } catch (error) {
      await writeFile(${JSON.stringify(refusedPath)}, error instanceof Error ? error.message : String(error));
    }
  `;
  const child = Bun.spawn([process.execPath, "-e", childScript], {
    cwd: CHECKOUT_ROOT,
    env: cliEnvironment(home.path, { TMPDIR: home.temporaryDirectory }),
    stdin: "pipe",
    stdout: "ignore",
    stderr: "ignore",
  });
  return { child, acquiredPath, refusedPath };
}
test("a SIGKILL before atomic phase publication leaves a complete pre-dispatch gate recoverable", async () => {
  const home = await createIsolatedHome("oco-registration-phase-stage-");
  const registrationDirectory = join(home.path, ".oco", "registration");
  const gatePath = join(registrationDirectory, "registration.gate");
  const stagePath = join(registrationDirectory, `.registration.gate-${randomUUID()}.tmp`);
  const readyPath = join(home.path, "registration-stage.ready");
  const childScript = `
    import { open, readFile, writeFile } from "node:fs/promises";
    import { createBotRegistrationGuard } from ${JSON.stringify(REGISTRATION_GUARD_MODULE)};
    const guard = await createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "phase-stage-fixture-token",
      accountHome: ${JSON.stringify(home.path)},
      botLockDirectory: ${JSON.stringify(home.temporaryDirectory)},
    });
    await guard.prepareRegistration();
    const gate = JSON.parse(await readFile(${JSON.stringify(gatePath)}, "utf8"));
    const stage = await open(${JSON.stringify(stagePath)}, "wx", 0o600);
    const identity = await stage.stat();
    await stage.writeFile(JSON.stringify({
      ...gate,
      phase: "pending",
      fileDev: identity.dev,
      fileIno: identity.ino,
    }));
    await stage.sync();
    await stage.close();
    globalThis.__ocoRegistrationGuard = guard;
    await writeFile(${JSON.stringify(readyPath)}, "ready");
    process.stdin.resume();
  `;
  const child = Bun.spawn([process.execPath, "-e", childScript], {
    cwd: CHECKOUT_ROOT,
    env: cliEnvironment(home.path, { TMPDIR: home.temporaryDirectory }),
    stdin: "pipe",
    stdout: "ignore",
    stderr: "ignore",
  });
  let guard: BotRegistrationGuard | undefined;
  try {
    await waitForFixture(() => {
      if (existsSync(readyPath)) return true;
      if (child.exitCode !== null) throw new Error("phase staging writer exited before its crash point");
      return undefined;
    }, 5_000, "phase staging writer did not reach its crash point");
    const oldGate = await readFile(gatePath, "utf8");
    const oldRecord = JSON.parse(oldGate) as Record<string, unknown>;
    expect(oldRecord.phase).toBe("not-dispatched");
    expect(JSON.parse(await readFile(stagePath, "utf8"))).toMatchObject({
      phase: "pending",
      attempt: oldRecord.attempt,
    });

    child.kill("SIGKILL");
    await child.exited;

    guard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", "phase-stage-fixture-token"),
    );
    expect(await guard.prepareRegistration()).toBeUndefined();
    const recovered = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(recovered).toMatchObject({ phase: "not-dispatched", holderPid: process.pid });
    expect(recovered.attempt).not.toBe(oldRecord.attempt);
    await guard.releaseGate();
    guard = undefined;
    expect(await readFile(stagePath, "utf8")).toContain('"phase":"pending"');

    const partialGate = "{\"protocol\":\"oco-registration-gate-v2\",\"version\":2";
    await writeFile(gatePath, partialGate, { encoding: "utf8", mode: 0o600 });
    await expect(createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory)))
      .rejects.toThrow("注册门已被占用");
    expect(await readFile(gatePath, "utf8")).toBe(partialGate);
  } finally {
    if (child.exitCode === null) {
      child.kill("SIGKILL");
      await child.exited;
    }
    await guard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 15_000);
test("a pending gate recovers after SIGKILL and retains this attempt's durable binding proof", async () => {
  const home = await createIsolatedHome("oco-registration-binding-proof-");
  const token = "binding-proof-fixture-token";
  const botUid = "binding-proof-bot";
  let holder: GuardHolder | undefined;
  let recoveredGuard: BotRegistrationGuard | undefined;
  let recoveredLock: BotRegistrationLock | undefined;
  try {
    holder = await startGuardHolder(home, token, "bound", botUid);
    const registrationDirectory = join(home.path, ".oco", "registration");
    const gatePath = join(registrationDirectory, "registration.gate");
    const gate = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(gate.phase).toBe("pending");
    const bindings = JSON.parse(await readFile(join(registrationDirectory, "bindings.json"), "utf8")) as {
      completion?: Record<string, unknown>;
    };
    expect(bindings.completion).toEqual({
      attempt: gate.attempt,
      fingerprint: gate.fingerprint,
      botUid,
    });

    holder.child.kill("SIGKILL");
    await holder.child.exited;

    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", token),
    );
    expect(recoveredGuard.trustedBotUid).toBe(botUid);
    recoveredLock = await recoveredGuard.prepareRegistration();
    expect(recoveredLock).toBeDefined();
    await recoveredLock!.release();
    recoveredLock = undefined;
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
  } finally {
    if (holder?.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await recoveredLock?.release().catch(() => {});
    await recoveredGuard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 15_000);
test("an unresolved legacy-protocol registration attempt stays pending after its owner exits", async () => {
  const home = await createIsolatedHome("oco-registration-unknown-result-");
  const token = "legacy-unresolved-fixture-token";
  const gatePath = join(home.path, ".oco", "registration", "registration.gate");
  let holder: GuardHolder | undefined;
  try {
    holder = await startGuardHolder(home, token, "pending");
    const gate = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(gate.phase).toBe("pending");
    expect(gate.processLease).toBe("sqlite-exclusive-v1");
    holder.child.kill("SIGKILL");
    await holder.child.exited;
    holder = undefined;

    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
      stdin: "ignore",
      stdout: "ignore",
      stderr: "ignore",
    });
    await dead.exited;
    delete gate.processLease;
    gate.holderPid = dead.pid;
    gate.holderInstance = randomUUID();
    const legacyGateText = JSON.stringify(gate);
    await writeFile(gatePath, legacyGateText, { encoding: "utf8", mode: 0o600 });

    const gateText = await readFile(gatePath, "utf8");
    expect(gateText).not.toContain(token);
    await expect(createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", token),
    )).rejects.toThrow("旧版注册结果未确认");
    expect(await readFile(gatePath, "utf8")).toBe(gateText);
  } finally {
    if (holder !== undefined && holder.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await rm(home.path, { recursive: true, force: true });
  }
});
test("legacy gate deferral needs the matching identity and a verified takeover", async () => {
  const home = await createIsolatedHome("oco-registration-legacy-defer-");
  const token = "legacy-defer-fixture-token";
  const apiUrl = "http://127.0.0.1:12345";
  const gatePath = join(home.path, ".oco", "registration", "registration.gate");
  let holder: GuardHolder | undefined;
  let guard: Awaited<ReturnType<typeof createBotRegistrationGuard>> | undefined;
  try {
    holder = await startGuardHolder(home, token, "pending");
    const gate = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    holder.child.kill("SIGKILL");
    await holder.child.exited;
    holder = undefined;
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
      stdin: "ignore",
      stdout: "ignore",
      stderr: "ignore",
    });
    await dead.exited;
    delete gate.processLease;
    gate.holderPid = dead.pid;
    gate.holderInstance = randomUUID();
    let gateText = JSON.stringify(gate);
    await writeFile(gatePath, gateText, { encoding: "utf8", mode: 0o600 });

    await expect(createBotRegistrationGuard({
      ...guardOptions(home.path, home.temporaryDirectory, apiUrl, "different-token"),
      deferLegacyGateRecovery: true,
    })).rejects.toThrow();
    expect(await readFile(gatePath, "utf8")).toBe(gateText);

    guard = await createBotRegistrationGuard({
      ...guardOptions(home.path, home.temporaryDirectory, apiUrl, token),
      deferLegacyGateRecovery: true,
    });
    await expect(guard.prepareRegistration()).rejects.toThrow("显式 start");
    await guard.releaseGate();
    guard = undefined;
    expect(await readFile(gatePath, "utf8")).toBe(gateText);

    gate.holderPid = process.pid;
    gate.holderInstance = randomUUID();
    gateText = JSON.stringify(gate);
    await writeFile(gatePath, gateText, { encoding: "utf8", mode: 0o600 });
    guard = await createBotRegistrationGuard({
      ...guardOptions(home.path, home.temporaryDirectory, apiUrl, token),
      deferLegacyGateRecovery: true,
    });
    await expect(guard.prepareRegistration()).rejects.toThrow("显式 start");
    await guard.releaseGate();
    guard = undefined;
    expect(await readFile(gatePath, "utf8")).toBe(gateText);
  } finally {
    await guard?.releaseGate().catch(() => {});
    if (holder !== undefined && holder.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await rm(home.path, { recursive: true, force: true });
  }
});
test("a gate with a dead PID is treated as an unresolved crash, not reclaimed", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-stale-gate-"));
  const botLockDirectory = join(root, "bot-locks");
  const registrationDirectory = join(root, ".oco", "registration");
  await mkdir(botLockDirectory, { recursive: true });
  await mkdir(registrationDirectory, { recursive: true, mode: 0o700 });
  const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
  await dead.exited;
  const gatePath = join(registrationDirectory, "registration.gate");
  const gateContents = JSON.stringify({ pid: dead.pid, token: "unresolved-fixture" });
  await writeFile(gatePath, gateContents, { encoding: "utf8", mode: 0o600 });
  try {
    await expect(createBotRegistrationGuard(guardOptions(root, botLockDirectory))).rejects.toThrow("注册门已被占用");
    expect(await readFile(gatePath, "utf8")).toBe(gateContents);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
test("explicit migration invokes empty-lock takeover so other TMPDIR contenders can be scanned", async () => {
  const home = await createIsolatedHome("oco-registration-empty-legacy-lock-");
  let guard: BotRegistrationGuard | undefined;
  let lock: BotRegistrationLock | undefined;
  let observedLocks: number | undefined;
  try {
    guard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", "empty-lock-migration-token"),
    );
    lock = await guard.prepareRegistration("empty-lock-migration-bot", async (_botUid, locks) => {
      observedLocks = locks.length;
      return locks;
    });
    expect(observedLocks).toBe(0);
    expect(lock).toBeDefined();
  } finally {
    if (lock !== undefined) await lock.release().catch(() => {});
    await guard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
});
test("unknown UID read-only legacy check runs before registration dispatch", async () => {
  const home = await createIsolatedHome("oco-registration-unknown-preflight-");
  let guard: BotRegistrationGuard | undefined;
  const token = "unknown-preflight-token";
  const apiUrl = "http://127.0.0.1:12345";
  try {
    guard = await createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, token));
    let observed: { botUid: string | undefined; fingerprint: string } | undefined;
    await expect(guard.prepareRegistration(undefined, undefined, async (botUid, fingerprint) => {
      observed = { botUid, fingerprint };
      throw new Error("legacy identity is unknown");
    })).rejects.toThrow("legacy identity is unknown");
    expect(observed).toEqual({
      botUid: undefined,
      fingerprint: createHash("sha256")
        .update("oco-registration-v1\0", "utf8")
        .update(apiUrl, "utf8")
        .update("\0", "utf8")
        .update(token, "utf8")
        .digest("hex"),
    });
    const gate = JSON.parse(await readFile(join(home.path, ".oco", "registration", "registration.gate"), "utf8"));
    expect(gate.phase).toBe("not-dispatched");
  } finally {
    await guard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
});


test("SIGKILL after a real registration POST releases a new-protocol pending gate", async () => {
  const home = await createIsolatedHome("oco-registration-dispatched-sigkill-");
  const barrier = createFixtureRegistrationBarrier();
  const fixture = await createOctoProtocolFixture({ registrationBarrier: barrier });
  const gatePath = join(home.path, ".oco", "registration", "registration.gate");
  const childScript = `
    import { createBotRegistrationGuard } from ${JSON.stringify(REGISTRATION_GUARD_MODULE)};
    import { createOctoTransport } from ${JSON.stringify(OCTO_TRANSPORT_MODULE)};
    const guard = await createBotRegistrationGuard({
      apiUrl: ${JSON.stringify(fixture.apiUrl)},
      botToken: ${JSON.stringify(fixture.botToken)},
      accountHome: ${JSON.stringify(home.path)},
      botLockDirectory: ${JSON.stringify(home.temporaryDirectory)},
    });
    await guard.prepareRegistration();
    await guard.beginRegistration();
    const transport = createOctoTransport({
      apiUrl: ${JSON.stringify(fixture.apiUrl)},
      botToken: ${JSON.stringify(fixture.botToken)},
    });
    await transport.initialize();
  `;
  const child = Bun.spawn([process.execPath, "-e", childScript], {
    cwd: CHECKOUT_ROOT,
    env: cliEnvironment(home.path, { TMPDIR: home.temporaryDirectory }),
    stdin: "ignore",
    stdout: "ignore",
    stderr: "ignore",
  });
  let guard: BotRegistrationGuard | undefined;
  try {
    await barrier.entered;
    expect(fixture.registerRequests).toHaveLength(1);
    expect(JSON.parse(await readFile(gatePath, "utf8"))).toMatchObject({
      phase: "pending",
      processLease: "sqlite-exclusive-v1",
    });
    child.kill("SIGKILL");
    await child.exited;
    barrier.release();

    guard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, fixture.apiUrl, fixture.botToken),
    );
    expect(await guard.prepareRegistration()).toBeUndefined();
    const recovered = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(recovered).toMatchObject({ phase: "not-dispatched", processLease: "sqlite-exclusive-v1" });
    expect(recovered.attempt).not.toBeUndefined();
    await guard.releaseGate();
    guard = undefined;
  } finally {
    child.kill("SIGKILL");
    await child.exited.catch(() => {});
    barrier.release();
    await fixture.close();
    await guard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 15_000);

test("SIGKILL releases a bound Bot's SQLite lease and safely recovers the registration gate", async () => {
  const home = await createIsolatedHome("oco-registration-sigkill-");
  const botUid = "sigkill-local-fixture-bot";
  const stableDirectory = join(home.path, ".oco", "registration", "bot-locks");
  const stablePath = botLockDatabasePath(botUid, stableDirectory);
  const compatibilityPath = legacyBotLockPath(botUid, home.temporaryDirectory);
  const token = "sigkill-local-fixture-token";
  const childScript = `
    import { createBotRegistrationGuard } from ${JSON.stringify(REGISTRATION_GUARD_MODULE)};
    const guard = await createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: ${JSON.stringify(token)},
      accountHome: ${JSON.stringify(home.path)},
      botLockDirectory: ${JSON.stringify(home.temporaryDirectory)},
    });
    await guard.prepareRegistration();
    await guard.beginRegistration();
    await guard.acquireBotLock(${JSON.stringify(botUid)});
    await guard.rememberBotUid(${JSON.stringify(botUid)});
    globalThis.__ocoRegistrationGuard = guard;
    process.stdout.write("READY\\n");
    process.stdin.resume();
  `;
  let owner: Bun.Subprocess | undefined;
  let stderrOutput: Promise<string> | undefined;
  let output = "";
  let outputClosed = false;
  let outputError: unknown;
  let outputReader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let outputPump: Promise<void> | undefined;
  let recoveredGuard: Awaited<ReturnType<typeof createBotRegistrationGuard>> | undefined;
  let recoveredLock: { release(): Promise<void> } | undefined;
  try {
    const ownerProcess = Bun.spawn([process.execPath, "-e", childScript], {
      cwd: CHECKOUT_ROOT,
      env: cliEnvironment(home.path, { TMPDIR: home.temporaryDirectory }),
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
    });
    owner = ownerProcess;
    outputReader = ownerProcess.stdout.getReader();
    outputPump = (async () => {
      try {
        while (true) {
          const { value, done } = await outputReader!.read();
          if (done) break;
          output += new TextDecoder().decode(value);
        }
      } catch (error) {
        outputError = error;
      } finally {
        outputClosed = true;
      }
    })();
    stderrOutput = new Response(ownerProcess.stderr).text();
    await waitForFixture(() => {
      if (outputError !== undefined) throw outputError;
      if (output.includes("READY\n")) return true;
      if (outputClosed) throw new Error("lock owner exited before publishing readiness");
      return undefined;
    }, 5_000, "lock owner did not persist its registration locks");

    expect(await lstat(stablePath).then(info => info.isFile())).toBe(true);
    await expect(lstat(compatibilityPath)).rejects.toThrow();

    owner.kill("SIGKILL");
    await owner.exited;
    await outputPump;
    const afterCrash = await acquireBotLock(botUid, stableDirectory);
    await afterCrash.release();

    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", token),
    );
    expect(recoveredGuard.trustedBotUid).toBe(botUid);
    recoveredLock = await recoveredGuard.prepareRegistration();
    expect(recoveredLock).toBeDefined();
    await expect(acquireBotLock(botUid, stableDirectory)).rejects.toThrow();

    await recoveredLock!.release();
    recoveredLock = undefined;
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
    const afterRelease = await acquireBotLock(botUid, stableDirectory);
    await afterRelease.release();
    expect(await lstat(stablePath).then(info => info.isFile())).toBe(true);
    await expect(lstat(compatibilityPath)).rejects.toThrow();
  } finally {
    if (owner !== undefined && owner.exitCode === null) {
      owner.kill("SIGKILL");
      await owner.exited;
    }
    await outputPump?.catch(() => {});
    await stderrOutput?.catch(() => "");
    if (recoveredLock !== undefined) await recoveredLock.release().catch(() => {});
    await recoveredGuard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 15_000);
test("SIGKILL before registration dispatch reclaims the same-account pre-dispatch gate", async () => {
  const home = await createIsolatedHome("oco-registration-predispatch-");
  let holder: GuardHolder | undefined;
  let recoveredGuard: BotRegistrationGuard | undefined;
  try {
    holder = await startGuardHolder(home, "predispatch-fixture-token", "not-dispatched");
    const gatePath = join(home.path, ".oco", "registration", "registration.gate");
    const abandoned = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(abandoned).toMatchObject({ phase: "not-dispatched", platform: process.platform });
    expect(abandoned.uid).toBe(process.geteuid?.());

    holder.child.kill("SIGKILL");
    await holder.child.exited;

    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", "predispatch-fixture-token"),
    );
    expect(await recoveredGuard.prepareRegistration()).toBeUndefined();
    const recovered = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(recovered.phase).toBe("not-dispatched");
    expect(recovered.attempt).not.toBe(abandoned.attempt);
    expect(recovered.holderPid).toBe(process.pid);
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
  } finally {
    if (holder?.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await recoveredGuard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 15_000);
test("a previous binding does not complete a later pending attempt; a dead new-protocol lease is recoverable", async () => {
  const home = await createIsolatedHome("oco-registration-attempt-proof-");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "pending-attempt-fixture-token";
  const botUid = "pending-attempt-bot";
  let seed: BotRegistrationGuard | undefined;
  let seedLock: BotRegistrationLock | undefined;
  let holder: GuardHolder | undefined;
  let recoveredGuard: BotRegistrationGuard | undefined;
  let recoveredLock: BotRegistrationLock | undefined;
  try {
    seed = await createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, botToken));
    await seed.prepareRegistration();
    await seed.beginRegistration();
    seedLock = await seed.acquireBotLock(botUid);
    await seed.rememberBotUid(botUid);
    const bindingPath = join(home.path, ".oco", "registration", "bindings.json");
    const previousCompletion = (JSON.parse(await readFile(bindingPath, "utf8")) as {
      completion?: { attempt?: string };
    }).completion?.attempt;
    expect(previousCompletion).toBeDefined();
    await seed.releaseGate();
    seed = undefined;
    await seedLock.release();
    seedLock = undefined;

    holder = await startGuardHolder(home, botToken, "pending");
    const gatePath = join(home.path, ".oco", "registration", "registration.gate");
    const pendingGate = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(pendingGate).toMatchObject({
      phase: "pending",
      fingerprint: expect.any(String),
      processLease: "sqlite-exclusive-v1",
    });
    expect(pendingGate.attempt).not.toBe(previousCompletion);

    holder.child.kill("SIGKILL");
    await holder.child.exited;
    holder = undefined;

    recoveredGuard = await createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, botToken));
    expect(recoveredGuard.trustedBotUid).toBe(botUid);
    recoveredLock = await recoveredGuard.prepareRegistration();
    expect(recoveredLock).toBeDefined();
    const recoveredGate = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(recoveredGate).toMatchObject({ phase: "not-dispatched" });
    expect(recoveredGate.attempt).not.toBe(pendingGate.attempt);
    const bindings = JSON.parse(await readFile(bindingPath, "utf8")) as {
      completion?: { attempt?: string };
    };
    expect(bindings.completion?.attempt).toBe(previousCompletion);
    expect(bindings.completion?.attempt).not.toBe(recoveredGate.attempt);

    await recoveredLock!.release();
    recoveredLock = undefined;
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
  } finally {
    if (seedLock !== undefined) await seedLock.release().catch(() => {});
    await seed?.releaseGate().catch(() => {});
    if (holder?.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await recoveredLock?.release().catch(() => {});
    await recoveredGuard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 15_000);
test("concurrent stale-gate reclaimers serialize to one registration owner", async () => {
  const home = await createIsolatedHome("oco-registration-reclaim-race-");
  let holder: GuardHolder | undefined;
  let claims: GateClaimProcess[] = [];
  let recoveredGuard: BotRegistrationGuard | undefined;
  try {
    holder = await startGuardHolder(home, "reclaim-race-fixture-token", "not-dispatched");
    const gatePath = join(home.path, ".oco", "registration", "registration.gate");
    const abandoned = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    holder.child.kill("SIGKILL");
    await holder.child.exited;

    claims = [
      spawnGateClaimer(home, "reclaim-race-fixture-token", "a"),
      spawnGateClaimer(home, "reclaim-race-fixture-token", "b"),
    ];
    await waitForFixture(
      () => claims.every(claim => existsSync(claim.acquiredPath) || existsSync(claim.refusedPath))
        ? true
        : undefined,
      10_000,
      "two processes did not settle their stale-gate claims",
    );
    const winners = claims.filter(claim => existsSync(claim.acquiredPath));
    const losers = claims.filter(claim => existsSync(claim.refusedPath));
    expect(winners).toHaveLength(1);
    expect(losers).toHaveLength(1);
    expect(await readFile(losers[0]!.refusedPath, "utf8")).toContain("注册门");
    const current = JSON.parse(await readFile(gatePath, "utf8")) as Record<string, unknown>;
    expect(current.attempt).not.toBe(abandoned.attempt);
    expect(current.holderPid).toBe(Number(await readFile(winners[0]!.acquiredPath, "utf8")));

    winners[0]!.child.kill("SIGKILL");
    await winners[0]!.child.exited;
    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", "reclaim-race-fixture-token"),
    );
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
  } finally {
    for (const claim of claims) {
      if (claim.child.exitCode === null) {
        claim.child.kill("SIGKILL");
        await claim.child.exited;
      }
    }
    if (holder?.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await recoveredGuard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 20_000);
test("a known independent Bot recovers a bound gate without touching the other Bot's UID locks", async () => {
  const home = await createIsolatedHome("oco-registration-independent-bots-");
  const apiUrl = "http://127.0.0.1:12345";
  const botAToken = "independent-bot-a-token";
  const botAUid = "independent-bot-a";
  const botBToken = "independent-bot-b-token";
  const botBUid = "independent-bot-b";
  const stablePathA = botLockDatabasePath(
    botAUid,
    join(home.path, ".oco", "registration", "bot-locks"),
  );
  const compatibilityPathA = legacyBotLockPath(botAUid, home.temporaryDirectory);
  let holder: GuardHolder | undefined;
  let recoveredGuard: BotRegistrationGuard | undefined;
  let recoveredLock: BotRegistrationLock | undefined;
  try {
    const botASeed = await createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, botAToken));
    await botASeed.prepareRegistration();
    await botASeed.beginRegistration();
    const botASeedLock = await botASeed.acquireBotLock(botAUid);
    await botASeed.rememberBotUid(botAUid);
    await botASeed.releaseGate();
    await botASeedLock.release();

    const botBSeed = await createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, botBToken));
    await botBSeed.prepareRegistration();
    await botBSeed.beginRegistration();
    const botBSeedLock = await botBSeed.acquireBotLock(botBUid);
    await botBSeed.rememberBotUid(botBUid);
    await botBSeed.releaseGate();
    await botBSeedLock.release();

    holder = await startGuardHolder(home, botAToken, "bound", botAUid);
    holder.child.kill("SIGKILL");
    await holder.child.exited;
    const stableBefore = await lstat(stablePathA);
    expect(existsSync(compatibilityPathA)).toBe(false);

    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, apiUrl, botBToken),
    );
    expect(recoveredGuard.trustedBotUid).toBe(botBUid);
    recoveredLock = await recoveredGuard.prepareRegistration();
    expect(recoveredLock).toBeDefined();
    const stableAfter = await lstat(stablePathA);
    expect(stableAfter.dev).toBe(stableBefore.dev);
    expect(stableAfter.ino).toBe(stableBefore.ino);
    expect(existsSync(compatibilityPathA)).toBe(false);
    await recoveredLock!.release();
    recoveredLock = undefined;
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
  } finally {
    if (holder?.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
    await recoveredLock?.release().catch(() => {});
    await recoveredGuard?.releaseGate().catch(() => {});
    await rm(home.path, { recursive: true, force: true });
  }
}, 20_000);
