import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, test } from "bun:test";
import type { BotRegistrationGuard, BotRegistrationLock } from "../src/contracts.ts";
import { createBotRegistrationGuard } from "../src/runtime/registration-guard.ts";
import { cliEnvironment } from "./fixtures/cli-process.ts";
import { createIsolatedHome, guardOptions, type IsolatedHome } from "./fixtures/registration-test-home.ts";
import { waitForFixture } from "./fixtures/octo-protocol-server.ts";

const CHECKOUT_ROOT = resolve(import.meta.dir, "..");
const REGISTRATION_GUARD_MODULE = new URL("../src/runtime/registration-guard.ts", import.meta.url).href;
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
test("a pending gate recovers only after this attempt's durable binding proof", async () => {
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
test("an unresolved registration attempt leaves a stale gate instead of permitting a retry", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-unknown-result-"));
  const botLockDirectory = join(root, "bot-locks");
  await mkdir(botLockDirectory, { recursive: true });
  try {
    const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory));
    expect(await guard.prepareRegistration()).toBeUndefined();
    await guard.beginRegistration();
    await expect(guard.releaseGate()).rejects.toThrow("保留注册门");
    const gateText = await readFile(join(root, ".oco", "registration", "registration.gate"), "utf8");
    expect(gateText).not.toContain("local-fixture-token");
    await expect(createBotRegistrationGuard(guardOptions(root, botLockDirectory))).rejects.toThrow("注册门已被占用");
    expect(await readFile(join(root, ".oco", "registration", "registration.gate"), "utf8")).toBe(gateText);
  } finally {
    await rm(root, { recursive: true, force: true });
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
test("SIGKILL after durable UID binding safely reclaims paired stable and compatibility locks", async () => {
  const home = await createIsolatedHome("oco-registration-sigkill-");
  const botUid = "sigkill-local-fixture-bot";
  const lockName = `${createHash("sha256").update(botUid, "utf8").digest("hex")}.lock`;
  const stablePath = join(home.path, ".oco", "registration", "bot-locks", lockName);
  const compatibilityPath = join(home.temporaryDirectory, lockName);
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

    const stable = JSON.parse(await readFile(stablePath, "utf8")) as {
      pid?: unknown;
      processInstanceId?: unknown;
      nonce?: unknown;
    };
    const compatibility = JSON.parse(await readFile(compatibilityPath, "utf8")) as Record<string, unknown>;
    expect(stable.pid).toBe(owner.pid);
    expect(compatibility.ownerPid).toBe(owner.pid);
    expect(compatibility.processInstanceId).toBe(stable.processInstanceId);
    expect(compatibility.nonce).toBe(stable.nonce);
    expect(compatibility).not.toHaveProperty("pid");

    owner.kill("SIGKILL");
    await owner.exited;
    await outputPump;

    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, "http://127.0.0.1:12345", token),
    );
    expect(recoveredGuard.trustedBotUid).toBe(botUid);
    recoveredLock = await recoveredGuard.prepareRegistration();
    expect(recoveredLock).toBeDefined();
    expect(JSON.parse(await readFile(stablePath, "utf8"))).toMatchObject({ pid: process.pid, botUid });
    const recoveredCompatibility = JSON.parse(await readFile(compatibilityPath, "utf8")) as Record<string, unknown>;
    expect(recoveredCompatibility).toMatchObject({
      ownerPid: process.pid,
      botUid,
    });
    expect(recoveredCompatibility).not.toHaveProperty("pid");

    await recoveredLock!.release();
    recoveredLock = undefined;
    await recoveredGuard.releaseGate();
    recoveredGuard = undefined;
    await expect(readFile(stablePath, "utf8")).rejects.toThrow();
    await expect(readFile(compatibilityPath, "utf8")).rejects.toThrow();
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
test("a prior binding cannot prove completion of a later pending registration attempt", async () => {
  const home = await createIsolatedHome("oco-registration-attempt-proof-");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "pending-attempt-fixture-token";
  const botUid = "pending-attempt-bot";
  let holder: GuardHolder | undefined;
  try {
    const seed = await createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, botToken));
    await seed.prepareRegistration();
    await seed.beginRegistration();
    const seedLock = await seed.acquireBotLock(botUid);
    await seed.rememberBotUid(botUid);
    await seed.releaseGate();
    await seedLock.release();
    holder = await startGuardHolder(home, botToken, "pending");
    const gatePath = join(home.path, ".oco", "registration", "registration.gate");
    const pendingGate = await readFile(gatePath, "utf8");
    expect(JSON.parse(pendingGate)).toMatchObject({ phase: "pending", fingerprint: expect.any(String) });

    holder.child.kill("SIGKILL");
    await holder.child.exited;

    await expect(createBotRegistrationGuard(guardOptions(home.path, home.temporaryDirectory, apiUrl, botToken)))
      .rejects.toThrow("注册门已被占用");
    expect(await readFile(gatePath, "utf8")).toBe(pendingGate);
    const lockName = `${createHash("sha256").update(botUid, "utf8").digest("hex")}.lock`;
    await expect(readFile(join(home.path, ".oco", "registration", "bot-locks", lockName), "utf8"))
      .resolves.toContain(botUid);
  } finally {
    if (holder?.child.exitCode === null) {
      holder.child.kill("SIGKILL");
      await holder.child.exited;
    }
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
  const lockNameA = `${createHash("sha256").update(botAUid, "utf8").digest("hex")}.lock`;
  const stablePathA = join(home.path, ".oco", "registration", "bot-locks", lockNameA);
  const compatibilityPathA = join(home.temporaryDirectory, lockNameA);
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
    const stableBefore = await readFile(stablePathA, "utf8");
    const compatibilityBefore = await readFile(compatibilityPathA, "utf8");

    recoveredGuard = await createBotRegistrationGuard(
      guardOptions(home.path, home.temporaryDirectory, apiUrl, botBToken),
    );
    expect(recoveredGuard.trustedBotUid).toBe(botBUid);
    recoveredLock = await recoveredGuard.prepareRegistration();
    expect(recoveredLock).toBeDefined();
    expect(await readFile(stablePathA, "utf8")).toBe(stableBefore);
    expect(await readFile(compatibilityPathA, "utf8")).toBe(compatibilityBefore);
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
