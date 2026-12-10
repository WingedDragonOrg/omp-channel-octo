import { createHash } from "node:crypto";
import { chmod, lstat, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, test } from "bun:test";
import { openChannelStore } from "../src/store/index.ts";
import { acquireBotLockStrict } from "../src/runtime/bot-lock.ts";
import { createBotRegistrationGuard } from "../src/runtime/registration-guard.ts";
import { cliEnvironment, sourceCliCommand } from "./fixtures/cli-process.ts";
import {
  createFixtureRegistrationBarrier,
  createOctoProtocolFixture,
  waitForFixture,
  type FixtureRegistrationBarrier,
  type FixtureSentMessage,
  type OctoProtocolFixture,
} from "./fixtures/octo-protocol-server.ts";

const CHECKOUT_ROOT = resolve(import.meta.dir, "..");
const RPC_FIXTURE_PATH = resolve(import.meta.dir, "fixtures/omp-rpc-worker.ts");
const REGISTRATION_GUARD_MODULE = new URL("../src/runtime/registration-guard.ts", import.meta.url).href;

type IsolatedHome = { path: string; temporaryDirectory: string };
type RunningCli = { child: Bun.Subprocess; output: Promise<[string, string]> };

async function createIsolatedHome(prefix: string): Promise<IsolatedHome> {
  const path = await mkdtemp(join(tmpdir(), prefix));
  const temporaryDirectory = join(path, "tmp");
  await mkdir(temporaryDirectory);
  return { path, temporaryDirectory };
}

async function writeCliConfig(
  home: IsolatedHome,
  fixture: OctoProtocolFixture,
  options: { defaultStateDir?: boolean; botToken?: string } = {},
): Promise<string> {
  const configPath = join(home.path, "config.json");
  await writeFile(configPath, JSON.stringify({
    apiUrl: fixture.apiUrl,
    botToken: options.botToken ?? fixture.botToken,
    ownerId: fixture.ownerUid,
    allowedGroupIds: [],
    ...(options.defaultStateDir === true ? {} : { stateDir: join(home.path, "state") }),
    ompCommand: process.execPath,
    ompExtraArgs: [RPC_FIXTURE_PATH],
    startupTimeoutMs: 5_000,
    cancelTimeoutMs: 2_000,
  }), { encoding: "utf8", mode: 0o600 });
  return configPath;
}

function spawnCli(
  home: IsolatedHome,
  args: string[],
  configPath: string,
  temporaryDirectory = home.temporaryDirectory,
  accountHome = home.path,
): RunningCli {
  const child = Bun.spawn(
    sourceCliCommand(accountHome, [...args, "--config", configPath]),
    {
      cwd: CHECKOUT_ROOT,
      env: cliEnvironment(home.path, { TMPDIR: temporaryDirectory }),
      stdout: "pipe",
      stderr: "pipe",
    },
  );
  const output = Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ]);
  return { child, output };
}

async function waitForExit(child: Bun.Subprocess, description: string, timeoutMs = 10_000): Promise<number> {
  return waitForFixture(
    () => child.exitCode === null ? undefined : child.exitCode,
    timeoutMs,
    description,
  );
}

async function cleanup(
  home: IsolatedHome | undefined,
  fixture: OctoProtocolFixture | undefined,
  ...processes: Array<RunningCli | undefined>
): Promise<void> {
  for (const process of processes) {
    if (process?.child.exitCode === null) {
      process.child.kill("SIGKILL");
      await process.child.exited;
    }
  }
  for (const process of processes) await process?.output.catch(() => undefined);
  await fixture?.close();
  if (home) await rm(home.path, { recursive: true, force: true });
}

function guardOptions(home: string, botLockDirectory: string, apiUrl = "http://127.0.0.1:12345", botToken = "local-fixture-token") {
  return { apiUrl, botToken, accountHome: home, botLockDirectory };
}

async function rememberLocalRegistration(
  home: string,
  botLockDirectory: string,
  apiUrl: string,
  botToken: string,
  botUid: string,
): Promise<void> {
  const guard = await createBotRegistrationGuard(guardOptions(home, botLockDirectory, apiUrl, botToken));
  expect(await guard.prepareRegistration()).toBeUndefined();
  guard.beginRegistration();
  const lock = await guard.acquireBotLock(botUid);
  const lockName = `${createHash("sha256").update(botUid, "utf8").digest("hex")}.lock`;
  const stablePath = join(home, ".oco", "registration", "bot-locks", lockName);
  const legacyPath = join(botLockDirectory, lockName);
  expect(JSON.parse(await readFile(stablePath, "utf8"))).toMatchObject({ botUid });
  expect(JSON.parse(await readFile(legacyPath, "utf8"))).toMatchObject({ botUid });
  await guard.rememberBotUid(botUid);
  await guard.releaseGate();
  await lock.release();
}

function sentText(message: FixtureSentMessage): string {
  const payload = message.body.payload;
  if (!payload || typeof payload !== "object") return "";
  if ("content" in payload && typeof payload.content === "string") return payload.content;
  if ("type" in payload && payload.type === 17 && "plain" in payload && typeof payload.plain === "string") {
    return payload.plain;
  }
  return "";
}

test("existing 0755 .oco remains unchanged while new registration directories stay private", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-directory-mode-"));
  const ocoDirectory = join(root, ".oco");
  const registrationDirectory = join(ocoDirectory, "registration");
  const botLockDirectory = join(root, "legacy-tmp");
  let guard: Awaited<ReturnType<typeof createBotRegistrationGuard>> | undefined;
  await mkdir(ocoDirectory);
  await chmod(ocoDirectory, 0o755);
  await mkdir(botLockDirectory);
  try {
    guard = await createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "directory-mode-fixture-token",
      accountHome: root,
      botLockDirectory,
    });
    expect((await lstat(ocoDirectory)).mode & 0o777).toBe(0o755);
    expect((await lstat(registrationDirectory)).mode & 0o777).toBe(0o700);
    expect((await lstat(join(registrationDirectory, "bot-locks"))).mode & 0o777).toBe(0o700);
  } finally {
    await guard?.releaseGate();
    await rm(root, { recursive: true, force: true });
  }
});

test("an existing group-writable .oco parent is rejected without changing its mode", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-unsafe-app-directory-"));
  const ocoDirectory = join(root, ".oco");
  const botLockDirectory = join(root, "legacy-tmp");
  await mkdir(ocoDirectory);
  await chmod(ocoDirectory, 0o775);
  await mkdir(botLockDirectory);
  try {
    await expect(createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "unsafe-app-directory-fixture-token",
      accountHome: root,
      botLockDirectory,
    })).rejects.toThrow(".oco 目录不安全");
    expect((await lstat(ocoDirectory)).mode & 0o777).toBe(0o775);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("an existing non-private registration root is rejected without changing its mode", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-unsafe-root-"));
  const ocoDirectory = join(root, ".oco");
  const registrationDirectory = join(ocoDirectory, "registration");
  const botLockDirectory = join(root, "legacy-tmp");
  await mkdir(registrationDirectory, { recursive: true });
  await chmod(ocoDirectory, 0o700);
  await chmod(registrationDirectory, 0o755);
  await mkdir(botLockDirectory);
  try {
    await expect(createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "unsafe-directory-fixture-token",
      accountHome: root,
      botLockDirectory,
    })).rejects.toThrow("权限不安全");
    expect((await lstat(registrationDirectory)).mode & 0o777).toBe(0o755);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("concurrent check and start with different HOME and TMPDIRs share one gate before the registration POST", async () => {
  let home: IsolatedHome | undefined;
  let secondHome: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let first: RunningCli | undefined;
  let second: RunningCli | undefined;
  let registrationBarrier: FixtureRegistrationBarrier | undefined;
  try {
    home = await createIsolatedHome("oco-registration-race-");
    secondHome = await createIsolatedHome("oco-registration-race-second-");
    registrationBarrier = createFixtureRegistrationBarrier();
    fixture = await createOctoProtocolFixture({ registrationBarrier });
    const configPath = await writeCliConfig(home, fixture);
    const sharedAccountHome = home.path;
    first = spawnCli(home, ["check"], configPath, home.temporaryDirectory, sharedAccountHome);
    await waitForFixture(
      () => fixture!.registerRequests.length === 1 ? true : undefined,
      5_000,
      "check did not reach the local registration fixture",
    );
    await registrationBarrier.entered;
    expect(fixture.registerRequests).toHaveLength(1);
    const secondConfigPath = await writeCliConfig(secondHome, fixture);
    second = spawnCli(
      secondHome,
      ["start"],
      secondConfigPath,
      secondHome.temporaryDirectory,
      sharedAccountHome,
    );
    const overlap = await waitForFixture(
      () => {
        if (fixture!.registerRequests.length > 1) return "duplicate-registration";
        return second!.child.exitCode === null ? undefined : "refused";
      },
      5_000,
      "concurrent start neither rejected nor reached registration",
    );
    expect(overlap).toBe("refused");
    expect(await waitForExit(second.child, "concurrent start did not reject")).toBe(1);
    const [, secondError] = await second.output;
    expect(secondError).toContain("注册门");
    expect(secondError).not.toContain(fixture.botToken);

    registrationBarrier.release();
    expect(await waitForExit(first.child, "check did not finish")).toBe(0);
    const [firstOutput, firstError] = await first.output;
    expect(firstOutput).toContain("检查通过");
    expect(`${firstOutput}\n${firstError}`).not.toContain(fixture.botToken);
    expect(fixture.registerRequests).toHaveLength(1);

    const bindingText = await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8");
    const binding = JSON.parse(bindingText) as { version: number; bindings: Record<string, string> };
    expect(binding.version).toBe(1);
    expect(Object.values(binding.bindings)).toContain(fixture.botUid);
    expect(bindingText).not.toContain(fixture.botToken);
  } finally {
    await cleanup(home, fixture, second, first);
    if (secondHome) await rm(secondHome.path, { recursive: true, force: true });
  }
}, 20_000);

test("check refuses an online Bot from another HOME and TMPDIR", async () => {
  let home: IsolatedHome | undefined;
  let checkHome: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let service: RunningCli | undefined;
  let check: RunningCli | undefined;
  let unknownCheck: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-check-active-bot-");
    checkHome = await createIsolatedHome("oco-check-active-bot-second-");
    fixture = await createOctoProtocolFixture();
    const sharedAccountHome = home.path;
    const configPath = await writeCliConfig(home, fixture);
    service = spawnCli(home, ["run"], configPath);
    const connection = await waitForFixture(
      () => fixture!.connections.find(candidate => candidate.ready),
      10_000,
      "local Bot service did not connect",
    );
    expect(fixture.registerRequests).toHaveLength(1);
    const alternateTemporaryDirectory = join(checkHome.path, "check-tmp");
    await mkdir(alternateTemporaryDirectory);
    const checkConfigPath = await writeCliConfig(checkHome, fixture);
    check = spawnCli(checkHome, ["check"], checkConfigPath, alternateTemporaryDirectory, sharedAccountHome);
    expect(await waitForExit(check.child, "check did not refuse the active Bot")).toBe(1);
    const [, checkError] = await check.output;
    expect(checkError).toContain("Bot 独占锁持有者仍存活");
    const unknownTemporaryDirectory = join(checkHome.path, "unknown-check-tmp");
    await mkdir(unknownTemporaryDirectory);
    const unknownConfigPath = await writeCliConfig(checkHome, fixture, {
      botToken: "unknown-local-fixture-token",
    });
    unknownCheck = spawnCli(
      checkHome,
      ["check"],
      unknownConfigPath,
      unknownTemporaryDirectory,
      sharedAccountHome,
    );
    expect(await waitForExit(unknownCheck.child, "unknown identity did not refuse registration")).toBe(1);
    const [, unknownError] = await unknownCheck.output;
    expect(unknownError).toContain("当前 token 没有可信 Bot 身份");
    expect(fixture.registerRequests).toHaveLength(1);
    expect(service.child.exitCode).toBeNull();
    expect(connection.ready).toBe(true);

    const previousMessages = fixture.sentMessages.length;
    fixture.sendInbound(connection, {
      fromUid: fixture.ownerUid,
      channelId: `${fixture.ownerUid}@${fixture.botUid}`,
      channelType: 1,
      text: "/status",
      messageId: "920000000000000001",
    });
    await waitForFixture(
      () => fixture!.sentMessages.slice(previousMessages).find(message =>
        message.body.channel_id === fixture!.ownerUid && sentText(message).includes("state=none")),
      5_000,
      "the running Bot stopped serving after check was refused",
    );
  } finally {
    await cleanup(home, fixture, unknownCheck, check, service);
    if (checkHome) await rm(checkHome.path, { recursive: true, force: true });
  }
}, 20_000);

test("unknown token sees a stable UID lock even when its TMPDIR differs", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-stable-lock-"));
  const firstTmp = join(root, "first-tmp");
  const secondTmp = join(root, "second-tmp");
  const apiUrl = "http://127.0.0.1:12345";
  await mkdir(firstTmp);
  await mkdir(secondTmp);
  try {
    const known = await createBotRegistrationGuard(guardOptions(root, firstTmp, apiUrl, "first-local-token"));
    expect(await known.prepareRegistration()).toBeUndefined();
    known.beginRegistration();
    const lock = await known.acquireBotLock("stable-home-bot");
    await known.rememberBotUid("stable-home-bot");
    await known.releaseGate();

    const unknown = await createBotRegistrationGuard(guardOptions(root, secondTmp, apiUrl, "second-local-token"));
    expect(unknown.trustedBotUid).toBeUndefined();
    await expect(unknown.prepareRegistration()).rejects.toThrow("Bot 独占锁");
    await unknown.releaseGate();
    await lock.release();
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a legacy state UID is not trusted as the current token's registration identity", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let service: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-legacy-registration-");
    fixture = await createOctoProtocolFixture();
    const legacyState = join(home.path, ".local", "state", "omp-channel-octo");
    const oldStore = await openChannelStore(legacyState);
    oldStore.setBotUid("legacy-untrusted-bot");
    oldStore.setOwnerId("legacy-untrusted-bot", "legacy-owner");
    oldStore.close();
    const configPath = await writeCliConfig(home, fixture, { defaultStateDir: true });

    service = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(service.child, "service did not reject the migrated identity mismatch")).not.toBe(0);
    const [, serviceError] = await service.output;
    expect(serviceError).toContain("注册返回的 Bot 身份与迁移数据库不一致");
    expect(fixture.registerRequests).toHaveLength(1);
    expect(fixture.registerRequests[0]?.authorization).toBe(`Bearer ${fixture.botToken}`);
    expect(fixture.connections).toHaveLength(0);

    const migratedStore = await openChannelStore(join(home.path, ".oco", "state"));
    try {
      expect(migratedStore.getBotUid()).toBe("legacy-untrusted-bot");
      expect(migratedStore.getOwnerId("legacy-untrusted-bot")).toBe("legacy-owner");
    } finally {
      migratedStore.close();
    }

    const bindingText = await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8");
    expect(bindingText).not.toContain(fixture.botToken);
    expect(bindingText).toContain(fixture.botUid);
    expect(bindingText).not.toContain("legacy-untrusted-bot");
  } finally {
    await cleanup(home, fixture, service);
  }
}, 20_000);

test("completed state migration survives a SIGKILL restart and fences a different token identity", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let first: RunningCli | undefined;
  let restarted: RunningCli | undefined;
  let differentToken: RunningCli | undefined;
  let blockedRestart: RunningCli | undefined;
  let changedSource: RunningCli | undefined;
  const otherToken = "other-local-fixture-token";
  try {
    home = await createIsolatedHome("oco-migration-restart-");
    fixture = await createOctoProtocolFixture({
      registrationIdentities: {
        [otherToken]: { uid: "other-token-bot", name: "Other Token Bot" },
      },
    });
    const legacyState = join(home.path, ".local", "state", "omp-channel-octo");
    const oldStore = await openChannelStore(legacyState);
    oldStore.setBotUid(fixture.botUid);
    oldStore.setOwnerId(fixture.botUid, "legacy-owner");
    oldStore.close();

    const configPath = await writeCliConfig(home, fixture, { defaultStateDir: true });
    first = spawnCli(home, ["run"], configPath);
    await waitForFixture(
      () => fixture!.connections.find(connection => connection.ready),
      10_000,
      "service did not start after its first state migration",
    );
    expect(fixture.registerRequests).toHaveLength(1);

    first.child.kill("SIGKILL");
    await first.child.exited;
    await first.output;
    const killedLockName = `${createHash("sha256").update(fixture.botUid, "utf8").digest("hex")}.lock`;
    const stableLockPath = join(home.path, ".oco", "registration", "bot-locks", killedLockName);
    const compatibilityLockPath = join(home.temporaryDirectory, "omp-channel-octo-locks", killedLockName);
    const stableLockBefore = await readFile(stableLockPath, "utf8");
    const compatibilityLockBefore = await readFile(compatibilityLockPath, "utf8");
    const unknownLegacyLock = JSON.stringify({ pid: process.pid, botUid: fixture.botUid, token: "unknown-owner" });
    await writeFile(compatibilityLockPath, unknownLegacyLock, { encoding: "utf8", mode: 0o600 });
    blockedRestart = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(blockedRestart.child, "unknown legacy lock was not refused")).not.toBe(0);
    const [, blockedRestartError] = await blockedRestart.output;
    expect(blockedRestartError).toContain("既有 Bot 兼容锁缺少对应稳定锁证明");
    expect(fixture.registerRequests).toHaveLength(1);
    expect(await readFile(compatibilityLockPath, "utf8")).toBe(unknownLegacyLock);
    await expect(readFile(join(home.path, ".oco", "registration", "registration.gate"), "utf8"))
      .rejects.toThrow();
    await writeFile(stableLockPath, stableLockBefore, { encoding: "utf8", mode: 0o600 });
    await writeFile(compatibilityLockPath, compatibilityLockBefore, { encoding: "utf8", mode: 0o600 });

    restarted = spawnCli(home, ["run"], configPath);
    await waitForFixture(
      () => fixture!.connections.slice(1).find(connection => connection.ready),
      10_000,
      "service could not validate and reopen completed migration after SIGKILL",
    );
    expect(fixture.registerRequests).toHaveLength(2);
    restarted.child.kill("SIGTERM");
    expect(await waitForExit(restarted.child, "restarted service did not stop")).toBe(0);
    await restarted.output;


    let ownerBeforeWrongToken: string | null = null;
    const preAttemptStore = await openChannelStore(join(home.path, ".oco", "state"));
    try {
      expect(preAttemptStore.getBotUid()).toBe(fixture.botUid);
      ownerBeforeWrongToken = preAttemptStore.getOwnerId(fixture.botUid);
    } finally {
      preAttemptStore.close();
    }
    expect(ownerBeforeWrongToken).not.toBeNull();

    const differentConfigPath = await writeCliConfig(home, fixture, {
      defaultStateDir: true,
      botToken: otherToken,
    });
    differentToken = spawnCli(home, ["run"], differentConfigPath);
    expect(await waitForExit(differentToken.child, "different token identity was not rejected")).not.toBe(0);
    const [, differentTokenError] = await differentToken.output;
    expect(differentTokenError).toContain("迁移");
    expect(fixture.registerRequests).toHaveLength(3);
    expect(fixture.registerRequests[2]?.authorization).toBe(`Bearer ${otherToken}`);
    expect(fixture.connections).toHaveLength(2);

    const migratedStore = await openChannelStore(join(home.path, ".oco", "state"));
    try {
      expect(migratedStore.getBotUid()).toBe(fixture.botUid);
      expect(migratedStore.getOwnerId(fixture.botUid)).toBe(ownerBeforeWrongToken);
    } finally {
      migratedStore.close();
    }
    const changedLegacyStore = await openChannelStore(legacyState);
    changedLegacyStore.setOwnerId(fixture.botUid, "modified-after-migration");
    changedLegacyStore.close();
    const originalTokenConfig = await writeCliConfig(home, fixture, { defaultStateDir: true });
    changedSource = spawnCli(home, ["run"], originalTokenConfig);
    expect(await waitForExit(changedSource.child, "changed legacy source was not rejected")).not.toBe(0);
    const [, changedSourceError] = await changedSource.output;
    expect(changedSourceError).toContain("旧数据库在迁移后发生变化");
    expect(fixture.registerRequests).toHaveLength(3);

    const lockName = `${createHash("sha256").update(fixture.botUid, "utf8").digest("hex")}.lock`;
    await expect(readFile(join(home.path, ".oco", "registration", "registration.gate"), "utf8"))
      .rejects.toThrow();
    await expect(readFile(join(home.path, ".oco", "registration", "bot-locks", lockName), "utf8"))
      .rejects.toThrow();
    await expect(readFile(join(home.temporaryDirectory, "omp-channel-octo-locks", lockName), "utf8"))
      .rejects.toThrow();
  } finally {
    await cleanup(home, fixture, changedSource, differentToken, restarted, blockedRestart, first);
  }
}, 60_000);

test("CLI preserves its pre-registration locks and gate when the registration result is unknown", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let first: RunningCli | undefined;
  let retry: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-registration-unknown-cli-");
    fixture = await createOctoProtocolFixture({ registerStatus: 500 });
    await rememberLocalRegistration(
      home.path,
      home.temporaryDirectory,
      fixture.apiUrl,
      fixture.botToken,
      fixture.botUid,
    );
    const configPath = await writeCliConfig(home, fixture);
    first = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(first.child, "unknown registration result did not fail")).not.toBe(0);
    expect(fixture.registerRequests).toHaveLength(1);

    const lockName = `${createHash("sha256").update(fixture.botUid, "utf8").digest("hex")}.lock`;
    const gatePath = join(home.path, ".oco", "registration", "registration.gate");
    const stablePath = join(home.path, ".oco", "registration", "bot-locks", lockName);
    const compatibilityPath = join(home.temporaryDirectory, "omp-channel-octo-locks", lockName);
    const gateContents = await readFile(gatePath, "utf8");
    const stableContents = await readFile(stablePath, "utf8");
    const compatibilityContents = await readFile(compatibilityPath, "utf8");
    expect(JSON.parse(stableContents)).toMatchObject({ botUid: fixture.botUid });
    expect(JSON.parse(compatibilityContents)).toMatchObject({ botUid: fixture.botUid });
    expect(JSON.parse(compatibilityContents)).not.toHaveProperty("pid");

    retry = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(retry.child, "retry did not refuse the unresolved registration")).not.toBe(0);
    const [, retryError] = await retry.output;
    expect(retryError).toContain("注册门已被占用");
    expect(fixture.registerRequests).toHaveLength(1);
    expect(await readFile(gatePath, "utf8")).toBe(gateContents);
    expect(await readFile(stablePath, "utf8")).toBe(stableContents);
    expect(await readFile(compatibilityPath, "utf8")).toBe(compatibilityContents);
  } finally {
    await cleanup(home, fixture, retry, first);
  }
}, 20_000);

test("a stale UID lock blocks unknown bootstrap and is never unlinked", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-stale-"));
  const botLockDirectory = join(root, "bot-locks");
  const uid = "legacy-residual-bot";
  const lockPath = join(botLockDirectory, `${createHash("sha256").update(uid, "utf8").digest("hex")}.lock`);
  await mkdir(botLockDirectory, { recursive: true });
  const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
  await dead.exited;
  const lockContents = JSON.stringify({ pid: dead.pid, botUid: uid });
  await writeFile(lockPath, lockContents, { encoding: "utf8", mode: 0o600 });
  try {
    const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory));
    await expect(guard.prepareRegistration()).rejects.toThrow("残留锁");
    await guard.releaseGate();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a stale legacy UID lock is not reclaimed without new-protocol ownership proof", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-trusted-stale-"));
  const botLockDirectory = join(root, "bot-locks");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "trusted-local-fixture-token";
  const uid = "trusted-residual-bot";
  await mkdir(botLockDirectory, { recursive: true });
  try {
    await rememberLocalRegistration(root, botLockDirectory, apiUrl, botToken, uid);
    const trusted = await createBotRegistrationGuard(guardOptions(root, botLockDirectory, apiUrl, botToken));
    expect(trusted.trustedBotUid).toBe(uid);
    await trusted.releaseGate();
    const differentToken = await createBotRegistrationGuard(
      guardOptions(root, botLockDirectory, apiUrl, "different-local-fixture-token"),
    );
    expect(differentToken.trustedBotUid).toBeUndefined();
    await differentToken.releaseGate();
    const differentSource = await createBotRegistrationGuard(
      guardOptions(root, botLockDirectory, "http://127.0.0.1:12346", botToken),
    );
    expect(differentSource.trustedBotUid).toBeUndefined();
    await differentSource.releaseGate();
    expect(await readFile(join(root, ".oco", "registration", "bindings.json"), "utf8")).not.toContain(botToken);
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
    await dead.exited;
    const lockPath = join(botLockDirectory, `${createHash("sha256").update(uid, "utf8").digest("hex")}.lock`);
    const lockContents = JSON.stringify({ pid: dead.pid, botUid: uid });
    await writeFile(lockPath, lockContents, { encoding: "utf8", mode: 0o600 });

    const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory, apiUrl, botToken));
    expect(guard.trustedBotUid).toBe(uid);
    await expect(guard.prepareRegistration()).rejects.toThrow("既有 Bot 兼容锁缺少对应稳定锁证明");
    await guard.releaseGate();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);

    await expect(acquireBotLockStrict(uid, botLockDirectory)).rejects.toThrow();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a live legacy lock is preserved and prevents the new pre-register lock", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-legacy-active-"));
  const legacyDirectory = join(root, "legacy-tmp");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "legacy-active-local-token";
  const uid = "legacy-active-bot";
  await mkdir(legacyDirectory);
  try {
    await rememberLocalRegistration(root, legacyDirectory, apiUrl, botToken, uid);
    const lockName = `${createHash("sha256").update(uid, "utf8").digest("hex")}.lock`;
    const legacyPath = join(legacyDirectory, lockName);
    const legacyContents = JSON.stringify({ pid: process.pid, botUid: uid, token: "old-instance" });
    await writeFile(legacyPath, legacyContents, { encoding: "utf8", mode: 0o600 });

    const guard = await createBotRegistrationGuard(guardOptions(root, legacyDirectory, apiUrl, botToken));
    await expect(guard.prepareRegistration()).rejects.toThrow("既有 Bot 兼容锁缺少对应稳定锁证明");
    await guard.releaseGate();
    expect(await readFile(legacyPath, "utf8")).toBe(legacyContents);
    await expect(readFile(join(root, ".oco", "registration", "bot-locks", lockName), "utf8")).rejects.toThrow();
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("an unresolved registration attempt leaves a stale gate instead of permitting a retry", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-unknown-result-"));
  const botLockDirectory = join(root, "bot-locks");
  await mkdir(botLockDirectory, { recursive: true });
  try {
    const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory));
    expect(await guard.prepareRegistration()).toBeUndefined();
    guard.beginRegistration();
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
    guard.beginRegistration();
    await guard.acquireBotLock(${JSON.stringify(botUid)});
    await guard.rememberBotUid(${JSON.stringify(botUid)});
    await guard.releaseGate();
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
