import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createChannelService } from "../src/service.ts";
import { createBotRegistrationGuard } from "../src/runtime/registration-guard.ts";
import {
  FakeTransport,
  FakeWorkerFactory,
  closeCoreHarness,
  createCoreHarness,
  inbound,
  waitForStatus,
} from "./fixtures/core-fakes";

test("a second instance for the same Bot refuses before it registers the Bot again", async () => {
  const root = await mkdtemp(join(tmpdir(), "omp-channel-octo-lock-owner-"));
  const legacyDirectory = join(root, "legacy-tmp");
  await mkdir(legacyDirectory);
  const registrationOptions = {
    apiUrl: "http://127.0.0.1:12345",
    botToken: "local-service-lock-token",
    accountHome: root,
    botLockDirectory: legacyDirectory,
  };
  const first = await createCoreHarness({
    root,
    registrationGuard: await createBotRegistrationGuard(registrationOptions),
  });
  const transport = new FakeTransport({ bot: first.bot });
  const second = await createChannelService({
    config: first.config,
    transport,
    workerFactory: new FakeWorkerFactory(),
    botRegistration: await createBotRegistrationGuard(registrationOptions),
  });
  try {
    await expect(second.start()).rejects.toThrow("同一 Bot 已有 channel 实例运行");
    expect(transport.initializeCalls).toBe(0);

    const message = inbound({ messageId: "lock-owner-still-serving", channelId: "dm-lock" });
    await first.service.submitInbound(message);
    await first.workers.waitForPromptCount(1);
    await waitForStatus(first.service, message, (status) => status.state === "completed");
  } finally {
    await second.stop();
    await closeCoreHarness(first);
  }
});
test("CoreService refuses to register without an explicit registration guard", async () => {
  const harness = await createCoreHarness();
  const transport = new FakeTransport({ bot: harness.bot });
  let migrationLockReleased = false;
  const service = await createChannelService({
    config: harness.config,
    transport,
    workerFactory: new FakeWorkerFactory(),
    migrationLock: {
      botUid: harness.bot.uid,
      lock: { path: "test-migration-lock", release: async () => { migrationLockReleased = true; } },
    },
  });
  try {
    await expect(service.start()).rejects.toThrow("BotRegistrationGuard");
    expect(transport.initializeCalls).toBe(0);
  } finally {
    await service.stop();
    expect(migrationLockReleased).toBe(true);
    await closeCoreHarness(harness);
  }
});


test("a stale unknown-format UID lock is preserved instead of reclaimed", async () => {
  const root = await mkdtemp(join(tmpdir(), "omp-channel-octo-unknown-lock-"));
  const legacyDirectory = join(root, "legacy-tmp");
  const registrationOptions = {
    apiUrl: "http://127.0.0.1:12345",
    botToken: "local-stale-lock-token",
    accountHome: root,
    botLockDirectory: legacyDirectory,
  };
  await mkdir(legacyDirectory);
  try {
    const seed = await createBotRegistrationGuard(registrationOptions);
    expect(await seed.prepareRegistration()).toBeUndefined();
    await seed.beginRegistration();
    const lock = await seed.acquireBotLock("bot-stale-lock");
    await seed.rememberBotUid("bot-stale-lock");
    await seed.releaseGate();
    await lock.release();

    const uid = "bot-stale-lock";
    const digest = createHash("sha256").update(uid, "utf8").digest("hex");
    const stableDirectory = join(root, ".oco", "registration", "bot-locks");
    const lockPath = join(stableDirectory, `${digest}.lock`);
    await mkdir(stableDirectory, { recursive: true });
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
    await dead.exited;
    const lockContents = JSON.stringify({ pid: dead.pid, botUid: uid });
    await writeFile(lockPath, lockContents, { encoding: "utf8", mode: 0o600 });

    const guard = await createBotRegistrationGuard(registrationOptions);
    await expect(guard.prepareRegistration()).rejects.toThrow("旧版 Bot 锁仍存在");
    await guard.releaseGate();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

