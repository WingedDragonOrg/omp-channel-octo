import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  acquireBotCompatibilityLock,
  acquireBotLockRecoverable,
  type RecoverableBotLock,
  type RecoverableCompatibilityLock,
} from "../src/runtime/bot-lock.ts";
const BOT_LOCK_MODULE = fileURLToPath(new URL("../src/runtime/bot-lock.ts", import.meta.url));
const STABLE_PROTOCOL = "oco-stable-bot-lock-v2";
const COMPAT_PROTOCOL = "oco-compat-bot-lock-v2";

function lockPath(botUid: string, directory: string): string {
  const digest = createHash("sha256").update(botUid, "utf8").digest("hex");
  return join(directory, `${digest}.lock`);
}

async function deadPid(): Promise<number> {
  const child = Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
    stdio: ["ignore", "ignore", "ignore"],
  });
  const pid = child.pid;
  await child.exited;
  return pid;
}

async function seedStalePair(root: string, botUid: string) {
  const stableDirectory = join(root, "stable");
  const compatibilityDirectory = join(root, "compatibility");
  await mkdir(stableDirectory, { recursive: true, mode: 0o700 });
  await mkdir(compatibilityDirectory, { recursive: true, mode: 0o700 });
  const stablePath = lockPath(botUid, stableDirectory);
  const compatibilityPath = lockPath(botUid, compatibilityDirectory);
  const owner = {
    protocol: STABLE_PROTOCOL,
    botUid,
    pid: await deadPid(),
    processInstanceId: randomUUID(),
    nonce: randomUUID(),
  };
  const compatibility = {
    protocol: COMPAT_PROTOCOL,
    botUid,
    ownerPid: owner.pid,
    processInstanceId: owner.processInstanceId,
    nonce: owner.nonce,
    stablePath: resolve(stablePath),
  };
  const stableText = JSON.stringify(owner);
  const compatibilityText = JSON.stringify(compatibility);
  await writeFile(stablePath, stableText, { encoding: "utf8", mode: 0o600 });
  await writeFile(compatibilityPath, compatibilityText, { encoding: "utf8", mode: 0o600 });
  return {
    botUid,
    stableDirectory,
    compatibilityDirectory,
    stablePath,
    compatibilityPath,
    owner,
    stableText,
    compatibilityText,
  };
}

async function startInterruptedOwner(
  botUid: string,
  stableDirectory: string,
  compatibilityDirectory: string,
): Promise<Bun.Subprocess> {
  const script = `
    import { acquireBotLockRecoverable } from ${JSON.stringify(BOT_LOCK_MODULE)};
    const lock = await acquireBotLockRecoverable(
      ${JSON.stringify(botUid)},
      ${JSON.stringify(stableDirectory)},
      ${JSON.stringify(compatibilityDirectory)},
    );
    await lock.preserve();
    process.stdout.write("READY\\n");
    process.stdin.resume();
  `;
  const child = Bun.spawn([process.execPath, "-e", script], {
    stdin: "pipe",
    stdout: "pipe",
    stderr: "pipe",
  });
  const reader = child.stdout.getReader();
  let output = "";
  while (!output.includes("READY\n")) {
    const { value, done } = await reader.read();
    if (done) {
      const error = await new Response(child.stderr).text();
      throw new Error(`lock owner exited before acquiring the stable lock: ${error}`);
    }
    output += new TextDecoder().decode(value);
  }
  return child;
}

async function stopChild(child: Bun.Subprocess | undefined): Promise<void> {
  if (child === undefined || child.exitCode !== null) return;
  child.kill("SIGKILL");
  await child.exited;
}

test("repeated interrupted takeovers retain only the actual compatibility proof", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-bot-lock-interrupted-"));
  const seeded = await seedStalePair(root, "interrupted-bot-lock");
  const interrupted: Bun.Subprocess[] = [];
  let stableLock: RecoverableBotLock | undefined;
  let compatibilityLock: RecoverableCompatibilityLock | undefined;
  try {
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const child = await startInterruptedOwner(
        seeded.botUid,
        seeded.stableDirectory,
        seeded.compatibilityDirectory,
      );
      interrupted.push(child);
      const pending = JSON.parse(await readFile(seeded.stablePath, "utf8")) as {
        pid: number;
        compatibilityProof?: { nonce: string };
        compatibilityProofs?: unknown[];
      };
      expect(pending.pid).toBe(child.pid);
      expect(pending.compatibilityProof).toMatchObject({ nonce: seeded.owner.nonce });
      expect(pending.compatibilityProofs).toBeUndefined();
      await stopChild(child);
    }

    stableLock = await acquireBotLockRecoverable(
      seeded.botUid,
      seeded.stableDirectory,
      seeded.compatibilityDirectory,
    );
    compatibilityLock = await acquireBotCompatibilityLock(
      seeded.botUid,
      seeded.compatibilityDirectory,
      stableLock,
    );
    const compatibility = JSON.parse(await readFile(seeded.compatibilityPath, "utf8")) as Record<string, unknown>;
    expect(compatibility).toMatchObject({
      ownerPid: process.pid,
      processInstanceId: stableLock.owner.processInstanceId,
      nonce: stableLock.owner.nonce,
    });
    const currentStable = JSON.parse(await readFile(seeded.stablePath, "utf8"));
    expect(currentStable).not.toHaveProperty("compatibilityProof");
    expect(currentStable).not.toHaveProperty("compatibilityProofs");

    await compatibilityLock.release();
    compatibilityLock = undefined;
    await stableLock.release();
    stableLock = undefined;
  } finally {
    for (const child of interrupted) await stopChild(child);
    await compatibilityLock?.release().catch(() => {});
    await stableLock?.release().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
});

test("a fresh stable lock is atomically recoverable after its owner exits", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-bot-lock-fresh-"));
  const botUid = "fresh-bot-lock";
  const stableDirectory = join(root, "stable");
  const compatibilityDirectory = join(root, "compatibility");
  const stablePath = lockPath(botUid, stableDirectory);
  const compatibilityPath = lockPath(botUid, compatibilityDirectory);
  let child: Bun.Subprocess | undefined;
  let stableLock: RecoverableBotLock | undefined;
  let compatibilityLock: RecoverableCompatibilityLock | undefined;
  try {
    child = await startInterruptedOwner(botUid, stableDirectory, compatibilityDirectory);
    const first = JSON.parse(await readFile(stablePath, "utf8")) as {
      protocol: string;
      botUid: string;
      pid: number;
      nonce: string;
    };
    expect(first).toMatchObject({ protocol: STABLE_PROTOCOL, botUid, pid: child.pid });
    expect(first.nonce).toEqual(expect.any(String));
    await stopChild(child);

    stableLock = await acquireBotLockRecoverable(botUid, stableDirectory, compatibilityDirectory);
    compatibilityLock = await acquireBotCompatibilityLock(botUid, compatibilityDirectory, stableLock);
    const compatibility = JSON.parse(await readFile(compatibilityPath, "utf8")) as Record<string, unknown>;
    expect(compatibility).toMatchObject({
      protocol: COMPAT_PROTOCOL,
      botUid,
      ownerPid: process.pid,
      processInstanceId: stableLock.owner.processInstanceId,
      nonce: stableLock.owner.nonce,
    });

    await compatibilityLock.release();
    compatibilityLock = undefined;
    await stableLock.release();
    stableLock = undefined;
  } finally {
    await stopChild(child);
    await compatibilityLock?.release().catch(() => {});
    await stableLock?.release().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
});

test("a failed compatibility acquisition can be retried without losing the old pairing", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-bot-lock-retry-"));
  const seeded = await seedStalePair(root, "retry-bot-lock");
  const invalidDirectory = join(root, "not-a-directory");
  await writeFile(invalidDirectory, "file");
  let stableLock: RecoverableBotLock | undefined;
  let compatibilityLock: RecoverableCompatibilityLock | undefined;
  try {
    stableLock = await acquireBotLockRecoverable(
      seeded.botUid,
      seeded.stableDirectory,
      seeded.compatibilityDirectory,
    );
    await expect(acquireBotCompatibilityLock(seeded.botUid, invalidDirectory, stableLock)).rejects.toThrow();
    await stableLock.release();
    stableLock = undefined;
    expect(await readFile(seeded.stablePath, "utf8")).toBe(seeded.stableText);
    expect(await readFile(seeded.compatibilityPath, "utf8")).toBe(seeded.compatibilityText);

    stableLock = await acquireBotLockRecoverable(
      seeded.botUid,
      seeded.stableDirectory,
      seeded.compatibilityDirectory,
    );
    compatibilityLock = await acquireBotCompatibilityLock(
      seeded.botUid,
      seeded.compatibilityDirectory,
      stableLock,
    );
    expect(JSON.parse(await readFile(seeded.compatibilityPath, "utf8"))).toMatchObject({
      ownerPid: process.pid,
      nonce: stableLock.owner.nonce,
    });
    await compatibilityLock.release();
    compatibilityLock = undefined;
    await stableLock.release();
    stableLock = undefined;
  } finally {
    await compatibilityLock?.release().catch(() => {});
    await stableLock?.release().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
});

test("legacy stable and compatibility lock formats are never reclaimed", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-bot-lock-legacy-"));
  const seeded = await seedStalePair(root, "legacy-bot-lock");
  try {
    const legacyCompatibility = JSON.stringify({ pid: seeded.owner.pid, botUid: seeded.botUid, token: "legacy" });
    await writeFile(seeded.compatibilityPath, legacyCompatibility, "utf8");
    await expect(acquireBotLockRecoverable(
      seeded.botUid,
      seeded.stableDirectory,
      seeded.compatibilityDirectory,
    )).rejects.toThrow("缺少对应稳定锁证明");
    expect(await readFile(seeded.stablePath, "utf8")).toBe(seeded.stableText);
    expect(await readFile(seeded.compatibilityPath, "utf8")).toBe(legacyCompatibility);

    const legacyStable = JSON.stringify({ pid: seeded.owner.pid, botUid: seeded.botUid, token: "legacy" });
    await writeFile(seeded.stablePath, legacyStable, "utf8");
    await expect(acquireBotLockRecoverable(
      seeded.botUid,
      seeded.stableDirectory,
      seeded.compatibilityDirectory,
    )).rejects.toThrow("格式未知");
    expect(await readFile(seeded.stablePath, "utf8")).toBe(legacyStable);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a compatibility nonce that does not match the stable proof is preserved", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-bot-lock-nonce-"));
  const seeded = await seedStalePair(root, "nonce-bot-lock");
  try {
    const mismatched = JSON.stringify({
      protocol: COMPAT_PROTOCOL,
      botUid: seeded.botUid,
      ownerPid: seeded.owner.pid,
      processInstanceId: seeded.owner.processInstanceId,
      nonce: randomUUID(),
      stablePath: resolve(seeded.stablePath),
    });
    await writeFile(seeded.compatibilityPath, mismatched, "utf8");
    await expect(acquireBotLockRecoverable(
      seeded.botUid,
      seeded.stableDirectory,
      seeded.compatibilityDirectory,
    )).rejects.toThrow("缺少对应稳定锁证明");
    expect(await readFile(seeded.stablePath, "utf8")).toBe(seeded.stableText);
    expect(await readFile(seeded.compatibilityPath, "utf8")).toBe(mismatched);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a live stable lock is never reclaimed", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-bot-lock-live-"));
  const stableDirectory = join(root, "stable");
  await mkdir(stableDirectory, { recursive: true, mode: 0o700 });
  const botUid = "live-bot-lock";
  const stablePath = lockPath(botUid, stableDirectory);
  const stableText = JSON.stringify({
    protocol: STABLE_PROTOCOL,
    botUid,
    pid: process.pid,
    processInstanceId: randomUUID(),
    nonce: randomUUID(),
  });
  await writeFile(stablePath, stableText, { encoding: "utf8", mode: 0o600 });
  try {
    await expect(acquireBotLockRecoverable(botUid, stableDirectory, join(root, "compatibility")))
      .rejects.toThrow("持有者仍存活");
    expect(await readFile(stablePath, "utf8")).toBe(stableText);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
