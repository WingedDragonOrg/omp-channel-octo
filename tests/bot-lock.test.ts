import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { lstat, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  acquireBotLock,
  acquireBotLockForMigration,
  archiveLegacyBotLock,
  assertNoBotLocks,
  botLockDatabasePath,
  findLegacyBotLocks,
  legacyBotLockPath,
  type LockHandle,
} from "../src/runtime/bot-lock.ts";
import { waitForFixture } from "./fixtures/octo-protocol-server.ts";

const BOT_LOCK_MODULE = new URL("../src/runtime/bot-lock.ts", import.meta.url).href;

async function withDirectory(run: (directory: string) => Promise<void>): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), "oco-bot-lock-"));
  try {
    await run(directory);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

test("SQLite leases serialize one Bot, isolate other Bots, and do not use file existence as ownership", async () => {
  await withDirectory(async root => {
    const directory = join(root, "leases");
    const botUid = `bot-${randomUUID()}`;
    const otherBotUid = `bot-${randomUUID()}`;
    await mkdir(directory, { recursive: true });
    const path = botLockDatabasePath(botUid, directory);
    await writeFile(path, "", { mode: 0o600 });

    const lease = await acquireBotLock(botUid, directory);
    try {
      expect(lease.path).toBe(path);
      expect(await lstat(path).then(info => info.isFile())).toBe(true);
      await expect(acquireBotLock(botUid, directory)).rejects.toThrow(/独占锁|实例/u);

      const otherLease = await acquireBotLock(otherBotUid, directory);
      await otherLease.release();
    } finally {
      await lease.release();
    }

    // The database remains on disk after release; its presence is not a held process lock.
    const restarted = await acquireBotLockForMigration(botUid, directory);
    await restarted.release();
  });
});

test("simultaneous processes can acquire only one lease for the same Bot", async () => {
  await withDirectory(async root => {
    const directory = join(root, "leases");
    const botUid = `bot-${randomUUID()}`;
    const contenders = await Promise.allSettled([
      acquireBotLock(botUid, directory),
      acquireBotLock(botUid, directory),
    ]);
    const acquired = contenders.filter(
      (result): result is PromiseFulfilledResult<LockHandle> => result.status === "fulfilled",
    );
    expect(acquired).toHaveLength(1);
    for (const result of acquired) await result.value.release();
  });
});

test("SIGKILL releases the SQLite process lease without deleting its database", async () => {
  await withDirectory(async root => {
    const directory = join(root, "leases");
    const readyPath = join(root, "owner.ready");
    const botUid = `bot-${randomUUID()}`;
    const childScript = `
      import { acquireBotLock } from ${JSON.stringify(BOT_LOCK_MODULE)};
      import { writeFile } from "node:fs/promises";
      globalThis.__ocoBotLockLease = await acquireBotLock(${JSON.stringify(botUid)}, ${JSON.stringify(directory)});
      await writeFile(${JSON.stringify(readyPath)}, "ready");
      process.stdin.resume();
    `;
    const child = Bun.spawn([process.execPath, "-e", childScript], {
      cwd: process.cwd(),
      stdin: "pipe",
      stdout: "ignore",
      stderr: "pipe",
    });
    try {
      await waitForFixture(() => {
        if (child.exitCode !== null) throw new Error("lease owner exited before becoming ready");
        return existsSync(readyPath) ? true : undefined;
      }, 5_000, "lease owner did not acquire its SQLite lease");
      const path = botLockDatabasePath(botUid, directory);
      await expect(acquireBotLock(botUid, directory)).rejects.toThrow(/独占锁|实例/u);

      child.kill("SIGKILL");
      await child.exited;
      const restarted = await acquireBotLock(botUid, directory);
      expect(restarted.path).toBe(path);
      await restarted.release();
      expect(await lstat(path).then(info => info.isFile())).toBe(true);
    } finally {
      if (child.exitCode === null) {
        child.kill("SIGKILL");
        await child.exited;
      }
      await new Response(child.stderr).text().catch(() => "");
    }
  });
});

test("legacy lock discovery and archival are scoped to the exact known Bot and inode", async () => {
  await withDirectory(async root => {
    const legacyDirectory = join(root, "old-locks");
    const stableDirectory = join(root, "stable-locks");
    const unrelatedBotUid = `bot-${randomUUID()}`;
    await mkdir(legacyDirectory, { recursive: true });
    await mkdir(stableDirectory, { recursive: true });
    const botUid = `bot-${randomUUID()}`;
    const otherBotUid = `bot-${randomUUID()}`;
    const path = legacyBotLockPath(botUid, legacyDirectory);
    const otherPath = legacyBotLockPath(otherBotUid, legacyDirectory);
    await writeFile(path, JSON.stringify({ botUid, pid: 1234, token: "legacy-owner" }), { mode: 0o600 });
    await writeFile(otherPath, JSON.stringify({ botUid: otherBotUid, pid: 4321, token: "other-owner" }), { mode: 0o600 });

    const [identity] = await findLegacyBotLocks(botUid, [legacyDirectory, stableDirectory]);
    expect(identity?.path).toBe(path);
    expect(await findLegacyBotLocks(`bot-${randomUUID()}`, [legacyDirectory, stableDirectory])).toEqual([]);
    await expect(assertNoBotLocks(legacyDirectory, unrelatedBotUid)).resolves.toBeUndefined();
    await expect(assertNoBotLocks(legacyDirectory)).resolves.toBeUndefined();
    await expect(assertNoBotLocks(legacyDirectory, botUid)).rejects.toThrow(/受控升级接管/u);

    const archivedPath = await archiveLegacyBotLock(path, identity!);
    expect(archivedPath).toBeDefined();
    await expect(lstat(path)).rejects.toThrow();
    expect(await readFile(archivedPath!, "utf8")).toContain("legacy-owner");
    await expect(archiveLegacyBotLock(otherPath, identity!)).rejects.toThrow(/身份/u);
    expect(await lstat(otherPath).then(info => info.isFile())).toBe(true);
  });
});

test("a stale legacy PID file is not mistaken for a new-protocol process lease", async () => {
  await withDirectory(async root => {
    const legacyDirectory = join(root, "legacy");
    const newDirectory = join(root, "new");
    const botUid = `bot-${randomUUID()}`;
    await mkdir(legacyDirectory, { recursive: true });
    await writeFile(
      legacyBotLockPath(botUid, legacyDirectory),
      JSON.stringify({ botUid, pid: Number.MAX_SAFE_INTEGER, token: "stale" }),
      { mode: 0o600 },
    );
    const lease = await acquireBotLockForMigration(botUid, newDirectory);
    await lease.release();
    expect(await lstat(botLockDatabasePath(botUid, newDirectory)).then(info => info.isFile())).toBe(true);
  });
});
