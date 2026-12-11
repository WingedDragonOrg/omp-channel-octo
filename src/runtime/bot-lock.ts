import { createHash, randomUUID } from "node:crypto";
import { open, lstat, mkdir, rename } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Database } from "bun:sqlite";
import { asAppError } from "../errors.ts";

/** Stable per-account directory for new SQLite Bot leases. */
export function defaultBotLockDirectory(): string {
  return join(homedir(), ".oco", "registration", "bot-locks");
}

/** The old PID-file directory is read only during a controlled protocol upgrade. */
export function defaultLegacyBotLockDirectory(): string {
  return join(tmpdir(), "omp-channel-octo-locks");
}

export type LockHandle = {
  path: string;
  release(): Promise<void>;
};

export type LegacyLockIdentity = { path: string; dev: number; ino: number };

function botDigest(botUid: string): string {
  return createHash("sha256").update(botUid, "utf8").digest("hex");
}

export function botLockDatabasePath(botUid: string, directory = defaultBotLockDirectory()): string {
  return join(directory, `${botDigest(botUid)}.sqlite`);
}

export function legacyBotLockPath(botUid: string, directory = defaultLegacyBotLockDirectory()): string {
  return join(directory, `${botDigest(botUid)}.lock`);
}

function isMissing(error: unknown): boolean {
  return asAppError(error).code === "ENOENT";
}

/**
 * A PID file is not a lease: after SIGKILL it survives, and an old writer may race with
 * reclaimers. New code uses one SQLite database per Bot and holds an EXCLUSIVE transaction
 * for the entire ownership period. SQLite releases it when the process dies.
 */
export async function acquireBotLock(botUid: string, directory = defaultBotLockDirectory()): Promise<LockHandle> {
  const path = botLockDatabasePath(botUid, directory);
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  let database: Database | undefined;
  try {
    const existing = await lstat(path).catch((error: unknown) => {
      if (isMissing(error)) return undefined;
      throw error;
    });
    if (existing !== undefined && (!existing.isFile() || existing.isSymbolicLink())) {
      throw new Error("Bot SQLite 独占锁不是普通文件，拒绝启动");
    }
    database = new Database(path);
    database.exec("PRAGMA busy_timeout = 100; BEGIN EXCLUSIVE");
  } catch (error) {
    try {
      database?.close();
    } catch {
      // Preserve the acquisition failure.
    }
    throw new Error("同一 Bot 已有 channel 实例运行，或无法可靠取得 SQLite 独占锁", { cause: error });
  }

  const leaseDatabase = database;
  let released = false;
  return {
    path,
    release: async () => {
      if (released) return;
      try {
        leaseDatabase.exec("ROLLBACK");
      } finally {
        leaseDatabase.close();
        released = true;
      }
    },
  };
}

/** Strict and ordinary acquisition are the same OS-backed lease; stale files are not leases. */
export async function acquireBotLockStrict(
  botUid: string,
  directory = defaultBotLockDirectory(),
): Promise<LockHandle> {
  return acquireBotLock(botUid, directory);
}

/** Migration takes the exact same per-Bot lease and never treats a PID file as ownership. */
export async function acquireBotLockForMigration(
  botUid: string,
  directory = defaultBotLockDirectory(),
): Promise<LockHandle> {
  return acquireBotLock(botUid, directory);
}

/** Return only this UID's legacy locks; the directory may also contain unrelated Bots. */
export async function findLegacyBotLocks(
  botUid: string,
  directories: readonly string[],
): Promise<LegacyLockIdentity[]> {
  const locks: LegacyLockIdentity[] = [];
  const paths = new Set<string>();
  for (const directory of directories) {
    const path = legacyBotLockPath(botUid, directory);
    if (paths.has(path)) continue;
    paths.add(path);
    const info = await lstat(path).catch((error: unknown) => {
      if (isMissing(error)) return undefined;
      throw new Error(`无法核验旧版 Bot 锁 ${path}`, { cause: error });
    });
    if (info === undefined) continue;
    if (!info.isFile() || info.isSymbolicLink()) {
      throw new Error(`旧版 Bot 锁身份无法核验，拒绝启动：${path}`);
    }
    locks.push({ path, dev: info.dev, ino: info.ino });
  }
  return locks;
}

/**
 * Legacy JSON lock files are relevant only for the same known UID. Other Bot files cannot block
 * this Bot's upgrade. Unknown identities do not scan arbitrary lock files and guess ownership.
 */
export async function assertNoBotLocks(directory: string, candidateBotUid?: string): Promise<void> {
  if (candidateBotUid === undefined) return;
  const [lock] = await findLegacyBotLocks(candidateBotUid, [directory]);
  if (lock !== undefined) {
    throw new Error(`旧版 Bot 锁仍存在，必须完成该 Bot 的受控升级接管后才能启动：${lock.path}`);
  }
}

/** Retire only the exact legacy lock file whose inode was verified by controlled quiescence. */
export async function archiveLegacyBotLock(
  path: string,
  expected: LegacyLockIdentity,
): Promise<string | undefined> {
  const current = await lstat(path).catch((error: unknown) => {
    if (isMissing(error)) return undefined;
    throw error;
  });
  if (current === undefined) return undefined;
  if (
    !current.isFile()
    || current.isSymbolicLink()
    || current.dev !== expected.dev
    || current.ino !== expected.ino
  ) {
    throw new Error(`旧版 Bot 锁身份在接管后发生变化，拒绝归档：${path}`);
  }
  const archivePath = `${path}.retired-${randomUUID()}`;
  await rename(path, archivePath);
  const directory = await open(dirname(path), "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
  return archivePath;
}

