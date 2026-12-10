import { createHash, randomUUID } from "node:crypto";
import { constants, type Dirent, type Stats } from "node:fs";
import { mkdir, open, readFile, readdir, lstat, stat, unlink } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { isJsonRecord } from "../octo/type-guards.ts";
import { asAppError } from "../errors.ts";

export function defaultBotLockDirectory(): string {
  return join(tmpdir(), "omp-channel-octo-locks");
}

/**
 * 一个 Bot 身份同时只允许一个服务实例：锁文件写在临时目录，内容是本进程的 PID 与 Bot uid，
 * 进程已消失的锁视为空闲，因此崩溃过的实例不会挡住下一次启动。
 */
export type LockHandle = {
  path: string;
  release(): Promise<void>;
};

type LockRecord = { pid?: unknown; botUid?: unknown; token?: unknown };

const STABLE_BOT_LOCK_PROTOCOL = "oco-stable-bot-lock-v2";
const COMPAT_BOT_LOCK_PROTOCOL = "oco-compat-bot-lock-v2";
const PROCESS_INSTANCE_ID = randomUUID();
const UUID_PATTERN = /^[a-f0-9-]{36}$/u;

export interface StableBotLockIdentity {
  protocol: typeof STABLE_BOT_LOCK_PROTOCOL;
  botUid: string;
  pid: number;
  processInstanceId: string;
  nonce: string;
}

export interface RecoverableBotLock extends LockHandle {
  readonly owner: StableBotLockIdentity;
  readonly previousOwner: StableBotLockIdentity | undefined;
  preserve(): Promise<void>;
}

export interface RecoverableCompatibilityLock extends LockHandle {
  preserve(): Promise<void>;
}

type CompatibilityBotLockIdentity = {
  protocol: typeof COMPAT_BOT_LOCK_PROTOCOL;
  botUid: string;
  ownerPid: number;
  processInstanceId: string;
  nonce: string;
  stablePath: string;
};

function stableLockRecord(value: unknown, botUid: string): StableBotLockIdentity | undefined {
  if (!isJsonRecord(value)) return undefined;
  if (
    value.protocol !== STABLE_BOT_LOCK_PROTOCOL
    || value.botUid !== botUid
    || typeof value.pid !== "number"
    || !Number.isSafeInteger(value.pid)
    || value.pid < 2
    || typeof value.processInstanceId !== "string"
    || !UUID_PATTERN.test(value.processInstanceId)
    || typeof value.nonce !== "string"
    || !UUID_PATTERN.test(value.nonce)
  ) return undefined;
  return {
    protocol: STABLE_BOT_LOCK_PROTOCOL,
    botUid,
    pid: value.pid,
    processInstanceId: value.processInstanceId,
    nonce: value.nonce,
  };
}

function compatibilityLockRecord(value: unknown, botUid: string): CompatibilityBotLockIdentity | undefined {
  if (!isJsonRecord(value)) return undefined;
  if (
    value.protocol !== COMPAT_BOT_LOCK_PROTOCOL
    || "pid" in value
    || value.botUid !== botUid
    || typeof value.ownerPid !== "number"
    || !Number.isSafeInteger(value.ownerPid)
    || value.ownerPid < 2
    || typeof value.processInstanceId !== "string"
    || !UUID_PATTERN.test(value.processInstanceId)
    || typeof value.nonce !== "string"
    || !UUID_PATTERN.test(value.nonce)
    || typeof value.stablePath !== "string"
  ) return undefined;
  return {
    protocol: COMPAT_BOT_LOCK_PROTOCOL,
    botUid,
    ownerPid: value.ownerPid,
    processInstanceId: value.processInstanceId,
    nonce: value.nonce,
    stablePath: value.stablePath,
  };
}

function sameFile(left: Stats, right: Stats): boolean {
  return left.dev === right.dev && left.ino === right.ino;
}

async function readOwnedLockFile(
  file: FileHandle,
  path: string,
): Promise<{ text: string; identity: Stats }> {
  const identity = await file.stat();
  const pathInfo = await lstat(path);
  if (
    !identity.isFile()
    || !pathInfo.isFile()
    || pathInfo.isSymbolicLink()
    || !sameFile(identity, pathInfo)
    || (pathInfo.mode & 0o077) !== 0
    || identity.size > 16_384
  ) {
    throw new Error("Bot 独占锁文件身份或权限无法确认，拒绝回收");
  }
  const buffer = new Uint8Array(identity.size);
  if (identity.size > 0) {
    const { bytesRead } = await file.read(buffer, 0, identity.size, 0);
    if (bytesRead !== identity.size) throw new Error("Bot 独占锁文件读取不完整，拒绝回收");
  }
  const current = await file.stat();
  const currentPath = await lstat(path);
  if (
    !sameFile(identity, current)
    || !sameFile(identity, currentPath)
    || identity.size !== current.size
    || identity.size !== currentPath.size
  ) {
    throw new Error("Bot 独占锁文件在检查期间发生变化，拒绝回收");
  }
  return { text: new TextDecoder().decode(buffer), identity };
}

async function assertDeadOwner(pid: number): Promise<void> {
  let alive: boolean;
  try {
    alive = await processAlive(pid);
  } catch (error) {
    throw new Error("Bot 独占锁 PID/进程身份无法确认，拒绝回收", { cause: error });
  }
  if (alive) {
    throw new Error(
      `同一 Bot 已有 channel 实例运行（PID ${pid}）：一个 Bot 同时只服务一个实例，请先停止该实例再启动。Bot 独占锁持有者仍存活，拒绝回收。`,
    );
  }
}

async function unlinkSameLockFile(path: string, identity: Stats): Promise<void> {
  const current = await lstat(path).catch((error: unknown) => {
    if (asAppError(error).code === "ENOENT") return undefined;
    throw error;
  });
  if (current === undefined) return;
  if (!current.isFile() || current.isSymbolicLink() || !sameFile(identity, current)) {
    throw new Error("Bot 独占锁路径在回收前已变化，拒绝删除其他锁");
  }
  await unlink(path);
}

async function writeOwnedLockFile(file: FileHandle, path: string, record: object): Promise<Stats> {
  const before = await readOwnedLockFile(file, path);
  const text = JSON.stringify(record);
  const bytes = new TextEncoder().encode(text);
  await file.truncate(0);
  const { bytesWritten } = await file.write(bytes, 0, bytes.length, 0);
  if (bytesWritten !== bytes.length) throw new Error("Bot 独占锁写入不完整，拒绝继续");
  await file.sync();
  const after = await readOwnedLockFile(file, path);
  if (!sameFile(before.identity, after.identity) || after.text !== text) {
    throw new Error("Bot 独占锁写入后身份无法确认，拒绝继续");
  }
  return after.identity;
}

async function createExclusiveLockFile(path: string): Promise<{ file: FileHandle; created: boolean }> {
  const flags = constants.O_RDWR | constants.O_NOFOLLOW;
  try {
    const file = await open(path, flags | constants.O_CREAT | constants.O_EXCL, 0o600);
    return { file, created: true };
  } catch (error) {
    if (asAppError(error).code !== "EEXIST") throw error;
    return { file: await open(path, flags), created: false };
  }
}

function lockFilePath(botUid: string, directory = defaultBotLockDirectory()): string {
  const digest = createHash("sha256").update(botUid, "utf8").digest("hex");
  return join(directory, `${digest}.lock`);
}

async function processAlive(pid: number): Promise<boolean> {
  if (!Number.isSafeInteger(pid) || pid < 2) throw new Error("Bot 锁 PID 无效，无法确认持有者状态");
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = asAppError(error).code;
    if (code === "EPERM") return true;
    if (code === "ESRCH") return false;
    throw new Error("无法确认 Bot 锁持有者状态", { cause: error });
  }
}

/**
 * Live or unverifiable holder of this Bot's lock, or `undefined` when absent or verifiably stale.
 * Read, parse, and liveness uncertainty is never treated as an empty lock.
 */
async function botLockHolder(
  botUid: string,
  directory = defaultBotLockDirectory(),
): Promise<{ path: string; pid?: number } | undefined> {
  const path = lockFilePath(botUid, directory);
  let text: string;
  try {
    text = await readFile(path, "utf8");
  } catch (error) {
    if (asAppError(error).code === "ENOENT") return undefined;
    throw new Error("无法读取 Bot 独占锁，拒绝启动", { cause: error });
  }
  let parsed: LockRecord;
  try {
    parsed = JSON.parse(text) as LockRecord;
  } catch {
    return { path };
  }
  const pid = typeof parsed.pid === "number" ? parsed.pid : undefined;
  if (parsed.botUid === botUid && pid !== undefined && !(await processAlive(pid))) return undefined;
  return { path, ...(pid === undefined ? {} : { pid }) };
}

/**
 * Refuses to continue while another live process serves this Bot, and does so before the Bot is
 * registered: a second instance would otherwise re-register the Bot and cut off the WebSocket of
 * the instance that is already serving messages.
 */
export async function assertBotLockFree(botUid: string): Promise<void> {
  const holder = await botLockHolder(botUid);
  if (holder === undefined) return;
  const owner = holder.pid === undefined ? "" : `（PID ${holder.pid}）`;
  throw new Error(`同一 Bot 已有 channel 实例运行${owner}：一个 Bot 同时只服务一个实例，请先停止该实例再启动。`);
}


/**
 * Unknown identities cannot be prelocked by UID. Any residual lock makes a bootstrap unsafe,
 * whether its PID is live, stale, malformed, or unreadable; only an empty directory proves safety.
 */
export async function assertNoBotLocks(directory = defaultBotLockDirectory()): Promise<void> {
  let entries: Dirent[];
  try {
    entries = await readdir(directory, { withFileTypes: true });
  } catch (error) {
    if (asAppError(error).code === "ENOENT") return;
    throw new Error("无法检查本机 Bot 独占锁，未知身份拒绝注册", { cause: error });
  }
  if (entries.some(entry => entry.name.endsWith(".lock"))) {
    throw new Error("当前 token 没有可信 Bot 身份，且本机存在 Bot 独占锁或残留锁，拒绝注册");
  }
}

/** Acquire a UID lock without reclaiming any existing path, including a proven-stale lock. */
export async function acquireBotLockStrict(
  botUid: string,
  directory = defaultBotLockDirectory(),
): Promise<LockHandle> {
  const path = lockFilePath(botUid, directory);
  await mkdir(dirname(path), { recursive: true });
  try {
    return await createBotLock(botUid, path);
  } catch (error) {
    const appError = asAppError(error);
    if (appError.code !== "EEXIST") {
      throw new Error("无法取得 Bot 严格独占锁", { cause: error });
    }
    let holder: { path: string; pid?: number } | undefined;
    try {
      holder = await botLockHolder(botUid, directory);
    } catch {
      throw new Error("Bot 独占锁已存在且状态无法确认，拒绝重复注册", { cause: error });
    }
    if (holder?.pid !== undefined) {
      throw new Error(
        `同一 Bot 已有 channel 实例运行（PID ${holder.pid}）：拒绝重复注册。`,
        { cause: error },
      );
    }
    throw new Error("Bot 独占锁文件已存在或状态发生变化；不会自动回收，拒绝重复注册", { cause: error });
  }
}

/**
 * Reclaims only this protocol's lock after the same HOME-scoped registration gate has serialized
 * all new writers. Unknown/legacy records and live or unverifiable PIDs are never unlinked.
 */
export async function acquireBotLockRecoverable(
  botUid: string,
  directory: string,
): Promise<RecoverableBotLock> {
  const path = lockFilePath(botUid, directory);
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  let { file, created } = await createExclusiveLockFile(path);
  let fileClosed = false;
  let createdIdentity: Stats | undefined;
  let previousOwner: StableBotLockIdentity | undefined;
  try {
    let snapshot = await readOwnedLockFile(file, path);
    if (created) {
      if (snapshot.text !== "") throw new Error("新建 Bot 锁文件非空，拒绝覆盖");
    } else {
      let parsed: unknown;
      try {
        parsed = JSON.parse(snapshot.text);
      } catch (error) {
        throw new Error("既有 Bot 锁不是可验证的新协议记录，拒绝回收", { cause: error });
      }
      previousOwner = stableLockRecord(parsed, botUid);
      if (previousOwner === undefined) {
        throw new Error("既有 Bot 锁格式未知或身份不匹配，拒绝回收");
      }
      await assertDeadOwner(previousOwner.pid);
      const unchanged = await readOwnedLockFile(file, path);
      if (snapshot.text !== unchanged.text || !sameFile(snapshot.identity, unchanged.identity)) {
        throw new Error("Bot 锁持有者核验期间记录发生变化，拒绝回收");
      }
      await assertDeadOwner(previousOwner.pid);
      await file.close();
      fileClosed = true;
      await unlinkSameLockFile(path, snapshot.identity);
      const replacement = await createExclusiveLockFile(path);
      if (!replacement.created) {
        await replacement.file.close();
        throw new Error("Bot 锁路径在回收期间被其他进程占用，拒绝重复注册");
      }
      file = replacement.file;
      fileClosed = false;
      created = true;
      snapshot = await readOwnedLockFile(file, path);
      if (snapshot.text !== "") throw new Error("回收后的 Bot 锁文件非空，拒绝覆盖");
    }

    createdIdentity = snapshot.identity;
    const owner: StableBotLockIdentity = {
      protocol: STABLE_BOT_LOCK_PROTOCOL,
      botUid,
      pid: process.pid,
      processInstanceId: PROCESS_INSTANCE_ID,
      nonce: randomUUID(),
    };
    const serialized = JSON.stringify(owner);
    const identity = await writeOwnedLockFile(file, path, owner);
    await file.close();
    fileClosed = true;
    let finished = false;
    return {
      path,
      owner,
      previousOwner,
      preserve: async () => {
        finished = true;
      },
      release: async () => {
        if (finished) return;
        const current = await readOwnedLockFileByPath(path);
        if (current.text !== serialized || !sameFile(identity, current.identity)) {
          throw new Error("Bot 锁归属已变化，拒绝释放其他进程的锁");
        }
        await unlinkSameLockFile(path, identity);
        finished = true;
      },
    };
  } catch (error) {
    if (!fileClosed) await file.close().catch(() => {});
    if (created && createdIdentity !== undefined) {
      await unlinkSameLockFile(path, createdIdentity).catch(() => {});
    }
    throw error;
  }
}

async function readOwnedLockFileByPath(path: string): Promise<{ text: string; identity: Stats }> {
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    return await readOwnedLockFile(file, path);
  } finally {
    await file.close();
  }
}

/**
 * The compatibility record deliberately omits the legacy `pid` field. Older readers treat that
 * shape as an unverifiable holder; only a matching stable lease proves that it may be reclaimed.
 */
export async function acquireBotCompatibilityLock(
  botUid: string,
  directory: string,
  stableLock: RecoverableBotLock,
): Promise<RecoverableCompatibilityLock> {
  const path = lockFilePath(botUid, directory);
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  let { file, created } = await createExclusiveLockFile(path);
  let fileClosed = false;
  let createdIdentity: Stats | undefined;
  try {
    let snapshot = await readOwnedLockFile(file, path);
    if (created) {
      if (snapshot.text !== "") throw new Error("新建 Bot 兼容锁文件非空，拒绝覆盖");
    } else {
      let parsed: unknown;
      try {
        parsed = JSON.parse(snapshot.text);
      } catch (error) {
        throw new Error("既有 Bot 兼容锁格式未知，拒绝回收", { cause: error });
      }
      const previous = compatibilityLockRecord(parsed, botUid);
      const priorStable = stableLock.previousOwner;
      if (
        previous === undefined
        || priorStable === undefined
        || previous.ownerPid !== priorStable.pid
        || previous.processInstanceId !== priorStable.processInstanceId
        || previous.nonce !== priorStable.nonce
        || previous.stablePath !== resolve(stableLock.path)
      ) {
        throw new Error("既有 Bot 兼容锁缺少对应稳定锁证明，拒绝回收");
      }
      await assertDeadOwner(previous.ownerPid);
      const unchanged = await readOwnedLockFile(file, path);
      if (snapshot.text !== unchanged.text || !sameFile(snapshot.identity, unchanged.identity)) {
        throw new Error("Bot 兼容锁持有者核验期间记录发生变化，拒绝回收");
      }
      await assertDeadOwner(previous.ownerPid);
      await file.close();
      fileClosed = true;
      await unlinkSameLockFile(path, snapshot.identity);
      const replacement = await createExclusiveLockFile(path);
      if (!replacement.created) {
        await replacement.file.close();
        throw new Error("Bot 兼容锁路径在回收期间被其他进程占用，拒绝重复注册");
      }
      file = replacement.file;
      fileClosed = false;
      created = true;
      snapshot = await readOwnedLockFile(file, path);
      if (snapshot.text !== "") throw new Error("回收后的 Bot 兼容锁文件非空，拒绝覆盖");
    }

    createdIdentity = snapshot.identity;
    const owner: CompatibilityBotLockIdentity = {
      protocol: COMPAT_BOT_LOCK_PROTOCOL,
      botUid,
      ownerPid: stableLock.owner.pid,
      processInstanceId: stableLock.owner.processInstanceId,
      nonce: stableLock.owner.nonce,
      stablePath: resolve(stableLock.path),
    };
    const serialized = JSON.stringify(owner);
    const identity = await writeOwnedLockFile(file, path, owner);
    await file.close();
    fileClosed = true;
    let finished = false;
    return {
      path,
      preserve: async () => {
        finished = true;
      },
      release: async () => {
        if (finished) return;
        const current = await readOwnedLockFileByPath(path);
        if (current.text !== serialized || !sameFile(identity, current.identity)) {
          throw new Error("Bot 兼容锁归属已变化，拒绝释放其他进程的锁");
        }
        await unlinkSameLockFile(path, identity);
        finished = true;
      },
    };
  } catch (error) {
    if (!fileClosed) await file.close().catch(() => {});
    if (created && createdIdentity !== undefined) {
      await unlinkSameLockFile(path, createdIdentity).catch(() => {});
    }
    throw error;
  }
}

async function createBotLock(botUid: string, path: string): Promise<LockHandle> {
  const token = randomUUID();
  const file = await open(path, "wx", 0o600);
  try {
    await file.writeFile(JSON.stringify({ pid: process.pid, botUid, token }), "utf8");
    await file.sync();
  } catch (error) {
    await file.close().catch(() => {});
    await unlink(path).catch(() => {});
    throw error;
  }
  await file.close();
  return {
    path,
    release: async () => {
      try {
        const text = await readFile(path, "utf8");
        const current = JSON.parse(text) as LockRecord;
        if (current.pid !== process.pid || current.botUid !== botUid || current.token !== token) return;
        const info = await stat(path);
        if (!info.isFile()) return;
        await unlink(path);
      } catch (error) {
        const code = asAppError(error).code;
        if (code !== "ENOENT") throw error;
      }
    },
  };
}

/**
 * Migration cannot reclaim an existing file: legacy binaries may already have observed a stale
 * PID and be about to unlink that path. Exclusive creation is therefore the only accepted proof
 * that the migration owns the Bot lock; even stale or unreadable files fail closed.
 */
export async function acquireBotLockForMigration(botUid: string): Promise<LockHandle> {
  const path = lockFilePath(botUid);
  await mkdir(dirname(path), { recursive: true });
  try {
    return await createBotLock(botUid, path);
  } catch (error) {
    const code = asAppError(error).code;
    if (code === "EEXIST") {
      throw new Error("Bot 独占锁已存在；迁移拒绝回收或绕过该锁");
    }
    throw new Error("无法取得 Bot 迁移独占锁", { cause: error });
  }
}

export async function acquireBotLock(botUid: string): Promise<LockHandle> {
  const path = lockFilePath(botUid);
  await mkdir(dirname(path), { recursive: true });
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      return await createBotLock(botUid, path);
    } catch (error) {
      const appError = asAppError(error);
      if (appError.code !== "EEXIST" || attempt !== 0) {
        throw new Error("同一 Bot 已有 channel 实例运行");
      }
      if (await botLockHolder(botUid)) throw new Error("同一 Bot 已有 channel 实例运行");
      // Regular startup keeps its established dead-PID recovery behavior. Migration uses the
      // strict acquisition above because this legacy reclaim path cannot coordinate with older
      // binaries that already observed the stale file.
      try {
        await unlink(path);
      } catch (unlinkError) {
        if (asAppError(unlinkError).code !== "ENOENT") throw unlinkError;
      }
    }
  }
  throw new Error("无法取得 Bot 独占锁");
}
