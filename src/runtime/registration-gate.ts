import { Database } from "bun:sqlite";
import { constants as fsConstants, type Stats } from "node:fs";
import { randomUUID } from "node:crypto";
import { open, lstat, link, rename, unlink } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { asAppError } from "../errors.ts";
import { isJsonRecord } from "../octo/type-guards.ts";

const GATE_DATABASE_NAME = "registration-gate.sqlite";
const PROCESS_LOCK_DATABASE_NAME = "registration-process-lock.sqlite";
const SQLITE_PROCESS_LEASE = "sqlite-exclusive-v1";
const GATE_PROTOCOL = "oco-registration-gate-v2";
const GATE_SIZE_LIMIT = 16_384;
const UUID_PATTERN = /^[a-f0-9-]{36}$/u;
const PROCESS_INSTANCE_ID = randomUUID();

type GatePhase = "not-dispatched" | "pending";

export interface RegistrationGateRecord {
  protocol: typeof GATE_PROTOCOL;
  version: 2;
  platform: NodeJS.Platform;
  uid: number;
  fingerprint: string;
  attempt: string;
  phase: GatePhase;
  holderPid: number;
  holderInstance: string;
  processLease?: typeof SQLITE_PROCESS_LEASE;
  fileDev: number;
  fileIno: number;
}

export interface RegistrationGateHandle {
  readonly path: string;
  file: FileHandle;
  record: RegistrationGateRecord;
  processDatabase?: Database | undefined;
  deferredLegacyRecovery?: { identity: Stats; text: string } | undefined;
}

type GateSnapshot = {
  file: FileHandle;
  record: RegistrationGateRecord;
  identity: Stats;
  text: string;
};

type GateOptions = {
  path: string;
  uid: number;
  fingerprint: string;
  /** Defers only legacy gates until an explicit, verified upgrade takeover. */
  deferLegacyGateRecovery?: boolean;
  /** True only when this exact gate attempt has a durable binding completion proof. */
  canRecoverBoundAttempt(record: RegistrationGateRecord): Promise<boolean>;
};


function sameFile(left: Stats, right: Stats): boolean {
  return left.dev === right.dev && left.ino === right.ino;
}

function privateRegularFile(info: Stats, uid: number): boolean {
  return info.isFile() && info.uid === uid && (info.mode & 0o077) === 0;
}

function gateConflict(reason: string): Error {
  return new Error(`Bot 注册门已被占用或上次注册结果未确认；拒绝并发注册${reason ? `：${reason}` : ""}`);
}

function parseGateRecord(value: unknown, identity: Stats): RegistrationGateRecord {
  if (!isJsonRecord(value)) throw gateConflict("注册门格式未知，拒绝猜测恢复");
  if (
    value.protocol !== GATE_PROTOCOL
    || value.version !== 2
    || typeof value.platform !== "string"
    || !Number.isSafeInteger(value.uid)
    || (value.uid as number) < 0
    || typeof value.fingerprint !== "string"
    || !/^[a-f0-9]{64}$/u.test(value.fingerprint)
    || typeof value.attempt !== "string"
    || !UUID_PATTERN.test(value.attempt)
    || (value.phase !== "not-dispatched" && value.phase !== "pending")
    || typeof value.holderPid !== "number"
    || !Number.isSafeInteger(value.holderPid)
    || value.holderPid < 2
    || typeof value.holderInstance !== "string"
    || ("processLease" in value && value.processLease !== SQLITE_PROCESS_LEASE)
    || typeof value.fileDev !== "number"
    || !Number.isSafeInteger(value.fileDev)
    || typeof value.fileIno !== "number"
    || !Number.isSafeInteger(value.fileIno)
    || value.fileDev !== identity.dev
    || value.fileIno !== identity.ino
  ) {
    throw gateConflict("注册门身份或格式无法确认，拒绝恢复");
  }
  return {
    protocol: GATE_PROTOCOL,
    version: 2,
    platform: value.platform as NodeJS.Platform,
    uid: value.uid as number,
    fingerprint: value.fingerprint,
    attempt: value.attempt,
    phase: value.phase,
    holderPid: value.holderPid,
    holderInstance: value.holderInstance,
    ...(value.processLease === SQLITE_PROCESS_LEASE ? { processLease: SQLITE_PROCESS_LEASE } : {}),
    fileDev: value.fileDev,
    fileIno: value.fileIno,
  };
}

async function snapshotGate(file: FileHandle, path: string): Promise<GateSnapshot> {
  const identity = await file.stat();
  const pathInfo = await lstat(path);
  if (
    !identity.isFile()
    || !privateRegularFile(identity, identity.uid)
    || !pathInfo.isFile()
    || pathInfo.isSymbolicLink()
    || !privateRegularFile(pathInfo, identity.uid)
    || !sameFile(identity, pathInfo)
    || identity.size > GATE_SIZE_LIMIT
  ) {
    throw gateConflict("注册门文件身份或权限无法确认");
  }
  const bytes = new Uint8Array(identity.size);
  if (identity.size > 0) {
    const { bytesRead } = await file.read(bytes, 0, identity.size, 0);
    if (bytesRead !== identity.size) throw gateConflict("注册门读取不完整");
  }
  const text = new TextDecoder().decode(bytes);
  const current = await file.stat();
  const currentPath = await lstat(path);
  if (
    !sameFile(identity, current)
    || !sameFile(identity, currentPath)
    || identity.size !== current.size
    || identity.size !== currentPath.size
  ) {
    throw gateConflict("注册门在核验期间发生变化");
  }
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch (error) {
    throw new Error("Bot 注册门已被占用；记录不完整或格式未知，拒绝猜测恢复", { cause: error });
  }
  const record = parseGateRecord(value, identity);
  if (record.uid !== identity.uid) throw gateConflict("注册门持有者与文件 owner 不一致");
  return { file, record, identity, text };
}

async function readGate(path: string): Promise<GateSnapshot> {
  let file: FileHandle;
  try {
    file = await open(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (error) {
    throw new Error("无法读取本机 Bot 注册门，拒绝恢复", { cause: error });
  }
  try {
    return await snapshotGate(file, path);
  } catch (error) {
    await file.close();
    throw error;
  }
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function ensureGateDatabase(path: string, uid: number): Promise<void> {
  try {
    const file = await open(
      path,
      fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_RDWR | fsConstants.O_NOFOLLOW,
      0o600,
    );
    try {
      await file.sync();
    } finally {
      await file.close();
    }
    await syncDirectory(dirname(path));
  } catch (error) {
    if (asAppError(error).code !== "EEXIST") {
      throw new Error("无法创建本机 Bot 注册门串行锁", { cause: error });
    }
  }
  let info: Stats;
  try {
    info = await lstat(path);
  } catch (error) {
    throw new Error("无法确认本机 Bot 注册门串行锁", { cause: error });
  }
  if (!privateRegularFile(info, uid) || info.isSymbolicLink()) {
    throw new Error("本机 Bot 注册门串行锁身份或权限不安全，拒绝注册");
  }
}

async function processAlive(pid: number): Promise<boolean> {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = asAppError(error).code;
    if (code === "EPERM") return true;
    if (code === "ESRCH") return false;
    throw new Error("无法确认 Bot 注册门持有者状态，拒绝恢复", { cause: error });
  }
}

async function createGate(path: string, uid: number, fingerprint: string): Promise<RegistrationGateHandle | undefined> {
  const directory = dirname(path);
  const temporaryPath = join(directory, `.${basename(path)}-${randomUUID()}.tmp`);
  let file: FileHandle | undefined;
  let published = false;
  let retained = false;
  try {
    file = await open(
      temporaryPath,
      fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_RDWR | fsConstants.O_NOFOLLOW,
      0o600,
    );
    const identity = await file.stat();
    if (!privateRegularFile(identity, uid)) throw new Error("新建注册门文件身份或权限不安全");
    const record: RegistrationGateRecord = {
      protocol: GATE_PROTOCOL,
      version: 2,
      platform: process.platform,
      uid,
      fingerprint,
      attempt: randomUUID(),
      phase: "not-dispatched",
      holderPid: process.pid,
      holderInstance: PROCESS_INSTANCE_ID,
      processLease: SQLITE_PROCESS_LEASE,
      fileDev: identity.dev,
      fileIno: identity.ino,
    };
    const bytes = new TextEncoder().encode(JSON.stringify(record));
    const { bytesWritten } = await file.write(bytes, 0, bytes.length, 0);
    if (bytesWritten !== bytes.length) throw new Error("注册门记录写入不完整");
    await file.sync();
    try {
      await link(temporaryPath, path);
    } catch (error) {
      if (asAppError(error).code === "EEXIST") return undefined;
      throw error;
    }
    published = true;
    await syncDirectory(directory);
    const snapshot = await snapshotGate(file, path);
    if (snapshot.text !== new TextDecoder().decode(bytes)) {
      throw new Error("注册门发布后记录无法确认");
    }
    retained = true;
    return { path, file, record };
  } finally {
    if (file !== undefined) {
      await unlink(temporaryPath).catch(() => {});
      if (!retained) await file.close().catch(() => {});
    }
    if (published) await syncDirectory(directory).catch(() => {});
  }
}

async function retireGate(snapshot: GateSnapshot, path: string): Promise<boolean> {
  const quarantinePath = join(dirname(path), `.${basename(path)}.retired-${randomUUID()}`);
  try {
    await rename(path, quarantinePath);
  } catch (error) {
    if (asAppError(error).code === "ENOENT") return false;
    throw new Error("无法原子接管本机 Bot 注册门", { cause: error });
  }
  let moved: GateSnapshot;
  try {
    moved = await snapshotGate(snapshot.file, quarantinePath);
  } catch (error) {
    await link(quarantinePath, path).catch(() => {});
    throw new Error("注册门在接管期间发生变化；保留原文件并拒绝恢复", { cause: error });
  }
  if (!sameFile(snapshot.identity, moved.identity) || moved.text !== snapshot.text) {
    await link(quarantinePath, path).catch(() => {});
    throw gateConflict("注册门在接管期间被替换；未删除替换文件");
  }
  const current = await lstat(quarantinePath).catch((error: unknown) => {
    if (asAppError(error).code === "ENOENT") return undefined;
    throw error;
  });
  if (current === undefined) return false;
  if (!sameFile(snapshot.identity, current) || current.isSymbolicLink() || !current.isFile()) {
    await link(quarantinePath, path).catch(() => {});
    throw gateConflict("注册门回收路径身份发生变化");
  }
  await unlink(quarantinePath);
  await syncDirectory(dirname(path));
  return true;
}

/** Start the cross-process CAS transaction guarding gate inspection, transitions, and retirement. */
function beginDatabaseTransaction(database: Database): void {
  database.exec("PRAGMA busy_timeout = 10000");
  database.exec("BEGIN IMMEDIATE");
}

async function runLocked<T>(
  path: string,
  uid: number,
  action: () => Promise<T>,
): Promise<T> {
  const databasePath = join(dirname(path), GATE_DATABASE_NAME);
  await ensureGateDatabase(databasePath, uid);
  const database = new Database(databasePath);
  let transaction = false;
  try {
    beginDatabaseTransaction(database);
    transaction = true;
    const result = await action();
    database.exec("COMMIT");
    transaction = false;
    return result;
  } catch (error) {
    if (transaction) database.exec("ROLLBACK");
    throw error;
  } finally {
    database.close();
  }
}
async function acquireRegistrationProcessLock(path: string, uid: number): Promise<Database> {
  const databasePath = join(dirname(path), PROCESS_LOCK_DATABASE_NAME);
  await ensureGateDatabase(databasePath, uid);
  const database = new Database(databasePath);
  try {
    database.exec("PRAGMA busy_timeout = 100; BEGIN EXCLUSIVE");
    return database;
  } catch (error) {
    database.close();
    throw gateConflict("另一个注册进程仍持有 SQLite 进程锁");
  }
}

async function releaseRegistrationProcessLock(database: Database): Promise<void> {
  try {
    database.exec("ROLLBACK");
  } finally {
    database.close();
  }
}


export async function acquireRegistrationGate(options: GateOptions): Promise<RegistrationGateHandle> {
  const processDatabase = await acquireRegistrationProcessLock(options.path, options.uid);
  try {
    const gate = await runLocked(options.path, options.uid, async () => {
      let current = await createGate(options.path, options.uid, options.fingerprint);
      if (current !== undefined) return current;

      const snapshot = await readGate(options.path);
      let retainedSnapshot = false;
      try {
        if (snapshot.record.platform !== process.platform || snapshot.record.uid !== options.uid) {
          throw gateConflict("注册门属于其他 OS 账号或平台，拒绝恢复");
        }
        const oldProtocolOwner = snapshot.record.processLease !== SQLITE_PROCESS_LEASE;
        const mayDeferLegacy = options.deferLegacyGateRecovery === true
          && snapshot.record.fingerprint === options.fingerprint;
        let oldOwnerAlive = oldProtocolOwner && await processAlive(snapshot.record.holderPid);
        const unchanged = await readGate(options.path);
        try {
          if (!sameFile(snapshot.identity, unchanged.identity) || snapshot.text !== unchanged.text) {
            throw gateConflict("持有者或文件身份在核验期间发生变化");
          }
          if (oldProtocolOwner) oldOwnerAlive = await processAlive(snapshot.record.holderPid);
        } finally {
          await unchanged.file.close();
        }

        const deferredGate = (): RegistrationGateHandle => {
          retainedSnapshot = true;
          return {
            path: options.path,
            file: snapshot.file,
            record: snapshot.record,
            deferredLegacyRecovery: { identity: snapshot.identity, text: snapshot.text },
          };
        };
        if (oldOwnerAlive) {
          if (mayDeferLegacy) return deferredGate();
          throw gateConflict(`旧版持有者仍存活（PID ${snapshot.record.holderPid}）`);
        }
        if (oldProtocolOwner && mayDeferLegacy && snapshot.record.phase === "pending") {
          return deferredGate();
        }
        const recoverable = snapshot.record.phase === "not-dispatched"
          || (!oldProtocolOwner && snapshot.record.phase === "pending")
          || await options.canRecoverBoundAttempt(snapshot.record);
        if (!recoverable) {
          if (mayDeferLegacy) return deferredGate();
          throw gateConflict("旧版注册结果未确认，且没有可恢复的绑定完成证据");
        }
        if (!(await retireGate(snapshot, options.path))) {
          throw gateConflict("注册门在恢复期间已被接管");
        }
      } finally {
        if (!retainedSnapshot) await snapshot.file.close();
      }

      current = await createGate(options.path, options.uid, options.fingerprint);
      if (current === undefined) throw gateConflict("另一个进程已取得恢复后的注册门");
      return current;
    });
    gate.processDatabase = processDatabase;
    return gate;
  } catch (error) {
    await releaseRegistrationProcessLock(processDatabase).catch(() => {});
    throw error;
  }
}

/** Replaces a deferred legacy gate only after the caller's verified takeover has stopped its owner. */
export async function recoverDeferredLegacyRegistrationGate(
  gate: RegistrationGateHandle,
  fingerprint: string,
): Promise<void> {
  const deferred = gate.deferredLegacyRecovery;
  if (deferred === undefined) return;
  if (gate.processDatabase === undefined) throw gateConflict("当前进程未持有注册进程租约");
  if (gate.record.fingerprint !== fingerprint || gate.record.processLease !== undefined) {
    throw gateConflict("旧版注册门与当前 token 身份不一致，拒绝升级恢复");
  }
  const replacement = await runLocked(gate.path, gate.record.uid, async () => {
    const snapshot = await readGate(gate.path);
    try {
      if (
        !sameFile(deferred.identity, snapshot.identity)
        || snapshot.text !== deferred.text
        || snapshot.record.platform !== process.platform
        || snapshot.record.uid !== gate.record.uid
        || snapshot.record.fingerprint !== fingerprint
        || snapshot.record.processLease !== undefined
      ) {
        throw gateConflict("旧版注册门在接管期间发生变化，拒绝恢复");
      }
      if (await processAlive(snapshot.record.holderPid)) {
        throw gateConflict(`旧版注册门持有者仍存活（PID ${snapshot.record.holderPid}）`);
      }
      if (!(await retireGate(snapshot, gate.path))) {
        throw gateConflict("旧版注册门在升级恢复期间已被接管");
      }
    } finally {
      await snapshot.file.close();
    }
    const created = await createGate(gate.path, gate.record.uid, fingerprint);
    if (created === undefined) throw gateConflict("另一个进程已取得升级后的注册门");
    return created;
  });
  const previousFile = gate.file;
  gate.file = replacement.file;
  gate.record = replacement.record;
  gate.deferredLegacyRecovery = undefined;
  await previousFile.close();
}

export async function markRegistrationPending(gate: RegistrationGateHandle): Promise<void> {
  await runLocked(gate.path, gate.record.uid, async () => {
    const current = await readGate(gate.path);
    let stagePath: string | undefined;
    let stageFile: FileHandle | undefined;
    let published = false;
    let handedOff = false;
    try {
      if (
        !sameFile(await gate.file.stat(), current.identity)
        || current.text !== JSON.stringify(gate.record)
      ) {
        throw gateConflict("当前进程不再拥有注册门");
      }
      if (gate.record.phase !== "not-dispatched") {
        throw new Error("Bot 注册门状态无效，拒绝重复派发");
      }

      stagePath = join(dirname(gate.path), `.${basename(gate.path)}-${randomUUID()}.tmp`);
      stageFile = await open(
        stagePath,
        fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_RDWR | fsConstants.O_NOFOLLOW,
        0o600,
      );
      const stageIdentity = await stageFile.stat();
      if (!privateRegularFile(stageIdentity, gate.record.uid)) {
        throw gateConflict("注册门 staging 文件身份无法确认");
      }
      const next: RegistrationGateRecord = {
        ...gate.record,
        phase: "pending",
        fileDev: stageIdentity.dev,
        fileIno: stageIdentity.ino,
      };
      const bytes = new TextEncoder().encode(JSON.stringify(next));
      const { bytesWritten } = await stageFile.write(bytes, 0, bytes.length, 0);
      if (bytesWritten !== bytes.length) throw new Error("注册门阶段写入不完整，拒绝继续");
      await stageFile.sync();

      const latest = await readGate(gate.path);
      try {
        if (!sameFile(current.identity, latest.identity) || current.text !== latest.text) {
          throw gateConflict("注册门在阶段更新期间发生变化");
        }
      } finally {
        await latest.file.close();
      }

      await rename(stagePath, gate.path);
      published = true;
      const previousFile = gate.file;
      gate.file = stageFile;
      gate.record = next;
      handedOff = true;
      await previousFile.close();
      await syncDirectory(dirname(gate.path));

      const written = await snapshotGate(gate.file, gate.path);
      if (!sameFile(stageIdentity, written.identity) || written.text !== new TextDecoder().decode(bytes)) {
        throw new Error("注册门阶段持久化后无法确认");
      }
    } finally {
      await current.file.close();
      if (stageFile !== undefined && !handedOff) await stageFile.close();
      if (stagePath !== undefined && !published) {
        await unlink(stagePath).catch((error: unknown) => {
          if (asAppError(error).code !== "ENOENT") throw error;
        });
      }
    }
  });
}

export async function releaseRegistrationGate(gate: RegistrationGateHandle): Promise<boolean> {
  if (gate.deferredLegacyRecovery !== undefined) return false;
  return runLocked(gate.path, gate.record.uid, async () => {
    const snapshot = await readGate(gate.path);
    try {
      if (
        !sameFile(await gate.file.stat(), snapshot.identity)
        || snapshot.text !== JSON.stringify(gate.record)
      ) return false;
      return await retireGate(snapshot, gate.path);
    } finally {
      await snapshot.file.close();
    }
  });
}


export async function closeRegistrationGate(gate: RegistrationGateHandle): Promise<void> {
  const processDatabase = gate.processDatabase;
  gate.processDatabase = undefined;
  try {
    await gate.file.close();
  } finally {
    if (processDatabase !== undefined) await releaseRegistrationProcessLock(processDatabase);
  }
}

