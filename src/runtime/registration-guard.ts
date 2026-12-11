import { createHash, randomUUID } from "node:crypto";
import { userInfo } from "node:os";
import { lstat, mkdir, open, readFile, realpath, rename, unlink } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { dirname, isAbsolute, join } from "node:path";
import { isJsonRecord } from "../octo/type-guards.ts";
import { asAppError } from "../errors.ts";
import type {
  BotRegistrationGuard,
  BotRegistrationLock,
  LegacyBotLockIdentity,
  LegacyBotLockCheck,
  LegacyBotLockTakeover,
} from "../contracts.ts";
import {
  acquireBotLock,
  archiveLegacyBotLock,
  defaultLegacyBotLockDirectory,
  findLegacyBotLocks,
} from "./bot-lock.ts";
import {
  acquireRegistrationGate,
  closeRegistrationGate,
  recoverDeferredLegacyRegistrationGate,
  releaseRegistrationGate,
  markRegistrationPending,
} from "./registration-gate.ts";
import type { RegistrationGateRecord } from "./registration-gate.ts";

type RegistrationGuardOptions = {
  apiUrl: string;
  botToken: string;
  /** Test-only isolated account home; production uses the current OS account home. */
  accountHome?: string;
  /** Test-only legacy lock override; production checks the current TMPDIR compatibility path. */
  botLockDirectory?: string;
  /** CLI start only: defer an unresolved legacy gate until verified old-channel quiescence. */
  deferLegacyGateRecovery?: boolean;
};


const GATE_NAME = "registration.gate";
const BINDINGS_NAME = "bindings.json";
const FINGERPRINT_PATTERN = /^[a-f0-9]{64}$/u;
const BOT_UID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/u;
type BindingCompletion = { attempt: string; fingerprint: string; botUid: string };
type RegistrationBindings = {
  bindings: Record<string, string>;
  completion?: BindingCompletion;
};


export function registrationFingerprint(apiUrl: string, botToken: string): string {
  return createHash("sha256")
    .update("oco-registration-v1\0", "utf8")
    .update(apiUrl, "utf8")
    .update("\0", "utf8")
    .update(botToken, "utf8")
    .digest("hex");
}

async function preparePrivateDirectory(path: string, uid: number): Promise<void> {
  if (!isAbsolute(path)) throw new Error("Bot 注册身份目录必须是绝对路径");
  await mkdir(path, { recursive: true, mode: 0o700 });
  const info = await lstat(path);
  if (!info.isDirectory() || info.isSymbolicLink() || info.uid !== uid) {
    throw new Error("Bot 注册身份目录不是当前 OS 账号拥有的安全目录");
  }
  if ((info.mode & 0o077) !== 0) throw new Error("Bot 注册身份目录权限不安全");
}

async function prepareOcoDirectory(path: string, uid: number): Promise<void> {
  if (!isAbsolute(path)) throw new Error("当前 OS 账号 .oco 目录必须是绝对路径");
  await mkdir(path, { recursive: true, mode: 0o700 });
  const info = await lstat(path);
  if (
    !info.isDirectory()
    || info.isSymbolicLink()
    || info.uid !== uid
    || (info.mode & 0o022) !== 0
  ) {
    throw new Error("当前 OS 账号 .oco 目录不安全，拒绝注册");
  }
}

async function resolveRegistrationDirectory(
  accountHomeOverride: string | undefined,
): Promise<{ path: string; uid: number }> {
  const account = userInfo();
  const effectiveUid = process.geteuid?.();
  if (effectiveUid === undefined || account.uid !== effectiveUid) {
    throw new Error("无法验证当前 OS 账号与进程有效 UID 一致，拒绝注册");
  }
  const homePath = accountHomeOverride ?? account.homedir;
  if (!isAbsolute(homePath)) throw new Error("无法确定当前 OS 账号的绝对 home，拒绝注册");
  const canonicalHome = await realpath(homePath);
  const homeInfo = await lstat(canonicalHome);
  if (!homeInfo.isDirectory() || homeInfo.isSymbolicLink() || homeInfo.uid !== account.uid) {
    throw new Error("当前 OS 账号 home 不安全，拒绝注册");
  }
  const ocoDirectory = join(canonicalHome, ".oco");
  await prepareOcoDirectory(ocoDirectory, account.uid);
  const registrationDirectory = join(ocoDirectory, "registration");
  await preparePrivateDirectory(registrationDirectory, account.uid);
  return { path: registrationDirectory, uid: account.uid };
}


async function acquireRegistrationLock(
  botUid: string,
  stableDirectory: string,
  legacyDirectory: string,
  registrationFingerprint: string,
  legacyLockTakeover?: LegacyBotLockTakeover,
  legacyBotLockCheck?: LegacyBotLockCheck,
): Promise<BotRegistrationLock> {
  const lease = await acquireBotLock(botUid, stableDirectory);
  try {
    const legacyLocks = await findLegacyBotLocks(botUid, [stableDirectory, legacyDirectory]);
    if (legacyLocks.length > 0 && legacyLockTakeover === undefined) {
      throw new Error(`旧版 Bot 锁仍存在，拒绝重复注册：${legacyLocks.map(lock => lock.path).join("、")}`);
    }
    if (legacyLockTakeover !== undefined) {
      const verified = await legacyLockTakeover(botUid, legacyLocks);
      const key = (lock: LegacyBotLockIdentity) => `${lock.path}\0${lock.dev}\0${lock.ino}`;
      const expected = legacyLocks.map(key).sort();
      const actual = verified.map(key).sort();
      if (expected.length !== actual.length || expected.some((value, index) => value !== actual[index])) {
        throw new Error("旧版 Bot 接管证明与待归档锁身份不一致，拒绝迁移");
      }
      for (const lock of legacyLocks) await archiveLegacyBotLock(lock.path, lock);
      const remaining = await findLegacyBotLocks(botUid, [stableDirectory, legacyDirectory]);
      if (remaining.length > 0) throw new Error("旧版 Bot 锁接管后仍存在，拒绝迁移或注册");
    }
    await legacyBotLockCheck?.(botUid, registrationFingerprint);
    return lease;
  } catch (error) {
    await lease.release().catch(() => {});
    throw error;
  }
}

async function readBindings(path: string): Promise<RegistrationBindings> {
  let text: string;
  try {
    text = await readFile(path, "utf8");
  } catch (error) {
    if (asAppError(error).code === "ENOENT") {
      return { bindings: Object.create(null) as Record<string, string> };
    }
    throw new Error("无法读取 Bot 注册身份记录，拒绝注册", { cause: error });
  }
  const info = await lstat(path).catch((error: unknown) => {
    throw new Error("无法确认 Bot 注册身份记录，拒绝注册", { cause: error });
  });
  if (!info.isFile() || info.isSymbolicLink() || (info.mode & 0o077) !== 0) {
    throw new Error("Bot 注册身份记录权限或文件类型不安全，拒绝注册");
  }
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch (error) {
    throw new Error("Bot 注册身份记录格式无效，拒绝注册", { cause: error });
  }
  if (
    !isJsonRecord(value)
    || (value.version !== 1 && value.version !== 2)
    || !isJsonRecord(value.bindings)
  ) {
    throw new Error("Bot 注册身份记录版本无效，拒绝注册");
  }
  const bindings: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const [fingerprint, uid] of Object.entries(value.bindings)) {
    if (!FINGERPRINT_PATTERN.test(fingerprint) || typeof uid !== "string" || !BOT_UID_PATTERN.test(uid)) {
      throw new Error("Bot 注册身份记录内容无效，拒绝注册");
    }
    bindings[fingerprint] = uid;
  }
  let completion: BindingCompletion | undefined;
  if (value.version === 2 && value.completion !== undefined) {
    const candidate = value.completion;
    if (
      !isJsonRecord(candidate)
      || typeof candidate.attempt !== "string"
      || !/^[a-f0-9-]{36}$/u.test(candidate.attempt)
      || typeof candidate.fingerprint !== "string"
      || !FINGERPRINT_PATTERN.test(candidate.fingerprint)
      || typeof candidate.botUid !== "string"
      || !BOT_UID_PATTERN.test(candidate.botUid)
      || bindings[candidate.fingerprint] !== candidate.botUid
    ) {
      throw new Error("Bot 注册身份完成证据无效，拒绝注册");
    }
    completion = {
      attempt: candidate.attempt,
      fingerprint: candidate.fingerprint,
      botUid: candidate.botUid,
    };
  }
  return { bindings, ...(completion === undefined ? {} : { completion }) };
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function writeBindings(path: string, bindings: RegistrationBindings): Promise<void> {
  const directory = dirname(path);
  const temporaryPath = join(directory, `.bindings-${randomUUID()}.tmp`);
  const file: FileHandle = await open(temporaryPath, "wx", 0o600);
  try {
    await file.writeFile(JSON.stringify({
      version: 2,
      bindings: bindings.bindings,
      ...(bindings.completion === undefined ? {} : { completion: bindings.completion }),
    }), "utf8");
    await file.sync();
  } catch (error) {
    await file.close().catch(() => {});
    await unlink(temporaryPath).catch(() => {});
    throw error;
  }
  await file.close();
  try {
    await rename(temporaryPath, path);
    await syncDirectory(directory);
  } catch (error) {
    await unlink(temporaryPath).catch(() => {});
    throw new Error("无法可靠保存 Bot 注册身份，拒绝继续", { cause: error });
  }
}


/**
 * Coordinates CLI registration below the validated canonical home of the current OS account;
 * HOME and TMPDIR do not select this stable root. The current TMPDIR lock remains a compatibility
 * guard for old instances running in that same environment.
 */
export async function createBotRegistrationGuard(
  options: RegistrationGuardOptions,
): Promise<BotRegistrationGuard> {
  const legacyLockDirectory = options.botLockDirectory ?? defaultLegacyBotLockDirectory();
  const { path: registrationDirectory, uid } = await resolveRegistrationDirectory(options.accountHome);
  const gatePath = join(registrationDirectory, GATE_NAME);
  const bindingsPath = join(registrationDirectory, BINDINGS_NAME);
  const stableLockDirectory = join(registrationDirectory, "bot-locks");
  const fingerprint = registrationFingerprint(options.apiUrl, options.botToken);
  await preparePrivateDirectory(stableLockDirectory, uid);

  const gate = await acquireRegistrationGate({
    path: gatePath,
    uid,
    fingerprint,
    ...(options.deferLegacyGateRecovery === true ? { deferLegacyGateRecovery: true } : {}),
    canRecoverBoundAttempt: async (record: RegistrationGateRecord): Promise<boolean> => {
      const persisted = await readBindings(bindingsPath);
      const completion = persisted.completion;
      return completion !== undefined
        && completion.attempt === record.attempt
        && completion.fingerprint === record.fingerprint
        && persisted.bindings[record.fingerprint] === completion.botUid
    },
  }).catch((error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    if (!message.includes("注册已派发")) throw error;
    throw new Error(
      `${message}。安全恢复：先停止所有新旧版 channel，核对 Octo 管理端该 token 的真实 Bot UID 并确认无在线实例；确认后将注册门文件 ${gatePath} 移到备份位置再重试。不要手改 bindings.json，也不要用旧库 UID 冒充真实身份。`,
      { cause: error },
    );
  });

  let bindings: RegistrationBindings;
  try {
    bindings = await readBindings(bindingsPath);
  } catch (error) {
    await releaseRegistrationGate(gate).catch(() => false);
    await closeRegistrationGate(gate).catch(() => {});
    throw error;
  }

  const trustedBotUid = bindings.bindings[fingerprint];
  let prepared = false;
  let registrationStarting = false;
  let registrationStarted = false;
  let bound = false;
  let lockedBotUid: string | undefined;
  let ownedLock: BotRegistrationLock | undefined;
  let pendingLegacyBotLockCheck: LegacyBotLockCheck | undefined;
  let gateReleased = false;
  let gateFileClosed = false;
  const closeGateHandle = async (): Promise<void> => {
    if (gateFileClosed) return;
    await closeRegistrationGate(gate);
    gateFileClosed = true;
  };
  const persistRegistrationIdentity = async (botUid: string): Promise<void> => {
    const latest = await readBindings(bindingsPath);
    const existing = latest.bindings[fingerprint];
    if (existing !== undefined && existing !== botUid) {
      throw new Error("Bot 注册身份记录与本次真实注册结果冲突，拒绝覆盖");
    }
    if (existing === undefined) latest.bindings[fingerprint] = botUid;
    latest.completion = { attempt: gate.record.attempt, fingerprint, botUid };
    await writeBindings(bindingsPath, latest);
    bound = true;
  };

  return {
    get requiresLegacyGateTakeover(): boolean {
      return gate.deferredLegacyRecovery !== undefined;
    },
    trustedBotUid,
    async prepareRegistration(
      candidateBotUid?: string,
      legacyLockTakeover?: LegacyBotLockTakeover,
      legacyBotLockCheck?: LegacyBotLockCheck,
    ): Promise<BotRegistrationLock | undefined> {
      if (gateReleased || gateFileClosed) throw new Error("Bot 注册门已释放");
      if (
        gate.deferredLegacyRecovery !== undefined
        && (
          legacyLockTakeover === undefined
          || (candidateBotUid ?? trustedBotUid) === undefined
        )
      ) {
        throw new Error("旧版未确认注册请求仅能在显式 start 迁移并完成同 Bot 旧 channel 接管后恢复");
      }
      if (prepared) {
        if (
          candidateBotUid !== undefined
          && candidateBotUid !== trustedBotUid
          && candidateBotUid !== lockedBotUid
        ) {
          throw new Error("Bot 注册门已按其他 UID 候选预锁，拒绝更换候选");
        }
        const checkUid = candidateBotUid ?? lockedBotUid ?? trustedBotUid;
        await legacyBotLockCheck?.(checkUid, fingerprint);
        return ownedLock;
      }
      if (registrationStarted) throw new Error("Bot 注册已开始，不能重复准备");
      if (candidateBotUid !== undefined && !BOT_UID_PATTERN.test(candidateBotUid)) {
        throw new Error("旧状态库的 Bot UID 候选无效，拒绝迁移或注册");
      }
      if (trustedBotUid !== undefined && candidateBotUid !== undefined && candidateBotUid !== trustedBotUid) {
        throw new Error("旧状态库 Bot UID 与当前 token 的可信身份不一致，拒绝迁移或注册");
      }
      const lockUid = trustedBotUid ?? candidateBotUid;
      pendingLegacyBotLockCheck = legacyBotLockCheck;
      // Keep the order: registration process lease, per-Bot lease, verified legacy quiescence, then gate CAS.
      if (lockUid !== undefined) {
        const acquired = await acquireRegistrationLock(
          lockUid,
          stableLockDirectory,
          legacyLockDirectory,
          fingerprint,
          legacyLockTakeover,
          legacyBotLockCheck,
        );
        ownedLock = acquired;
        lockedBotUid = lockUid;
        if (gate.deferredLegacyRecovery !== undefined) {
          try {
            await recoverDeferredLegacyRegistrationGate(gate, fingerprint);
          } catch (error) {
            await acquired.release().catch(() => {});
            ownedLock = undefined;
            lockedBotUid = undefined;
            throw error;
          }
        }
      } else {
        await legacyBotLockCheck?.(undefined, fingerprint);
      }
      prepared = true;
      return ownedLock;
    },
    async beginRegistration(): Promise<void> {
      if (
        !prepared
        || gate.deferredLegacyRecovery !== undefined
        || gateReleased
        || gateFileClosed
        || registrationStarted
        || registrationStarting
      ) {
        throw new Error("Bot 注册门状态无效，拒绝重复注册");
      }
      registrationStarting = true;
      try {
        await markRegistrationPending(gate);
        registrationStarted = true;
      } finally {
        registrationStarting = false;
      }
    },
    async acquireBotLock(botUid: string): Promise<BotRegistrationLock> {
      if (!registrationStarted || gateReleased || gateFileClosed) {
        throw new Error("必须在注册响应后取得 Bot 独占锁");
      }
      if (!BOT_UID_PATTERN.test(botUid)) throw new Error("Octo Bot 注册返回的 UID 无效");
      if (trustedBotUid !== undefined && botUid !== trustedBotUid) {
        throw new Error("Octo Bot 注册返回身份与当前 token 的可信身份不一致，拒绝继续");
      }

      // Only the server response binds this token to a UID. Persist it before a legacy-lock failure
      // can leave a dispatched registration attempt permanently occupying the gate.
      await persistRegistrationIdentity(botUid);
      if (ownedLock !== undefined && lockedBotUid === botUid) return ownedLock;
      if (ownedLock !== undefined) {
        await ownedLock.release();
        ownedLock = undefined;
        lockedBotUid = undefined;
      }
      ownedLock = await acquireRegistrationLock(
        botUid,
        stableLockDirectory,
        legacyLockDirectory,
        fingerprint,
        undefined,
        pendingLegacyBotLockCheck,
      );
      lockedBotUid = botUid;
      return ownedLock;
    },
    async rememberBotUid(botUid: string): Promise<void> {
      if (!registrationStarted || gateReleased || gateFileClosed || lockedBotUid !== botUid || ownedLock === undefined) {
        throw new Error("必须取得注册返回 UID 的严格独占锁后才能确认 Bot 身份");
      }
      if (!BOT_UID_PATTERN.test(botUid)) throw new Error("Octo Bot 注册返回的 UID 无效");
      if (bound) return;
      await persistRegistrationIdentity(botUid);
    },
    async releaseGate(): Promise<void> {
      if (gateReleased) return;
      if (gate.deferredLegacyRecovery !== undefined) {
        if (registrationStarted) throw new Error("旧版未确认注册请求不能在恢复前派发");
        await ownedLock?.release().catch(() => {});
        ownedLock = undefined;
        lockedBotUid = undefined;
        await closeGateHandle();
        gateReleased = true;
        return;
      }
      if (registrationStarted && !bound) {
        await ownedLock?.release().catch(() => {});
        ownedLock = undefined;
        lockedBotUid = undefined;
        await closeGateHandle();
        throw new Error(
          `Bot 注册结果尚未可靠绑定；保留注册门 ${gatePath}，禁止自动重试。安全恢复：核验该 token 的真实 Bot UID 与在线状态；不要手改 bindings.json，也不要把旧库 UID 当作可信身份。`,
        );
      }
      try {
        if (!(await releaseRegistrationGate(gate))) {
          throw new Error("无法确认本进程持有 Bot 注册门；拒绝释放其他进程的门");
        }
      } catch (error) {
        await closeGateHandle().catch(() => {});
        throw error;
      }
      await closeGateHandle();
      gateReleased = true;
    },
  };
}
