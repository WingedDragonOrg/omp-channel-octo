import { createHash, randomUUID } from "node:crypto";
import { userInfo } from "node:os";
import { lstat, mkdir, open, readFile, realpath, rename, unlink } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { dirname, isAbsolute, join } from "node:path";
import { isJsonRecord } from "../octo/type-guards.ts";
import { asAppError } from "../errors.ts";
import type { BotRegistrationGuard, BotRegistrationLock } from "../contracts.ts";
import {
  acquireBotCompatibilityLock,
  acquireBotLockRecoverable,
  assertNoBotLocks,
  defaultBotLockDirectory,
} from "./bot-lock.ts";
import type { RecoverableCompatibilityLock } from "./bot-lock.ts";

type RegistrationGuardOptions = {
  apiUrl: string;
  botToken: string;
  /** Test-only isolated account home; production uses the current OS account home. */
  accountHome?: string;
  /** Test-only legacy lock override; production still uses the current TMPDIR compatibility lock. */
  botLockDirectory?: string;
};


const GATE_NAME = "registration.gate";
const BINDINGS_NAME = "bindings.json";
const FINGERPRINT_PATTERN = /^[a-f0-9]{64}$/u;
const BOT_UID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/u;


function registrationFingerprint(apiUrl: string, botToken: string): string {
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
  keepStableOnLegacyFailure: boolean,
  preserveUntilBound: () => boolean,
): Promise<BotRegistrationLock> {
  const stableLock = await acquireBotLockRecoverable(botUid, stableDirectory);
  let legacyLock: RecoverableCompatibilityLock;
  try {
    legacyLock = await acquireBotCompatibilityLock(botUid, legacyDirectory, stableLock);
  } catch (error) {
    if (keepStableOnLegacyFailure) await stableLock.preserve();
    else await stableLock.release();
    throw error;
  }
  let finished = false;
  return {
    release: async () => {
      if (finished) return;
      if (preserveUntilBound()) {
        await legacyLock.preserve();
        await stableLock.preserve();
        finished = true;
        return;
      }
      await legacyLock.release();
      await stableLock.release();
      finished = true;
    },
  };
}

async function readBindings(path: string): Promise<Record<string, string>> {
  let text: string;
  try {
    text = await readFile(path, "utf8");
  } catch (error) {
    if (asAppError(error).code === "ENOENT") return Object.create(null) as Record<string, string>;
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
  if (!isJsonRecord(value) || value.version !== 1 || !isJsonRecord(value.bindings)) {
    throw new Error("Bot 注册身份记录版本无效，拒绝注册");
  }
  const bindings: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const [fingerprint, uid] of Object.entries(value.bindings)) {
    if (!FINGERPRINT_PATTERN.test(fingerprint) || typeof uid !== "string" || !BOT_UID_PATTERN.test(uid)) {
      throw new Error("Bot 注册身份记录内容无效，拒绝注册");
    }
    bindings[fingerprint] = uid;
  }
  return bindings;
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function writeBindings(path: string, bindings: Record<string, string>): Promise<void> {
  const directory = dirname(path);
  const temporaryPath = join(directory, `.bindings-${randomUUID()}.tmp`);
  const file: FileHandle = await open(temporaryPath, "wx", 0o600);
  try {
    await file.writeFile(JSON.stringify({ version: 1, bindings }), "utf8");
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

async function releaseOwnedGate(path: string, pid: number, token: string): Promise<boolean> {
  let file: FileHandle;
  try {
    file = await open(path, "r");
  } catch (error) {
    if (asAppError(error).code === "ENOENT") return false;
    throw error;
  }
  try {
    const text = await file.readFile("utf8");
    const current: unknown = JSON.parse(text);
    if (!isJsonRecord(current) || current.pid !== pid || current.token !== token) return false;
    const [held, currentPath] = await Promise.all([file.stat(), lstat(path)]);
    if (!currentPath.isFile() || currentPath.isSymbolicLink() || held.dev !== currentPath.dev || held.ino !== currentPath.ino) {
      return false;
    }
    await unlink(path);
    return true;
  } finally {
    await file.close();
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
  const legacyLockDirectory = options.botLockDirectory ?? defaultBotLockDirectory();
  const { path: registrationDirectory, uid } = await resolveRegistrationDirectory(options.accountHome);
  const gatePath = join(registrationDirectory, GATE_NAME);
  const bindingsPath = join(registrationDirectory, BINDINGS_NAME);
  const stableLockDirectory = join(registrationDirectory, "bot-locks");
  const fingerprint = registrationFingerprint(options.apiUrl, options.botToken);
  await preparePrivateDirectory(stableLockDirectory, uid);

  const gateToken = randomUUID();
  let gateFile: FileHandle;
  try {
    gateFile = await open(gatePath, "wx", 0o600);
  } catch (error) {
    if (asAppError(error).code === "EEXIST") {
      throw new Error("Bot 注册门已被占用或上次注册结果未确认；拒绝并发注册");
    }
    throw new Error("无法取得本机 Bot 注册门，拒绝注册", { cause: error });
  }
  try {
    await gateFile.writeFile(JSON.stringify({ pid: process.pid, token: gateToken }), "utf8");
    await gateFile.sync();
  } catch (error) {
    const held = await gateFile.stat().catch(() => undefined);
    const current = await lstat(gatePath).catch(() => undefined);
    await gateFile.close().catch(() => {});
    if (held && current?.isFile() && !current.isSymbolicLink() && held.dev === current.dev && held.ino === current.ino) {
      await unlink(gatePath).catch(() => {});
    }
    throw new Error("无法持久化本机 Bot 注册门，拒绝注册", { cause: error });
  }
  await gateFile.close();

  let bindings: Record<string, string>;
  try {
    bindings = await readBindings(bindingsPath);
  } catch (error) {
    await releaseOwnedGate(gatePath, process.pid, gateToken).catch(() => false);
    throw error;
  }

  const trustedBotUid = bindings[fingerprint];
  let prepared = false;
  let registrationStarted = false;
  let bound = false;
  let lockedBotUid: string | undefined;
  let ownedLock: BotRegistrationLock | undefined;
  let gateReleased = false;

  return {
    trustedBotUid,
    async prepareRegistration(): Promise<BotRegistrationLock | undefined> {
      if (gateReleased) throw new Error("Bot 注册门已释放");
      if (prepared) return ownedLock;
      if (registrationStarted) throw new Error("Bot 注册已开始，不能重复准备");
      if (trustedBotUid === undefined) {
        await assertNoBotLocks(stableLockDirectory);
        await assertNoBotLocks(legacyLockDirectory);
      } else {
        ownedLock = await acquireRegistrationLock(
          trustedBotUid,
          stableLockDirectory,
          legacyLockDirectory,
          false,
          () => registrationStarted && !bound,
        );
        lockedBotUid = trustedBotUid;
      }
      prepared = true;
      return ownedLock;
    },
    beginRegistration(): void {
      if (!prepared || gateReleased || registrationStarted) {
        throw new Error("Bot 注册门状态无效，拒绝重复注册");
      }
      registrationStarted = true;
    },
    async acquireBotLock(botUid: string): Promise<BotRegistrationLock> {
      if (!registrationStarted || gateReleased) throw new Error("必须在注册响应后取得 Bot 独占锁");
      if (!BOT_UID_PATTERN.test(botUid)) throw new Error("Octo Bot 注册返回的 UID 无效");
      if (trustedBotUid !== undefined && botUid !== trustedBotUid) {
        throw new Error("Octo Bot 注册返回身份与当前 token 的可信身份不一致，拒绝继续");
      }
      if (ownedLock !== undefined) {
        if (lockedBotUid !== botUid) throw new Error("Bot 独占锁身份不一致，拒绝继续");
        return ownedLock;
      }
      ownedLock = await acquireRegistrationLock(
        botUid,
        stableLockDirectory,
        legacyLockDirectory,
        true,
        () => registrationStarted && !bound,
      );
      lockedBotUid = botUid;
      return ownedLock;
    },
    async rememberBotUid(botUid: string): Promise<void> {
      if (!registrationStarted || lockedBotUid !== botUid || ownedLock === undefined) {
        throw new Error("必须取得注册返回 UID 的严格独占锁后才能保存身份");
      }
      if (!BOT_UID_PATTERN.test(botUid)) throw new Error("Octo Bot 注册返回的 UID 无效");
      const latest = await readBindings(bindingsPath);
      const existing = latest[fingerprint];
      if (existing !== undefined && existing !== botUid) {
        throw new Error("Bot 注册身份记录与本次真实注册结果冲突，拒绝覆盖");
      }
      if (existing === undefined) {
        latest[fingerprint] = botUid;
        await writeBindings(bindingsPath, latest);
      }
      bound = true;
    },
    async releaseGate(): Promise<void> {
      if (gateReleased) return;
      if (registrationStarted && (!bound || ownedLock === undefined)) {
        throw new Error("Bot 注册结果尚未可靠绑定；保留注册门，禁止自动重试");
      }
      if (!(await releaseOwnedGate(gatePath, process.pid, gateToken))) {
        throw new Error("无法确认本进程持有 Bot 注册门；拒绝释放其他进程的门");
      }
      gateReleased = true;
    },
  };
}
