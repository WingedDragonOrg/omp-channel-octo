import { constants, type Stats } from "node:fs";
import { lstat, open, type FileHandle } from "node:fs/promises";
import { Database } from "bun:sqlite";
import { isJsonRecord } from "../octo/type-guards.ts";
import type { ProcessQueryResult } from "../omp/process.ts";
import { queryProcessState } from "../omp/process.ts";
import type { SupervisorClient, SupervisorInfo, SupervisorProgram, SupervisorTarget } from "./supervisor.ts";

const LOCK_RECORD_MAX_BYTES = 16_384;
const PROCESS_EXIT_TIMEOUT_MS = 10_000;
const PROCESS_POLL_INTERVAL_MS = 25;

type LegacyLockRecord = {
  readonly botUid: string;
  readonly pid: number;
  readonly token: string;
};

export interface LegacyTakeoverInput {
  /** Only migration/upgrade and explicit restart flows are authorized to stop an old channel. */
  readonly mode: "upgrade" | "restart";
  /** Existing source database used to prove which Bot is being upgraded. */
  readonly statePath: string;
  /** Optional identity already resolved by the caller; it must match the source database. */
  readonly botUid?: string;
  /** SHA-256 registration fingerprint; credential material is never passed to the resolver. */
  readonly registrationFingerprint?: string;
  /** The exact stable/compatibility lock paths which may belong to this old channel. */
  readonly lockPaths: readonly string[];
  /** Checkout used to distinguish this channel's supervised program from unrelated programs. */
  readonly checkoutRoot: string;
  /** The new caller must never be stopped, including when it is itself Super-managed. */
  readonly currentProcess: {
    readonly pid: number;
    readonly supervisorTarget?: SupervisorTarget;
  };
}

export interface LegacyLockPathEvidence {
  readonly path: string;
  readonly dev: number;
  readonly ino: number;
}

export type LegacyTakeoverFailureCode =
  | "invalid-request"
  | "source-identity-unverified"
  | "source-state-changed"
  | "lock-evidence-unverified"
  | "legacy-owner-mismatch"
  | "current-process-is-owner"
  | "legacy-contenders-unverified"
  | "legacy-contender-active"
  | "process-state-unknown"
  | "process-termination-failed"
  | "supervisor-unavailable"
  | "supervisor-target-unmatched"
  | "ambiguous-supervisor-target"
  | "current-supervisor-target"
  | "supervisor-stop-failed"
  | "owner-still-alive"
  | "supervisor-still-active"
  | "lock-changed";

export type LegacyTakeoverResult =
  | {
    readonly ok: true;
    readonly verified: true;
    readonly botUid: string;
    readonly ownerPid?: number;
    readonly ownerProcessIdentity?: string;
    readonly supervisorTarget?: SupervisorTarget;
    readonly supervisorTargets: readonly SupervisorTarget[];
    readonly stoppedSupervisorTargets: readonly SupervisorTarget[];
    readonly supervisorDisposition: "stopped" | "current-process" | "none";
    readonly legacyPids: readonly number[];
    readonly lockPaths: readonly LegacyLockPathEvidence[];
  }
  | {
    readonly ok: false;
    readonly code: LegacyTakeoverFailureCode;
    readonly reason: string;
    readonly evidence?: Readonly<Record<string, unknown>>;
  };

export interface LegacyTakeoverProcesses {
  inspect(pid: number): Promise<ProcessQueryResult>;
  /** Sends SIGTERM only if this PID still has the previously observed process identity. */
  terminate(pid: number, identity: string): Promise<boolean>;
  /** Confirms the observed process instance exited; PID reuse does not count as the same process. */
  waitForExit(pid: number, identity: string, timeoutMs: number): Promise<boolean>;
}

export interface LegacyContenderScanInput {
  /** Undefined requests an all-OCO-process inventory for UID-unknown registration preflight. */
  readonly botUid?: string;
  readonly statePath: string;
  readonly checkoutRoot: string;
  readonly ownerPid?: number;
  readonly currentPid: number;
  readonly lockPaths: readonly LegacyLockPathEvidence[];
  readonly supervisorPrograms: readonly SupervisorProgram[];
  /** Credential fingerprint is evidence only; callers must not use a mismatch to exclude a channel. */
  readonly registrationFingerprint?: string;
}

export interface LegacyContenderProcessIdentity {
  readonly pid: number;
  /** Must use the same PID + start-time identity format as ProcessQueryResult. */
  readonly identity: string;
}

export type LegacyContenderScanResult =
  | {
    readonly complete: true;
    readonly pids: readonly number[];
    readonly processes: readonly LegacyContenderProcessIdentity[];
  }
  | {
    readonly complete: false;
    readonly reason: string;
    readonly evidence?: Readonly<Record<string, unknown>>;
  };

export type LegacySupervisorProgramResolution =
  | { readonly kind: "channel"; readonly botUid?: string; readonly registrationFingerprint?: string }
  | { readonly kind: "not-channel" }
  | { readonly kind: "unknown"; readonly reason: string };

export interface LegacyTakeoverDependencies {
  readonly supervisor: Pick<SupervisorClient, "listPrograms" | "info" | "stop">;
  readonly scanLegacyContenders: (
    input: LegacyContenderScanInput,
  ) => Promise<LegacyContenderScanResult>;
  readonly resolveSupervisorProgram: (input: {
    readonly program: SupervisorProgram;
    readonly botUid?: string;
    readonly registrationFingerprint?: string;
    readonly statePath: string;
  }) => Promise<LegacySupervisorProgramResolution>;
  readonly processes?: LegacyTakeoverProcesses;
}

interface LegacyLockFileSnapshot extends LegacyLockPathEvidence {
  readonly text: string;
}

interface LegacyLockSnapshot extends LegacyLockFileSnapshot {
  readonly owner: LegacyLockRecord;
}

function refused(
  code: LegacyTakeoverFailureCode,
  reason: string,
  evidence?: Readonly<Record<string, unknown>>,
): Extract<LegacyTakeoverResult, { readonly ok: false }> {
  return { ok: false, code, reason, ...(evidence === undefined ? {} : { evidence }) };
}

function isSystemError(error: unknown, code: string): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === code;
}

function sameFile(left: Stats, right: Stats): boolean {
  return left.dev === right.dev && left.ino === right.ino;
}

function parseLegacyLock(text: string, botUid: string): LegacyLockRecord | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("旧锁不是合法 JSON");
  }
  if (!isJsonRecord(parsed)) throw new Error("旧锁记录格式未知");
  if (typeof parsed.botUid === "string" && parsed.botUid !== botUid) return undefined;
  if (parsed.botUid !== botUid) throw new Error("旧锁没有可验证的 Bot UID");
  if (
    "protocol" in parsed
    || typeof parsed.pid !== "number"
    || !Number.isSafeInteger(parsed.pid)
    || parsed.pid < 2
    || typeof parsed.token !== "string"
    || parsed.token.length === 0
  ) {
    throw new Error("锁记录不是可验证的旧版 channel 锁");
  }
  return { botUid, pid: parsed.pid, token: parsed.token };
}

async function readLockSnapshot(path: string): Promise<LegacyLockFileSnapshot | undefined> {
  let file: FileHandle;
  try {
    file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  } catch (error) {
    if (isSystemError(error, "ENOENT")) return undefined;
    throw error;
  }
  try {
    const before = await file.stat();
    const pathBefore = await lstat(path);
    if (
      !before.isFile()
      || !pathBefore.isFile()
      || pathBefore.isSymbolicLink()
      || !sameFile(before, pathBefore)
      || before.size > LOCK_RECORD_MAX_BYTES
    ) {
      throw new Error("旧锁路径不是可验证的普通文件");
    }
    const buffer = new Uint8Array(before.size);
    if (before.size > 0) {
      const { bytesRead } = await file.read(buffer, 0, before.size, 0);
      if (bytesRead !== before.size) throw new Error("旧锁读取不完整");
    }
    const after = await file.stat();
    const pathAfter = await lstat(path);
    if (
      !sameFile(before, after)
      || !sameFile(before, pathAfter)
      || before.size !== after.size
      || before.size !== pathAfter.size
    ) {
      throw new Error("旧锁在身份核验期间发生变化");
    }
    return {
      path,
      dev: before.dev,
      ino: before.ino,
      text: new TextDecoder().decode(buffer),
    };
  } finally {
    await file.close();
  }
}

async function readVerifiedLock(
  path: string,
  botUid: string,
): Promise<LegacyLockSnapshot | undefined> {
  const snapshot = await readLockSnapshot(path);
  if (snapshot === undefined) return undefined;
  const owner = parseLegacyLock(snapshot.text, botUid);
  if (owner === undefined) return undefined;
  return { ...snapshot, owner };
}

interface SourceStateIdentity {
  readonly botUid: string;
  readonly dev: number;
  readonly ino: number;
}

async function readSourceIdentity(statePath: string): Promise<SourceStateIdentity> {
  const before = await lstat(statePath);
  if (!before.isFile() || before.isSymbolicLink()) throw new Error("source state 不是普通 SQLite 文件");
  const database = new Database(statePath, { readonly: true });
  let uid: unknown;
  try {
    const row = database.query("SELECT value FROM meta WHERE key = 'bot_uid'").get() as { value?: unknown } | null;
    uid = row?.value;
  } finally {
    database.close();
  }
  const after = await lstat(statePath);
  if (!sameFile(before, after) || !after.isFile() || after.isSymbolicLink()) {
    throw new Error("source state 文件在身份核验期间发生变化");
  }
  if (typeof uid !== "string" || uid.trim().length === 0) {
    throw new Error("source state 缺少可验证的 meta.bot_uid");
  }
  return { botUid: uid, dev: before.dev, ino: before.ino };
}

const defaultProcesses: LegacyTakeoverProcesses = {
  inspect: queryProcessState,
  async terminate(pid, identity) {
    const current = await queryProcessState(pid);
    if (current.kind === "absent") return true;
    if (current.kind !== "present" || current.snapshot.identity !== identity) return false;
    try {
      process.kill(pid, "SIGTERM");
      return true;
    } catch (error) {
      return isSystemError(error, "ESRCH");
    }
  },
  async waitForExit(pid, identity, timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() <= deadline) {
      const current = await queryProcessState(pid);
      if (current.kind === "absent") return true;
      if (current.kind === "unknown") return false;
      if (current.snapshot.identity !== identity) return true;
      await Bun.sleep(PROCESS_POLL_INTERVAL_MS);
    }
    const final = await queryProcessState(pid);
    return final.kind === "absent" || (final.kind === "present" && final.snapshot.identity !== identity);
  },
};

function sameTarget(left: SupervisorTarget | undefined, right: SupervisorTarget | undefined): boolean {
  return left !== undefined && right !== undefined && left.kind === right.kind && left.program === right.program;
}

function isStopped(info: SupervisorInfo): boolean {
  return info.state.trim().toLowerCase() === "stopped";
}

interface LegacyContenderSnapshot {
  readonly targets: readonly SupervisorTarget[];
  readonly activeProcesses: ReadonlyMap<number, Extract<ProcessQueryResult, { readonly kind: "present" }>>;
  readonly unmanagedPids: readonly number[];
  readonly targetByPid: ReadonlyMap<number, SupervisorTarget>;
  readonly programInfo: ReadonlyMap<string, SupervisorInfo>;
  readonly currentProcessTarget?: SupervisorTarget;
}

type LegacyContenderSnapshotResult =
  | { readonly ok: true; readonly snapshot: LegacyContenderSnapshot }
  | {
    readonly ok: false;
    readonly failure: Extract<LegacyTakeoverResult, { readonly ok: false }>;
  };

async function inspectLegacyContenders(
  input: LegacyTakeoverInput,
  botUid: string,
  ownerPid: number | undefined,
  lockPaths: readonly LegacyLockPathEvidence[],
  dependencies: LegacyTakeoverDependencies,
  processes: LegacyTakeoverProcesses,
): Promise<LegacyContenderSnapshotResult> {
  let programs: SupervisorProgram[];
  try {
    programs = await dependencies.supervisor.listPrograms();
  } catch (error) {
    return {
      ok: false,
      failure: refused("supervisor-unavailable", "无法读取完整监督程序清单", {
        error: error instanceof Error ? error.message : String(error),
      }),
    };
  }

  const targets: SupervisorTarget[] = [];
  const targetNames = new Set<string>();
  try {
    for (const program of programs) {
      const identity = await dependencies.resolveSupervisorProgram({
        program,
        botUid,
        ...(input.registrationFingerprint === undefined ? {} : { registrationFingerprint: input.registrationFingerprint }),
        statePath: input.statePath,
      });
      if (identity.kind === "unknown") {
        return {
          ok: false,
          failure: refused("legacy-contenders-unverified", identity.reason, {
            supervisorProgram: program.name,
          }),
        };
      }
      if (identity.kind === "not-channel") continue;
      if (identity.kind !== "channel") {
        return {
          ok: false,
          failure: refused("legacy-contenders-unverified", "监督程序身份解析器返回了未知结果", {
            supervisorProgram: program.name,
          }),
        };
      }
      if (typeof identity.botUid !== "string" || identity.botUid.length === 0) {
        return {
          ok: false,
          failure: refused("legacy-contenders-unverified", "监督程序缺少可信 Bot UID，不能仅凭 fingerprint 推断身份", {
            supervisorProgram: program.name,
            registrationFingerprintMatch: input.registrationFingerprint !== undefined
              && identity.registrationFingerprint === input.registrationFingerprint,
          }),
        };
      }
      if (identity.botUid !== botUid) {
        if (
          input.registrationFingerprint !== undefined
          && identity.registrationFingerprint === input.registrationFingerprint
        ) {
          return {
            ok: false,
            failure: refused("legacy-contenders-unverified", "监督程序 UID 与 source Bot 不同但注册 fingerprint 相同，身份冲突", {
              supervisorProgram: program.name,
              sourceBotUid: botUid,
              supervisorBotUid: identity.botUid,
              registrationFingerprint: identity.registrationFingerprint,
            }),
          };
        }
        continue;
      }
      if (typeof program.name !== "string" || program.name.length === 0 || targetNames.has(program.name)) {
        return {
          ok: false,
          failure: refused("ambiguous-supervisor-target", "目标 Bot 的监督程序名称缺失或重复", {
            supervisorProgram: program.name,
          }),
        };
      }
      targetNames.add(program.name);
      targets.push({ kind: "super", program: program.name });
    }
  } catch (error) {
    return {
      ok: false,
      failure: refused("legacy-contenders-unverified", "无法完整核实监督程序与 Bot UID 的映射", {
        error: error instanceof Error ? error.message : String(error),
      }),
    };
  }

  let scan: LegacyContenderScanResult;
  try {
    scan = await dependencies.scanLegacyContenders({
      botUid,
      statePath: input.statePath,
      checkoutRoot: input.checkoutRoot,
      ...(ownerPid === undefined ? {} : { ownerPid }),
      currentPid: input.currentProcess.pid,
      lockPaths,
      ...(input.registrationFingerprint === undefined ? {} : { registrationFingerprint: input.registrationFingerprint }),
      supervisorPrograms: programs,
    });
  } catch (error) {
    return {
      ok: false,
      failure: refused("legacy-contenders-unverified", "扫描旧协议竞争进程失败", {
        error: error instanceof Error ? error.message : String(error),
      }),
    };
  }
  if (
    !scan
    || scan.complete !== true
    || !Array.isArray(scan.pids)
    || !Array.isArray(scan.processes)
  ) {
    const incomplete = scan as Extract<LegacyContenderScanResult, { readonly complete: false }> | undefined;
    return {
      ok: false,
      failure: refused(
        "legacy-contenders-unverified",
        incomplete?.reason ?? "扫描结果未证明候选 PID 与进程身份集合完整",
        incomplete?.evidence,
      ),
    };
  }

  const pids = new Set<number>();
  for (const pid of scan.pids) {
    if (!Number.isSafeInteger(pid) || pid < 2 || pid === input.currentProcess.pid || pids.has(pid)) {
      return {
        ok: false,
        failure: refused("legacy-contenders-unverified", "扫描结果包含无效、重复 PID 或本次新进程", {
          pid,
          currentPid: input.currentProcess.pid,
        }),
      };
    }
    pids.add(pid);
  }
  const identities = new Map<number, string>();
  for (const processIdentity of scan.processes) {
    if (
      typeof processIdentity !== "object"
      || processIdentity === null
      || !Number.isSafeInteger(processIdentity.pid)
      || processIdentity.pid < 2
      || typeof processIdentity.identity !== "string"
      || processIdentity.identity.length === 0
      || !pids.has(processIdentity.pid)
      || identities.has(processIdentity.pid)
    ) {
      return {
        ok: false,
        failure: refused("legacy-contenders-unverified", "扫描结果包含无效或重复的进程 identity", {
          pid: processIdentity?.pid,
        }),
      };
    }
    identities.set(processIdentity.pid, processIdentity.identity);
  }
  if (identities.size !== pids.size) {
    return {
      ok: false,
      failure: refused("legacy-contenders-unverified", "扫描未为每个候选 PID 提供进程 identity", {
        pids: [...pids],
        identityPids: [...identities.keys()],
      }),
    };
  }

  const activeProcesses = new Map<number, Extract<ProcessQueryResult, { readonly kind: "present" }>>();
  try {
    for (const pid of pids) {
      const state = await processes.inspect(pid);
      if (state.kind === "unknown") {
        return {
          ok: false,
          failure: refused("process-state-unknown", "目标 Bot 旧协议候选进程状态未知", { pid }),
        };
      }
      if (state.kind === "present") {
        const scannedIdentity = identities.get(pid);
        if (state.snapshot.identity !== scannedIdentity) {
          return {
            ok: false,
            failure: refused("legacy-contenders-unverified", "进程表扫描后 PID 已被复用或 identity 发生变化", {
              pid,
              scannedIdentity,
              currentIdentity: state.snapshot.identity,
            }),
          };
        }
        activeProcesses.set(pid, state);
      }
    }
  } catch (error) {
    return {
      ok: false,
      failure: refused("process-state-unknown", "无法核实目标 Bot 旧协议候选进程", {
        error: error instanceof Error ? error.message : String(error),
      }),
    };
  }


  const programInfo = new Map<string, SupervisorInfo>();
  const targetByPid = new Map<number, SupervisorTarget>();
  let currentProcessTarget: SupervisorTarget | undefined;
  try {
    for (const target of targets) {
      const info = await dependencies.supervisor.info(target.program);
      if (info.state.trim().toLowerCase() === "unknown") {
        return {
          ok: false,
          failure: refused("supervisor-unavailable", "目标监督程序状态未知", {
            program: target.program,
            pid: info.pid,
          }),
        };
      }
      if (info.pid !== undefined && (!Number.isSafeInteger(info.pid) || info.pid < 2)) {
        return {
          ok: false,
          failure: refused("supervisor-unavailable", "监督程序返回了无效 PID", {
            program: target.program,
            pid: info.pid,
          }),
        };
      }
      programInfo.set(target.program, info);
      if (info.pid === undefined) continue;
      if (info.pid === input.currentProcess.pid) {
        if (!sameTarget(input.currentProcess.supervisorTarget, target) || isStopped(info)) {
          return {
            ok: false,
            failure: refused("current-supervisor-target", "目标监督程序 PID 是本次新进程，但身份/状态不能证明其为当前服务", {
              program: target.program,
              pid: info.pid,
              state: info.state,
            }),
          };
        }
        currentProcessTarget = target;
        continue;
      }
      const processState = await processes.inspect(info.pid);
      if (processState.kind === "unknown") {
        return {
          ok: false,
          failure: refused("process-state-unknown", "监督程序报告的目标 PID 状态未知", {
            program: target.program,
            pid: info.pid,
          }),
        };
      }
      if (processState.kind === "present") {
        if (!activeProcesses.has(info.pid)) {
          return {
            ok: false,
            failure: refused("legacy-contenders-unverified", "监督程序运行 PID 不在完整的目标 Bot 旧协议扫描结果中", {
              program: target.program,
              pid: info.pid,
            }),
          };
        }
        if (targetByPid.has(info.pid)) {
          return {
            ok: false,
            failure: refused("ambiguous-supervisor-target", "多个目标监督程序指向同一旧 channel PID", {
              pid: info.pid,
              programs: [targetByPid.get(info.pid)!.program, target.program],
            }),
          };
        }
        targetByPid.set(info.pid, target);
      } else if (!isStopped(info)) {
        // The exact Bot-mapped source is still explicitly stopped below; a stale PID is not ownership evidence.
      }
    }
  } catch (error) {
    return {
      ok: false,
      failure: refused("supervisor-unavailable", "无法核实目标 Bot 监督程序状态", {
        error: error instanceof Error ? error.message : String(error),
      }),
    };
  }


  const unmanagedPids = [...activeProcesses.keys()].filter((pid) => !targetByPid.has(pid));
  return {
    ok: true,
    snapshot: {
      targets,
      activeProcesses,
      unmanagedPids,
      targetByPid,
      programInfo,
      ...(currentProcessTarget === undefined ? {} : { currentProcessTarget }),
    },
  };
}

/**
 * Quiesce only old channel processes and supervisor programs proven to belong to the source Bot.
 * The caller holds its per-Bot process lease through this call and lock archival.
 */
export async function quiesceLegacyChannels(
  input: LegacyTakeoverInput,
  dependencies: LegacyTakeoverDependencies,
): Promise<LegacyTakeoverResult> {
  if (
    typeof input !== "object"
    || input === null
    || typeof input.currentProcess !== "object"
    || input.currentProcess === null
    || (input.mode !== "upgrade" && input.mode !== "restart")
    || !Number.isSafeInteger(input.currentProcess.pid)
    || input.currentProcess.pid < 2
    || input.currentProcess.pid !== process.pid
    || typeof input.statePath !== "string"
    || input.statePath.length === 0
    || typeof input.checkoutRoot !== "string"
    || input.checkoutRoot.length === 0
    || !Array.isArray(input.lockPaths)
    || (
      input.registrationFingerprint !== undefined
      && (typeof input.registrationFingerprint !== "string" || !/^[\da-f]{64}$/iu.test(input.registrationFingerprint))
    )
  ) {
    return refused("invalid-request", "旧 channel 接管请求缺少授权模式、source state 或 checkout");
  }

  let sourceIdentity: SourceStateIdentity;
  try {
    sourceIdentity = await readSourceIdentity(input.statePath);
  } catch (error) {
    return refused("source-identity-unverified", "无法从 source state 核实目标 Bot 身份", {
      statePath: input.statePath,
      error: error instanceof Error ? error.message : String(error),
    });
  }
  const botUid = sourceIdentity.botUid;
  if (input.botUid !== undefined && input.botUid !== botUid) {
    return refused("source-identity-unverified", "调用方候选 UID 与 source state 的 Bot 身份不一致", {
      candidateBotUid: input.botUid,
      sourceBotUid: botUid,
    });
  }

  const snapshots: LegacyLockSnapshot[] = [];
  const seenPaths = new Set<string>();
  try {
    for (const path of input.lockPaths) {
      if (typeof path !== "string" || path.length === 0) {
        return refused("invalid-request", "旧锁路径必须是非空字符串");
      }
      if (seenPaths.has(path)) continue;
      seenPaths.add(path);
      const snapshot = await readVerifiedLock(path, botUid);
      if (snapshot !== undefined) snapshots.push(snapshot);
    }
  } catch (error) {
    return refused("lock-evidence-unverified", "旧锁无法安全读取或身份格式未知", {
      lockPaths: [...seenPaths],
      error: error instanceof Error ? error.message : String(error),
    });
  }

  const ownerPid = snapshots[0]?.owner.pid;
  if (snapshots.some((snapshot) => snapshot.owner.pid !== ownerPid)) {
    return refused("legacy-owner-mismatch", "目标旧锁指向多个不同进程，拒绝选择或停止任何一个", {
      owners: snapshots.map(({ path, owner }) => ({ path, pid: owner.pid })),
    });
  }
  if (ownerPid === input.currentProcess.pid) {
    return refused("current-process-is-owner", "旧锁 owner 是本次启动进程，拒绝停止当前版本", { ownerPid });
  }

  const processes = dependencies.processes ?? defaultProcesses;
  let ownerBefore: ProcessQueryResult | undefined;
  if (ownerPid !== undefined) {
    let ownerState: ProcessQueryResult;
    try {
      ownerState = await processes.inspect(ownerPid);
    } catch (error) {
      return refused("process-state-unknown", "无法核实旧 channel owner 进程身份", {
        ownerPid,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    if (ownerState.kind === "unknown") {
      return refused("process-state-unknown", "旧 channel owner PID 状态未知，拒绝停止或接管", { ownerPid });
    }
    ownerBefore = ownerState;
  }

  const lockEvidence = snapshots.map(({ path, dev, ino }) => ({ path, dev, ino }));
  const beforeOutcome = await inspectLegacyContenders(
    input,
    botUid,
    ownerPid,
    lockEvidence,
    dependencies,
    processes,
  );
  if (!beforeOutcome.ok) return beforeOutcome.failure;
  const before = beforeOutcome.snapshot;

  if (ownerPid !== undefined && ownerBefore?.kind === "present") {
    const observedOwner = before.activeProcesses.get(ownerPid);
    if (observedOwner === undefined) {
      return refused("legacy-contenders-unverified", "live lock owner 未出现在完整的目标 Bot contender 集合中", {
        ownerPid,
      });
    }
    if (observedOwner.snapshot.identity !== ownerBefore.snapshot.identity) {
      return refused("process-state-unknown", "旧 owner PID 在扫描期间被复用为另一个进程实例", {
        ownerPid,
        initialIdentity: ownerBefore.snapshot.identity,
        scannedIdentity: observedOwner.snapshot.identity,
      });
    }
  }
  if (ownerPid !== undefined && ownerBefore?.kind === "absent" && before.activeProcesses.has(ownerPid)) {
    return refused("owner-still-alive", "旧 owner 在初始核验后变为活动进程，拒绝接管", { ownerPid });
  }

  const currentTarget = before.currentProcessTarget;
  const targetsToStop: SupervisorTarget[] = [];
  for (const target of before.targets) {
    if (sameTarget(input.currentProcess.supervisorTarget, target)) {
      if (!sameTarget(currentTarget, target)) {
        return refused("current-supervisor-target", "本次启动监督目标无法证明正在运行当前新进程", {
          program: target.program,
        });
      }
      continue;
    }
    const info = before.programInfo.get(target.program);
    if (info === undefined) {
      return refused("supervisor-unavailable", "目标 Bot 监督程序缺少停止前状态", {
        program: target.program,
      });
    }
    if (info.pid === input.currentProcess.pid) {
      return refused("current-supervisor-target", "拒绝停止正在运行本次新进程的监督程序", {
        program: target.program,
        currentPid: input.currentProcess.pid,
      });
    }
    targetsToStop.push(target);
  }

  for (const target of targetsToStop) {
    const expectedInfo = before.programInfo.get(target.program);
    if (expectedInfo === undefined) {
      return refused("supervisor-unavailable", "目标 Bot 监督程序缺少停止前状态", {
        program: target.program,
      });
    }
    let currentInfo: SupervisorInfo;
    try {
      currentInfo = await dependencies.supervisor.info(target.program);
    } catch (error) {
      return refused("supervisor-unavailable", "停止前无法重新核验目标监督程序", {
        program: target.program,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    if (currentInfo.state.trim().toLowerCase() === "unknown") {
      return refused("supervisor-unavailable", "停止前目标监督程序状态变为未知", {
        program: target.program,
      });
    }
    if (currentInfo.pid === input.currentProcess.pid) {
      return refused("current-supervisor-target", "目标监督程序已切换到本次新进程，拒绝停止", {
        program: target.program,
        currentPid: input.currentProcess.pid,
      });
    }
    if (currentInfo.pid !== expectedInfo.pid) {
      return refused("supervisor-target-unmatched", "监督程序 PID 在核验后发生变化，拒绝停止新进程", {
        program: target.program,
        expectedPid: expectedInfo.pid,
        actualPid: currentInfo.pid,
        state: currentInfo.state,
      });
    }
    if (!isStopped(currentInfo) && currentInfo.pid === undefined) {
      return refused("supervisor-unavailable", "活动监督程序未提供可核验 PID", {
        program: target.program,
        state: currentInfo.state,
      });
    }
    if (currentInfo.pid !== undefined) {
      const previouslyObserved = before.activeProcesses.get(currentInfo.pid);
      let processState: ProcessQueryResult;
      try {
        processState = await processes.inspect(currentInfo.pid);
      } catch (error) {
        return refused("process-state-unknown", "停止前无法重新核验监督程序 PID identity", {
          program: target.program,
          pid: currentInfo.pid,
          error: error instanceof Error ? error.message : String(error),
        });
      }
      if (processState.kind === "unknown") {
        return refused("process-state-unknown", "停止前监督程序 PID 状态未知", {
          program: target.program,
          pid: currentInfo.pid,
        });
      }
      if (
        previouslyObserved !== undefined
        && (processState.kind !== "present" || processState.snapshot.identity !== previouslyObserved.snapshot.identity)
      ) {
        return refused("process-state-unknown", "监督程序旧 PID identity 在停止前发生变化", {
          program: target.program,
          pid: currentInfo.pid,
          expectedIdentity: previouslyObserved.snapshot.identity,
          actualIdentity: processState.kind === "present" ? processState.snapshot.identity : undefined,
        });
      }
      if (previouslyObserved === undefined && !isStopped(currentInfo)) {
        return refused("legacy-contenders-unverified", "活动监督程序 PID 未被 contender 扫描证明", {
          program: target.program,
          pid: currentInfo.pid,
        });
      }
    }
    try {
      await dependencies.supervisor.stop(target);
    } catch (error) {
      return refused("supervisor-stop-failed", "无法停止目标 Bot 的旧 channel 监督程序", {
        program: target.program,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  for (const [pid, processBefore] of before.activeProcesses) {
    const target = before.targetByPid.get(pid);
    if (target === undefined) {
      if (!before.unmanagedPids.includes(pid)) {
        return refused("legacy-contenders-unverified", "旧 channel PID 缺少完整扫描身份，拒绝信号", { pid });
      }
      let signaled: boolean;
      try {
        signaled = await processes.terminate(pid, processBefore.snapshot.identity);
      } catch (error) {
        return refused("process-termination-failed", "无法向已验证的未托管旧 channel 发送 SIGTERM", {
          pid,
          identity: processBefore.snapshot.identity,
          error: error instanceof Error ? error.message : String(error),
        });
      }
      if (!signaled) {
        return refused("process-termination-failed", "SIGTERM 前 PID identity 已变化或信号发送失败", {
          pid,
          identity: processBefore.snapshot.identity,
        });
      }
    } else if (sameTarget(target, currentTarget)) {
      return refused("current-supervisor-target", "旧 channel PID 与本次新版本监督目标重合，拒绝停止", {
        pid,
        program: target.program,
      });
    }

    let exited: boolean;
    try {
      exited = await processes.waitForExit(pid, processBefore.snapshot.identity, PROCESS_EXIT_TIMEOUT_MS);
    } catch (error) {
      return refused("process-state-unknown", "等待旧 channel 退出时无法核实进程身份", {
        pid,
        program: target?.program,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    if (!exited) {
      return refused("legacy-contender-active", "已请求停止，但旧 channel contender 尚未确认退出", {
        pid,
        identity: processBefore.snapshot.identity,
        program: target?.program,
        stopMethod: target === undefined ? "SIGTERM" : "supervisor",
      });
    }
  }

  if (ownerPid !== undefined && ownerBefore?.kind === "absent") {
    let ownerAfter: ProcessQueryResult;
    try {
      ownerAfter = await processes.inspect(ownerPid);
    } catch (error) {
      return refused("process-state-unknown", "无法再次确认旧 owner PID 状态", {
        ownerPid,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    if (ownerAfter.kind !== "absent") {
      return refused("owner-still-alive", "旧 owner PID 在接管期间变为活动或状态未知", {
        ownerPid,
        state: ownerAfter.kind,
        identity: ownerAfter.kind === "present" ? ownerAfter.snapshot.identity : undefined,
      });
    }
  }

  try {
    for (const target of before.targets) {
      const info = await dependencies.supervisor.info(target.program);
      if (sameTarget(target, currentTarget)) {
        if (
          info.pid !== input.currentProcess.pid
          || isStopped(info)
          || info.state.trim().toLowerCase() === "unknown"
        ) {
          return refused("supervisor-still-active", "当前新版本监督目标未能在停止后核验为原进程", {
            program: target.program,
            pid: info.pid,
            state: info.state,
          });
        }
        continue;
      }
      const beforeTargetInfo = before.programInfo.get(target.program);
      const oldPids = new Set<number>();
      if (beforeTargetInfo?.pid !== undefined) oldPids.add(beforeTargetInfo.pid);
      for (const [pid, mappedTarget] of before.targetByPid) {
        if (sameTarget(mappedTarget, target)) oldPids.add(pid);
      }
      if (
        !isStopped(info)
        || (info.pid !== undefined && !oldPids.has(info.pid))
        || info.state.trim().toLowerCase() === "unknown"
      ) {
        return refused("supervisor-still-active", "目标 Bot 的旧监督程序未确认停止或切换到了未知 PID", {
          program: target.program,
          pid: info.pid,
          state: info.state,
        });
      }
    }
  } catch (error) {
    return refused("supervisor-still-active", "最终无法确认目标监督程序状态", {
      error: error instanceof Error ? error.message : String(error),
    });
  }

  const afterOutcome = await inspectLegacyContenders(
    input,
    botUid,
    ownerPid,
    lockEvidence,
    dependencies,
    processes,
  );
  if (!afterOutcome.ok) return afterOutcome.failure;
  const after = afterOutcome.snapshot;
  const beforeTargetNames = new Set(before.targets.map(({ program }) => program));
  const afterTargetNames = new Set(after.targets.map(({ program }) => program));
  if (
    beforeTargetNames.size !== afterTargetNames.size
    || [...beforeTargetNames].some((program) => !afterTargetNames.has(program))
  ) {
    return refused("legacy-contenders-unverified", "停止期间目标 Bot 的监督程序映射发生变化", {
      before: [...beforeTargetNames],
      after: [...afterTargetNames],
    });
  }
  if (after.activeProcesses.size > 0) {
    return refused("legacy-contender-active", "最终扫描仍发现目标 Bot 的旧 channel contender 活动", {
      pids: [...after.activeProcesses.keys()],
    });
  }
  if (ownerPid !== undefined && after.activeProcesses.has(ownerPid)) {
    return refused("owner-still-alive", "最终扫描仍发现旧锁 owner 活动", { ownerPid });
  }
  for (const target of after.targets) {
    if (sameTarget(target, after.currentProcessTarget)) continue;
    const info = after.programInfo.get(target.program);
    if (info === undefined || !isStopped(info)) {
      return refused("supervisor-still-active", "最终扫描未确认目标 Bot 的旧监督源已停止", {
        program: target.program,
        pid: info?.pid,
        state: info?.state,
      });
    }
  }

  let stateAfter: SourceStateIdentity;
  try {
    stateAfter = await readSourceIdentity(input.statePath);
  } catch (error) {
    return refused("source-state-changed", "接管期间无法再次核实 source state 身份", {
      statePath: input.statePath,
      error: error instanceof Error ? error.message : String(error),
    });
  }
  if (
    stateAfter.botUid !== sourceIdentity.botUid
    || stateAfter.dev !== sourceIdentity.dev
    || stateAfter.ino !== sourceIdentity.ino
  ) {
    return refused("source-state-changed", "接管期间 source state 身份发生变化", {
      statePath: input.statePath,
      expectedBotUid: sourceIdentity.botUid,
      actualBotUid: stateAfter.botUid,
    });
  }

  try {
    for (const snapshot of snapshots) {
      const current = await readLockSnapshot(snapshot.path);
      if (current === undefined) continue;
      if (current.dev !== snapshot.dev || current.ino !== snapshot.ino || current.text !== snapshot.text) {
        return refused("lock-changed", "旧 channel 停止期间目标锁已被替换或变化，拒绝接管", {
          path: snapshot.path,
          expectedDev: snapshot.dev,
          expectedIno: snapshot.ino,
          actualDev: current.dev,
          actualIno: current.ino,
        });
      }
    }
  } catch (error) {
    return refused("lock-changed", "旧 channel 停止后无法再次核实目标锁身份", {
      error: error instanceof Error ? error.message : String(error),
    });
  }

  const stoppedSupervisorTargets = targetsToStop;
  const supervisorDisposition = stoppedSupervisorTargets.length > 0
    ? "stopped"
    : currentTarget !== undefined
      ? "current-process"
      : "none";
  return {
    ok: true,
    verified: true,
    botUid,
    ...(ownerPid === undefined ? {} : { ownerPid }),
    ...(ownerBefore?.kind === "present" ? { ownerProcessIdentity: ownerBefore.snapshot.identity } : {}),
    ...(before.targets.length === 1 ? { supervisorTarget: before.targets[0] } : {}),
    supervisorTargets: before.targets,
    stoppedSupervisorTargets,
    supervisorDisposition,
    legacyPids: [...before.activeProcesses.keys()],
    lockPaths: lockEvidence,
  };
}

