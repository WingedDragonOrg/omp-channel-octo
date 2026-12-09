import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import { lstat, readdir, realpath } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import type { ChatTarget, ChannelTransport, ThreadSummary, WorktreePort, WorkerProcess } from "../contracts.ts";
import type { LoopTaskKey } from "../loop/types.ts";
import type { LoopThreadBindings } from "../loop/thread-bindings.ts";
import type { ChannelStore } from "../store/index.ts";
import type {
  LoopThreadReconciliationProcessEvidence,
  LoopThreadReconciliationRecord,
} from "../store/store-loop.ts";
import type {
  TaskRecord,
  ThreadWorkspaceCleanupRecord,
  ThreadWorkspaceIntentRecord,
  ThreadWorkspaceProjectRecord,
  ThreadWorkspaceRecord,
} from "../store/store-records.ts";
import type { DestructiveResourceLease } from "../tasks/task-scheduler.ts";
import { safeDisplayText } from "../cards/execution-text.ts";
import { OctoError } from "../octo/error.ts";
import { cleanupOwnedThreadWorkspace, threadWorkspaceCleanupPaths } from "./thread-workspace-cleanup.ts";
import { threadChannelId, threadParentGroupId, threadShortId } from "./thread-target.ts";
import {
  LOOP_THREAD_RECONCILIATION_APPROVE_LABEL,
  LOOP_THREAD_RECONCILIATION_REJECT_LABEL,
} from "../store/store-loop.ts";

const MAX_APPROVAL_QUESTION_CHARS = 12_000;
const MAX_ERROR_CHARS = 300;
const EXEC_TIMEOUT_MS = 8_000;
const PROCESS_EVIDENCE_TERMINAL = new Set(["exited", "not-spawned"]);

export interface LoopThreadCreationReconciliationHost {
  readonly botUid: string;
  readonly loop: Pick<LoopThreadBindings, "resolveTask">;
  readonly transport: Pick<ChannelTransport, "getThread" | "deleteThread">;
  readonly worktrees: WorktreePort | undefined;
  readonly store: Pick<ChannelStore,
    | "getOwnerId"
    | "getBinding"
    | "getLoopBinding"
    | "getLoopTaskRoute"
    | "getLoopThreadCreation"
    | "listLoopThreadCreationAttempts"
    | "listLoopThreadTasks"
    | "listLoopThreadReconciliations"
    | "getLoopThreadReconciliation"
    | "isLoopThreadReconciliationActive"
    | "createLoopThreadReconciliation"
    | "attachLoopThreadReconciliationQuestion"
    | "authorizeLoopThreadReconciliation"
    | "claimLoopThreadReconciliation"
    | "recordLoopThreadReconciliationCleanupId"
    | "markLoopThreadReconciliationRemoteDeleteIntent"
    | "confirmLoopThreadReconciliationRemoteDeleted"
    | "markLoopThreadReconciliationRemoteDeleteUnknown"
    | "recordLoopThreadReconciliationCleanupState"
    | "recordLoopThreadReconciliationProcess"
    | "blockLoopThreadReconciliation"
    | "markLoopThreadReconciliationUnknown"
    | "settleLoopThreadReconciliation"
    | "getThreadWorkspace"
    | "listThreadWorkspaceIntents"
    | "listThreadWorkspaceCleanups"
    | "saveThreadWorkspace"
    | "reserveThreadWorkspaceCleanup"
    | "getThreadWorkspaceCleanup"
    | "markThreadWorkspaceCleanupDeleted"
    | "markThreadWorkspaceCleanupUnknown"
    | "finishThreadWorkspaceCleanup"
    | "releaseThreadWorkspaceCleanup"
    | "listTaskQuestions"
  >;
  tryAcquireDestructiveResources(
    cwds: readonly string[],
    task: TaskRecord,
  ): Promise<DestructiveResourceLease | undefined>;
  askQuestions(
    task: TaskRecord,
    target: ChatTarget,
    args: Record<string, unknown>,
    signal: AbortSignal,
    toolCallId?: string,
  ): Promise<string>;
}

export type LoopThreadCreationReconciliationRequest =
  | { readonly mode: "verify"; readonly taskId: string; readonly operationId?: string }
  | { readonly mode: "preview"; readonly taskId: string; readonly operationId: string; readonly toolCallId?: string }
  | { readonly mode: "execute"; readonly planId: string };

interface ReconciliationPlan {
  readonly version: 1;
  readonly key: LoopTaskKey;
  readonly operationId: string;
  readonly threadChannelId: string;
  readonly creationBindingVersion: number;
  readonly creationRouteVersion: number;
  readonly bindingVersion: number;
  readonly routeVersion: number;
  readonly routeThreadChannelId: string | null;
  readonly thread: Readonly<Record<string, unknown>> | null;
  readonly remoteProof: Readonly<Record<string, unknown>> | null;
  readonly workspace: ThreadWorkspaceRecord;
  readonly intent: ThreadWorkspaceIntentRecord;
  readonly childBinding: unknown;
  readonly resources: readonly Readonly<Record<string, unknown>>[];
  readonly lockPaths: readonly string[];
  readonly cleanupId: string | null;
}

type LocalAssessment =
  | { readonly ok: true; readonly resources: readonly Readonly<Record<string, unknown>>[]; readonly lockPaths: readonly string[] }
  | { readonly ok: false; readonly reason: string };

type Assessment =
  | { readonly ok: true; readonly plan: ReconciliationPlan; readonly planJson: string; readonly planHash: string }
  | { readonly ok: false; readonly reason: string };

function boundedError(error: unknown): string {
  const text = (error instanceof Error ? error.message : String(error)).replace(/\s+/gu, " ").trim();
  return (text.length === 0 ? "unknown error" : text).slice(0, MAX_ERROR_CHARS);
}

function stableJson(value: unknown): string {
  if (value === undefined || value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (Array.isArray(value)) return `[${value.map(stableJson).join(",")}]`;
  const record = value as Record<string, unknown>;
  const entries = Object.keys(record).filter((key) => record[key] !== undefined).sort();
  return `{${entries.map((key) => `${JSON.stringify(key)}:${stableJson(record[key])}`).join(",")}}`;
}

function sha256(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

function planIdFor(
  botUid: string,
  taskId: string,
  key: LoopTaskKey,
  operationId: string,
  toolCallId: string | undefined,
): string {
  const identity = JSON.stringify([botUid, taskId, key.groupId, key.workspaceId, key.taskId, operationId, toolCallId ?? null]);
  return `loop-reconcile:${sha256(identity)}`;
}

function cleanupIdFor(botUid: string, id: string, targetId: string): string {
  return `loop-reconcile-cleanup:${sha256(JSON.stringify([botUid, id, targetId]))}`;
}

function sameJson(left: unknown, right: unknown): boolean {
  return stableJson(left) === stableJson(right);
}

function isWorkspaceEmpty(workspace: ThreadWorkspaceRecord): boolean {
  return workspace.entryPath === null
    && (workspace.workspaceRoot ?? null) === null
    && workspace.projects.every((project) => !project.created
      && project.path === null
      && project.branch === null
      && project.removal === undefined
      && project.accessPath == null
      && project.accessTarget == null
      && project.priorWorkspaceRoot === undefined);
}

function processEvidenceProblem(project: ThreadWorkspaceProjectRecord): string | null {
  const process = project.createProcess;
  if (process === undefined) return `${project.name}: 缺少持久化的创建进程身份，旧记录不能推定安全`;
  if (!PROCESS_EVIDENCE_TERMINAL.has(process.state)) return `${project.name}: 创建进程状态 ${process.state} 尚未确认终止`;
  if (!isAbsolute(process.cwd) || resolve(process.cwd) !== process.cwd || process.cwd !== project.repo) {
    return `${project.name}: 创建进程 cwd 与持久化 repo 不一致`;
  }
  if (process.state === "exited") {
    const identity = process.identity;
    if (identity === null || !Number.isSafeInteger(identity.pid) || identity.pid <= 0
      || !Number.isSafeInteger(identity.pgid) || identity.pgid <= 0
      || identity.identity.length === 0 || identity.cwd !== project.repo) {
      return `${project.name}: exited 记录缺少精确的子进程身份`;
    }
  } else if (process.identity !== null) {
    return `${project.name}: not-spawned 记录带有不一致的进程身份`;
  }
  return null;
}

function execGit(cwd: string, args: readonly string[]): Promise<string> {
  const { promise, resolve, reject } = Promise.withResolvers<string>();
  execFile("git", ["-C", cwd, ...args], {
    encoding: "utf8",
    timeout: EXEC_TIMEOUT_MS,
    maxBuffer: 1024 * 1024,
  }, (error, stdout, stderr) => {
    if (error) {
      reject(new Error(`git ${args.join(" ")}: ${(stderr || error.message).trim().slice(0, MAX_ERROR_CHARS)}`));
      return;
    }
    resolve(stdout.trim());
  });
  return promise;
}

async function canonicalDirectory(path: string): Promise<string> {
  if (!isAbsolute(path) || resolve(path) !== path) throw new Error("路径不是规范绝对路径");
  return realpath(path);
}

async function readGitCommonDir(cwd: string): Promise<string> {
  const value = await execGit(cwd, ["rev-parse", "--git-common-dir"]);
  return realpath(isAbsolute(value) ? value : resolve(cwd, value));
}

function parseWorktrees(value: string): Array<{ path: string; branch: string | null }> {
  const result: Array<{ path: string; branch: string | null }> = [];
  for (const block of value.split(/\n\n+/u)) {
    if (block.trim().length === 0) continue;
    let path: string | null = null;
    let branch: string | null = null;
    for (const line of block.split("\n")) {
      if (line.startsWith("worktree ")) path = line.slice("worktree ".length);
      else if (line.startsWith("branch refs/heads/")) branch = line.slice("branch refs/heads/".length);
    }
    if (path !== null) result.push({ path, branch });
  }
  return result;
}

async function inspectCreatedWorktree(project: ThreadWorkspaceProjectRecord): Promise<Readonly<Record<string, unknown>>> {
  if (project.path === null || project.branch === null) throw new Error(`${project.name}: owned worktree path or branch is unknown`);
  const repo = await canonicalDirectory(project.repo);
  const path = await canonicalDirectory(project.path);
  const repoRoot = await realpath(await execGit(repo, ["rev-parse", "--show-toplevel"]));
  const worktreeRoot = await realpath(await execGit(path, ["rev-parse", "--show-toplevel"]));
  if (repoRoot !== repo || worktreeRoot !== path) throw new Error(`${project.name}: Git repository or worktree root differs from recorded ownership`);
  if (await readGitCommonDir(repo) !== await readGitCommonDir(path)) {
    throw new Error(`${project.name}: worktree does not belong to the recorded repository`);
  }
  const branch = await execGit(path, ["branch", "--show-current"]);
  if (branch !== project.branch) throw new Error(`${project.name}: checked-out branch differs from recorded ownership`);
  const head = await execGit(path, ["rev-parse", "HEAD"]);
  const status = await execGit(path, ["status", "--porcelain=v1", "--untracked-files=all"]);
  if (status.length > 0) throw new Error(`${project.name}: worktree is dirty; changes are retained`);
  const registered = parseWorktrees(await execGit(repo, ["worktree", "list", "--porcelain"]));
  const exact = registered.filter((entry) => resolve(entry.path) === path && entry.branch === `refs/heads/${project.branch}`);
  if (exact.length !== 1) throw new Error(`${project.name}: exact worktree registration could not be proven`);
  return {
    kind: "worktree",
    project: project.name,
    repo: project.repo,
    repoRoot,
    path: project.path,
    canonicalPath: path,
    branch: project.branch,
    branchWillBeKept: true,
    head,
    status: "clean",
    process: project.createProcess,
  };
}

async function inspectOwnedDirectory(path: string, kind: string): Promise<Readonly<Record<string, unknown>>> {
  if (!isAbsolute(path) || resolve(path) !== path) throw new Error(`${kind}: 记录的路径不是规范绝对路径`);
  try {
    const details = await lstat(path);
    if (details.isSymbolicLink() || !details.isDirectory()) throw new Error(`${kind}: 目录已被替换或类型不符`);
    const canonical = await realpath(path);
    if (canonical !== path) throw new Error(`${kind}: 路径实际指向不同位置`);
    const entries = await readdir(path, { withFileTypes: true });
    const fingerprint = sha256(stableJson(entries.map((entry) => [entry.name, entry.isDirectory(), entry.isSymbolicLink(), entry.isFile()]).sort((a, b) => String(a[0]).localeCompare(String(b[0])))));
    return { kind, path, exists: true, empty: entries.length === 0, entryCount: entries.length, entriesHash: fingerprint };
  } catch (error) {
    if (error instanceof Error && "code" in error && (error as NodeJS.ErrnoException).code === "ENOENT") {
      return { kind, path, exists: false };
    }
    throw error;
  }
}

async function inspectOwnedSymlink(path: string, expectedTarget: string): Promise<Readonly<Record<string, unknown>>> {
  if (!isAbsolute(path) || resolve(path) !== path || !isAbsolute(expectedTarget) || resolve(expectedTarget) !== expectedTarget) {
    throw new Error("共享项目入口记录不是规范绝对路径");
  }
  let details;
  try {
    details = await lstat(path);
  } catch (error) {
    if (error instanceof Error && "code" in error && (error as NodeJS.ErrnoException).code === "ENOENT") {
      return { kind: "project-link", path, target: expectedTarget, exists: false };
    }
    throw error;
  }
  if (!details.isSymbolicLink()) throw new Error("共享项目入口不是已记录的符号链接");
  const target = await realpath(path);
  const canonicalExpected = await realpath(expectedTarget);
  if (target !== canonicalExpected) throw new Error("共享项目入口指向的目标已改变");
  return { kind: "project-link", path, target: expectedTarget, exists: true };
}

async function inspectLocalOwnership(
  ownership: ThreadWorkspaceRecord,
  cleanupProof: ThreadWorkspaceCleanupRecord | null,
): Promise<LocalAssessment> {
  if (ownership.status === "preparing") return { ok: false, reason: "工作区所有权仍在准备中" };
  if (ownership.projects.length === 0) return { ok: false, reason: "没有可核实的项目所有权记录" };
  const names = ownership.projects.map((project) => project.name);
  if (new Set(names).size !== names.length || names.some((name) => name.length === 0)) {
    return { ok: false, reason: "项目所有权名称重复或缺失" };
  }
  const alreadySettled = cleanupProof?.phase === "settled";
  if (alreadySettled && !isWorkspaceEmpty(ownership)) {
    return { ok: false, reason: "清理 tombstone 显示 settled，但当前工作区所有权仍含资源" };
  }
  const hasPriorDelete = cleanupProof !== null && (cleanupProof.phase === "cleaning" || cleanupProof.phase === "settled");
  const resources: Array<Readonly<Record<string, unknown>>> = [];
  const lockPaths = threadWorkspaceCleanupPaths(ownership, false);
  for (const project of ownership.projects) {
    const processProblem = processEvidenceProblem(project);
    if (processProblem !== null) return { ok: false, reason: processProblem };
    const process = project.createProcess!;
    if (project.created) {
      if (process.state !== "exited" || project.path === null || project.branch === null) {
        return { ok: false, reason: `${project.name}: 所有权与创建进程状态不能证明 worktree 可以清理` };
      }
      if (alreadySettled) return { ok: false, reason: `${project.name}: settled workspace 不应仍声明 worktree` };
      if (!lockPaths.includes(project.path)) return { ok: false, reason: `${project.name}: worktree 路径不在持久化清理范围内` };
      try {
        resources.push(await inspectCreatedWorktree(project));
      } catch (error) {
        return { ok: false, reason: boundedError(error) };
      }
    } else if (project.path !== null || project.branch !== null) {
      return { ok: false, reason: `${project.name}: 未声明 created 的项目仍记录 path/branch，归属不确定` };
    } else if (process.state === "exited" && !hasPriorDelete) {
      return { ok: false, reason: `${project.name}: 创建进程已退出但没有 worktree 所有权或清理 tombstone` };
    }
    if (project.accessPath != null) {
      if (project.accessTarget == null) return { ok: false, reason: `${project.name}: 共享入口缺少精确目标` };
      try {
        resources.push(await inspectOwnedSymlink(project.accessPath, project.accessTarget));
      } catch (error) {
        return { ok: false, reason: boundedError(error) };
      }
    } else if (project.accessTarget != null) {
      return { ok: false, reason: `${project.name}: 共享入口目标存在但入口路径缺失` };
    }
  }
  const projectPaths = new Set(ownership.projects.filter((project) => project.created && project.path !== null).map((project) => project.path!));
  const symlinkPaths = new Set(ownership.projects.map((project) => project.accessPath).filter((path): path is string => path != null));
  const directoryPaths = new Map<string, string>();
  for (const project of ownership.projects) {
    if (project.priorWorkspaceRoot !== undefined) directoryPaths.set(project.priorWorkspaceRoot, "prior-task-directory");
  }
  if (ownership.entryPath !== null) directoryPaths.set(ownership.entryPath, "shared-entry-directory");
  if ((ownership.workspaceRoot ?? null) !== null) directoryPaths.set(ownership.workspaceRoot!, "workspace-root");
  for (const [path, kind] of directoryPaths) {
    if (projectPaths.has(path) || symlinkPaths.has(path)) return { ok: false, reason: `同一路径被多种所有权类型声明：${path}` };
    try {
      resources.push(await inspectOwnedDirectory(path, kind));
    } catch (error) {
      return { ok: false, reason: boundedError(error) };
    }
  }
  return { ok: true, resources, lockPaths };
}

function exactIntent(
  intents: readonly ThreadWorkspaceIntentRecord[],
  groupId: string,
  channelId: string,
): ThreadWorkspaceIntentRecord | null {
  const matches = intents.filter((intent) =>
    intent.groupId === groupId
    && intent.channelIds.length === 1
    && intent.channelIds[0] === channelId,
  );
  if (matches.length !== 1) return null;
  const intent = matches[0]!;
  return intent.status === "complete" || intent.status === "failed" ? intent : null;
}

async function buildAssessment(
  host: LoopThreadCreationReconciliationHost,
  key: LoopTaskKey,
  operationId: string,
  signal: AbortSignal,
  allowedActivePlanId?: string,
): Promise<Assessment> {
  const binding = host.store.getLoopBinding(key.botUid, key.groupId);
  if (binding === null || binding.workspaceId !== key.workspaceId) return { ok: false, reason: "Loop workspace binding 与 task 不匹配" };
  const creation = host.store.getLoopThreadCreation(key);
  if (creation === null || creation.operationId !== operationId) return { ok: false, reason: "指定 operation 不是当前持久创建记录" };
  if (creation.state !== "allocated" || creation.threadChannelId === null) {
    return { ok: false, reason: `当前 operation 状态为 ${creation.state}，只允许核实 allocated 且带有精确 channel id 的记录` };
  }
  const channelId = creation.threadChannelId;
  if (threadParentGroupId(channelId) !== key.groupId || threadChannelId(key.groupId, threadShortId(channelId) ?? "") !== channelId) {
    return { ok: false, reason: "持久 thread channel id 与当前群不匹配" };
  }
  const route = host.store.getLoopTaskRoute(key);
  if (route?.threadChannelId === channelId) return { ok: false, reason: "当前 Loop route 已引用该 thread，拒绝删除" };
  if (host.store.listLoopThreadTasks(key.botUid, key.groupId, channelId).length > 0) {
    return { ok: false, reason: "至少一个 Loop task route 已引用该 thread，拒绝删除" };
  }
  const anotherActivePlan = allowedActivePlanId === undefined
    ? host.store.isLoopThreadReconciliationActive(key)
    : host.store.listLoopThreadReconciliations(key).some((record) =>
        record.id !== allowedActivePlanId && (record.state === "executing" || record.state === "unknown")
      );
  if (anotherActivePlan) return { ok: false, reason: "该 task 已有执行中或结果未知的清理租约" };
  const target: ChatTarget = { channelType: 5, channelId };
  const workspace = host.store.getThreadWorkspace(key.botUid, target);
  if (workspace === null || workspace.channelId !== channelId || workspace.botUid !== key.botUid) {
    return { ok: false, reason: "没有该 thread 的持久化 workspace ownership，不能推测本地资源" };
  }
  const intent = exactIntent(host.store.listThreadWorkspaceIntents(key.botUid, key.groupId), key.groupId, channelId);
  if (intent === null || (intent.kind !== "workspace" && intent.kind !== "thread-create")) {
    return { ok: false, reason: "没有唯一、已完成且精确指向该 thread 的创建 intent" };
  }
  const childBinding = host.store.getBinding(key.botUid, target);
  const matchingCleanups = host.store.listThreadWorkspaceCleanups(key.botUid)
    .filter((cleanup) => cleanup.channelType === 5 && cleanup.channelId === channelId);
  if (matchingCleanups.length > 1) return { ok: false, reason: "同一 thread 有多条清理记录，远端删除证据有歧义" };
  const cleanupProof = matchingCleanups[0] ?? null;
  let thread: ThreadSummary | null = null;
  let remoteProof: Readonly<Record<string, unknown>> | null = null;
  let cleanupId: string | null = null;
  if (cleanupProof !== null) {
    if (cleanupProof.remoteOutcome !== "deleted") {
      return {
        ok: false,
        reason: `既有清理记录 remoteOutcome=${cleanupProof.remoteOutcome}，没有同一次 DELETE 成功证据；不重放删除或本地清理。`,
      };
    }
    if (cleanupProof.localOutcome === "unknown" || cleanupProof.phase === "unknown") {
      return {
        ok: false,
        reason: "远端删除已确认；本地清理结果未知，保留原资源且不续跑清理。",
      };
    }
    if (cleanupProof.phase === "reserved") {
      return { ok: false, reason: "远端删除证据与 reserved 阶段冲突；不重放删除或本地清理。" };
    }
    if (cleanupProof.phase !== "cleaning" && cleanupProof.phase !== "settled") {
      return { ok: false, reason: `未知清理阶段 ${cleanupProof.phase}` };
    }
    if (!sameJson(cleanupProof.ownership, workspace) || !sameJson(cleanupProof.binding, childBinding)) {
      return { ok: false, reason: "已确认删除的 tombstone ownership/binding 与当前记录不一致" };
    }
    cleanupId = cleanupProof.id;
    remoteProof = {
      kind: "persisted-delete-confirmation",
      cleanupId,
      phase: cleanupProof.phase,
      localOutcome: cleanupProof.localOutcome,
    };
  } else {
    const shortId = threadShortId(channelId);
    if (shortId === null) return { ok: false, reason: "thread short id 无法从持久 channel id 精确解析" };
    try {
      thread = await host.transport.getThread(key.groupId, shortId, signal);
    } catch (error) {
      return { ok: false, reason: `精确读取远端 thread 失败；没有删除证据：${boundedError(error)}` };
    }
    if (thread.channelId !== channelId || thread.groupId !== key.groupId || thread.shortId !== shortId) {
      return { ok: false, reason: "远端 thread 响应身份与持久 channel id 不匹配" };
    }
    remoteProof = { kind: "exact-thread-read", channelId: thread.channelId, groupId: thread.groupId, shortId: thread.shortId };
  }
  const local = await inspectLocalOwnership(workspace, cleanupProof);
  if (!local.ok) return local;
  const ownerId = host.store.getOwnerId(host.botUid);
  if (ownerId === null || ownerId.length === 0) return { ok: false, reason: "Bot 没有持久化的 owner 身份，不能进行删除授权" };
  const plan: ReconciliationPlan = {
    version: 1,
    key,
    operationId: creation.operationId,
    threadChannelId: channelId,
    creationBindingVersion: creation.bindingVersion,
    creationRouteVersion: creation.routeVersion,
    bindingVersion: binding.version,
    routeVersion: route?.version ?? 0,
    routeThreadChannelId: route?.threadChannelId ?? null,
    thread: thread === null ? null : {
      groupId: thread.groupId,
      channelId: thread.channelId,
      shortId: thread.shortId,
      name: thread.name,
      creatorUid: thread.creatorUid,
      status: thread.status,
      createdAt: thread.createdAt,
      updatedAt: thread.updatedAt,
    },
    remoteProof,
    workspace,
    intent,
    childBinding,
    resources: local.resources,
    lockPaths: local.lockPaths,
    cleanupId,
  };
  const planJson = stableJson(plan);
  return { ok: true, plan, planJson, planHash: sha256(planJson) };
}

function renderPlan(plan: ReconciliationPlan): string {
  const threadName = plan.thread?.name === undefined ? "（已有确切删除回执）" : safeDisplayText(String(plan.thread.name));
  const lines = [
    `确认清理 Loop task ${plan.key.taskId} 创建 operation ${plan.operationId} 的未完成 thread。`,
    `群：${plan.key.groupId}；thread channel：${plan.threadChannelId}；名称：${threadName}`,
    `创建 binding/route 版本：${plan.creationBindingVersion}/${plan.creationRouteVersion}；当前 binding/route 版本：${plan.bindingVersion}/${plan.routeVersion}。`,
    plan.remoteProof?.kind === "persisted-delete-confirmation"
      ? `远端已删除证据：清理记录 ${String(plan.remoteProof.cleanupId)}，阶段 ${String(plan.remoteProof.phase)}；本地结果 ${String(plan.remoteProof.localOutcome)}。`
      : "远端证据：刚刚按精确 group + short id 读取到相同 thread；将先持久化删除意图，再只调用一次 delete。",
    "本地处置：不使用 force；脏 worktree 会保留并阻止完成；不删除 Git branch（branch 保留）。已记录的共享符号链接只移除链接，不删除目标。目录只在为空时移除，非空目录原样保留。",
    "精确资源清单：",
  ];
  for (const resource of plan.resources) {
    if (resource.kind === "worktree") {
      lines.push(`- worktree ${String(resource.project)}：repo=${String(resource.repo)}；path=${String(resource.path)}；branch=${String(resource.branch)}（保留）；HEAD=${String(resource.head)}；${String(resource.status)}。`);
    } else if (resource.kind === "project-link") {
      lines.push(`- 共享项目链接：${String(resource.path)} → ${String(resource.target)}；存在=${String(resource.exists)}；仅移除链接本身。`);
    } else {
      lines.push(`- ${String(resource.kind)}：${String(resource.path)}；存在=${String(resource.exists)}；${resource.empty === true ? "为空，批准后可移除" : resource.exists === false ? "不存在" : `含 ${String(resource.entryCount)} 项，保持原样`}。`);
    }
  }
  lines.push("只有当前 Bot 的持久 owner 选择第一项才会授权；拒绝、非 owner 答复或摘要文本都不会授权。执行时会重新读取并比较完整清单，任何差异都停止。");
  return lines.join("\n");
}

function listSummary(
  host: LoopThreadCreationReconciliationHost,
  key: LoopTaskKey,
  operationId?: string,
): Record<string, unknown> {
  const current = host.store.getLoopThreadCreation(key);
  const attempts = host.store.listLoopThreadCreationAttempts(key)
    .filter((attempt) => operationId === undefined || attempt.operationId === operationId);
  return {
    mode: "verify",
    key,
    current,
    attempts,
    reconciliations: host.store.listLoopThreadReconciliations(key)
      .filter((record) => operationId === undefined || record.operationId === operationId)
      .map((record) => ({
        id: record.id,
        operationId: record.operationId,
        threadChannelId: record.threadChannelId,
        state: record.state === "executing" ? "unknown" : record.state,
        ...(record.state === "executing" ? { execution_lease: "held; outcome not confirmed, so no replay is permitted" } : {}),
        remoteDeleteState: record.remoteDeleteState,
        cleanupState: record.cleanupState,
        cleanupId: record.cleanupId,
        authorizedBy: record.authorizedBy,
        error: record.error,
        version: record.version,
      })),
  };
}

async function askOwnerForPlan(
  host: LoopThreadCreationReconciliationHost,
  task: TaskRecord,
  groupId: string,
  plan: ReconciliationPlan,
  record: LoopThreadReconciliationRecord,
  signal: AbortSignal,
  toolCallId: string | undefined,
): Promise<string> {
  const question = record.approvalQuestion;
  if (question.length > MAX_APPROVAL_QUESTION_CHARS) {
    return JSON.stringify({ mode: "preview", plan_id: record.id, state: "previewed", error: "授权清单过长，未向 owner 提问；没有执行清理。" });
  }
  await host.askQuestions(
    task,
    { channelType: 2, channelId: groupId },
    {
      questions: [{
        id: record.approvalSourceId,
        question,
        options: [
          { id: "1", label: LOOP_THREAD_RECONCILIATION_APPROVE_LABEL },
          { id: "2", label: LOOP_THREAD_RECONCILIATION_REJECT_LABEL },
        ],
        multi: false,
        allowFreeText: false,
      }],
    },
    signal,
    `${toolCallId ?? task.id}:reconcile:${record.id}`,
  );
  const matches = host.store.listTaskQuestions(task.id).filter((entry) => {
    try {
      const payload = JSON.parse(entry.payload) as Record<string, unknown>;
      return payload.sourceId === record.approvalSourceId;
    } catch {
      return false;
    }
  });
  if (matches.length !== 1) {
    return JSON.stringify({ mode: "preview", plan_id: record.id, state: "previewed", authorization: "not verified", reason: "找不到唯一的持久授权问题行；没有执行清理。" });
  }
  const questionRecord = matches[0]!;
  if (!host.store.attachLoopThreadReconciliationQuestion(host.botUid, record.id, questionRecord.id)) {
    const current = host.store.getLoopThreadReconciliation(host.botUid, record.id);
    if (current?.questionId !== questionRecord.id) {
      return JSON.stringify({ mode: "preview", plan_id: record.id, state: current?.state ?? "missing", authorization: "not verified", reason: "无法将持久问题行绑定到该精确计划；没有执行清理。" });
    }
  }
  const authorized = host.store.authorizeLoopThreadReconciliation(host.botUid, record.id, questionRecord.id);
  return JSON.stringify({
    mode: "preview",
    plan_id: record.id,
    operation_id: plan.operationId,
    thread_channel_id: plan.threadChannelId,
    authorization: authorized?.state === "authorized" ? "owner approved" : questionRecord.state === "answered" && questionRecord.answeredBy !== host.store.getOwnerId(host.botUid) ? "not authorized: responder is not the persisted owner" : "not authorized",
    state: authorized?.state ?? host.store.getLoopThreadReconciliation(host.botUid, record.id)?.state ?? "previewed",
    next: "Owner approval only authorizes this exact preview. Call mode=execute with this plan_id; execution revalidates the complete resource snapshot.",
  });
}

function verifiedQuestionRecord(
  host: LoopThreadCreationReconciliationHost,
  record: LoopThreadReconciliationRecord,
): string | null {
  if (record.questionId === null) return null;
  const question = host.store.listTaskQuestions(record.approvalTaskId)
    .find((candidate) => candidate.id === record.questionId);
  if (question === undefined || question.state !== "answered") return null;
  return question.id;
}

function remoteDeleteIsKnownPermanent(error: unknown): boolean {
  const candidate = error instanceof OctoError ? error : error instanceof Error ? error.cause : undefined;
  return candidate instanceof OctoError && candidate.permanent && candidate.status !== undefined;
}

function persistRemovalLifecycle(
  host: LoopThreadCreationReconciliationHost,
  record: LoopThreadReconciliationRecord,
  project: ThreadWorkspaceProjectRecord,
): (step: "worktree" | "branch") => {
  beforeSpawn(cwd: string): void;
  onSpawn(identity: WorkerProcess): void;
  onConfirmedExit(): void;
  onNotSpawned(): void;
  onUnknown(): void;
} {
  const processKey = `${project.name}:worktree`;
  let cwd = "";
  let identity: WorkerProcess | null = null;
  const persist = (state: LoopThreadReconciliationProcessEvidence["state"]): void => {
    const evidence: LoopThreadReconciliationProcessEvidence = { state, cwd, identity };
    if (!host.store.recordLoopThreadReconciliationProcess(host.botUid, record.id, processKey, evidence)) {
      throw new Error("worktree cleanup process evidence did not persist");
    }
  };
  return (_step) => ({
    beforeSpawn(value) {
      cwd = value;
      identity = null;
      persist("intent");
    },
    onSpawn(value) {
      identity = value;
      persist("running");
    },
    onConfirmedExit() {
      persist("exited");
    },
    onNotSpawned() {
      identity = null;
      persist("not-spawned");
    },
    onUnknown() {
      persist("unknown");
    },
  });
}

async function executePlan(
  host: LoopThreadCreationReconciliationHost,
  task: TaskRecord,
  groupId: string,
  planId: string,
  signal: AbortSignal,
): Promise<string> {
  const initial = host.store.getLoopThreadReconciliation(host.botUid, planId);
  if (initial === null || initial.groupId !== groupId || initial.approvalTaskId !== task.id) {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "计划不存在或不属于当前群与当前 owner approval task。" });
  }
  if (initial.state === "settled") return JSON.stringify({ mode: "execute", plan_id: planId, state: "settled", result: initial.resultJson });
  if (initial.state === "executing" || initial.state === "unknown") {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "已有持久执行租约；没有可验证的进程身份来证明前次调用仍在运行或已安全停止，因此保留租约且不重放删除或清理命令。" });
  }
  const questionId = verifiedQuestionRecord(host, initial);
  if (questionId === null) return JSON.stringify({ mode: "execute", plan_id: planId, state: initial.state, reason: "没有已回答的持久 owner 授权记录。" });
  if (initial.state === "previewed") host.store.authorizeLoopThreadReconciliation(host.botUid, planId, questionId);
  const authorized = host.store.getLoopThreadReconciliation(host.botUid, planId);
  if (authorized?.state !== "authorized") {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: authorized?.state ?? "missing", reason: "授权未通过宿主 owner 校验，或清单已过期。" });
  }
  let parsed: ReconciliationPlan;
  try {
    parsed = JSON.parse(authorized.planJson) as ReconciliationPlan;
  } catch {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "持久化清单无法解析。" });
  }
  if (sha256(authorized.planJson) !== authorized.planHash || parsed.version !== 1) {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "持久化清单摘要不匹配。" });
  }
  const resolved = await host.loop.resolveTask(groupId, authorized.taskId, signal);
  if (
    resolved.key.botUid !== authorized.botUid
    || resolved.key.groupId !== authorized.groupId
    || resolved.key.workspaceId !== authorized.workspaceId
    || resolved.key.taskId !== authorized.taskId
    || resolved.binding.workspaceId !== authorized.workspaceId
  ) {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "stale", reason: "当前 Loop task/binding 与授权清单不一致。" });
  }
  const current = await buildAssessment(host, resolved.key, authorized.operationId, signal);
  if (!current.ok || current.planHash !== authorized.planHash || current.planJson !== authorized.planJson) {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "stale", reason: current.ok ? "资源、远端状态或版本与授权清单不同。" : current.reason });
  }
  if (signal.aborted) return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "请求在取得清理租约前已取消。" });
  const leaseRecord = host.store.claimLoopThreadReconciliation(host.botUid, planId, questionId);
  if (leaseRecord === null) {
    return JSON.stringify({ mode: "execute", plan_id: planId, state: host.store.getLoopThreadReconciliation(host.botUid, planId)?.state ?? "stale", reason: "attempt/binding/route CAS 未取得；没有执行外部删除。" });
  }
  if (signal.aborted) {
    host.store.blockLoopThreadReconciliation(host.botUid, planId, "cancelled before any deletion request");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "请求已取消，尚未触发删除。" });
  }
  const target: ChatTarget = { channelType: 5, channelId: leaseRecord.threadChannelId };
  let cleanupId = leaseRecord.cleanupId;
  let cleanup = cleanupId === null ? null : host.store.getThreadWorkspaceCleanup(host.botUid, cleanupId);
  let localLease: DestructiveResourceLease | undefined;
  let localLeaseTransferred = false;
  try {
    if (leaseRecord.remoteDeleteState === "confirmed") {
    if (cleanup === null || cleanup.channelId !== leaseRecord.threadChannelId || (cleanup.phase !== "cleaning" && cleanup.phase !== "settled")) {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "persisted remote deletion evidence no longer matches cleanup record");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "远端删除 tombstone 与 cleanup 记录不匹配；保留所有本地资源。" });
    }
  } else {
    const emptyLease: DestructiveResourceLease = { ready: Promise.resolve(), complete() {} };
    try {
      localLease = current.plan.lockPaths.length === 0
        ? emptyLease
        : await host.tryAcquireDestructiveResources(current.plan.lockPaths, task);
      if (localLease === undefined) {
        host.store.blockLoopThreadReconciliation(host.botUid, planId, "local workspace resources are in use");
        return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "工作区正被其他任务使用；未发送远端删除。" });
      }
      await localLease.ready;
    } catch (error) {
      host.store.blockLoopThreadReconciliation(host.botUid, planId, `local resource lease failed: ${boundedError(error)}`);
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: `无法取得本地资源租约；未发送远端删除：${boundedError(error)}` });
    }
    if (signal.aborted) {
      host.store.blockLoopThreadReconciliation(host.botUid, planId, "cancelled before any deletion request");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "请求已取消，尚未触发删除。" });
    }
    const lockedAssessment = await buildAssessment(host, resolved.key, authorized.operationId, signal, planId);
    if (!lockedAssessment.ok || lockedAssessment.planHash !== authorized.planHash || lockedAssessment.planJson !== authorized.planJson) {
      host.store.blockLoopThreadReconciliation(host.botUid, planId, "resource or route snapshot changed after local lease acquisition");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "stale", reason: lockedAssessment.ok ? "取得本地资源租约后，授权清单已变化；未发送远端删除。" : `${lockedAssessment.reason}；未发送远端删除。` });
    }
    cleanupId ??= cleanupIdFor(host.botUid, planId, leaseRecord.threadChannelId);
    if (!host.store.recordLoopThreadReconciliationCleanupId(host.botUid, planId, cleanupId)) {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "cleanup id CAS failed after execution claim");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "无法持久化精确 cleanup id。" });
    }
    try {
      cleanup = host.store.reserveThreadWorkspaceCleanup({ id: cleanupId, botUid: host.botUid, target });
    } catch (error) {
      host.store.blockLoopThreadReconciliation(host.botUid, planId, boundedError(error));
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: `无法预留本地所有权快照：${boundedError(error)}` });
    }
    if (cleanup.phase !== "reserved" || !sameJson(cleanup.ownership, current.plan.workspace) || !sameJson(cleanup.binding, current.plan.childBinding)) {
      if (cleanup.phase === "reserved") host.store.releaseThreadWorkspaceCleanup(host.botUid, cleanupId);
      host.store.blockLoopThreadReconciliation(host.botUid, planId, "workspace ownership changed after authorization");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "stale", reason: "本地 owner/binding 快照在授权后改变；未发送远端删除。" });
    }
    if (!host.store.markLoopThreadReconciliationRemoteDeleteIntent(host.botUid, planId)) {
      host.store.releaseThreadWorkspaceCleanup(host.botUid, cleanupId);
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "remote-delete intent CAS failed");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "无法持久化远端删除意图；未发送删除请求。" });
    }
    const shortId = threadShortId(leaseRecord.threadChannelId);
    if (shortId === null || threadChannelId(groupId, shortId) !== leaseRecord.threadChannelId) {
      host.store.releaseThreadWorkspaceCleanup(host.botUid, cleanupId);
      host.store.blockLoopThreadReconciliation(host.botUid, planId, "thread channel identity did not round-trip");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "thread short id 无法精确反解。" });
    }
    try {
      await host.transport.deleteThread(groupId, shortId, signal);
    } catch (error) {
      if (remoteDeleteIsKnownPermanent(error)) {
        host.store.releaseThreadWorkspaceCleanup(host.botUid, cleanupId);
        host.store.blockLoopThreadReconciliation(host.botUid, planId, boundedError(error));
        return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: `远端明确拒绝删除：${boundedError(error)}` });
      }
      host.store.markThreadWorkspaceCleanupUnknown(host.botUid, cleanupId);
      host.store.markLoopThreadReconciliationRemoteDeleteUnknown(host.botUid, planId, boundedError(error));
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: `远端删除结果未知；不会重试：${boundedError(error)}` });
    }
    try {
      cleanup = host.store.markThreadWorkspaceCleanupDeleted(host.botUid, cleanupId);
    } catch (error) {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, `remote delete returned success but cleanup receipt failed: ${boundedError(error)}`);
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "远端 delete 已返回成功，但无法持久化本地 tombstone；不会重试删除。" });
    }
    const remoteConfirmed = host.store.confirmLoopThreadReconciliationRemoteDeleted(host.botUid, planId, cleanupId);
    if (!remoteConfirmed) {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "remote delete succeeded but confirmation CAS failed");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "远端已返回删除成功，但确认记录 CAS 失败；本地资源保留。" });
    }
    if (cleanup.phase !== "cleaning") {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "remote delete succeeded but workspace ownership changed");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "远端已删除，但本地 ownership/binding 变化使清理无法安全开始。" });
    }
  }
  if (cleanup === null || cleanup.ownership === null) {
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "confirmed remote deletion has no persisted workspace owner");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "远端已删除，但持久 cleanup ownership 缺失；本地不做推测性清理。" });
  }
  if (cleanup.phase === "settled") {
    if (!host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "running")) {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "could not start final cleanup receipt");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "无法开始 cleanup 结算。" });
    }
    if (!host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "complete")) {
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "could not persist settled cleanup receipt");
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "无法持久化 cleanup 完成状态。" });
    }
    const settled = host.store.settleLoopThreadReconciliation(host.botUid, planId);
    return JSON.stringify({ mode: "execute", plan_id: planId, state: settled ? "settled" : "unknown", result: settled ? "remote thread deletion and local cleanup tombstone confirmed; allocated operation retired" : "remote deletion is confirmed; allocated operation was not retired" });
  }
  if (cleanup.phase !== "cleaning") {
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, `cleanup phase ${cleanup.phase} is not settleable`);
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "cleanup 阶段不允许本地清理。" });
  }
  const latestOwnership = host.store.getThreadWorkspace(host.botUid, target);
  if (latestOwnership === null || !sameJson(latestOwnership, cleanup.ownership)) {
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "workspace owner changed after remote delete confirmation");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "远端已删除，但 workspace owner 与持久 tombstone 不同；本地资源保留。" });
  }
  const local = await inspectLocalOwnership(latestOwnership, cleanup);
  if (!local.ok) {
    host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "blocked", local.reason);
    host.store.blockLoopThreadReconciliation(host.botUid, planId, local.reason);
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: `远端已删除；本地清理被阻止：${local.reason}` });
  }
  if (!sameJson(local.lockPaths, current.plan.lockPaths)) {
    host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "blocked", "local cleanup paths differ from the authorized snapshot");
    host.store.blockLoopThreadReconciliation(host.botUid, planId, "local cleanup paths differ from the authorized snapshot");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "远端已删除；本地清理路径与授权清单不同，资源保持原样。" });
  }
  if (localLease === undefined) {
    localLease = local.lockPaths.length === 0
      ? { ready: Promise.resolve(), complete() {} }
      : await host.tryAcquireDestructiveResources(local.lockPaths, task);
  }
  const lease = localLease;
  if (!lease) {
    host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "blocked", "local workspaces are in use");
    host.store.blockLoopThreadReconciliation(host.botUid, planId, "local workspaces are in use");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "远端已删除；本地路径正被其他任务使用，资源保持原样。" });
  }
  if (signal.aborted) {
    host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "blocked", "cancelled before local cleanup");
    host.store.blockLoopThreadReconciliation(host.botUid, planId, "cancelled before local cleanup");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", reason: "远端已删除；请求取消，未开始本地清理。" });
  }
  if (!host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "running")) {
    lease.complete();
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "cleanup lease state CAS failed");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "无法持久化本地清理租约状态。" });
  }
  localLeaseTransferred = true;
  let result;
  try {
    result = await cleanupOwnedThreadWorkspace({
      ownership: latestOwnership,
      store: host.store,
      worktrees: host.worktrees,
      force: false,
      deleteBranch: false,
      lease,
      signal,
      lifecycle: (project, step) => persistRemovalLifecycle(host, leaseRecord, project)(step),
      isUnknown: () => {
        const latest = host.store.getLoopThreadReconciliation(host.botUid, planId);
        return latest?.state === "unknown"
          || Object.values(latest?.cleanupProcesses ?? {}).some((process) => process.state === "unknown");
      },
    });
  } catch (error) {
    host.store.markThreadWorkspaceCleanupUnknown(host.botUid, cleanupId!, boundedError(error));
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, boundedError(error));
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: `本地清理结果不确定，资源保留：${boundedError(error)}` });
  }
  const localResult = result.messages.join("；").slice(0, MAX_ERROR_CHARS) || null;
  if (result.unknown || host.store.getLoopThreadReconciliation(host.botUid, planId)?.state === "unknown") {
    host.store.markThreadWorkspaceCleanupUnknown(host.botUid, cleanupId!, localResult);
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, localResult ?? "本地清理结果未知");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", messages: result.messages });
  }
  if (!result.complete) {
    const error = localResult ?? "local cleanup did not complete";
    try {
      host.store.finishThreadWorkspaceCleanup(host.botUid, cleanupId!, error);
    } catch (settleError) {
      host.store.markThreadWorkspaceCleanupUnknown(host.botUid, cleanupId!, error);
      host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, boundedError(settleError));
      return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "已知本地清理结果无法持久化；资源保留。" });
    }
    host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "blocked", error);
    host.store.blockLoopThreadReconciliation(host.botUid, planId, error);
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "blocked", messages: result.messages, remote_delete: "confirmed", retry: "new preview and owner approval required; remote delete will not be replayed" });
  }
  try {
    host.store.finishThreadWorkspaceCleanup(host.botUid, cleanupId!, localResult);
  } catch (error) {
    host.store.markThreadWorkspaceCleanupUnknown(host.botUid, cleanupId!, localResult);
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, `local cleanup succeeded but tombstone settlement failed: ${boundedError(error)}`);
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "本地清理结果与 tombstone 结算不一致；不会重放。" });
  }
  if (!host.store.recordLoopThreadReconciliationCleanupState(host.botUid, planId, "complete")) {
    host.store.markLoopThreadReconciliationUnknown(host.botUid, planId, "could not persist complete cleanup state");
    return JSON.stringify({ mode: "execute", plan_id: planId, state: "unknown", reason: "清理完成但状态 CAS 失败；allocated operation 保留。" });
  }
  const retired = host.store.settleLoopThreadReconciliation(host.botUid, planId);
  return JSON.stringify({
    mode: "execute",
    plan_id: planId,
    state: retired ? "settled" : "unknown",
    remote_delete: "confirmed",
    local_cleanup: "complete",
    operation_retired: retired,
    messages: result.messages,
  });
  } finally {
    if (localLease !== undefined && !localLeaseTransferred) localLease.complete();
  }
}

export async function reconcileLoopThreadCreation(
  host: LoopThreadCreationReconciliationHost,
  task: TaskRecord,
  groupId: string,
  request: LoopThreadCreationReconciliationRequest,
  signal: AbortSignal,
): Promise<string> {
  if (task.channelType !== 2 || task.channelId !== groupId || !groupId) {
    throw new Error("thread-create-reconcile 只能从当前主群调用，不接受子区或其他群目标");
  }
  if (request.mode === "execute") return executePlan(host, task, groupId, request.planId, signal);
  const resolved = await host.loop.resolveTask(groupId, request.taskId, signal);
  if (resolved.key.botUid !== host.botUid || resolved.key.groupId !== groupId || resolved.key.taskId !== request.taskId) {
    throw new Error("当前 Loop binding 没有解析出请求的 task");
  }
  if (request.mode === "verify") {
    const summary = listSummary(host, resolved.key, request.operationId);
    if (request.operationId !== undefined) {
      const assessment = await buildAssessment(host, resolved.key, request.operationId, signal);
      return JSON.stringify({ ...summary, evidence: assessment.ok ? assessment.plan : { eligible: false, reason: assessment.reason } });
    }
    return JSON.stringify(summary);
  }
  if (!request.operationId) throw new Error("preview requires an exact operation_id");
  if (host.store.getOwnerId(host.botUid) === null) {
    throw new Error("持久化 owner 身份缺失，不能创建清理授权计划");
  }
  const assessment = await buildAssessment(host, resolved.key, request.operationId, signal);
  if (!assessment.ok) return JSON.stringify({ mode: "preview", task_id: request.taskId, operation_id: request.operationId, eligible: false, reason: assessment.reason });
  const id = planIdFor(host.botUid, task.id, resolved.key, request.operationId, request.toolCallId);
  const approvalSourceId = `loop-thread-reconcile-approval:${sha256(id)}`;
  const approvalQuestion = renderPlan(assessment.plan);
  if (approvalQuestion.length > MAX_APPROVAL_QUESTION_CHARS) {
    return JSON.stringify({ mode: "preview", eligible: false, reason: "精确资源清单超过授权问题长度上限；没有提问或清理。" });
  }
  const record = host.store.createLoopThreadReconciliation({
    id,
    key: resolved.key,
    operationId: request.operationId,
    threadChannelId: assessment.plan.threadChannelId,
    approvalTaskId: task.id,
    bindingVersion: assessment.plan.bindingVersion,
    routeVersion: assessment.plan.routeVersion,
    routeThreadChannelId: assessment.plan.routeThreadChannelId,
    planJson: assessment.planJson,
    planHash: assessment.planHash,
    approvalSourceId,
    approvalQuestion,
    remoteDeleteState: assessment.plan.cleanupId === null ? "pending" : "confirmed",
    ...(assessment.plan.cleanupId === null ? {} : { cleanupId: assessment.plan.cleanupId }),
  });
  if (record.state === "authorized") {
    return JSON.stringify({ mode: "preview", plan_id: record.id, state: record.state, next: "Call mode=execute with this plan_id; execution revalidates the exact resource snapshot." });
  }
  if (record.state !== "previewed") {
    return JSON.stringify({ mode: "preview", plan_id: record.id, state: record.state, reason: record.error ?? "this preview is not awaiting authorization" });
  }
  return askOwnerForPlan(host, task, groupId, assessment.plan, record, signal, request.toolCallId);
}
