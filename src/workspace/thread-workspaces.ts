import { createHash, randomUUID } from "node:crypto";
import { lstat, mkdir, readlink, readdir, realpath, stat, symlink } from "node:fs/promises";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import type {
  ChannelTransport,
  ChatTarget,
  ThreadListenLevel,
  ThreadSummary,
  WorkerProcess,
  ThreadWorkspace,
  ThreadWorkspaceRequest,
  WorktreeCreateLifecycle,
  WorktreePort,
} from "../contracts.ts";
import type { ChannelStore } from "../store/index.ts";
import type {
  BindingRecord,
  OutboxInsert,
  TaskRecord,
  ThreadWorkspaceOperationRecord,
  ThreadWorkspaceProjectRecord,
  ThreadWorkspaceRecord,
} from "../store/store-records.ts";
import { threadParentGroupId, threadShortId } from "../threads/thread-target.ts";
import {
  exactOwnerApprovalReceipt,
  ownerApprovalQuestionSpec,
  type OwnerApprovalQuestionSpec,
} from "../questions.ts";
import { isTransientServerFailure } from "../errors.ts";
import { OctoError } from "../octo/error.ts";
import { splitUtf8 } from "../outbox.ts";
import { loadValidatedSessionState } from "../session/project-session.ts";
import { runCommand } from "./worktrunk.ts";
import {
  threadWorkspaceCreateOperationReceiptMatches,
  worktreeSlug,
  writeThreadWorkspaceCreateOperationReceipt,
  type ThreadWorkspaceCreateOperationReceipt,
} from "./worktree.ts";

const MAX_THREAD_NAME_CHARS = 200;
const MAX_PROJECT_NAME_CHARS = 200;
const MAX_NORMALIZED_SLUG_CHARS = 100;
const MAX_BACKGROUND_CHARS = 500;
const MAX_ERROR_CHARS = 200;
const WORKSPACE_ABANDON_APPROVE_LABEL = "终止并保留现状";
const WORKSPACE_ABANDON_REJECT_LABEL = "继续保持阻塞";
const WORKSPACE_ABANDON_MAX_QUESTION_CHARS = 12_000;
const INPUT_CHECK_TIMEOUT_MS = 10_000;
const MAX_SHARED_SCOPE_OUTPUT_BYTES = 256 * 1024;
const DEFAULT_BACKGROUND = "在所列项目工作区中处理相关工作。";
const MAX_WORKSPACE_ABANDON_ENTRY_CHILDREN = 256;
const sharedEntryAllocationTails = new Map<string, Promise<void>>();
function definitiveThreadCreateRejection(error: unknown): boolean {
  return error instanceof OctoError
    && error.status !== undefined
    && error.permanent
    && error.code !== undefined
    && !isTransientServerFailure(error);
}
type WorkspaceLayout = ThreadWorkspaceRecord["layout"];

export interface ThreadWorkspaceHost {
  readonly stateDir: string;
  readonly transport: Pick<ChannelTransport, "createThread" | "updateGroupContext">;
  readonly worktrees: WorktreePort | undefined;
  readonly store: Pick<
    ChannelStore,
    | "getBinding"
    | "getThreadWorkspace"
    | "ensureBindingIfMatches"
    | "saveThreadWorkspace"
    | "saveThreadWorkspaceIntent"
    | "addThreadWorkspaceIntentChannel"
    | "failThreadWorkspaceIntent"
    | "saveThreadWorkspaceWithOutbox"
    | "commitThreadWorkspaceBatch"
    | "listThreadWorkspaces"
  > & {
    updateThreadWorkspaceProjectIfMatches(
      expected: ThreadWorkspaceRecord,
      projectName: string,
      changes: Partial<Pick<ThreadWorkspaceProjectRecord, "createProcess" | "error" | "syncState">>,
    ): ThreadWorkspaceRecord | null;
  } & Partial<Pick<ChannelStore, "listThreadWorkspaceOperations">>;
  readonly botUid: string;
  readonly flushTarget?: (target: ChatTarget) => Promise<void>;
}

/** Additional durable-session capabilities used only by accepted workspace operations. */
export interface ThreadWorkspaceOperationHost extends ThreadWorkspaceHost {
  readonly store: ThreadWorkspaceHost["store"] & Pick<
    ChannelStore,
    | "getTask"
    | "getWorkerLedger"
    | "acceptThreadWorkspaceOperation"
    | "getThreadWorkspaceOperation"
    | "listThreadWorkspaceOperations"
    | "updateThreadWorkspaceOperation"
    | "finishThreadWorkspaceOperation"
  >;
  readonly moveThreadWorkspaceBinding: (
    target: ChatTarget,
    expected: BindingRecord,
    destinationCwd: string,
    workerLedgerId: string,
    signal: AbortSignal,
  ) => Promise<BindingRecord>;
  readonly findConfirmedMovedSession: (
    previous: BindingRecord,
    targetCwd: string,
  ) => Promise<{ sessionId: string; cwd: string; sessionFile: string | null } | undefined>;
  readonly scheduleThreadWorkspaceOperation: (operation: ThreadWorkspaceOperationRecord) => void;
  readonly blockOperationResources: (operation: ThreadWorkspaceOperationRecord) => void;
  readonly releaseThreadWorkspaceOperationBlock: (operationId: string) => boolean;
}

export interface ThreadWorkspaceOperationReconciliationHost extends ThreadWorkspaceOperationHost {
  readonly store: ThreadWorkspaceOperationHost["store"] & Pick<ChannelStore, "getOwnerId" | "listTaskQuestions">;
  readonly askQuestions: (
    task: TaskRecord,
    target: ChatTarget,
    args: Record<string, unknown>,
    signal: AbortSignal,
    toolCallId?: string,
  ) => Promise<string>;
}

export type ThreadWorkspaceOperationReconciliationRequest = {
  readonly mode: "inspect" | "verify" | "preview" | "execute";
  readonly operationId: string;
  readonly planId?: string;
  readonly toolCallId?: string;
};

export interface ThreadWorkspaceScope {
  bindingCwd: string;
  name: string;
}

export interface ThreadWorkspaceCreatePlan {
  layout: WorkspaceLayout;
  projects: Array<Pick<ThreadWorkspaceProjectRecord, "name" | "repo"> & Partial<Pick<ThreadWorkspaceProjectRecord, "base">>>;
  background: string;
  /** Legacy worktree-only requests retain the `worktree` response field. */
  legacyWorktreeName?: string;
  /** Full normalized task slug shared by every project in this batch. */
  worktreeNameSeed: string;
  /** Host-derived main-group project scope used only for shared workspace placement. */
  sharedScope?: ThreadWorkspaceScope;
}
export interface ThreadWorkspaceAddPlan {
  worktreeNameSeed: string;
  projects: ThreadWorkspaceCreatePlan["projects"];
  sharedScope?: ThreadWorkspaceScope;
}

export interface ValidatedThreadCreation {
  workspace: ThreadWorkspaceCreatePlan;
  listen: ThreadListenLevel;
  background?: string;
}

export interface ThreadWorkspaceOutcome {
  thread: ThreadSummary;
  record: ThreadWorkspaceRecord;
  projectErrors: Array<string | undefined>;
  error?: string;
}

export interface ThreadWorkspaceBatchResult {
  layout: WorkspaceLayout;
  ready: boolean;
  threads: ThreadWorkspaceOutcome[];
  remoteFailures: Array<{ name: string; repo: string; error: string }>;
  error?: string;
  legacyWorktreeName?: string;
}

function boundedError(error: unknown, fallback: string): string {
  const message = error instanceof Error ? error.message : String(error);
  const detail = message.replace(/\s+/gu, " ").trim();
  return (detail.length > 0 ? detail : fallback).slice(0, MAX_ERROR_CHARS);
}
type ThreadWorkspaceSyncResult = NonNullable<ThreadWorkspace["sync"]>;

const THREAD_SYNC_VISIBLE_REASONS = [
  ["无法解析当前分支 upstream", "无 upstream，未执行自动同步"],
  ["当前 HEAD 未关联可同步的分支 upstream", "无 upstream，未执行自动同步"],
  ["当前分支未配置 upstream", "无 upstream，未执行自动同步"],
  ["无法获取 upstream", "无法获取 upstream（可能离线或远端获取失败）"],
  ["无法确认已获取的 upstream", "无法获取 upstream（可能离线或远端获取失败）"],
  ["无法确认 upstream 是否需要整合", "无法确认 upstream 整合状态，未执行自动同步"],
  ["无法确认新工作区状态", "无法确认新工作区状态，未执行自动同步"],
  ["新工作区包含本地文件", "新工作区包含本地文件，未执行自动同步"],
  ["upstream 与当前代码存在冲突或无法自动整合", "upstream 冲突或自动合并失败，已保留原始提交"],
] as const;

function safeThreadWorkspaceSyncReason(reason: string | undefined): string {
  if (reason !== undefined) {
    const known = THREAD_SYNC_VISIBLE_REASONS.find(([prefix]) => reason.startsWith(prefix));
    if (known !== undefined) return known[1];
  }
  return "自动同步未完成，建议人工同步";
}

function safeThreadWorkspaceSync(sync: ThreadWorkspaceSyncResult): ThreadWorkspaceSyncResult {
  return {
    status: sync.status,
    originalHead: sync.originalHead,
    head: sync.head,
    ...(sync.status === "fallback" ? { reason: safeThreadWorkspaceSyncReason(sync.reason) } : {}),
  };
}

function oneLine(value: string, maxChars: number): string {
  return Array.from(value.replace(/[\u0000-\u001f\u007f]/gu, " ").replace(/\s+/gu, " ").trim())
    .slice(0, maxChars)
    .join("");
}

function syncNoticeOutbox(
  botUid: string,
  creator: ChatTarget,
  thread: Pick<ThreadSummary, "shortId" | "channelId">,
  project: ThreadWorkspaceProjectRecord,
): OutboxInsert[] {
  const sync = project.sync;
  const unknown = project.syncState === "unknown";
  if (project.path === null || (!unknown && (sync?.status !== "fallback" || !project.created))) return [];

  const message = unknown
    ? [
      `子区 ${oneLine(thread.shortId, 100)} 的项目 ${oneLine(project.name, 200)} 同步结果未确认。`,
      `候选路径：${oneLine(project.path, 1_000)}`,
      `原因：${oneLine(project.error ?? "没有额外失败原因记录", 120)}`,
      "请先检查该路径是否为已创建工作区及其当前 Git 提交，再决定如何手动同步。",
    ].join("\n")
    : [
      `子区 ${oneLine(thread.shortId, 100)} 的项目 ${oneLine(project.name, 200)} 未能自动同步，已保留工作区。`,
      `路径：${oneLine(project.path, 1_000)}`,
      `起点：${oneLine(sync!.originalHead, 200)}`,
      `当前提交：${oneLine(sync!.head, 200)}`,
      `原因：${oneLine(sync!.reason ?? "自动同步未完成，建议人工同步", 120)}`,
      "请在该工作区手动同步后继续；未在此通知中包含底层 Git 诊断。",
    ].join("\n");
  const identity = createHash("sha256")
    .update(JSON.stringify([
      botUid,
      creator.channelType,
      creator.channelId,
      thread.channelId,
      project.name,
    ]))
    .digest("hex");
  return splitUtf8(message).map((text, segmentIndex) => {
    const messageNo = createHash("sha256").update(`${identity}\0${segmentIndex}`).digest("hex").slice(0, 32);
    return {
      id: `thread-sync-${identity}-${segmentIndex}`,
      botUid,
      channelType: creator.channelType,
      channelId: creator.channelId,
      taskId: null,
      kind: "text",
      text,
      path: null,
      fileKind: null,
      clientMsgNo: `${messageNo.slice(0, 8)}-${messageNo.slice(8, 12)}-${messageNo.slice(12, 16)}-${messageNo.slice(16, 20)}-${messageNo.slice(20)}`,
    };
  });
}

/** Recover interrupted creates without inventing process identity or worktree outcome. */
export function recoverPendingWorkspaceSync(store: ChannelStore, botUid: string): void {
  for (const workspace of store.listThreadWorkspaces(botUid)) {
    const pending = workspace.projects.filter((project) => project.syncState === "pending");
    const interrupted = workspace.status === "preparing"
      ? workspace.projects.filter((project) =>
        project.error !== undefined
        || project.createProcess?.state === "intent"
        || project.createProcess?.state === "running"
        || project.createProcess?.state === "unknown"
        || project.createProcess?.state === "exited"
        || project.createProcess?.state === "not-spawned"
      )
      : [];
    const recoveryProjects = [...new Set([...pending, ...interrupted])];
    if (recoveryProjects.length === 0) continue;
    const policy = store.getThreadListen(botUid, workspace);
    if (policy === null) continue;
    const shortId = threadShortId(workspace.channelId);
    if (shortId === null) continue;
    const creator: ChatTarget = {
      channelType: policy.creatorChannelType,
      channelId: policy.creatorChannelId,
    };
    let updatedWorkspace: ThreadWorkspaceRecord | null = workspace;
    for (const project of recoveryProjects) {
      if (updatedWorkspace === null) break;
      const changes: Partial<Pick<ThreadWorkspaceProjectRecord, "createProcess" | "error" | "syncState">> = {};
      if (project.syncState === "pending") changes.syncState = "unknown";
      const process = project.createProcess;
      if (process?.state === "intent" || process?.state === "running") {
        changes.createProcess = { ...process, state: "unknown" };
      }
      if (project.error !== undefined) {
        changes.error = project.error;
      } else if (process?.state === "exited" || process?.state === "not-spawned") {
        changes.error = "工作区创建进程已确认结束，但批次提交未完成；工作区结果未确认";
      } else if (process?.state === "intent" || process?.state === "running" || process?.state === "unknown") {
        changes.error = "工作区创建进程状态在重启后未确认；未推断工作区结果";
      }
      updatedWorkspace = store.updateThreadWorkspaceProjectIfMatches(
        updatedWorkspace,
        project.name,
        changes,
      );
    }
    if (updatedWorkspace === null) continue;
    const recoveredWorkspace = updatedWorkspace;
    recoveredWorkspace.status = "failed";
    const recoveredNames = new Set(recoveryProjects.map((project) => project.name));
    const recoveredProjects = recoveredWorkspace.projects.filter((project) => recoveredNames.has(project.name));
    const recoveryStatus = recoveredProjects.some((project) => project.syncState === "unknown")
      ? "同步结果未确认"
      : "工作区创建结果未确认";
    const recoveryReason = recoveredProjects.find((project) => project.error !== undefined)?.error
      ?? recoveredWorkspace.error;
    recoveredWorkspace.error = recoveryReason === null || recoveryReason === undefined
      ? `${recoveryStatus}，创建批次保持未就绪状态`
      : `${recoveryStatus}；原因：${oneLine(recoveryReason, MAX_ERROR_CHARS - recoveryStatus.length - 4)}`;
    const notices = recoveredProjects.flatMap((project) =>
      syncNoticeOutbox(botUid, creator, { channelId: recoveredWorkspace.channelId, shortId }, project)
    );
    store.saveThreadWorkspaceWithOutbox(recoveredWorkspace, notices);
  }
}


function optionalString(args: Record<string, unknown>, field: string): string | undefined {
  const value = args[field];
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new Error(`${field} must be a string`);
  return value;
}

function normalizedTaskSlug(name: string): string {
  const slug = worktreeSlug(name);
  if (slug.length === 0) {
    throw new Error("worktree_name must contain ASCII letters or digits");
  }
  if (slug.length > MAX_NORMALIZED_SLUG_CHARS) {
    throw new Error(
      `worktree_name normalized slug must be at most ${MAX_NORMALIZED_SLUG_CHARS} characters; provide a shorter complete semantic name`,
    );
  }
  return slug;
}

const GIT_REPOSITORY_LOCATION_ENV = [
  "GIT_DIR",
  "GIT_WORK_TREE",
  "GIT_COMMON_DIR",
  "GIT_CEILING_DIRECTORIES",
  "GIT_DISCOVERY_ACROSS_FILESYSTEM",
] as const;

function rejectRedirectedGitEnvironment(): void {
  const configured = GIT_REPOSITORY_LOCATION_ENV.filter(name => process.env[name] !== undefined);
  if (configured.length > 0) {
    throw new Error(
      `Git 仓库定位环境变量已设置（${configured.join("、")}），拒绝创建工作区；请清除后重试`,
    );
  }
}

function gitProbeEnvironment(): Record<string, string> {
  const environment: Record<string, string> = {};
  for (const [name, value] of Object.entries(process.env)) {
    if (value !== undefined) environment[name] = value;
  }
  environment.LC_ALL = "C";
  return environment;
}
function gitProbeLaunchFailure(operation: string): Error {
  return new Error(`无法启动 Git 来${operation}；请确认 Git 已安装且宿主服务 PATH 可用`);
}

const SHARED_BINDING_RECOVERY_HINT =
  "请用 /status 查看主群绑定；目录缺失时恢复原目录，或用 /new <目录> 新建会话（将改变绑定，可能改变记忆作用域）后重试";
const SHARED_SCOPE_GIT_INSPECTION_HINT =
  "请先用 /status 确认主群绑定，再在该目录运行只读命令 `git rev-parse --show-toplevel`、`git rev-parse --is-bare-repository`、`git rev-parse --absolute-git-dir`、`git rev-parse --git-common-dir`、`git worktree list --porcelain` 并核对退出码；不要自动修改 Git 元数据";
const GIT_PROBE_INSPECTION_HINT =
  "请在相关目录运行只读 Git 检查并核对退出码；不要自动修改 Git 元数据";

function gitProbeExitFailure(operation: string, exitCode: number): Error {
  const guidance = operation === "确认主群 Git 作用域"
    ? SHARED_SCOPE_GIT_INSPECTION_HINT
    : GIT_PROBE_INSPECTION_HINT;
  return new Error(`无法${operation}（Git 退出码 ${exitCode}）；${guidance}`);
}

async function readSharedScopeGitLine(
  bindingCwd: string,
  args: readonly string[],
  signal: AbortSignal,
): Promise<string> {
  const result = await runCommand(["git", "-C", bindingCwd, ...args], {
    env: gitProbeEnvironment(),
    timeoutMs: INPUT_CHECK_TIMEOUT_MS,
    signal,
    maxOutputBytes: { stdout: 4_096, stderr: 4_096 },
  });
  if (!result) throw gitProbeLaunchFailure("确认主群 Git 作用域");
  if (result.timedOut) {
    throw new Error(`主群 Git 作用域解析超时；${SHARED_SCOPE_GIT_INSPECTION_HINT}`);
  }
  if (result.aborted) throw new Error("主群 Git 作用域解析已取消");
  if (result.outputExceeded) {
    throw new Error(
      `主群 Git 作用域信息超出安全上限（Git 退出码 ${result.exitCode}），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`,
    );
  }
  if (result.exitCode !== 0) {
    throw gitProbeExitFailure("确认主群 Git 作用域", result.exitCode);
  }
  const line = result.stdout.endsWith("\r\n")
    ? result.stdout.slice(0, -2)
    : result.stdout.endsWith("\n")
      ? result.stdout.slice(0, -1)
      : result.stdout;
  if (line.length === 0 || /[\r\n]/u.test(line)) {
    throw new Error(
      `主群 Git 作用域信息格式无效（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`,
    );
  }
  return line;
}

async function canonicalGitMetadataDirectory(path: string, bindingCwd: string): Promise<string> {
  const candidate = isAbsolute(path) ? path : resolve(bindingCwd, path);
  try {
    const canonical = await realpath(candidate);
    if (!(await stat(canonical)).isDirectory()) throw new Error("not a directory");
    return canonical;
  } catch {
    throw new Error(`主群 Git 元数据不可用，拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`);
  }
}

const NO_GIT_REPOSITORY_DIAGNOSTIC =
  /^fatal: not a git repository \(or any of the parent directories\): \.git$/u;
const NO_GIT_REPOSITORY_AT_FILESYSTEM_BOUNDARY_DIAGNOSTIC =
  /^fatal: not a git repository \(or any parent up to mount point \/[^\u0000-\u001f\u007f\r\n]*\)\r?\nStopping at filesystem boundary \(GIT_DISCOVERY_ACROSS_FILESYSTEM not set\)\.$/u;
const BARE_REPOSITORY_WORKTREE_DIAGNOSTIC =
  /^fatal: this operation must be run in a work tree$/u;

function isNoGitRepositoryDiagnostic(stderr: string): boolean {
  const diagnostic = stderr.endsWith("\r\n")
    ? stderr.slice(0, -2)
    : stderr.endsWith("\n")
      ? stderr.slice(0, -1)
      : stderr;
  return NO_GIT_REPOSITORY_DIAGNOSTIC.test(diagnostic)
    || NO_GIT_REPOSITORY_AT_FILESYSTEM_BOUNDARY_DIAGNOSTIC.test(diagnostic);
}


async function hasGitWorktreeMarker(path: string): Promise<boolean> {
  let current = path;
  while (true) {
    try {
      await lstat(join(current, ".git"));
      return true;
    } catch (error) {
      if (errorCode(error) !== "ENOENT") {
        throw new Error("无法确认 Git 元数据，拒绝继续工作区操作");
      }
    }
    const parent = dirname(current);
    if (parent === current) return false;
    current = parent;
  }
}

async function hasBareGitRepositoryMetadata(path: string): Promise<boolean> {
  try {
    const [head, config, objects] = await Promise.all([
      stat(join(path, "HEAD")),
      stat(join(path, "config")),
      stat(join(path, "objects")),
    ]);
    return head.isFile() && config.isFile() && objects.isDirectory();
  } catch (error) {
    if (errorCode(error) === "ENOENT") return false;
    throw new Error("无法确认 Git 元数据，拒绝继续工作区操作");
  }
}

async function canonicalRepository(path: string, signal?: AbortSignal): Promise<string> {
  rejectRedirectedGitEnvironment();
  if (!isAbsolute(path)) throw new Error("projects[].repo must be an absolute path");
  const canonicalInput = await realpath(path);
  if (!(await stat(canonicalInput)).isDirectory()) {
    throw new Error("projects[].repo must name a Git repository directory");
  }
  const result = await runCommand(
    ["git", "-C", canonicalInput, "rev-parse", "--show-toplevel"],
    {
      env: gitProbeEnvironment(),
      timeoutMs: INPUT_CHECK_TIMEOUT_MS,
      ...(signal === undefined ? {} : { signal }),
      maxOutputBytes: { stdout: 4_096, stderr: 4_096 },
    },
  );
  if (!result) throw gitProbeLaunchFailure("验证 projects[].repo");
  if (result.timedOut) throw new Error("projects[].repo Git 验证超时；请检查仓库状态后重试");
  if (result.aborted) throw new Error("projects[].repo Git 验证已取消");
  if (result.outputExceeded) {
    throw new Error("projects[].repo Git 验证输出超出安全上限；请检查仓库状态后重试");
  }
  if (result.exitCode !== 0) {
    throw gitProbeExitFailure("验证 projects[].repo", result.exitCode);
  }
  const repositoryRoot = result.stdout.trim();
  if (repositoryRoot.length === 0) {
    throw new Error("Git 未返回 projects[].repo 的仓库根目录（退出码 0）；请检查仓库状态后重试");
  }
  try {
    return await realpath(repositoryRoot);
  } catch {
    throw new Error("Git 返回的 projects[].repo 根目录不可访问；请检查仓库元数据后重试");
  }
}

async function resolveSharedScopeName(
  host: ThreadWorkspaceHost,
  groupId: string,
  signal: AbortSignal,
  expectedScope?: ThreadWorkspaceScope,
): Promise<ThreadWorkspaceScope> {
  rejectRedirectedGitEnvironment();
  const binding = host.store.getBinding(host.botUid, { channelId: groupId, channelType: 2 });
  if (!binding) {
    throw new Error(`主群尚无持久工作目录绑定，拒绝创建共享工作区；${SHARED_BINDING_RECOVERY_HINT}`);
  }
  if (!isAbsolute(binding.cwd)) {
    throw new Error(`主群持久工作目录绑定无效，拒绝创建共享工作区；${SHARED_BINDING_RECOVERY_HINT}`);
  }

  let bindingCwd: string;
  try {
    bindingCwd = await realpath(binding.cwd);
    if (!(await stat(bindingCwd)).isDirectory()) throw new Error("not a directory");
  } catch {
    throw new Error(`主群持久工作目录不可用，拒绝创建共享工作区；${SHARED_BINDING_RECOVERY_HINT}`);
  }
  if (expectedScope !== undefined) {
    if (bindingCwd !== expectedScope.bindingCwd) {
      throw new Error("主群工作目录绑定在准备期间已变化，拒绝创建共享工作区；请用 /status 确认主群绑定后重试");
    }
    return expectedScope;
  }

  const result = await runCommand(
    ["git", "-C", bindingCwd, "worktree", "list", "--porcelain", "-z"],
    {
      env: gitProbeEnvironment(),
      timeoutMs: INPUT_CHECK_TIMEOUT_MS,
      signal,
      maxOutputBytes: { stdout: MAX_SHARED_SCOPE_OUTPUT_BYTES, stderr: 4_096 },
    },
  );
  if (!result) throw gitProbeLaunchFailure("确认主群 Git 作用域");
  if (result.timedOut) {
    throw new Error(`主群 Git 作用域解析超时；${SHARED_SCOPE_GIT_INSPECTION_HINT}`);
  }
  if (result.aborted) throw new Error("主群 Git 作用域解析已取消");
  if (result.outputExceeded) {
    throw new Error(
      `主群 Git 作用域信息超出安全上限（Git 退出码 ${result.exitCode}），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`,
    );
  }

  let scopeRoot = bindingCwd;
  if (result.exitCode === 0) {
    const fields = result.stdout.split("\0");
    const firstWorktreeField = fields.findIndex((field) => field.startsWith("worktree "));
    if (firstWorktreeField < 0) {
      throw new Error(`无法确认主群 Git 主检出根目录（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`);
    }
    const primaryPath = fields[firstWorktreeField]!.slice("worktree ".length);
    if (!isAbsolute(primaryPath)) {
      throw new Error(`无法确认主群 Git 主检出根目录（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`);
    }
    try {
      scopeRoot = await realpath(primaryPath);
      if (!(await stat(scopeRoot)).isDirectory()) throw new Error("not a directory");
    } catch {
      throw new Error(`主群 Git 主检出根目录不可用（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`);
    }

    const bareStatus = await readSharedScopeGitLine(
      bindingCwd,
      ["rev-parse", "--is-bare-repository"],
      signal,
    );
    if (bareStatus === "false") {
      const gitDir = await readSharedScopeGitLine(
        bindingCwd,
        ["rev-parse", "--absolute-git-dir"],
        signal,
      );
      const commonDir = await readSharedScopeGitLine(
        bindingCwd,
        ["rev-parse", "--git-common-dir"],
        signal,
      );
      const [canonicalGitDir, canonicalCommonDir] = await Promise.all([
        canonicalGitMetadataDirectory(gitDir, bindingCwd),
        canonicalGitMetadataDirectory(commonDir, bindingCwd),
      ]);
      if (canonicalGitDir === canonicalCommonDir) {
        const checkoutRoot = await readSharedScopeGitLine(
          bindingCwd,
          ["rev-parse", "--show-toplevel"],
          signal,
        );
        if (!isAbsolute(checkoutRoot)) {
          throw new Error(
            `无法确认主群 Git 主检出根目录（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`,
          );
        }
        try {
          scopeRoot = await realpath(checkoutRoot);
          if (!(await stat(scopeRoot)).isDirectory()) throw new Error("not a directory");
        } catch {
          throw new Error(
            `主群 Git 主检出根目录不可用（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`,
          );
        }
      }
    } else if (bareStatus !== "true") {
      throw new Error(
        `主群 Git 作用域信息格式无效（Git 退出码 0），拒绝创建共享工作区；${SHARED_SCOPE_GIT_INSPECTION_HINT}`,
      );
    }
  } else {
    let repositoryMetadataFound: boolean;
    try {
      repositoryMetadataFound = await hasGitWorktreeMarker(bindingCwd)
        || await hasBareGitRepositoryMetadata(bindingCwd);
    } catch {
      throw gitProbeExitFailure("确认主群 Git 作用域", result.exitCode);
    }
    if (repositoryMetadataFound || !isNoGitRepositoryDiagnostic(result.stderr)) {
      throw gitProbeExitFailure("确认主群 Git 作用域", result.exitCode);
    }
  }

  const scopeName = basename(scopeRoot).toLowerCase() || "unknown";
  return { bindingCwd, name: scopeName };
}


export async function prepareThreadWorkspaceScope(
  host: ThreadWorkspaceHost,
  groupId: string,
  plan: ThreadWorkspaceCreatePlan,
  signal: AbortSignal,
): Promise<void> {
  if (plan.layout !== "shared") return;
  plan.sharedScope = await resolveSharedScopeName(host, groupId, signal);
}


async function validateWorkspaceParent(
  stateDir: string,
  signal: AbortSignal,
  purpose = "共享工作区入口",
): Promise<void> {
  rejectRedirectedGitEnvironment();
  let candidate = stateDir;
  const parent = join(stateDir, "thread-workspaces");
  let parentExists = true;
  try {
    await lstat(parent);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      parentExists = false;
    } else {
      throw new Error(`无法验证${purpose}路径，拒绝创建`);
    }
  }
  if (parentExists) {
    try {
      candidate = await realpath(parent);
      if (candidate !== parent) {
        throw new Error(`${purpose}父目录不是规范路径，拒绝创建`);
      }
      if (!(await stat(candidate)).isDirectory()) {
        throw new Error(`${purpose}父目录无效，拒绝创建`);
      }
    } catch {
      throw new Error(`无法验证${purpose}路径，拒绝创建`);
    }
  }

  const result = await runCommand(
    ["git", "-C", candidate, "rev-parse", "--show-toplevel"],
    {
      env: gitProbeEnvironment(),
      timeoutMs: INPUT_CHECK_TIMEOUT_MS,
      signal,
      maxOutputBytes: { stdout: 4_096, stderr: 4_096 },
    },
  );
  if (!result) throw gitProbeLaunchFailure(`验证${purpose}是否位于 Git worktree 外`);
  if (result.timedOut) throw new Error(`${purpose} Git 验证超时；请检查目录后重试`);
  if (result.aborted) throw new Error(`${purpose} Git 验证已取消`);
  if (result.outputExceeded) {
    throw new Error(
      `${purpose} Git 验证输出超出安全上限（Git 退出码 ${result.exitCode}），拒绝创建；请检查 Git 元数据后重试`,
    );
  }
  if (result.exitCode === 0) {
    if (result.stdout.trim().length === 0) {
      throw new Error(`无法验证${purpose}是否位于 Git worktree 内（Git 退出码 0），拒绝创建`);
    }
    throw new Error(`${purpose}位于 Git worktree 内，拒绝创建`);
  }
  let worktreeMarkerFound: boolean;
  let bareRepositoryFound: boolean;
  try {
    worktreeMarkerFound = await hasGitWorktreeMarker(candidate);
    bareRepositoryFound = await hasBareGitRepositoryMetadata(candidate);
  } catch {
    throw gitProbeExitFailure(`确认${purpose}不在 Git worktree 内`, result.exitCode);
  }
  if (worktreeMarkerFound) {
    throw gitProbeExitFailure(`确认${purpose}不在 Git worktree 内`, result.exitCode);
  }
  if (bareRepositoryFound) {
    if (BARE_REPOSITORY_WORKTREE_DIAGNOSTIC.test(result.stderr.trim())) return;
    throw gitProbeExitFailure(`确认${purpose}不在 Git worktree 内`, result.exitCode);
  }
  if (!isNoGitRepositoryDiagnostic(result.stderr)) {
    throw gitProbeExitFailure(`确认${purpose}不在 Git worktree 内`, result.exitCode);
  }
}

async function validateBase(
  repo: string,
  base: string,
  signal?: AbortSignal,
): Promise<void> {
  rejectRedirectedGitEnvironment();
  if (base.length === 0 || base.length > 255 || /\s/u.test(base)) {
    throw new Error("projects[].base must be a non-empty Git ref without whitespace");
  }
  const result = await runCommand(
    ["git", "-C", repo, "rev-parse", "--verify", "--end-of-options", `${base}^{commit}`],
    {
      env: gitProbeEnvironment(),
      timeoutMs: INPUT_CHECK_TIMEOUT_MS,
      ...(signal === undefined ? {} : { signal }),
      maxOutputBytes: { stdout: 4_096, stderr: 4_096 },
    },
  );
  if (!result) throw gitProbeLaunchFailure("验证 projects[].base");
  if (result.timedOut) throw new Error("projects[].base Git 验证超时；请检查仓库状态后重试");
  if (result.aborted) throw new Error("projects[].base Git 验证已取消");
  if (result.outputExceeded) {
    throw new Error("projects[].base Git 验证输出超出安全上限；请检查仓库状态后重试");
  }
  if (result.exitCode !== 0) {
    throw gitProbeExitFailure("验证 projects[].base", result.exitCode);
  }
  if (result.stdout.trim().length === 0) {
    throw new Error("projects[].base 未解析为仓库中的 commit（Git 退出码 0）；请检查 ref 后重试");
  }
}

/** Validates every workspace argument before create-thread can allocate a remote thread. */
export async function validateThreadCreation(
  args: Record<string, unknown>,
  callerCwd: string,
  legacyWorktreeName: string | undefined,
  signal?: AbortSignal,
): Promise<ValidatedThreadCreation> {
  rejectRedirectedGitEnvironment();
  for (const key of Object.keys(args)) {
    if (!["action", "name", "worktree_name", "projects", "layout", "background", "listen"].includes(key)) {
      throw new Error(`create-thread contains unsupported field: ${key}`);
    }
  }
  const listenValue = optionalString(args, "listen");
  if (
    listenValue !== undefined
    && listenValue !== "off"
    && listenValue !== "merge"
    && listenValue !== "task"
  ) {
    throw new Error("listen must be off, merge or task");
  }
  const listen = listenValue ?? "merge";
  const layout = optionalString(args, "layout");
  if (layout !== undefined && layout !== "shared" && layout !== "separate") {
    throw new Error("layout must be shared or separate");
  }
  const backgroundValue = optionalString(args, "background");
  const background = backgroundValue?.trim();
  if (
    backgroundValue !== undefined &&
    (
      background === undefined ||
      background.length === 0 ||
      background.length > MAX_BACKGROUND_CHARS ||
      /[\u0000-\u001f\u007f]/u.test(background)
    )
  ) {
    throw new Error(`background must contain 1-${MAX_BACKGROUND_CHARS} printable characters`);
  }

  const rawProjects = args.projects;
  if (rawProjects === undefined) {
    if (layout !== undefined) throw new Error("layout requires projects");
    if (legacyWorktreeName === undefined) throw new Error("create-thread requires worktree_name");
    const callerDir = await realpath(callerCwd);
    const repo = await canonicalRepository(callerDir, signal);
    return {
      workspace: {
        layout: "single",
        projects: [{ name: legacyWorktreeName, repo }],
        background: background ?? DEFAULT_BACKGROUND,
        legacyWorktreeName,
        worktreeNameSeed: normalizedTaskSlug(legacyWorktreeName),
      },
      listen,
      ...(background === undefined ? {} : { background }),
    };
  }
  if (!Array.isArray(rawProjects) || rawProjects.length === 0) {
    throw new Error("projects must be a non-empty array");
  }
  if (rawProjects.length > 1 && layout === undefined) {
    throw new Error("layout is required when projects contains more than one project");
  }
  const taskName = optionalString(args, "worktree_name")?.trim();
  if (taskName === undefined || taskName.length === 0) {
    throw new Error("projects requires a full worktree_name task slug");
  }
  if (taskName.length > MAX_NORMALIZED_SLUG_CHARS) {
    throw new Error(
      `worktree_name must be at most ${MAX_NORMALIZED_SLUG_CHARS} characters; provide a shorter complete semantic name`,
    );
  }
  const taskSlug = normalizedTaskSlug(taskName);

  const rawNames = new Set<string>();
  const projectSlugs = new Set<string>();
  const parsedProjects: Array<{ name: string; repo: string; base?: string }> = [];
  for (const [index, value] of rawProjects.entries()) {
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      throw new Error(`projects[${index}] must be an object`);
    }
    const project = value as Record<string, unknown>;
    if (Object.keys(project).some((key) => key !== "name" && key !== "repo" && key !== "base")) {
      throw new Error(`projects[${index}] contains an unsupported field`);
    }
    if (typeof project.name !== "string") throw new Error(`projects[${index}].name must be a string`);
    const name = project.name.trim();
    if (name.length === 0 || name.length > MAX_PROJECT_NAME_CHARS) {
      throw new Error(`projects[${index}].name must contain 1-${MAX_PROJECT_NAME_CHARS} characters`);
    }
    const slug = worktreeSlug(name);
    if (slug.length === 0) {
      throw new Error(`projects[${index}].name must contain ASCII letters or digits`);
    }
    if (slug.length > MAX_NORMALIZED_SLUG_CHARS) {
      throw new Error(
        `projects[${index}].name normalized slug must be at most ${MAX_NORMALIZED_SLUG_CHARS} characters`,
      );
    }
    if (rawNames.has(name) || projectSlugs.has(slug)) {
      throw new Error("project names must have unique normalized ASCII slugs");
    }
    rawNames.add(name);
    projectSlugs.add(slug);
    if (typeof project.repo !== "string" || project.repo.trim().length === 0) {
      throw new Error(`projects[${index}].repo must be a non-empty absolute path`);
    }
    let base: string | undefined;
    if (project.base !== undefined) {
      if (typeof project.base !== "string") throw new Error(`projects[${index}].base must be a string`);
      base = project.base.trim();
    }
    parsedProjects.push({ name, repo: project.repo.trim(), ...(base === undefined ? {} : { base }) });
  }

  const projects: ThreadWorkspaceCreatePlan["projects"] = [];
  for (const project of parsedProjects) {
    const repo = await canonicalRepository(project.repo, signal);
    if (project.base !== undefined) await validateBase(repo, project.base, signal);
    projects.push({
      name: project.name,
      repo,
      ...(project.base === undefined ? {} : { base: project.base }),
    });
  }

  return {
    workspace: {
      layout: layout ?? "single",
      projects,
      background: background ?? DEFAULT_BACKGROUND,
      worktreeNameSeed: taskSlug,
    },
    listen,
    ...(background === undefined ? {} : { background }),
  };
}

/** Accepts a durable append request and schedules it behind the source turn without waiting for it. */
export async function expandThreadWorkspace(
  host: ThreadWorkspaceOperationHost,
  task: TaskRecord,
  target: ChatTarget,
  args: Record<string, unknown>,
  signal: AbortSignal,
  toolCallId?: string,
): Promise<string> {
  if (
    args.action !== "thread-workspace-add"
    || Object.keys(args).some((key) =>
      key !== "action" && key !== "worktree_name" && key !== "projects" && key !== "short_id"
    )
  ) throw new Error("thread-workspace-add 参数无效");
  const groupId = threadParentGroupId(target.channelId);
  const shortId = threadShortId(target.channelId);
  if (target.channelType !== 5 || groupId === null || shortId === null) {
    throw new Error("thread-workspace-add 目标不是有效子区");
  }
  if (args.short_id !== undefined && args.short_id !== shortId) {
    throw new Error("short_id 与目标子区不匹配");
  }
  const callerGroupId = task.channelType === 2
    ? task.channelId
    : task.channelType === 5
      ? threadParentGroupId(task.channelId)
      : null;

  const persistedTask = host.store.getTask(task.id);
  if (
    task.botUid !== host.botUid
    || callerGroupId !== groupId
    || persistedTask === null
    || persistedTask.botUid !== task.botUid
    || persistedTask.channelType !== task.channelType
    || persistedTask.channelId !== task.channelId
    || persistedTask.messageId !== task.messageId
    || persistedTask.senderId !== task.senderId
    || (persistedTask.state !== "running" && (persistedTask.state as string) !== "started")
  ) throw new Error("thread-workspace-add 只能由当前运行的群或同群子区任务发起");
  const rawName = optionalString(args, "worktree_name")?.trim();
  if (rawName === undefined || rawName.length === 0) {
    throw new Error("thread-workspace-add requires worktree_name");
  }
  const validated = await validateThreadCreation(
    { action: "thread-workspace-add", worktree_name: rawName, projects: args.projects, layout: "shared" },
    "",
    undefined,
    signal,
  );
  const plan = validated.workspace;
  plan.layout = "shared";

  const nativeToolCallId = toolCallId?.trim();
  const toolId = createHash("sha256")
    .update(JSON.stringify(nativeToolCallId === undefined || nativeToolCallId.length === 0
      ? [task.id, target.channelId, rawName, plan.projects]
      : [task.id, target.channelId, nativeToolCallId]))
    .digest("hex");
  const operationId = `workspace-add-${createHash("sha256")
    .update(`${host.botUid}\0${target.channelId}\0${toolId}`)
    .digest("hex")}`;
  const prior = host.store.getThreadWorkspaceOperation(host.botUid, operationId);
  if (prior !== null) {
    if (
      prior.taskId !== task.id
      || prior.channelId !== target.channelId
      || prior.worktreeNameSeed !== plan.worktreeNameSeed
      || JSON.stringify(prior.projects) !== JSON.stringify(plan.projects)
    ) throw new Error("thread-workspace-add toolCallId was replayed with different arguments");
    if (prior.status === "queued" || prior.status === "running") {
      host.scheduleThreadWorkspaceOperation(prior);
    }
    return JSON.stringify({
      accepted: true,
      status: prior.status,
      queued: prior.status === "queued" || prior.status === "running",
      operation_id: prior.id,
    });
  }

  const workspace = host.store.getThreadWorkspace(host.botUid, target);
  const binding = host.store.getBinding(host.botUid, target);
  if (workspace === null || workspace.status !== "ready" || binding === null) {
    throw new Error("子区工作区或绑定尚未就绪，无法追加项目");
  }
  if (!host.worktrees) throw new Error("本部署未配置隔离工作区能力");
  if (workspace.projects.length === 0 || workspace.projects.some(project =>
    !project.created || project.path === null || project.branch === null
  )) throw new Error("现有子区项目未全部就绪，拒绝追加");

  const existingSlugs = new Set(workspace.projects.map(projectDirectoryName));
  for (const project of plan.projects) {
    if (existingSlugs.has(worktreeSlug(project.name))) {
      throw new Error(`project name already exists in this thread workspace: ${project.name}`);
    }
  }
  const bindingCwd = await realpath(binding.cwd);
  if (bindingCwd !== binding.cwd || !(await stat(bindingCwd)).isDirectory()) {
    throw new Error("子区绑定目录已被替换或不存在，拒绝迁移");
  }

  const converting = workspace.layout !== "shared";
  let entryPath: string | null = null;
  let workspaceRoot: string | null = null;
  let stateDir: string | null = null;
  let scopeName: string | null = null;
  if (!converting) {
    if (workspace.entryPath === null) throw new Error("shared 工作区缺少受管入口");
    entryPath = await realpath(workspace.entryPath);
    if (entryPath !== workspace.entryPath || bindingCwd !== entryPath) {
      throw new Error("子区绑定已移出受管 shared 入口，拒绝覆盖外部变更");
    }
    workspaceRoot = workspace.workspaceRoot ?? null;
  } else {
    if (!workspace.projects.some(project => pathContains(project.path!, bindingCwd))) {
      throw new Error("子区绑定已移出原项目工作区，拒绝覆盖外部变更");
    }
    for (const project of workspace.projects) await verifyOwnedProject(project, signal);
    const scopePlan: ThreadWorkspaceCreatePlan = {
      layout: "shared",
      projects: plan.projects,
      background: DEFAULT_BACKGROUND,
      worktreeNameSeed: plan.worktreeNameSeed,
    };
    await prepareThreadWorkspaceScope(host, groupId, scopePlan, signal);
    if (scopePlan.sharedScope === undefined) throw new Error("无法解析 shared 工作区作用域");
    stateDir = await realpath(host.stateDir);
    scopeName = scopePlan.sharedScope.name;
  }

  const operationInput = {
    id: operationId,
    botUid: host.botUid,
    channelType: 5 as const,
    channelId: target.channelId,
    groupId,
    toolCallId: toolId,
    taskId: task.id,
    worktreeNameSeed: plan.worktreeNameSeed,
    projects: plan.projects,
    expectedWorkspace: workspace,
    expectedBinding: binding,
    candidateBinding: { ...binding },
  };
  let accepted: { operation: ThreadWorkspaceOperationRecord; created: boolean };
  if (converting) {
    const allocationStateDir = stateDir!;
    const sharedScopeName = scopeName!;
    accepted = await withSharedEntryAllocationLock(allocationStateDir, async () => {
      const reservedPaths = new Set<string>();
      for (const owned of host.store.listThreadWorkspaces(host.botUid)) {
        if (owned.workspaceRoot !== null && owned.workspaceRoot !== undefined) {
          reservedPaths.add(owned.workspaceRoot);
        }
        if (owned.entryPath !== null) reservedPaths.add(owned.entryPath);
        for (const project of owned.projects) {
          if (project.priorWorkspaceRoot != null) reservedPaths.add(project.priorWorkspaceRoot);
        }
      }
      for (const pending of host.store.listThreadWorkspaceOperations(host.botUid)) {
        if (pending.status !== "queued" && pending.status !== "running" && pending.status !== "unknown") continue;
        if (pending.candidateWorkspace.workspaceRoot != null) {
          reservedPaths.add(pending.candidateWorkspace.workspaceRoot);
        }
        if (pending.candidateWorkspace.entryPath !== null) {
          reservedPaths.add(pending.candidateWorkspace.entryPath);
        }
        for (const project of pending.candidateWorkspace.projects) {
          if (project.priorWorkspaceRoot != null) reservedPaths.add(project.priorWorkspaceRoot);
        }
      }

      const parent = join(allocationStateDir, "thread-workspaces");
      for (let suffix = 1; ; suffix += 1) {
        const name = suffix === 1 ? plan.worktreeNameSeed : `${plan.worktreeNameSeed}-${suffix}`;
        const candidateRoot = join(parent, name);
        if (reservedPaths.has(candidateRoot)) continue;
        try {
          await lstat(candidateRoot);
          continue;
        } catch (error) {
          if (errorCode(error) !== "ENOENT") throw error;
        }
        const candidateEntry = join(candidateRoot, sharedScopeName);
        try {
          return host.store.acceptThreadWorkspaceOperation({
            ...operationInput,
            candidateWorkspace: expansionCandidateWorkspace(
              workspace,
              plan.projects,
              candidateEntry,
              candidateRoot,
              true,
            ),
          });
        } catch (error) {
          if (error instanceof Error && error.message === "shared workspace root is already reserved") {
            reservedPaths.add(candidateRoot);
            continue;
          }
          throw error;
        }
      }
    });
  } else {
    accepted = host.store.acceptThreadWorkspaceOperation({
      ...operationInput,
      candidateWorkspace: expansionCandidateWorkspace(
        workspace,
        plan.projects,
        entryPath!,
        workspaceRoot,
        false,
      ),
    });
  }
  host.scheduleThreadWorkspaceOperation(accepted.operation);
  return JSON.stringify({
    accepted: true,
    status: accepted.operation.status,
    queued: accepted.operation.status === "queued" || accepted.operation.status === "running",
    operation_id: accepted.operation.id,
  });
}

function expansionCandidateWorkspace(
  existing: ThreadWorkspaceRecord,
  requested: ThreadWorkspaceCreatePlan["projects"],
  entryPath: string,
  workspaceRoot: string | null,
  converting: boolean,
): ThreadWorkspaceRecord {
  const additions: ThreadWorkspaceProjectRecord[] = requested.map(project => ({
    ...project,
    path: join(entryPath, projectDirectoryName(project)),
    branch: null,
    created: false,
  }));
  const existingProjects = existing.projects.map(project => converting
    ? {
      ...project,
      ...(existing.workspaceRoot == null ? {} : { priorWorkspaceRoot: existing.workspaceRoot }),
      accessPath: join(entryPath, projectDirectoryName(project)),
      accessTarget: project.path!,
    }
    : { ...project });
  return {
    ...existing,
    layout: "shared",
    status: "preparing",
    workspaceRoot,
    entryPath,
    error: null,
    projects: [...existingProjects, ...additions],
  };
}

/** Runs one already-accepted operation; all uncertain side effects remain durable and blocked. */
export async function runThreadWorkspaceOperation(
  host: ThreadWorkspaceOperationHost,
  operationId: string,
  signal: AbortSignal,
  isUserCancellationRequested: () => boolean = () => false,
): Promise<void> {
  const initialOperation = host.store.getThreadWorkspaceOperation(host.botUid, operationId);
  if (
    initialOperation === null
    || (
      initialOperation.status !== "queued"
      && !(initialOperation.status === "running" && initialOperation.cancelRequested)
    )
  ) return;
  let operation: ThreadWorkspaceOperationRecord = initialOperation;
  if (operation.status === "queued") {
    operation = updateWorkspaceOperation(host, operation, { status: "running" });
    operation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
  }
  const recoveryHasCreatedProjects = initialOperation.phase === "project-created";
  const verifyRecoveredCreatedProjects = async (): Promise<boolean> => {
    if (!recoveryHasCreatedProjects) return true;
    if (await verifyCreatedExpansionProjects(operation)) return true;
    markWorkspaceOperationUnknown(
      host,
      operation,
      "a previously created project changed before recovered workspace publication",
    );
    return false;
  };
  let confirmedEffects = operation.phase === "entry-root-created"
    || operation.phase === "entry-create-intent"
    || operation.phase === "entry-created"
    || operation.phase === "alias-created"
    || operation.phase === "project-created"
    || operation.phase === "move-confirmed"
    || operation.candidateWorkspace.projects.some(project =>
      project.created && operation.projects.some(requested => requested.name === project.name)
    );
  const cancelWithoutFurtherEffects = async (detail: string): Promise<void> => {
    operation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
    if (operation.status === "unknown") {
      host.blockOperationResources(operation);
      return;
    }
    if (operation.status !== "running") return;
    if (
      operation.phase === "entry-creating"
      || operation.phase === "alias-creating"
      || operation.phase === "entry-create-intent"
      || operation.phase === "project-creating"
    ) {
      markWorkspaceOperationUnknown(host, operation, "取消时资源创建结果未知");
      return;
    }
    if (operation.phase === "move-dispatch-intent" && operation.workerLedgerId !== null) {
      const ledger = host.store.getWorkerLedger(host.botUid, operation.workerLedgerId);
      if (ledger !== null) {
        markWorkspaceOperationUnknown(host, operation, "取消时原生 /move 结果未知");
        return;
      }
    }
    if (operation.phase === "project-process-exited") {
      const reconciled = await reconcileExitedProject(host, operation);
      if (reconciled === "unknown") {
        markWorkspaceOperationUnknown(host, operation, "worktree 进程已退出但创建结果无法确认");
        return;
      }
      operation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
      confirmedEffects = true;
    }
    if (operation.phase === "move-confirmed") {
      await publishConfirmedWorkspaceMove(host, operation, "live");
      return;
    }
    finishWorkspaceOperation(host, operation, "cancelled", confirmedEffects, false, detail);
  };
  try {
    if (initialOperation.phase === "move-confirmed") {
      await publishConfirmedWorkspaceMove(host, operation, "recovery");
      return;
    }
    if (!(await verifyRecoveredCreatedProjects())) return;
    const task = host.store.getTask(operation.taskId);
    if (
      task?.state === "cancelled"
      || operation.cancelRequested
      || isUserCancellationRequested()
    ) {
      await cancelWithoutFurtherEffects(
        task?.state === "cancelled" ? "来源任务已取消" : "目标聊天已取消子区工作区追加操作",
      );
      return;
    }
    assertWorkspaceOperationSnapshot(host, operation);
    if (!host.worktrees) throw new Error("本部署未配置隔离工作区能力");
    rejectRedirectedGitEnvironment();
    if (operation.phase === "project-process-exited") {
      const reconciled = await reconcileExitedProject(host, operation);
      if (reconciled === "unknown") {
        markWorkspaceOperationUnknown(host, operation, "已退出的 worktree 结果无法确认");
        return;
      }
      operation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
      confirmedEffects = true;
    }
    if (
      host.store.getTask(operation.taskId)?.state === "cancelled"
      || host.store.getThreadWorkspaceOperation(host.botUid, operation.id)?.cancelRequested
      || isUserCancellationRequested()
    ) {
      await cancelWithoutFurtherEffects(
        host.store.getTask(operation.taskId)?.state === "cancelled"
          ? "来源任务已取消"
          : "目标聊天已取消子区工作区追加操作",
      );
      return;
    }

    const converting = operation.expectedWorkspace.layout !== "shared";
    if (converting) {
      await ensureExpansionEntry(host, operation, signal, next => {
        operation = next;
        if (next.phase === "entry-root-created") confirmedEffects = true;
      });
      await ensureExpansionAliases(host, operation, signal, next => { operation = next; });
      confirmedEffects = true;
    }
    await createExpansionProjects(host, operation, signal, next => {
      operation = next;
      if (next.phase === "project-created") confirmedEffects = true;
    });
    if (operation.status === "unknown") {
      host.blockOperationResources(operation);
      return;
    }
    operation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
    if (
      host.store.getTask(operation.taskId)?.state === "cancelled"
      || operation.cancelRequested
      || isUserCancellationRequested()
    ) {
      await cancelWithoutFurtherEffects(
        host.store.getTask(operation.taskId)?.state === "cancelled"
          ? "来源任务已取消"
          : "目标聊天已取消子区工作区追加操作",
      );
      return;
    }

    if (converting && operation.phase !== "move-confirmed") {
      if (signal.aborted) throw signal.reason ?? new Error("workspace expansion aborted");
      const workerLedgerId = randomUUID();
      operation = updateWorkspaceOperation(host, operation, {
        phase: "move-dispatch-intent",
        workerLedgerId,
      });
      const moved = await host.moveThreadWorkspaceBinding(
        { channelType: 5, channelId: operation.channelId },
        operation.expectedBinding,
        operation.candidateWorkspace.entryPath!,
        workerLedgerId,
        signal,
      );
      operation = updateWorkspaceOperation(host, operation, {
        candidateBinding: moved,
        phase: "move-confirmed",
        workerLedgerId: null,
      });
      confirmedEffects = true;
      operation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
      if (operation.cancelRequested || isUserCancellationRequested()) {
        await cancelWithoutFurtherEffects("目标聊天已取消子区工作区追加操作");
        return;
      }
    }
    if (!(await verifyRecoveredCreatedProjects())) return;
    if (operation.phase === "move-confirmed") {
      await publishConfirmedWorkspaceMove(host, operation, "live");
      return;
    }

    operation = {
      ...operation,
      candidateWorkspace: {
        ...operation.candidateWorkspace,
        status: "ready",
        error: null,
        projects: operation.candidateWorkspace.projects.map(project => ({ ...project })),
      },
    };
    const completed = host.store.finishThreadWorkspaceOperation(
      operation,
      "complete",
      true,
      converting,
    );
    if (completed === null) {
      markWorkspaceOperationUnknown(host, operation, "绑定或工作区所有权发生变化，无法原子发布");
    } else {
      host.releaseThreadWorkspaceOperationBlock(operation.id);
    }
  } catch (error) {
    const current = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
    if (current.status === "unknown") return;
    operation = current;
    const aborted = signal.aborted;
    const userCancelled = current.cancelRequested
      || isUserCancellationRequested()
      || host.store.getTask(current.taskId)?.state === "cancelled";
    if (
      current.phase === "entry-creating"
      || current.phase === "entry-create-intent"
      || current.phase === "alias-creating"
      || current.phase === "project-creating"
    ) {
      markWorkspaceOperationUnknown(host, current, "资源创建阶段中断，副作用结果未知");
      return;
    }
    if (current.phase === "move-dispatch-intent" && current.workerLedgerId !== null) {
      const ledger = host.store.getWorkerLedger(host.botUid, current.workerLedgerId);
      if (ledger !== null) {
        markWorkspaceOperationUnknown(host, current, "原生 /move 已派发，结果未知");
        return;
      }
    }
    if (userCancelled) {
      await cancelWithoutFurtherEffects(
        host.store.getTask(current.taskId)?.state === "cancelled"
          ? "来源任务已取消"
          : "目标聊天已取消子区工作区追加操作",
      );
      return;
    }
    if (aborted && current.phase === "project-process-exited") {
      const reconciled = await reconcileExitedProject(host, current).catch(() => "unknown");
      if (reconciled === "unknown") {
        markWorkspaceOperationUnknown(host, current, "worktree 进程已退出但创建结果无法确认");
        return;
      }
      confirmedEffects = true;
      operation = host.store.getThreadWorkspaceOperation(host.botUid, current.id) ?? current;
    }
    if (aborted) {
      updateWorkspaceOperation(host, operation, { status: "queued", error: null });
      return;
    }
    const detail = boundedError(error, "thread workspace expansion failed");
    if (current.phase === "move-confirmed") {
      markWorkspaceOperationUnknown(host, current, detail);
      return;
    }
    if (confirmedEffects) {
      operation = {
        ...operation,
        candidateWorkspace: {
          ...operation.candidateWorkspace,
          status: "failed",
          error: detail,
        },
        error: detail,
      };
      const finalized = host.store.finishThreadWorkspaceOperation(
        operation,
        "failed",
        true,
        false,
      );
      if (finalized === null) markWorkspaceOperationUnknown(host, operation, detail);
      else host.releaseThreadWorkspaceOperationBlock(operation.id);
      return;
    }
    finishWorkspaceOperation(host, operation, "failed", false, false, detail);
  }
}

async function ensureExpansionEntry(
  host: ThreadWorkspaceOperationHost,
  initial: ThreadWorkspaceOperationRecord,
  signal: AbortSignal,
  update: (operation: ThreadWorkspaceOperationRecord) => void,
): Promise<void> {
  let operation = initial;
  const root = operation.candidateWorkspace.workspaceRoot;
  const entry = operation.candidateWorkspace.entryPath;
  if (root == null || entry == null || !pathContains(root, entry)) {
    throw new Error("候选 shared 入口路径无效");
  }
  if (operation.phase === "accepted") {
    operation = updateWorkspaceOperation(host, operation, { phase: "entry-creating" });
    update(operation);
    await validateWorkspaceParent(await realpath(host.stateDir), signal);
    await mkdir(dirname(root), { recursive: true });
    const parent = await realpath(dirname(root));
    if (parent !== dirname(root)) throw new Error("共享工作区任务根父目录被替换");
    await mkdir(root);
    if (await realpath(root) !== root || !(await stat(root)).isDirectory()) {
      throw new Error("共享工作区任务根路径被替换");
    }
    operation = updateWorkspaceOperation(host, operation, { phase: "entry-root-created" });
    update(operation);
  } else if (operation.phase === "entry-root-created") {
    if (await realpath(root) !== root || !(await stat(root)).isDirectory()) {
      throw new Error("已登记的共享工作区任务根丢失或被替换");
    }
  } else if (operation.phase === "entry-create-intent") {
    throw new Error("共享工作区作用域入口创建结果未知");
  } else if (operation.phase === "entry-created" || operation.phase === "alias-created"
    || operation.phase === "project-not-started" || operation.phase === "project-created"
    || operation.phase === "move-confirmed") {
    return;
  } else if (operation.phase !== "entry-creating") {
    throw new Error("共享工作区入口处于未知阶段");
  } else {
    throw new Error("共享工作区根目录创建结果未知");
  }
  if (signal.aborted) throw signal.reason ?? new Error("workspace expansion aborted");
  const rootReal = await realpath(root);
  if (rootReal !== root || !(await stat(rootReal)).isDirectory()) {
    throw new Error("共享工作区任务根路径无效");
  }
  operation = updateWorkspaceOperation(host, operation, { phase: "entry-create-intent" });
  update(operation);
  try {
    await mkdir(entry);
  } catch (error) {
    operation = updateWorkspaceOperation(host, operation, { phase: "entry-root-created" });
    update(operation);
    throw error;
  }
  if (await realpath(entry) !== entry || !(await stat(entry)).isDirectory()) {
    throw new Error("共享工作区作用域入口被替换");
  }
  operation = updateWorkspaceOperation(host, operation, { phase: "entry-created" });
  update(operation);
}

async function ensureExpansionAliases(
  host: ThreadWorkspaceOperationHost,
  initial: ThreadWorkspaceOperationRecord,
  signal: AbortSignal,
  update: (operation: ThreadWorkspaceOperationRecord) => void,
): Promise<void> {
  let operation = initial;
  for (const project of operation.candidateWorkspace.projects) {
    if (project.accessPath === undefined || project.accessTarget === undefined) continue;
    if (signal.aborted) throw signal.reason ?? new Error("workspace expansion aborted");
    const target = await realpath(project.accessTarget);
    if (target !== project.accessTarget) throw new Error("原项目工作区路径已变化，拒绝创建别名");
    try {
      const details = await lstat(project.accessPath);
      if (!details.isSymbolicLink() || await realpath(project.accessPath) !== target) {
        throw new Error("受管项目别名已存在且目标不匹配，拒绝覆盖");
      }
      continue;
    } catch (error) {
      if (errorCode(error) !== "ENOENT") throw error;
    }
    operation = updateWorkspaceOperation(host, operation, { phase: "alias-creating" });
    update(operation);
    await symlink(target, project.accessPath, "dir");
    const link = await lstat(project.accessPath);
    if (!link.isSymbolicLink() || await realpath(project.accessPath) !== target) {
      throw new Error("受管项目别名创建后验证失败");
    }
    operation = updateWorkspaceOperation(host, operation, { phase: "alias-created" });
    update(operation);
  }
}

async function createExpansionProjects(
  host: ThreadWorkspaceOperationHost,
  initial: ThreadWorkspaceOperationRecord,
  signal: AbortSignal,
  update: (operation: ThreadWorkspaceOperationRecord) => void,
): Promise<void> {
  let operation = initial;
  const shortId = threadShortId(operation.channelId);
  if (shortId === null) throw new Error("workspace operation has invalid thread identity");
  for (const requested of operation.projects) {
    let project = operation.candidateWorkspace.projects.find(item => item.name === requested.name);
    if (project === undefined) throw new Error("候选项目所有权记录丢失");
    if (project.created) continue;
    if (signal.aborted) throw signal.reason ?? new Error("workspace expansion aborted");
    if (project.path === null) throw new Error("候选 worktree 路径未持久化");
    const requestedPath = project.path;
    let createReturned = false;
    operation = updateWorkspaceOperation(host, operation, {
      phase: "project-not-started",
      processIdentity: null,
    });
    update(operation);
    const lifecycle: WorktreeCreateLifecycle = {
      beforeSpawn: cwd => {
        if (cwd !== requested.repo) throw new Error("worktree create cwd differs from the validated repository");
        operation = updateWorkspaceOperation(host, operation, {
          phase: "project-creating",
          processIdentity: null,
        });
        update(operation);
      },
      onSpawn: process => {
        if (process.cwd !== requested.repo) throw new Error("worktree process cwd differs from its repository");
        operation = updateWorkspaceOperation(host, operation, {
          phase: "project-creating",
          processIdentity: process,
        });
        update(operation);
      },
      onConfirmedExit: () => {
        if (operation.processIdentity === null) {
          throw new Error("worktree exit lacks the exact spawned process identity");
        }
        operation = updateWorkspaceOperation(host, operation, {
          phase: "project-process-exited",
        });
        update(operation);
      },
      onNotSpawned: () => {
        operation = updateWorkspaceOperation(host, operation, {
          phase: "project-not-started",
          processIdentity: null,
        });
        update(operation);
      },
      onUnknown: () => {
        operation = updateWorkspaceOperation(host, operation, {
          status: "unknown",
          error: "worktree create child process outcome is unknown",
        });
        update(operation);
      },
    };
    const request: ThreadWorkspaceRequest = {
      baseDir: requested.repo,
      label: operation.worktreeNameSeed,
      threadId: shortId,
      path: requestedPath,
      operationId: operation.id,
      ...(requested.base === undefined ? {} : { base: requested.base }),
      onPlanned: planned => {
        if (
          !isAbsolute(planned.cwd)
          || planned.cwd !== requestedPath
          || planned.repo !== requested.repo
          || planned.branch.length === 0
        ) throw new Error("WorktreePort planned a path/repository outside the durable candidate");
        const projects = operation.candidateWorkspace.projects.map(item => item.name === requested.name
          ? { ...item, path: planned.cwd, branch: planned.branch, created: false }
          : item);
        operation = updateWorkspaceOperation(host, operation, {
          candidateWorkspace: { ...operation.candidateWorkspace, projects },
        });
        update(operation);
      },
      lifecycle,
    };
    try {
      rejectRedirectedGitEnvironment();
      const created = await host.worktrees!.create(request, signal);
      createReturned = true;
      const canonical = await realpath(created.cwd);
      const plannedProject = operation.candidateWorkspace.projects.find(item => item.name === requested.name);
      if (
        plannedProject === undefined
        || canonical !== requestedPath
        || !(await stat(canonical)).isDirectory()
        || created.branch.length === 0
        || (plannedProject.branch !== null && plannedProject.branch !== created.branch)
      ) throw new Error("WorktreePort 创建路径与已登记候选不一致");
      if (
        operation.phase !== "project-process-exited"
        || operation.processIdentity === null
        || operation.processIdentity.cwd !== requested.repo
      ) throw new Error("worktree create returned without durable exact process-exit evidence");
      const ownedProject = {
        ...plannedProject,
        path: canonical,
        branch: created.branch,
        created: true,
      };
      await verifyOwnedProject(ownedProject, signal);
      const receipt: ThreadWorkspaceCreateOperationReceipt = {
        version: 1,
        operationId: operation.id,
        repoRoot: requested.repo,
        path: canonical,
        branch: created.branch,
        base: requested.base ?? null,
        label: operation.worktreeNameSeed,
        threadId: shortId,
      };
      await writeThreadWorkspaceCreateOperationReceipt(receipt);
      if (!(await threadWorkspaceCreateOperationReceiptMatches(receipt))) {
        throw new Error("exact workspace-add create receipt could not be verified");
      }
      await verifyOwnedProject(ownedProject, signal, receipt);
      const projects = operation.candidateWorkspace.projects.map(item => item.name === requested.name
        ? { ...item, path: canonical, branch: created.branch, created: true }
        : item);
      operation = updateWorkspaceOperation(host, operation, {
        candidateWorkspace: { ...operation.candidateWorkspace, projects },
        phase: "project-created",
      });
      update(operation);
    } catch (error) {
      const current = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
      if (
        current.status === "unknown"
        || (current.processIdentity !== null && current.phase !== "project-process-exited")
      ) {
        if (current.status !== "unknown") markWorkspaceOperationUnknown(host, current, "worktree create result is unknown");
        update(host.store.getThreadWorkspaceOperation(host.botUid, current.id) ?? {
          ...current,
          status: "unknown",
        });
        return;
      }
      if (createReturned && current.phase !== "project-process-exited") {
        markWorkspaceOperationUnknown(host, current, "worktree create returned without a reconcilable operation receipt");
        update(host.store.getThreadWorkspaceOperation(host.botUid, current.id) ?? current);
        return;
      }
      if (current.phase === "project-process-exited") {
        const reconciled = await reconcileExitedProject(host, current).catch(() => "unknown");
        if (reconciled === "created") {
          update(host.store.getThreadWorkspaceOperation(host.botUid, current.id) ?? current);
          continue;
        }
        if (reconciled === "unknown") {
          markWorkspaceOperationUnknown(host, current, "worktree process exited but result cannot be verified");
          update(host.store.getThreadWorkspaceOperation(host.botUid, current.id) ?? current);
          return;
        }
        operation = updateWorkspaceOperation(host, current, { phase: "project-not-started" });
        update(operation);
      }
      throw error;
    }
  }
}

async function reconcileExitedProject(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
): Promise<"created" | "unknown"> {
  const project = operation.candidateWorkspace.projects.find(item =>
    operation.projects.some(requested => requested.name === item.name)
    && !item.created
  );
  if (
    operation.phase !== "project-process-exited"
    || operation.processIdentity === null
    || operation.workerLedgerId !== null
    || project === undefined
    || project.path === null
    || project.branch === null
  ) return "unknown";
  const requested = operation.projects.find(item => item.name === project.name);
  const shortId = threadShortId(operation.channelId);
  if (requested === undefined || shortId === null) return "unknown";
  const receipt: ThreadWorkspaceCreateOperationReceipt = {
    version: 1,
    operationId: operation.id,
    repoRoot: project.repo,
    path: project.path,
    branch: project.branch,
    base: requested.base ?? null,
    label: operation.worktreeNameSeed,
    threadId: shortId,
  };
  try {
    await verifyOwnedProject({ ...project, created: true }, new AbortController().signal, receipt);
  } catch {
    return "unknown";
  }
  const projects = operation.candidateWorkspace.projects.map(item => item.name === project.name
    ? { ...item, created: true }
    : item);
  const next = host.store.updateThreadWorkspaceOperation({
    ...operation,
    candidateWorkspace: { ...operation.candidateWorkspace, projects },
    phase: "project-created",
    status: "running",
  });
  if (next === null) return "unknown";
  return "created";
}

async function verifyOwnedProject(
  project: ThreadWorkspaceProjectRecord,
  signal: AbortSignal,
  receipt?: ThreadWorkspaceCreateOperationReceipt,
): Promise<void> {
  rejectRedirectedGitEnvironment();
  if (project.path === null || project.branch === null || !isAbsolute(project.path)) {
    throw new Error("project lacks a durable worktree path or branch");
  }
  const path = await realpath(project.path);
  if (path !== project.path || !(await stat(path)).isDirectory()) {
    throw new Error("project worktree path was replaced or removed");
  }
  const options = {
    env: gitProbeEnvironment(),
    timeoutMs: INPUT_CHECK_TIMEOUT_MS,
    signal,
    maxOutputBytes: { stdout: 4_096, stderr: 4_096 },
  };
  const top = await runCommand(["git", "-C", path, "rev-parse", "--show-toplevel"], options);
  if (!top) throw gitProbeLaunchFailure("验证项目 worktree");
  if (top.timedOut) throw new Error("项目 worktree Git 验证超时；请检查工作区后重试");
  if (top.aborted) throw new Error("项目 worktree Git 验证已取消");
  if (top.outputExceeded) {
    throw new Error(`项目 worktree Git 验证输出超出安全上限（Git 退出码 ${top.exitCode}）；请检查工作区元数据后重试`);
  }
  if (top.exitCode !== 0) throw gitProbeExitFailure("验证项目 worktree", top.exitCode);
  if (top.stdout.trim() !== path) {
    throw new Error("project path is not the recorded Git worktree");
  }

  const branch = await runCommand(["git", "-C", path, "branch", "--show-current"], options);
  if (!branch) throw gitProbeLaunchFailure("验证项目分支");
  if (branch.timedOut) throw new Error("项目分支 Git 验证超时；请检查工作区后重试");
  if (branch.aborted) throw new Error("项目分支 Git 验证已取消");
  if (branch.outputExceeded) {
    throw new Error(`项目分支 Git 验证输出超出安全上限（Git 退出码 ${branch.exitCode}）；请检查工作区后重试`);
  }
  if (branch.exitCode !== 0) throw gitProbeExitFailure("验证项目分支", branch.exitCode);
  if (branch.stdout.trim() !== project.branch) {
    throw new Error("project branch differs from its recorded ownership");
  }

  const commonDir = async (cwd: string): Promise<string> => {
    const result = await runCommand(
      ["git", "-C", cwd, "rev-parse", "--git-common-dir"],
      options,
    );
    if (!result) throw gitProbeLaunchFailure("验证项目 Git common-dir");
    if (result.timedOut) throw new Error("项目 Git common-dir 验证超时；请检查工作区后重试");
    if (result.aborted) throw new Error("项目 Git common-dir 验证已取消");
    if (result.outputExceeded) {
      throw new Error(`项目 Git common-dir 输出超出安全上限（Git 退出码 ${result.exitCode}）；请检查仓库元数据后重试`);
    }
    if (result.exitCode !== 0) {
      throw gitProbeExitFailure("验证项目 Git common-dir", result.exitCode);
    }
    try {
      return await realpath(resolve(cwd, result.stdout.trim()));
    } catch {
      throw new Error("项目 Git common-dir 路径不可访问；请检查仓库元数据后重试");
    }
  };
  if (await commonDir(path) !== await commonDir(project.repo)) {
    throw new Error("project worktree belongs to a different repository");
  }
  if (
    receipt !== undefined
    && !(await threadWorkspaceCreateOperationReceiptMatches(receipt))
  ) throw new Error("project lacks the exact workspace-add operation receipt");
}

interface WorkspaceOperationAbandonAssessment {
  readonly plan: Record<string, unknown>;
  readonly planId: string;
  readonly question: string;
  readonly resourceObservations: readonly Record<string, unknown>[];
}

function workspaceReconcileStableJson(value: unknown): string {
  if (value === undefined || value === null || typeof value !== "object") {
    return JSON.stringify(value) ?? "null";
  }
  if (Array.isArray(value)) return `[${value.map(workspaceReconcileStableJson).join(",")}]`;
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).filter(key => record[key] !== undefined).sort();
  return `{${keys.map(key => `${JSON.stringify(key)}:${workspaceReconcileStableJson(record[key])}`).join(",")}}`;
}

function workspaceReconcileHash(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

function workspaceAbandonApprovalQuestion(
  host: ThreadWorkspaceOperationHost,
  task: TaskRecord,
  operation: ThreadWorkspaceOperationRecord,
  assessment: WorkspaceOperationAbandonAssessment,
): OwnerApprovalQuestionSpec {
  const sourceId = `workspace-operation-abandon:${workspaceReconcileHash(JSON.stringify([
    host.botUid,
    task.id,
    operation.id,
    assessment.planId,
  ]))}`;
  return ownerApprovalQuestionSpec(
    sourceId,
    assessment.question,
    WORKSPACE_ABANDON_APPROVE_LABEL,
    WORKSPACE_ABANDON_REJECT_LABEL,
  );
}


function workspaceCreateReceipt(
  operation: ThreadWorkspaceOperationRecord,
  project: ThreadWorkspaceProjectRecord,
): ThreadWorkspaceCreateOperationReceipt | null {
  if (project.path === null || project.branch === null) return null;
  const requested = operation.projects.find(item => item.name === project.name);
  const shortId = threadShortId(operation.channelId);
  if (requested === undefined || shortId === null) return null;
  return {
    version: 1,
    operationId: operation.id,
    repoRoot: project.repo,
    path: project.path,
    branch: project.branch,
    base: requested.base ?? null,
    label: operation.worktreeNameSeed,
    threadId: shortId,
  };
}

async function verifyCreatedExpansionProjects(
  operation: ThreadWorkspaceOperationRecord,
): Promise<boolean> {
  for (const project of operation.candidateWorkspace.projects) {
    if (
      !project.created
      || !operation.projects.some(requested => requested.name === project.name)
    ) continue;
    const receipt = workspaceCreateReceipt(operation, project);
    if (receipt === null) return false;
    try {
      await verifyOwnedProject(project, new AbortController().signal, receipt);
    } catch {
      return false;
    }
  }
  return true;
}

async function verifyMoveRecoveryProjectReceipts(
  operation: ThreadWorkspaceOperationRecord,
): Promise<string | null> {
  for (const requested of operation.projects) {
    const name = oneLine(requested.name, MAX_PROJECT_NAME_CHARS);
    const project = operation.candidateWorkspace.projects.find(item => item.name === requested.name);
    if (project === undefined || !project.created) {
      return `新增项目 ${name} 尚无已确认的创建记录`;
    }
    const receipt = workspaceCreateReceipt(operation, project);
    if (receipt === null) return `新增项目 ${name} 缺少精确创建回执`;
    try {
      await verifyOwnedProject(project, new AbortController().signal, receipt);
    } catch (error) {
      return `新增项目 ${name} 验证失败：${boundedError(error, "Git 来源、路径或分支无法确认")}`;
    }
  }
  return null;
}

async function verifyExpansionAliases(
  operation: ThreadWorkspaceOperationRecord,
): Promise<string | null> {
  const entryPath = operation.candidateWorkspace.entryPath;
  for (const project of operation.candidateWorkspace.projects) {
    if (project.accessPath === undefined && project.accessTarget === undefined) continue;
    const name = oneLine(project.name, MAX_PROJECT_NAME_CHARS);
    const accessPath = project.accessPath;
    const accessTarget = project.accessTarget;
    if (
      accessPath === undefined
      || accessTarget === undefined
      || entryPath === null
      || project.path !== accessTarget
      || !directChildPath(entryPath, accessPath)
    ) return `原项目 ${name} 的 alias 登记路径或目标不完整`;
    try {
      const target = await realpath(accessTarget);
      if (target !== accessTarget || !(await stat(target)).isDirectory()) {
        return `原项目 ${name} 的 alias 目标已变化或不存在`;
      }
      const link = await lstat(accessPath);
      if (!link.isSymbolicLink()) return `原项目 ${name} 的 alias 缺失或已被替换`;
      if (await realpath(accessPath) !== target) {
        return `原项目 ${name} 的 alias 未指向登记的 worktree`;
      }
    } catch (error) {
      if (errorCode(error) === "ENOENT") return `原项目 ${name} 的 alias 或其 worktree 目标缺失`;
      return `原项目 ${name} 的 alias 无法核验：${boundedError(error, "路径身份无法确认")}`;
    }
  }
  return null;
}

type WorkspaceMoveRecoveryEvidence =
  | { readonly operation: ThreadWorkspaceOperationRecord }
  | { readonly reason: string };

async function verifyWorkspaceMovePublicationResources(
  operation: ThreadWorkspaceOperationRecord,
): Promise<string | null> {
  const projectFailure = await verifyMoveRecoveryProjectReceipts(operation);
  if (projectFailure !== null) return projectFailure;
  return verifyExpansionAliases(operation);
}

async function verifyWorkspaceMoveRecoveryEvidence(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
): Promise<WorkspaceMoveRecoveryEvidence> {
  const moved = await verifyWorkspaceMoveResult(host, operation);
  if ("reason" in moved) return moved;
  const resourceFailure = await verifyWorkspaceMovePublicationResources(moved.operation);
  if (resourceFailure !== null) return { reason: resourceFailure };
  return moved;
}

interface WorkspaceAbandonPathSnapshot {
  readonly path: string;
  readonly state: "absent" | "present";
  readonly kind?: "directory" | "symlink" | "file" | "other";
  readonly dev?: string;
  readonly ino?: string;
  readonly mode?: string;
  readonly size?: string;
  readonly mtimeNs?: string;
  readonly ctimeNs?: string;
  readonly resolvedPath?: string | null;
  readonly linkTarget?: string | null;
  readonly summary: string;
}

interface WorkspaceAbandonBranchSnapshot {
  readonly repo: string;
  readonly branch: string;
  readonly state: "absent" | "present";
  readonly oid?: string;
  readonly summary: string;
}

async function inspectWorkspacePathIdentity(path: string): Promise<WorkspaceAbandonPathSnapshot> {
  if (!isAbsolute(path) || resolve(path) !== path) throw new Error("workspace path is not absolute and normalized");
  let before;
  try {
    before = await lstat(path, { bigint: true });
  } catch (error) {
    if (errorCode(error) === "ENOENT") {
      return { path, state: "absent", summary: `${JSON.stringify(path)}: absent` };
    }
    throw error;
  }
  const kind: NonNullable<WorkspaceAbandonPathSnapshot["kind"]> = before.isDirectory()
    ? "directory"
    : before.isSymbolicLink()
      ? "symlink"
      : before.isFile()
        ? "file"
        : "other";
  const linkTarget = before.isSymbolicLink() ? await readlink(path) : null;
  let resolvedPath: string | null;
  try {
    resolvedPath = await realpath(path);
  } catch (error) {
    if (before.isSymbolicLink() && errorCode(error) === "ENOENT") resolvedPath = null;
    else throw error;
  }
  const after = await lstat(path, { bigint: true });
  if (
    before.dev !== after.dev
    || before.ino !== after.ino
    || before.mode !== after.mode
    || before.size !== after.size
    || before.mtimeNs !== after.mtimeNs
    || before.ctimeNs !== after.ctimeNs
    || (linkTarget !== null && await readlink(path) !== linkTarget)
  ) throw new Error("workspace path changed during exact snapshot");
  const snapshot = {
    path,
    state: "present" as const,
    kind,
    dev: before.dev.toString(),
    ino: before.ino.toString(),
    mode: before.mode.toString(),
    size: before.size.toString(),
    mtimeNs: before.mtimeNs.toString(),
    ctimeNs: before.ctimeNs.toString(),
    resolvedPath,
    linkTarget,
  };
  const link = linkTarget === null ? "" : ` link=${JSON.stringify(linkTarget)}`;
  const resolved = resolvedPath === null || resolvedPath === path
    ? ""
    : ` resolves=${JSON.stringify(resolvedPath)}`;
  return {
    ...snapshot,
    summary: `${JSON.stringify(path)}: present ${kind} dev=${snapshot.dev} ino=${snapshot.ino} mtime_ns=${snapshot.mtimeNs}${link}${resolved}`,
  };
}

async function inspectLocalBranchIdentity(repo: string, branch: string): Promise<WorkspaceAbandonBranchSnapshot> {
  const ref = `refs/heads/${branch}`;
  const read = async (): Promise<string | null> => {
    const result = await runCommand(
      ["git", "-C", repo, "rev-parse", "--verify", "--quiet", ref],
      {
        env: gitProbeEnvironment(),
        timeoutMs: INPUT_CHECK_TIMEOUT_MS,
        maxOutputBytes: { stdout: 1_024, stderr: 1_024 },
      },
    );
    if (result === null || result.timedOut || result.aborted || result.outputExceeded) {
      throw new Error("cannot read exact local branch ref");
    }
    if (result.exitCode === 1) return null;
    if (result.exitCode !== 0) throw new Error("cannot read exact local branch ref");
    const oid = result.stdout.trim();
    if (!/^[0-9a-f]{40}(?:[0-9a-f]{24})?$/.test(oid)) throw new Error("local branch ref returned an invalid object id");
    return oid;
  };
  const first = await read();
  const second = await read();
  if (first !== second) throw new Error("local branch ref changed during exact snapshot");
  if (first === null) {
    return { repo, branch, state: "absent", summary: `${JSON.stringify(repo)} ${ref}: absent` };
  }
  return {
    repo,
    branch,
    state: "present",
    oid: first,
    summary: `${JSON.stringify(repo)} ${ref}: present oid=${first}`,
  };
}

async function inspectWorkspaceDirectoryContents(
  path: string,
): Promise<{ readonly directory: WorkspaceAbandonPathSnapshot; readonly entries: readonly WorkspaceAbandonPathSnapshot[] }> {
  const directory = await inspectWorkspacePathIdentity(path);
  if (directory.state !== "present" || directory.kind !== "directory" || directory.resolvedPath !== path) {
    throw new Error("candidate shared entry is not the recorded canonical directory");
  }
  const names = (await readdir(path)).sort();
  if (names.length > MAX_WORKSPACE_ABANDON_ENTRY_CHILDREN) {
    throw new Error("candidate shared entry has too many direct children for a bounded owner review");
  }
  if (names.some(name => name.includes("\uFFFD"))) {
    throw new Error("candidate shared entry contains a filename that cannot be represented exactly");
  }
  const entries = await Promise.all(names.map(async name => {
    const child = await inspectWorkspacePathIdentity(join(path, name));
    if (child.state !== "present") throw new Error("candidate shared entry changed during exact snapshot");
    return child;
  }));
  const afterNames = (await readdir(path)).sort();
  const afterDirectory = await inspectWorkspacePathIdentity(path);
  if (
    workspaceReconcileStableJson(names) !== workspaceReconcileStableJson(afterNames)
    || workspaceReconcileStableJson(directory) !== workspaceReconcileStableJson(afterDirectory)
  ) throw new Error("candidate shared entry changed during exact snapshot");
  return { directory, entries };
}

function directChildPath(parent: string, child: string): boolean {
  const childRelative = relative(parent, child);
  return childRelative !== ""
    && !isAbsolute(childRelative)
    && childRelative !== ".."
    && !childRelative.startsWith(`..${sep}`)
    && !childRelative.includes(sep);
}

interface WorkspaceAbandonAliasSnapshot {
  readonly project: string;
  readonly link: WorkspaceAbandonPathSnapshot;
  readonly target: WorkspaceAbandonPathSnapshot;
}

interface WorkspaceAbandonLayoutSnapshot {
  readonly root: WorkspaceAbandonPathSnapshot;
  readonly entry: WorkspaceAbandonPathSnapshot;
  readonly entryChildren: readonly WorkspaceAbandonPathSnapshot[];
  readonly aliases: readonly WorkspaceAbandonAliasSnapshot[];
}

async function inspectWorkspaceAbandonLayout(
  host: ThreadWorkspaceOperationReconciliationHost,
  operation: ThreadWorkspaceOperationRecord,
): Promise<WorkspaceAbandonLayoutSnapshot> {
  const workspace = operation.candidateWorkspace;
  const rootPath = workspace.workspaceRoot;
  const entryPath = workspace.entryPath;
  if (rootPath == null || entryPath == null) {
    throw new Error("candidate shared root/entry is not fully recorded");
  }
  const stateDir = await realpath(host.stateDir);
  if (
    resolve(rootPath) !== rootPath
    || resolve(entryPath) !== entryPath
    || dirname(rootPath) !== join(stateDir, "thread-workspaces")
    || dirname(entryPath) !== rootPath
  ) throw new Error("candidate shared root/entry does not match the recorded safe layout");
  const root = await inspectWorkspacePathIdentity(rootPath);
  if (root.state !== "present" || root.kind !== "directory" || root.resolvedPath !== rootPath) {
    throw new Error("candidate shared root is missing or replaced");
  }
  const entry = await inspectWorkspaceDirectoryContents(entryPath);
  const entryChildren = new Map(entry.entries.map(child => [child.path, child]));
  const aliases: WorkspaceAbandonAliasSnapshot[] = [];
  for (const project of workspace.projects) {
    const accessPath = project.accessPath;
    const accessTarget = project.accessTarget;
    if ((accessPath === undefined) !== (accessTarget === undefined)) {
      throw new Error(`${project.name}: recorded alias path/target is incomplete`);
    }
    if (accessPath === undefined || accessTarget === undefined) {
      if (project.path !== null && !directChildPath(entryPath, project.path)) {
        throw new Error(`${project.name}: candidate project path is outside the recorded shared entry`);
      }
      continue;
    }
    if (project.path === null || project.path !== accessTarget || !directChildPath(entryPath, accessPath)) {
      throw new Error(`${project.name}: recorded alias target/path is inconsistent`);
    }
    const link = await inspectWorkspacePathIdentity(accessPath);
    const target = await inspectWorkspacePathIdentity(accessTarget);
    if (
      link.state !== "present"
      || link.kind !== "symlink"
      || typeof link.linkTarget !== "string"
      || resolve(dirname(accessPath), link.linkTarget) !== accessTarget
      || target.state !== "present"
      || target.kind !== "directory"
      || target.resolvedPath !== accessTarget
    ) throw new Error(`${project.name}: candidate alias or original worktree target changed`);
    const listedLink = entryChildren.get(accessPath);
    if (listedLink === undefined || workspaceReconcileStableJson(listedLink) !== workspaceReconcileStableJson(link)) {
      throw new Error(`${project.name}: candidate alias changed during exact snapshot`);
    }
    aliases.push({ project: project.name, link, target });
  }
  return {
    root,
    entry: entry.directory,
    entryChildren: entry.entries,
    aliases,
  };
}

function validExitedWorkspaceCreateIdentity(
  operation: ThreadWorkspaceOperationRecord,
  expectedCwd: string,
): boolean {
  const process = operation.processIdentity;
  return operation.phase === "project-process-exited"
    && process !== null
    && Number.isSafeInteger(process.pid)
    && process.pid > 1
    && Number.isSafeInteger(process.pgid)
    && process.pgid > 1
    && process.identity.length > 0
    && process.cwd === expectedCwd;
}

function workspaceTaskMatchesOperation(task: TaskRecord, operation: ThreadWorkspaceOperationRecord): boolean {
  return task.botUid === operation.botUid
    && (
      (task.channelType === 2 && task.channelId === operation.groupId)
      || (task.channelType === 5 && task.channelId === operation.channelId)
    );
}

async function assessWorkspaceOperationAbandon(
  host: ThreadWorkspaceOperationReconciliationHost,
  task: TaskRecord,
  target: ChatTarget,
  operation: ThreadWorkspaceOperationRecord,
): Promise<WorkspaceOperationAbandonAssessment | { readonly reason: string }> {
  if (operation.status !== "unknown") return { reason: `operation status is ${operation.status}, not unknown` };
  if (target.channelType !== 5 || target.channelId !== operation.channelId) {
    return { reason: "operation does not belong to the selected child thread" };
  }
  if (!workspaceTaskMatchesOperation(task, operation)) return { reason: "approval task is outside the source group/thread" };
  if (
    operation.phase !== "project-process-exited"
    || operation.workerLedgerId !== null
    || !["single", "shared"].includes(operation.expectedWorkspace.layout)
    || operation.candidateWorkspace.layout !== "shared"
  ) return { reason: "only a stopped shared-workspace project add with no session move can be safely abandoned" };
  const pending = operation.candidateWorkspace.projects.find(project =>
    operation.projects.some(requested => requested.name === project.name) && !project.created
  );
  if (
    pending === undefined
    || pending.path === null
    || pending.branch === null
    || !validExitedWorkspaceCreateIdentity(operation, pending.repo)
  ) return { reason: "exact stopped worktree process identity and planned path/branch are not all present" };
  if (!sameWorkspaceBinding(operation.candidateBinding, operation.expectedBinding)) {
    return { reason: "candidate session binding differs from the original binding" };
  }
  try {
    assertWorkspaceOperationSnapshot(host, operation);
  } catch (error) {
    return { reason: boundedError(error, "original workspace/binding snapshot changed") };
  }
  if (operation.expectedBinding.sessionFile !== null) {
    try {
      const session = await loadValidatedSessionState(
        operation.expectedBinding.sessionFile,
        operation.expectedBinding.sessionId,
      );
      if (session.state.sessionFile !== operation.expectedBinding.sessionFile
        || session.state.cwd !== operation.expectedBinding.cwd) {
        return { reason: "original session file or cwd no longer matches the binding" };
      }
    } catch (error) {
      return { reason: boundedError(error, "original session could not be verified") };
    }
  }
  const pendingReceipt = workspaceCreateReceipt(operation, pending);
  if (pendingReceipt === null) return { reason: "exact create receipt identity is incomplete" };
  if (await threadWorkspaceCreateOperationReceiptMatches(pendingReceipt)) {
    return { reason: "an exact operation receipt exists; verify the original result instead of terminating it" };
  }
  if (!(await verifyCreatedExpansionProjects(operation))) {
    return { reason: "a previously created project lacks a matching operation receipt; ownership remains unknown" };
  }

  const requestedByOperation = new Set(operation.projects.map(project => project.name));
  const projectObservations: Array<Record<string, unknown>> = [];
  const resourceObservations: Array<Record<string, unknown>> = [];
  let layout: WorkspaceAbandonLayoutSnapshot;
  try {
    layout = await inspectWorkspaceAbandonLayout(host, operation);
    resourceObservations.push(
      { ...layout.root, pathKind: layout.root.kind, kind: "candidate-shared-root" },
      { ...layout.entry, pathKind: layout.entry.kind, kind: "candidate-shared-entry" },
      ...layout.entryChildren.map(child => ({ ...child, pathKind: child.kind, kind: "candidate-entry-child" })),
    );
    for (const alias of layout.aliases) {
      const existingProject = operation.candidateWorkspace.projects.find(project => project.name === alias.project);
      if (existingProject === undefined) throw new Error(`${alias.project}: alias does not map to a recorded project`);
      await verifyOwnedProject(existingProject, new AbortController().signal);
      resourceObservations.push(
        { ...alias.link, pathKind: alias.link.kind, kind: "candidate-alias", project: alias.project },
        { ...alias.target, pathKind: alias.target.kind, kind: "alias-target", project: alias.project },
      );
    }
    for (const project of operation.expectedWorkspace.projects) {
      await verifyOwnedProject(project, new AbortController().signal);
    }
    for (const project of operation.candidateWorkspace.projects) {
      if (project.created) {
        if (project.path === null || project.branch === null) {
          throw new Error(`${project.name}: confirmed project identity is incomplete`);
        }
        if (requestedByOperation.has(project.name)) {
          if (!directChildPath(operation.candidateWorkspace.entryPath!, project.path)) {
            throw new Error(`${project.name}: confirmed operation project is outside the candidate entry`);
          }
          projectObservations.push({
            project: project.name,
            path: project.path,
            branch: project.branch,
            state: "exact create receipt and worktree identity verified; retained as the existing confirmed project",
            summary: `${project.name}: exact operation receipt verified; no ownership change`,
          });
        } else {
          projectObservations.push({
            project: project.name,
            path: project.path,
            branch: project.branch,
            state: "original workspace project verified; original ownership and binding remain unchanged",
            summary: `${project.name}: pre-existing project verified and retained`,
          });
        }
        continue;
      }
      if (!requestedByOperation.has(project.name) || project.path === null) {
        throw new Error(`${project.name}: uncreated project has no exact operation path`);
      }
      if (!directChildPath(operation.candidateWorkspace.entryPath!, project.path)) {
        throw new Error(`${project.name}: uncreated project path is outside the recorded candidate entry`);
      }
      const pathSnapshot = await inspectWorkspacePathIdentity(project.path);
      const listedPath = layout.entryChildren.find(child => child.path === project.path);
      if (
        (pathSnapshot.state === "present"
          && (listedPath === undefined || workspaceReconcileStableJson(listedPath) !== workspaceReconcileStableJson(pathSnapshot)))
        || (pathSnapshot.state === "absent" && listedPath !== undefined)
      ) throw new Error(`${project.name}: candidate path changed during exact snapshot`);
      const branchSnapshot = project.branch === null
        ? { state: "not-planned" as const, summary: "branch was not planned or dispatched for this project" }
        : await inspectLocalBranchIdentity(project.repo, project.branch);
      const isUnknownResult = project.name === pending.name;
      const state = isUnknownResult
        ? "create result remains unknown; this observed path/ref is unclaimed and will be retained without retry or deletion"
        : "project process was not dispatched; recorded candidate path is observed and will be retained unclaimed";
      const summary = [
        `${project.name}: ${pathSnapshot.summary}`,
        branchSnapshot.summary,
        "no exact create receipt; unclaimed and retained",
      ].join("; ");
      const observation = {
        project: project.name,
        path: project.path,
        branch: project.branch,
        pathSnapshot,
        branchSnapshot,
        state,
        summary,
      };
      projectObservations.push(observation);
      resourceObservations.push({ kind: "unclaimed-project-candidate", ...observation });
    }
  } catch (error) {
    return { reason: boundedError(error, "exact shared-entry/path/ref snapshot could not be verified") };
  }

  const layoutSummaries = [
    `candidate shared root: ${layout.root.summary}`,
    `candidate shared entry: ${layout.entry.summary}`,
    `candidate entry children (${layout.entryChildren.length}): ${
      layout.entryChildren.length === 0 ? "empty" : layout.entryChildren.map(child => child.summary).join(" | ")
    }`,
    ...layout.aliases.map(alias =>
      `candidate alias for ${alias.project}: ${alias.link.summary}; target=${alias.target.summary}`,
    ),
  ];
  const plan = {
    version: 2,
    botUid: operation.botUid,
    taskId: task.id,
    operation,
    currentWorkspace: host.store.getThreadWorkspace(host.botUid, target),
    currentBinding: host.store.getBinding(host.botUid, target),
    layoutObservation: layout,
    projectObservations,
  };
  const planJson = workspaceReconcileStableJson(plan);
  const planId = `workspace-abandon:${workspaceReconcileHash(planJson)}`;
  const process = operation.processIdentity!;
  const question = [
    `确认只终止 workspace-add operation ${operation.id}，目标子区 ${operation.channelId}。`,
    `原 binding/session 保持不变：session_id=${operation.expectedBinding.sessionId}；cwd=${operation.expectedBinding.cwd}；session_file=${operation.expectedBinding.sessionFile ?? "null"}。候选布局 ${operation.expectedWorkspace.layout} → shared 不会发布或绑定。`,
    `原 worktree 创建进程组已有持久退出证据：pid=${process.pid}；pgid=${process.pgid}；identity=${process.identity}；cwd=${process.cwd}。退出不等于创建成功或失败。`,
    ...layoutSummaries,
    ...projectObservations.map(item => `资源 ${String(item.project ?? "workspace")}: ${String(item.summary ?? item.state)}`),
    "本处置不会重试、删除、迁移、绑定或认领任何 worktree/session；仅将此 exact operation 终结为 failed，并请求宿主仅释放它自己的 blocker contribution。其他 worker/operation 的阻塞必须保留。候选共享入口、alias 与未确认 path/ref 均按上述 exact snapshot 保留；状态变化、权限不足或证据不完整时执行会拒绝。",
  ].join("\n");
  if (question.length > WORKSPACE_ABANDON_MAX_QUESTION_CHARS) {
    return { reason: "owner approval question exceeds the bounded safe length" };
  }
  return { plan, planId, question, resourceObservations };
}


async function verifyWorkspaceMoveResult(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
): Promise<WorkspaceMoveRecoveryEvidence> {
  const targetCwd = operation.candidateWorkspace.entryPath;
  if (
    (operation.phase !== "move-dispatch-intent" && operation.phase !== "move-confirmed")
    || targetCwd === null
  ) return { reason: "operation has no exact confirmed move target" };
  const currentBinding = host.store.getBinding(host.botUid, {
    channelType: 5,
    channelId: operation.channelId,
  });
  if (!sameWorkspaceBinding(currentBinding, operation.expectedBinding)) {
    return { reason: "current child-thread binding no longer matches the exact original binding" };
  }
  if (operation.phase === "move-dispatch-intent") {
    if (operation.expectedBinding.sessionFile === null) {
      const ledger = operation.workerLedgerId === null
        ? null
        : host.store.getWorkerLedger(host.botUid, operation.workerLedgerId);
      if (ledger !== null) return { reason: "uninitialized session unexpectedly has a move worker ledger" };
    } else {
      if (operation.workerLedgerId === null) {
        return { reason: "exact move worker ledger is missing for the initialized session" };
      }
      const ledger = host.store.getWorkerLedger(host.botUid, operation.workerLedgerId);
      if (
        ledger === null
        || ledger.id !== operation.workerLedgerId
        || ledger.botUid !== operation.botUid
        || ledger.state !== "stopped"
        || ledger.cwd !== operation.expectedBinding.cwd
        || ledger.sessionId !== operation.expectedBinding.sessionId
        || ledger.sessionFile !== operation.expectedBinding.sessionFile
        || ledger.moveTargetCwd !== targetCwd
      ) return { reason: "exact move worker ledger does not confirm a stopped move from the original binding" };
    }
  } else if (operation.workerLedgerId !== null) {
    return { reason: "move-confirmed operation still has an unsettled worker ledger" };
  }

  let candidateBinding: BindingRecord;
  if (operation.expectedBinding.sessionFile === null) {
    candidateBinding = {
      ...operation.expectedBinding,
      cwd: targetCwd,
      sessionFile: null,
      cwdPinned: true,
    };
  } else {
    let moved: { sessionId: string; cwd: string; sessionFile: string | null } | undefined;
    try {
      moved = await host.findConfirmedMovedSession(operation.expectedBinding, targetCwd);
    } catch (error) {
      return {
        reason: `could not inspect the exact target session migration chain: ${boundedError(error, "session evidence unavailable")}`,
      };
    }
    if (moved === undefined) {
      return { reason: "target session file is missing or ambiguous; original session ID and migration chain are unverified" };
    }
    if (
      moved.sessionId !== operation.expectedBinding.sessionId
      || moved.cwd !== targetCwd
      || moved.sessionFile === null
    ) return { reason: "target session file does not preserve the original session ID and destination cwd" };
    candidateBinding = {
      ...operation.expectedBinding,
      sessionId: moved.sessionId,
      cwd: moved.cwd,
      sessionFile: moved.sessionFile,
      cwdPinned: true,
    };
  }
  if (
    operation.phase === "move-confirmed"
    && !sameWorkspaceBinding(operation.candidateBinding, candidateBinding)
  ) return { reason: "move-confirmed binding differs from the exact original session identity" };
  return {
    operation: {
      ...operation,
      candidateBinding,
      phase: "move-confirmed",
      workerLedgerId: null,
      error: null,
    },
  };
}

async function scheduleVerifiedWorkspaceOperation(
  host: ThreadWorkspaceOperationReconciliationHost,
  operation: ThreadWorkspaceOperationRecord,
): Promise<ThreadWorkspaceOperationRecord | null> {
  let verifiedOperation = operation;
  if (operation.phase === "move-dispatch-intent" || operation.phase === "move-confirmed") {
    const evidence = await verifyWorkspaceMoveRecoveryEvidence(host, operation);
    if ("reason" in evidence) {
      markWorkspaceOperationUnknown(host, operation, evidence.reason);
      return null;
    }
    verifiedOperation = evidence.operation;
  } else if (!(await verifyCreatedExpansionProjects(operation))) {
    markWorkspaceOperationUnknown(host, operation, "a created project changed before recovery could publish the workspace");
    return null;
  }
  const queued = host.store.updateThreadWorkspaceOperation({
    ...verifiedOperation,
    status: "queued",
    error: null,
  });
  if (queued === null) return null;
  host.scheduleThreadWorkspaceOperation(queued);
  return queued;
}

async function publishConfirmedWorkspaceMove(
  host: ThreadWorkspaceOperationHost,
  initial: ThreadWorkspaceOperationRecord,
  evidenceMode: "recovery" | "live",
): Promise<void> {
  let operation = initial;
  if (operation.phase !== "move-confirmed") {
    markWorkspaceOperationUnknown(host, operation, "workspace publication requires a confirmed /move");
    return;
  }
  if (evidenceMode === "recovery") {
    const evidence = await verifyWorkspaceMoveRecoveryEvidence(host, operation);
    if ("reason" in evidence) {
      markWorkspaceOperationUnknown(host, operation, evidence.reason);
      return;
    }
    operation = evidence.operation;
  } else {
    const resourceFailure = await verifyWorkspaceMovePublicationResources(operation);
    if (resourceFailure !== null) {
      markWorkspaceOperationUnknown(host, operation, resourceFailure);
      return;
    }
  }
  try {
    assertWorkspaceOperationSnapshot(host, operation);
  } catch (error) {
    markWorkspaceOperationUnknown(
      host,
      operation,
      boundedError(error, "original workspace/binding snapshot changed before move publication"),
    );
    return;
  }
  const completed = host.store.finishThreadWorkspaceOperation(
    {
      ...operation,
      candidateWorkspace: {
        ...operation.candidateWorkspace,
        status: "ready",
        error: null,
        projects: operation.candidateWorkspace.projects.map(project => ({ ...project })),
      },
    },
    "complete",
    true,
    true,
  );
  if (completed === null) {
    markWorkspaceOperationUnknown(host, operation, "已确认的 /move 无法原子提交");
  } else {
    host.releaseThreadWorkspaceOperationBlock(operation.id);
  }
}


export async function reconcileThreadWorkspaceOperation(
  host: ThreadWorkspaceOperationReconciliationHost,
  task: TaskRecord,
  target: ChatTarget,
  request: ThreadWorkspaceOperationReconciliationRequest,
  signal: AbortSignal,
): Promise<string> {
  const operation = host.store.getThreadWorkspaceOperation(host.botUid, request.operationId);
  if (
    operation === null
    || operation.botUid !== host.botUid
    || operation.groupId !== threadParentGroupId(operation.channelId)
    || operation.channelType !== target.channelType
    || operation.channelId !== target.channelId
  ) {
    return JSON.stringify({ mode: request.mode, operation_id: request.operationId, state: "blocked", reason: "exact operation does not belong to the selected child thread" });
  }
  if (!workspaceTaskMatchesOperation(task, operation)) {
    return JSON.stringify({ mode: request.mode, operation_id: operation.id, state: "blocked", reason: "current task is outside the operation's source group/thread" });
  }
  const approvalChannelId = task.channelType === 2
    ? task.channelId
    : task.channelType === 5
      ? threadParentGroupId(task.channelId)
      : null;
  if (request.mode === "inspect") {
    return JSON.stringify({
      mode: "inspect",
      operation,
      current_workspace: host.store.getThreadWorkspace(host.botUid, target),
      current_binding: host.store.getBinding(host.botUid, target),
      worker_ledger: operation.workerLedgerId === null
        ? null
        : host.store.getWorkerLedger(host.botUid, operation.workerLedgerId),
    });
  }
  if (request.mode === "verify") {
    if (operation.status !== "unknown") {
      return JSON.stringify({ mode: "verify", operation_id: operation.id, state: operation.status, phase: operation.phase, changed: false });
    }
    try {
      assertWorkspaceOperationSnapshot(host, operation);
    } catch (error) {
      return JSON.stringify({ mode: "verify", operation_id: operation.id, state: "unknown", reason: boundedError(error, "original workspace/binding snapshot changed") });
    }
    let recovered: ThreadWorkspaceOperationRecord | null = null;
    let recoveryFailureReason: string | undefined;
    const scheduleRecovered = async (
      candidate: ThreadWorkspaceOperationRecord,
    ): Promise<ThreadWorkspaceOperationRecord | null> => {
      const queued = await scheduleVerifiedWorkspaceOperation(host, candidate);
      if (queued === null) {
        recoveryFailureReason = host.store.getThreadWorkspaceOperation(host.botUid, operation.id)?.error
          ?? "exact operation evidence did not allow recovery to be queued";
      }
      return queued;
    };
    if (operation.phase === "project-process-exited") {
      const reconciled = await reconcileExitedProject(host, operation);
      if (reconciled === "created") {
        const current = host.store.getThreadWorkspaceOperation(host.botUid, operation.id);
        if (current !== null) recovered = await scheduleRecovered(current);
      }
    } else if (operation.phase === "move-dispatch-intent" || operation.phase === "move-confirmed") {
      recovered = await scheduleRecovered(operation);
    } else if (operation.phase === "accepted" || operation.phase === "project-not-started") {
      if (operation.processIdentity === null && operation.workerLedgerId === null) {
        recovered = await scheduleRecovered(operation);
      }
    } else if (operation.phase === "project-created") {
      recovered = await scheduleRecovered(operation);
    }
    if (recovered !== null) {
      return JSON.stringify({
        mode: "verify",
        operation_id: operation.id,
        state: "queued",
        phase: recovered.phase,
        changed: true,
        evidence: "the original binding, exact session lineage (or uninitialized-session path), new-project receipts, and existing aliases were verified; only this operation was scheduled",
      });
    }
    const currentOperation = host.store.getThreadWorkspaceOperation(host.botUid, operation.id) ?? operation;
    const abandon = await assessWorkspaceOperationAbandon(host, task, target, currentOperation);
    return JSON.stringify({
      mode: "verify",
      operation_id: operation.id,
      state: "unknown",
      phase: currentOperation.phase,
      changed: false,
      reason: recoveryFailureReason
        ?? ("reason" in abandon ? abandon.reason : "no operation-specific result proves completion or safe non-dispatch"),
      owner_disposition: "preview is available only for an exact project-process-exited operation with no live worker ledger, unchanged original binding, and no session move; the recorded shared root/entry/aliases plus each path/ref snapshot are shown, retained unclaimed, and rechecked before terminalizing only this operation",
      owner_disposition_available: !("reason" in abandon),
      ...("reason" in abandon
        ? { owner_disposition_blocked_reason: abandon.reason }
        : { resource_observations: abandon.resourceObservations }),
    });
  }
  if (request.mode === "preview") {
    const assessment = await assessWorkspaceOperationAbandon(host, task, target, operation);
    if ("reason" in assessment) {
      return JSON.stringify({ mode: "preview", operation_id: operation.id, state: "blocked", reason: assessment.reason });
    }
    const ownerId = host.store.getOwnerId(host.botUid);
    if (ownerId === null || ownerId.length === 0) {
      return JSON.stringify({
        mode: "preview",
        operation_id: operation.id,
        plan_id: assessment.planId,
        state: "blocked",
        reason: "persisted channel owner is unavailable",
        resource_observations: assessment.resourceObservations,
      });
    }
    const approval = workspaceAbandonApprovalQuestion(host, task, operation, assessment);
    await host.askQuestions(
      task,
      { channelType: 2, channelId: operation.groupId },
      { questions: [approval] },
      signal,
      `${request.toolCallId ?? task.id}:workspace-abandon:${assessment.planId}`,
    );
    const authorized = exactOwnerApprovalReceipt(host.store, {
      botUid: host.botUid,
      taskId: task.id,
      approvalChannelId,
      approval,
      ownerId,
    }) !== null;
    return JSON.stringify({
      mode: "preview",
      operation_id: operation.id,
      plan_id: assessment.planId,
      state: authorized ? "owner-approved" : "previewed",
      authorization: authorized ? "persisted channel owner answered the exact plan" : "not authorized; only the persisted channel owner may approve",
      resource_observations: assessment.resourceObservations,
      next: authorized ? "call mode=execute with this operation_id and plan_id" : "no blocker or resource state was changed",
    });
  }

  if (request.mode !== "execute" || request.planId === undefined) {
    return JSON.stringify({ mode: "execute", operation_id: operation.id, state: "blocked", reason: "execute requires operation_id and plan_id" });
  }
  const assessment = await assessWorkspaceOperationAbandon(host, task, target, operation);
  if ("reason" in assessment || request.planId !== assessment.planId) {
    return JSON.stringify({
      mode: "execute",
      operation_id: operation.id,
      plan_id: request.planId,
      state: "stale",
      reason: "the exact operation, binding, process-exit evidence, or resource snapshot changed after preview",
      ...("reason" in assessment ? {} : { current_resource_observations: assessment.resourceObservations }),
    });
  }
  const ownerId = host.store.getOwnerId(host.botUid);
  if (ownerId === null || ownerId.length === 0) {
    return JSON.stringify({ mode: "execute", operation_id: operation.id, plan_id: request.planId, state: "blocked", reason: "persisted channel owner is unavailable" });
  }
  const approval = workspaceAbandonApprovalQuestion(host, task, operation, assessment);
  if (exactOwnerApprovalReceipt(host.store, {
    botUid: host.botUid,
    taskId: task.id,
    approvalChannelId,
    approval,
    ownerId,
  }) === null) {
    return JSON.stringify({ mode: "execute", operation_id: operation.id, plan_id: request.planId, state: "blocked", reason: "no exact persisted owner approval for this operation snapshot" });
  }
  const detail = "owner-approved terminalization; candidate residuals were retained unclaimed without retry, publication, or deletion";
  const terminal = host.store.finishThreadWorkspaceOperation(
    {
      ...operation,
      candidateWorkspace: { ...operation.candidateWorkspace, status: "failed", error: detail },
      error: detail,
    },
    "failed",
    false,
    false,
  );
  if (terminal === null) {
    return JSON.stringify({ mode: "execute", operation_id: operation.id, plan_id: request.planId, state: "stale", reason: "terminal CAS failed; blocker remains" });
  }
  const released = host.releaseThreadWorkspaceOperationBlock(operation.id);
  return JSON.stringify({
    mode: "execute",
    operation_id: operation.id,
    plan_id: request.planId,
    state: "failed",
    blocker_released: released,
    resources_deleted: false,
    binding_changed: false,
    resource_observations: assessment.resourceObservations,
    reason: released
      ? detail
      : "operation is terminal, but the host did not confirm releasing this operation's blocker contribution",
  });
}

function assertWorkspaceOperationSnapshot(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
): void {
  const workspace = host.store.getThreadWorkspace(host.botUid, {
    channelType: 5,
    channelId: operation.channelId,
  });
  const binding = host.store.getBinding(host.botUid, {
    channelType: 5,
    channelId: operation.channelId,
  });
  if (
    JSON.stringify(workspace) !== JSON.stringify(operation.expectedWorkspace)
    || !sameWorkspaceBinding(binding, operation.expectedBinding)
  ) throw new Error("绑定或工作区所有权已变化，拒绝追加");
}

function sameWorkspaceBinding(left: BindingRecord | null, right: BindingRecord): boolean {
  return left !== null
    && left.botUid === right.botUid
    && left.channelType === right.channelType
    && left.channelId === right.channelId
    && left.sessionId === right.sessionId
    && left.cwd === right.cwd
    && left.sessionFile === right.sessionFile
    && (left.cwdPinned === true) === (right.cwdPinned === true)
    && (left.sessionSwitchedAt ?? null) === (right.sessionSwitchedAt ?? null)
    && JSON.stringify(left.sessionInitialization ?? null) === JSON.stringify(right.sessionInitialization ?? null);
}

function updateWorkspaceOperation(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
  changes: Partial<Pick<
    ThreadWorkspaceOperationRecord,
    "candidateWorkspace" | "candidateBinding" | "phase" | "status" | "workerLedgerId" | "processIdentity" | "error"
  >>,
): ThreadWorkspaceOperationRecord {
  const updated = host.store.updateThreadWorkspaceOperation({ ...operation, ...changes });
  if (updated === null) throw new Error("thread workspace operation CAS failed");
  return updated;
}

function markWorkspaceOperationUnknown(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
  error: string,
): void {
  const errorMessage = boundedError(error, "thread workspace operation outcome is unknown");
  if (operation.status === "unknown") {
    let durable = operation;
    if (operation.error !== errorMessage) {
      try {
        durable = updateWorkspaceOperation(host, operation, { error: errorMessage });
      } catch {
        // Keep the existing unknown row and its blocker if another update won the CAS.
      }
    }
    host.blockOperationResources(durable);
    return;
  }
  let durable = operation;
  try {
    durable = updateWorkspaceOperation(host, operation, {
      status: "unknown",
      error: errorMessage,
    });
  } catch {
    // The prior durable running record still blocks the thread; never release an unconfirmed effect.
  }
  host.blockOperationResources(durable);
}

function finishWorkspaceOperation(
  host: ThreadWorkspaceOperationHost,
  operation: ThreadWorkspaceOperationRecord,
  status: "failed" | "cancelled",
  publishCandidate: boolean,
  publishBinding: boolean,
  error: string,
): void {
  const candidateWorkspace = publishCandidate
    ? { ...operation.candidateWorkspace, status: "failed" as const, error }
    : operation.candidateWorkspace;
  const finished = host.store.finishThreadWorkspaceOperation(
    { ...operation, candidateWorkspace, error },
    status,
    publishCandidate,
    publishBinding,
  );
  if (finished === null) markWorkspaceOperationUnknown(host, operation, "operation finalization CAS failed");
  else host.releaseThreadWorkspaceOperationBlock(operation.id);
}

function projectDirectoryName(project: Pick<ThreadWorkspaceProjectRecord, "name">): string {
  return worktreeSlug(project.name);
}


function renderThreadBackground(
  background: string,
  projects: readonly ThreadWorkspaceProjectRecord[],
  relatedShortIds: readonly string[],
): string {
  const lines = [`用途：${background}`];
  for (const project of projects) {
    if (!project.created || project.path === null) continue;
    lines.push(`- ${project.name}: ${project.path}`);
  }
  if (relatedShortIds.length > 0) lines.push(`相关线程：${relatedShortIds.join("、")}`);
  return lines.join("\n");
}

function workspaceRecord(
  botUid: string,
  thread: ThreadSummary,
  layout: WorkspaceLayout,
  entryPath: string | null,
  projects: readonly ThreadWorkspaceCreatePlan["projects"][number][],
  legacyWorktreeName?: string,
): ThreadWorkspaceRecord {
  return {
    botUid,
    channelId: thread.channelId,
    channelType: 5,
    layout,
    status: "preparing",
    workspaceRoot: null,
    entryPath,
    projects: projects.map((project) => ({ ...project, path: null, branch: null, created: false })),
    ...(legacyWorktreeName === undefined ? {} : { legacyWorktreeName }),
    error: null,
  };
}

function withSharedEntryPlan(
  record: ThreadWorkspaceRecord,
  workspaceRoot: string | null,
  entryPath: string | null,
  plannedEntryPath: string | null = entryPath,
): ThreadWorkspaceRecord {
  return {
    ...record,
    workspaceRoot,
    entryPath,
    projects: record.projects.map((project) => ({
      ...project,
      path: plannedEntryPath === null ? null : join(plannedEntryPath, projectDirectoryName(project)),
      branch: null,
      created: false,
    })),
  };
}

function errorCode(error: unknown): string | undefined {
  if (typeof error !== "object" || error === null || !("code" in error)) return undefined;
  return typeof error.code === "string" ? error.code : undefined;
}
function pathContains(parent: string, child: string): boolean {
  const resolved = relative(parent, child);
  return resolved === ""
    || (!isAbsolute(resolved) && resolved !== ".." && !resolved.startsWith(`..${sep}`));
}

async function canonicalReservedPath(path: string): Promise<string> {
  if (!isAbsolute(path)) throw new Error("持久化的线程工作区路径不是绝对路径");
  let current = resolve(path);
  const missingSegments: string[] = [];
  for (;;) {
    try {
      let canonical = await realpath(current);
      for (let index = missingSegments.length - 1; index >= 0; index -= 1) {
        canonical = join(canonical, missingSegments[index]!);
      }
      return canonical;
    } catch (error) {
      if (errorCode(error) !== "ENOENT") throw error;
      const parent = dirname(current);
      if (parent === current) throw error;
      missingSegments.push(basename(current));
      current = parent;
    }
  }
}

async function reservedThreadWorkspacePaths(
  host: ThreadWorkspaceHost,
  excludeChannelId?: string,
): Promise<Set<string>> {
  const paths = new Set<string>();
  for (const workspace of host.store.listThreadWorkspaces(host.botUid)) {
    if (workspace.channelId === excludeChannelId) continue;
    if (workspace.workspaceRoot != null) {
      paths.add(await canonicalReservedPath(workspace.workspaceRoot));
    }
    if (workspace.entryPath !== null) {
      paths.add(await canonicalReservedPath(workspace.entryPath));
    }
    for (const project of workspace.projects) {
      if (project.priorWorkspaceRoot !== undefined) {
        paths.add(await canonicalReservedPath(project.priorWorkspaceRoot));
      }
    }
  }
  for (const operation of host.store.listThreadWorkspaceOperations?.(host.botUid) ?? []) {
    if (operation.status !== "queued" && operation.status !== "running" && operation.status !== "unknown") continue;
    if (operation.candidateWorkspace.workspaceRoot != null) {
      paths.add(await canonicalReservedPath(operation.candidateWorkspace.workspaceRoot));
    }
    if (operation.candidateWorkspace.entryPath !== null) {
      paths.add(await canonicalReservedPath(operation.candidateWorkspace.entryPath));
    }
    for (const project of operation.candidateWorkspace.projects) {
      if (project.priorWorkspaceRoot !== undefined) {
        paths.add(await canonicalReservedPath(project.priorWorkspaceRoot));
      }
    }
  }
  return paths;
}

async function allocateSharedEntry(
  host: ThreadWorkspaceHost,
  record: ThreadWorkspaceRecord,
  taskSlug: string,
  scopeName: string,
  signal: AbortSignal,
): Promise<string> {
  const stateDir = await realpath(host.stateDir);
  return withSharedEntryAllocationLock(stateDir, async () => {
    const parent = join(stateDir, "thread-workspaces");
    await validateWorkspaceParent(stateDir, signal);
    await mkdir(parent, { recursive: true });
    if (await realpath(parent) !== parent || !(await stat(parent)).isDirectory()) {
      throw new Error("共享工作区入口父目录不是规范目录，拒绝创建");
    }

    const reservedPaths = await reservedThreadWorkspacePaths(host, record.channelId);
    for (let suffix = 1; ; suffix += 1) {
      const name = suffix === 1 ? taskSlug : `${taskSlug}-${suffix}`;
      const candidate = join(parent, name);
      if (reservedPaths.has(candidate)) continue;
      try {
        await lstat(candidate);
        continue;
      } catch (error) {
        if (errorCode(error) !== "ENOENT") throw error;
      }

      const entryPath = join(candidate, scopeName);
      const planned = withSharedEntryPlan(record, candidate, entryPath);
      host.store.saveThreadWorkspace(planned);
      Object.assign(record, planned);
      try {
        await mkdir(candidate);
      } catch (error) {
        if (errorCode(error) !== "EEXIST") throw error;
        const cleared = withSharedEntryPlan(record, null, null, null);
        host.store.saveThreadWorkspace(cleared);
        Object.assign(record, cleared);
        continue;
      }

      const canonicalRoot = await realpath(candidate);
      if (canonicalRoot !== candidate || !(await stat(canonicalRoot)).isDirectory()) {
        throw new Error("共享工作区任务根路径被替换，拒绝使用");
      }
      try {
        await mkdir(entryPath);
      } catch (error) {
        if (errorCode(error) === "EEXIST") {
          const rootOnly = withSharedEntryPlan(record, candidate, null, entryPath);
          host.store.saveThreadWorkspace(rootOnly);
          Object.assign(record, rootOnly);
        }
        throw error;
      }
      const canonicalEntry = await realpath(entryPath);
      if (canonicalEntry !== entryPath || !(await stat(canonicalEntry)).isDirectory()) {
        throw new Error("共享工作区作用域入口路径被替换，拒绝使用");
      }
      return entryPath;
    }
  });
}

async function allocateProjectWorkspaceRoot(
  host: ThreadWorkspaceHost,
  record: ThreadWorkspaceRecord,
  taskSlug: string,
  signal: AbortSignal,
): Promise<string> {
  const stateDir = await realpath(host.stateDir);
  return withSharedEntryAllocationLock(stateDir, async () => {
    const parent = join(stateDir, "thread-workspaces");
    await validateWorkspaceParent(stateDir, signal, "子区工作区任务目录");
    await mkdir(parent, { recursive: true });
    if (await realpath(parent) !== parent || !(await stat(parent)).isDirectory()) {
      throw new Error("子区工作区任务目录父目录不是规范目录，拒绝创建");
    }

    const reservedPaths = await reservedThreadWorkspacePaths(host);
    for (let suffix = 1; ; suffix += 1) {
      if (signal.aborted) throw new Error("子区工作区任务目录创建已取消");
      const name = suffix === 1 ? taskSlug : `${taskSlug}-${suffix}`;
      const candidateRoot = join(parent, name);
      if (reservedPaths.has(candidateRoot)) continue;
      try {
        await lstat(candidateRoot);
        continue;
      } catch (error) {
        if (errorCode(error) !== "ENOENT") throw error;
      }

      const reserved = { ...record, workspaceRoot: candidateRoot, entryPath: null };
      host.store.saveThreadWorkspace(reserved);
      Object.assign(record, reserved);
      try {
        await mkdir(candidateRoot);
      } catch (error) {
        if (errorCode(error) !== "EEXIST") throw error;
        const released = { ...record, workspaceRoot: null };
        host.store.saveThreadWorkspace(released);
        Object.assign(record, released);
        continue;
      }

      const canonicalRoot = await realpath(candidateRoot);
      if (canonicalRoot !== candidateRoot || !(await stat(canonicalRoot)).isDirectory()) {
        throw new Error("子区工作区任务目录路径被替换，拒绝使用");
      }
      return candidateRoot;
    }
  });
}

function withSharedEntryAllocationLock<T>(
  stateDir: string,
  operation: () => Promise<T>,
): Promise<T> {
  const previous = sharedEntryAllocationTails.get(stateDir) ?? Promise.resolve();
  const current = previous.then(operation);
  const tail: Promise<void> = current.then(
    () => {},
    () => {},
  );
  sharedEntryAllocationTails.set(stateDir, tail);
  return current.finally(() => {
    if (sharedEntryAllocationTails.get(stateDir) === tail) {
      sharedEntryAllocationTails.delete(stateDir);
    }
  });
}

function isRequestedPathCandidate(candidate: string, requestedPath: string): boolean {
  if (candidate === requestedPath) return true;
  if (!candidate.startsWith(`${requestedPath}-`) || dirname(candidate) !== dirname(requestedPath)) {
    return false;
  }
  return /^-(?:[2-9]|[1-9]\d+)$/u.test(candidate.slice(requestedPath.length));
}

function ensureThreadBinding(
  host: ThreadWorkspaceHost,
  thread: ThreadSummary,
  cwd: string,
): void {
  if (!host.store.ensureBindingIfMatches({
    botUid: host.botUid,
    channelId: thread.channelId,
    channelType: 5,
    sessionId: randomUUID(),
    cwd,
    sessionFile: null,
    cwdPinned: true,
  }, null)) {
    throw new Error(`thread ${thread.channelId} acquired a binding while its workspace was being created`);
  }
}

function normalizedFailure(errors: readonly string[]): string | null {
  if (errors.length === 0) return null;
  return errors.join("; ").replace(/\s+/gu, " ").slice(0, MAX_ERROR_CHARS);
}

function addFailure(errors: string[], error: unknown, fallback: string): string {
  const detail = boundedError(error, fallback);
  errors.push(detail);
  return detail;
}

function matchesWorkspaceProjectSnapshot(
  workspace: ThreadWorkspaceRecord,
  snapshot: ThreadWorkspaceRecord | null,
  project: ThreadWorkspaceProjectRecord,
  requirePending: boolean,
): boolean {
  if (
    snapshot === null
    || snapshot.botUid !== workspace.botUid
    || snapshot.channelType !== 5
    || snapshot.channelId !== workspace.channelId
    || snapshot.layout !== workspace.layout
    || snapshot.status !== "preparing"
    || snapshot.entryPath !== workspace.entryPath
    || (snapshot.workspaceRoot ?? null) !== (workspace.workspaceRoot ?? null)
    || (snapshot.legacyWorktreeName ?? null) !== (workspace.legacyWorktreeName ?? null)
    || snapshot.error !== workspace.error
    || snapshot.projects.length !== workspace.projects.length
    || snapshot.projects.some((candidate, index) =>
      candidate.name !== workspace.projects[index]?.name
      || candidate.repo !== workspace.projects[index]?.repo
    )
  ) return false;
  const matches = snapshot.projects.filter(candidate =>
    candidate.name === project.name && candidate.repo === project.repo
  );
  if (matches.length !== 1) return false;
  const current = matches[0]!;
  return current.path === project.path
    && current.branch === project.branch
    && (!requirePending || (!current.created && current.syncState === "pending"));
}


export async function createThreadWorkspaceBatch(
  host: ThreadWorkspaceHost,
  groupId: string,
  threadName: string,
  plan: ThreadWorkspaceCreatePlan,
  signal: AbortSignal,
  onThreadCreated?: (thread: ThreadSummary) => void,
  creator: ChatTarget = { channelType: 2, channelId: groupId },
  beforeRemoteCreate?: () => Promise<void>,
): Promise<ThreadWorkspaceBatchResult> {
  rejectRedirectedGitEnvironment();
  if (plan.layout === "shared" && plan.projects.length === 0) {
    throw new Error("shared workspace requires at least one project");
  }
  if (plan.layout === "separate") {
    for (const project of plan.projects) {
      if (`${threadName} - ${project.name}`.length > MAX_THREAD_NAME_CHARS) {
        throw new Error(`线程名与项目名组合后必须不超过 ${MAX_THREAD_NAME_CHARS} 个字符`);
      }
    }
  }

  const stateDir = await realpath(host.stateDir);
  await validateWorkspaceParent(
    stateDir,
    signal,
    plan.layout === "shared" ? undefined : "子区工作区任务目录",
  );
  const sharedScopeName = plan.layout === "shared"
    ? (await resolveSharedScopeName(host, groupId, signal, plan.sharedScope)).name
    : null;
  let entryPath: string | null = null;
  const outcomes: ThreadWorkspaceOutcome[] = [];
  const remoteFailures: ThreadWorkspaceBatchResult["remoteFailures"] = [];
  const errors: string[] = [];
  const records: ThreadWorkspaceRecord[] = [];
  const invalidWorkspaceSnapshots = new Set<ThreadWorkspaceRecord>();
  let entryAvailable = plan.layout !== "shared";
  const cannotCreateResources = new Set<ThreadWorkspaceRecord>();
  const intentIds: string[] = [];
  const mappedIntents = new Map<string, string>();

  const remoteProjects = plan.layout === "separate"
    ? plan.projects.map((project) => [project])
    : [plan.projects];
  for (const [remoteIndex, projects] of remoteProjects.entries()) {
    const intentId = randomUUID();
    try {
      host.store.saveThreadWorkspaceIntent({
        id: intentId,
        botUid: host.botUid,
        groupId,
        creatorChannelType: onThreadCreated === undefined ? null : creator.channelType as 2 | 5,
        creatorChannelId: onThreadCreated === undefined ? null : creator.channelId,
        status: "preparing",
        channelIds: [],
        error: null,
      });
      intentIds.push(intentId);
    } catch (error) {
      const detail = addFailure(errors, error, "无法持久化线程工作区创建意图");
      for (const remaining of remoteProjects.slice(remoteIndex).flat()) {
        remoteFailures.push({ name: remaining.name, repo: remaining.repo, error: detail });
      }
      break;
    }

    const threadLabel = plan.layout === "separate"
      ? `${threadName} - ${projects[0]!.name}`
      : threadName;
    let thread: ThreadSummary;
    if (signal.aborted) {
      const detail = "线程创建调用前已取消；未创建远端子区";
      host.store.failThreadWorkspaceIntent(host.botUid, intentId, detail);
      for (const failed of projects) {
        remoteFailures.push({ name: failed.name, repo: failed.repo, error: detail });
      }
      break;
    }
    if (beforeRemoteCreate !== undefined) {
      try {
        await beforeRemoteCreate();
      } catch (error) {
        host.store.failThreadWorkspaceIntent(
          host.botUid,
          intentId,
          boundedError(error, "线程创建前校验失败"),
        );
        throw error;
      }
    }
    try {
      thread = await host.transport.createThread(groupId, threadLabel, signal);
    } catch (error) {
      const detail = addFailure(errors, error, "线程创建失败");
      const definitive = definitiveThreadCreateRejection(error);
      if (definitive) host.store.failThreadWorkspaceIntent(host.botUid, intentId, detail);
      for (const failed of projects) {
        remoteFailures.push({ name: failed.name, repo: failed.repo, error: detail });
      }
      for (const skipped of remoteProjects.slice(remoteIndex + 1).flat()) {
        remoteFailures.push({
          name: skipped.name,
          repo: skipped.repo,
          error: definitive
            ? "因前序线程创建被明确拒绝，停止批次后续创建"
            : "因前序线程创建结果未知，停止批次后续创建",
        });
      }
      break;
    }
    let listenError: string | undefined;

    const record = workspaceRecord(
      host.botUid,
      thread,
      plan.layout,
      entryPath,
      projects,
      plan.legacyWorktreeName,
    );
    const outcome: ThreadWorkspaceOutcome = {
      thread,
      record,
      projectErrors: projects.map(() => undefined),
    };
    outcomes.push(outcome);
    records.push(record);
    let mayCreateResources = true;
    try {
      host.store.addThreadWorkspaceIntentChannel(host.botUid, intentId, thread.channelId);
      mappedIntents.set(thread.channelId, intentId);
    } catch (error) {
      const detail = addFailure(errors, error, "无法持久化远端线程身份");
      outcome.error = detail;
      outcome.projectErrors = projects.map(() => detail);
      cannotCreateResources.add(record);
      mayCreateResources = false;
    }
    if (mayCreateResources) {
      try {
        onThreadCreated?.(thread);
      } catch (error) {
        listenError = addFailure(errors, error, "无法持久化线程监听策略");
        outcome.error = listenError;
        outcome.projectErrors = projects.map(() => listenError);
        record.status = "failed";
        record.error = listenError;
        cannotCreateResources.add(record);
        mayCreateResources = false;
      }
    }
    try {
      host.store.saveThreadWorkspace(record);
    } catch (error) {
      const detail = addFailure(errors, error, "无法持久化线程工作区准备状态");
      record.status = "failed";
      record.error = detail;
      cannotCreateResources.add(record);
      outcome.error = detail;
      outcome.projectErrors = projects.map(() => detail);
      mayCreateResources = false;
    }
    if (!mayCreateResources) {
      for (const skipped of remoteProjects.slice(remoteIndex + 1).flat()) {
        remoteFailures.push({
          name: skipped.name,
          repo: skipped.repo,
          error: "因前序线程工作区所有权无法持久化，停止批次后续创建",
        });
      }
      break;
    }
  }

  if (plan.layout === "shared" && outcomes.length === 1 && host.worktrees !== undefined) {
    const outcome = outcomes[0]!;
    const record = outcome.record;
    if (!cannotCreateResources.has(record)) {
      try {
        const sharedEntryPath = await allocateSharedEntry(
          host,
          record,
          plan.worktreeNameSeed,
          sharedScopeName!,
          signal,
        );
        entryPath = sharedEntryPath;
        entryAvailable = true;
        ensureThreadBinding(host, outcome.thread, sharedEntryPath);
      } catch (error) {
        const detail = addFailure(errors, error, "共享工作区入口创建或持久化失败");
        outcome.error = detail;
      }
    }
  }

  if (host.worktrees !== undefined) {
    for (const outcome of outcomes) {
      const { thread, record } = outcome;
      if (cannotCreateResources.has(record)) {
        outcome.projectErrors = record.projects.map(() => outcome.error ?? "工作区准备状态未持久化");
        continue;
      }
      if (plan.layout === "shared" && !entryAvailable) {
        outcome.projectErrors = record.projects.map(() => outcome.error ?? "共享工作区入口不可用");
        continue;
      }
      if (plan.layout !== "shared") {
        try {
          await allocateProjectWorkspaceRoot(host, record, plan.worktreeNameSeed, signal);
        } catch (error) {
          const detail = addFailure(errors, error, "子区工作区任务目录创建或持久化失败");
          outcome.error ??= detail;
          outcome.projectErrors = record.projects.map(() => detail);
          continue;
        }
      }
      for (const [index, project] of record.projects.entries()) {
        const requestedPath = plan.layout === "shared"
          ? join(entryPath!, projectDirectoryName(project))
          : join(record.workspaceRoot!, worktreeSlug(basename(project.repo)) || projectDirectoryName(project));
        if (plan.layout !== "shared") {
          if (project.path !== null && project.path !== requestedPath) {
            const detail = addFailure(
              errors,
              new Error("持久化项目路径与任务目录候选不一致"),
              "工作区项目路径候选不一致",
            );
            outcome.projectErrors[index] ??= detail;
            outcome.error ??= detail;
            continue;
          }
          if (project.path === null) {
            project.path = requestedPath;
            try {
              host.store.saveThreadWorkspace(record);
            } catch (error) {
              project.path = null;
              const detail = addFailure(errors, error, "无法持久化任务目录中的项目路径");
              outcome.projectErrors[index] ??= detail;
              outcome.error ??= detail;
              continue;
            }
          }
        }
        const label = plan.worktreeNameSeed;
        let workspaceSnapshot = host.store.getThreadWorkspace(host.botUid, {
          channelType: 5,
          channelId: thread.channelId,
        });
        let snapshotInvalid = false;
        let processCwd: string | undefined;
        let processIdentity: WorkerProcess | null = null;
        const snapshotFailure = "工作区创建持久快照已变化，拒绝继续子进程操作";
        const invalidateSnapshot = (): void => {
          if (snapshotInvalid) return;
          snapshotInvalid = true;
          invalidWorkspaceSnapshots.add(record);
          errors.push(snapshotFailure);
          outcome.projectErrors[index] ??= snapshotFailure;
          outcome.error ??= snapshotFailure;
        };
        const persistProjectChanges = (
          changes: Partial<Pick<ThreadWorkspaceProjectRecord, "createProcess" | "error" | "syncState">>,
          requirePending: boolean,
          stopRunnerOnFailure: boolean,
        ): boolean => {
          if (snapshotInvalid) {
            if (stopRunnerOnFailure) throw new Error(snapshotFailure);
            return false;
          }
          if (!matchesWorkspaceProjectSnapshot(record, workspaceSnapshot, project, requirePending)) {
            invalidateSnapshot();
            if (stopRunnerOnFailure) throw new Error(snapshotFailure);
            return false;
          }
          let updated: ThreadWorkspaceRecord | null;
          try {
            updated = host.store.updateThreadWorkspaceProjectIfMatches(
              workspaceSnapshot!,
              project.name,
              changes,
            );
          } catch (error) {
            invalidateSnapshot();
            if (stopRunnerOnFailure) throw error;
            return false;
          }
          if (updated === null) {
            invalidateSnapshot();
            if (stopRunnerOnFailure) throw new Error(snapshotFailure);
            return false;
          }
          workspaceSnapshot = updated;
          Object.assign(project, changes);
          return true;
        };
        const lifecycle: WorktreeCreateLifecycle = {
          beforeSpawn: (cwd) => {
            if (cwd !== project.repo) throw new Error("worktree create cwd differs from its validated repository");
            processCwd = cwd;
            processIdentity = null;
            persistProjectChanges({
              createProcess: { state: "intent", cwd, identity: null },
            }, true, true);
          },
          onSpawn: (identity) => {
            if (processCwd === undefined || identity.cwd !== processCwd || identity.cwd !== project.repo) {
              throw new Error("worktree process identity differs from its validated repository");
            }
            processIdentity = identity;
            persistProjectChanges({
              createProcess: { state: "running", cwd: identity.cwd, identity },
            }, true, true);
          },
          onConfirmedExit: () => {
            if (processCwd === undefined || processIdentity === null) {
              invalidateSnapshot();
              throw new Error(snapshotFailure);
            }
            persistProjectChanges({
              createProcess: { state: "exited", cwd: processCwd, identity: processIdentity },
            }, true, true);
          },
          onNotSpawned: () => {
            if (processCwd === undefined) {
              invalidateSnapshot();
              throw new Error(snapshotFailure);
            }
            persistProjectChanges({
              createProcess: { state: "not-spawned", cwd: processCwd, identity: processIdentity },
            }, true, true);
          },
          onUnknown: () => {
            if (processCwd === undefined) {
              invalidateSnapshot();
              return;
            }
            persistProjectChanges({
              createProcess: { state: "unknown", cwd: processCwd, identity: processIdentity },
            }, true, false);
          },
        };
        const request: ThreadWorkspaceRequest = {
          baseDir: project.repo,
          label,
          threadId: thread.shortId,
          sync: true,
          path: requestedPath,
          ...(project.base === undefined ? {} : { base: project.base }),
          lifecycle,
          onPlanned: (planned) => {
            if (!isAbsolute(planned.cwd) || !isAbsolute(planned.repo) || planned.branch.length === 0) {
              throw new Error("WorktreePort 返回了无效的计划工作区");
            }
            if (!plan.legacyWorktreeName && planned.repo !== project.repo) {
              throw new Error("WorktreePort 选择的来源仓库与项目不一致");
            }
            if (
              plan.layout === "shared"
                ? !isRequestedPathCandidate(planned.cwd, requestedPath)
                : planned.cwd !== requestedPath
            ) {
              throw new Error("WorktreePort 选择的路径与已持久化任务目录候选不一致");
            }
            project.path = planned.cwd;
            project.branch = planned.branch;
            project.syncState = "pending";
            if (plan.legacyWorktreeName !== undefined) project.repo = planned.repo;
            host.store.saveThreadWorkspace(record);
            workspaceSnapshot = host.store.getThreadWorkspace(host.botUid, {
              channelType: 5,
              channelId: thread.channelId,
            });
            if (!matchesWorkspaceProjectSnapshot(record, workspaceSnapshot, project, true)) {
              invalidateSnapshot();
              throw new Error(snapshotFailure);
            }
          },
        };
        try {
          rejectRedirectedGitEnvironment();
          const workspace = await host.worktrees.create(request, signal);
          const canonicalPath = await realpath(workspace.cwd);
          const details = await stat(canonicalPath);
          if (
            canonicalPath !== workspace.cwd ||
            !details.isDirectory() ||
            workspace.branch.length === 0 ||
            (plan.layout === "shared"
              ? !isRequestedPathCandidate(canonicalPath, requestedPath)
              : canonicalPath !== requestedPath) ||
            (project.path !== null && project.path !== canonicalPath)
          ) {
            throw new Error("WorktreePort 创建的目录与计划所有权不一致");
          }
          project.path = canonicalPath;
          project.branch = workspace.branch;
          project.created = true;
          const sync = workspace.sync;
          if (
            sync !== undefined
            && (project.base === undefined
              ? sync.status === "synced" || sync.status === "fallback"
              : sync.status === "explicit-base")
          ) {
            project.sync = safeThreadWorkspaceSync(sync);
            project.syncState = "settled";
          } else {
            delete project.sync;
            project.syncState = "unknown";
            const detail = "工作区同步结果未确认，创建批次保持未就绪状态";
            project.error = detail;
            errors.push(detail);
            outcome.projectErrors[index] ??= detail;
            outcome.error ??= detail;
            persistProjectChanges({ syncState: "unknown", error: detail }, true, true);
          }
          const notices = onThreadCreated === undefined
            ? []
            : syncNoticeOutbox(host.botUid, creator, thread, project);
          host.store.saveThreadWorkspaceWithOutbox(record, notices);
          workspaceSnapshot = host.store.getThreadWorkspace(host.botUid, {
            channelType: 5,
            channelId: thread.channelId,
          });
          if (!matchesWorkspaceProjectSnapshot(record, workspaceSnapshot, project, false)) {
            invalidateSnapshot();
            continue;
          }
          if (notices.length > 0 && host.flushTarget !== undefined) {
            try {
              await host.flushTarget(creator);
            } catch {
              // The persisted outbox row remains the source of truth for delivery recovery.
            }
          }
          if (plan.layout !== "shared") ensureThreadBinding(host, thread, canonicalPath);
        } catch (error) {
          const pendingSync = project.syncState === "pending";
          if (pendingSync) project.syncState = "unknown";
          const detail = addFailure(errors, error, "隔离工作区创建失败");
          project.error = detail;
          outcome.projectErrors[index] ??= detail;
          outcome.error ??= detail;
          if (!snapshotInvalid) {
            persistProjectChanges({
              ...(pendingSync ? { syncState: "unknown" as const } : {}),
              error: detail,
            }, pendingSync, false);
          }
          if (pendingSync && !snapshotInvalid) {
            const notices = onThreadCreated === undefined
              ? []
              : syncNoticeOutbox(host.botUid, creator, thread, project);
            host.store.saveThreadWorkspaceWithOutbox(record, notices);
            workspaceSnapshot = host.store.getThreadWorkspace(host.botUid, {
              channelType: 5,
              channelId: thread.channelId,
            });
            if (notices.length > 0 && host.flushTarget !== undefined) {
              try {
                await host.flushTarget(creator);
              } catch {
                // The durable outbox retains delivery state.
              }
            }
          }
        }
      }
    }
  } else {
    for (const outcome of outcomes) {
      const detail = "本部署未配置隔离工作区能力";
      errors.push(detail);
      outcome.error = detail;
      outcome.projectErrors = outcome.record.projects.map(() => detail);
    }
  }

  for (const outcome of outcomes) {
    if (cannotCreateResources.has(outcome.record) || invalidWorkspaceSnapshots.has(outcome.record)) continue;
    const successfulProjects = outcome.record.projects.filter(
      (project) => project.created && project.path !== null,
    );
    try {
      await host.transport.updateGroupContext(
        { channelId: outcome.thread.channelId, channelType: 5 },
        renderThreadBackground(
          plan.background,
          successfulProjects,
          plan.layout === "separate" ? outcomes.map(({ thread }) => thread.shortId) : [],
        ),
        signal,
      );
    } catch (error) {
      const detail = addFailure(errors, error, "线程说明写入失败");
      outcome.error = detail;
    }
  }

  for (const outcome of outcomes) {
    for (const [index, detail] of outcome.projectErrors.entries()) {
      if (detail !== undefined) outcome.record.projects[index]!.error ??= detail;
    }
  }
  const firstFailure = normalizedFailure(errors);
  for (const outcome of outcomes) {
    outcome.record.status = firstFailure === null ? "ready" : "failed";
    outcome.record.error = firstFailure;
    if (firstFailure !== null) outcome.error ??= firstFailure;
  }
  let finalizedIntentCount = 0;
  const commitOutcomes = outcomes.filter((outcome) => !invalidWorkspaceSnapshots.has(outcome.record));
  const commitRecords = records.filter((record) => !invalidWorkspaceSnapshots.has(record));
  if (commitRecords.length > 0) {
    const finalizations = commitOutcomes.flatMap((outcome) => {
      const intentId = mappedIntents.get(outcome.thread.channelId);
      return intentId === undefined
        ? []
        : [{
          id: intentId,
          status: outcome.record.status === "ready" ? "complete" as const : "failed" as const,
          error: outcome.record.error,
        }];
    });
    try {
      host.store.commitThreadWorkspaceBatch(host.botUid, commitRecords, finalizations);
      finalizedIntentCount = finalizations.length;
    } catch (error) {
      const detail = addFailure(errors, error, "无法原子提交线程工作区状态");
      const failed = normalizedFailure(errors) ?? detail;
      for (const outcome of commitOutcomes) {
        outcome.record.status = "failed";
        outcome.record.error = failed;
        outcome.error = failed;
      }
    }
  }
  const intentsFinalized = finalizedIntentCount === intentIds.length;

  const finalError = normalizedFailure(errors);
  return {
    layout: plan.layout,
    ready: finalError === null && intentsFinalized && outcomes.length === remoteProjects.length,
    threads: outcomes,
    remoteFailures,
    ...(finalError === null ? {} : { error: finalError }),
    ...(plan.legacyWorktreeName === undefined ? {} : { legacyWorktreeName: plan.legacyWorktreeName }),
  };
}
