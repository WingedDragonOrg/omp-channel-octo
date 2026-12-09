import { execFile } from "node:child_process";
import { lstat, readlink, realpath } from "node:fs/promises";
import { dirname, isAbsolute, relative, resolve, sep } from "node:path";
import { promisify } from "node:util";
import type { WorktreeRemovalPlan } from "../contracts.ts";
import { safeDisplayText } from "../cards/execution-text.ts";
import type { HostRemovalLeaseRecord, HostThreadRemovalOutcome, ThreadWorkspaceRecord } from "../store/store-records.ts";
import { threadWorkspaceCleanupPaths } from "./thread-workspace-cleanup.ts";

const execFileAsync = promisify(execFile);
const GIT_TIMEOUT_MS = 5_000;
const GIT_MAX_BUFFER = 1_000_000;

type Observation = { readonly kind: "present" } | { readonly kind: "missing" } | { readonly kind: "conflict" };
type BranchObservation =
  | { readonly kind: "present"; readonly oid: string }
  | { readonly kind: "missing" }
  | { readonly kind: "conflict" };
type WorkspaceObservation = {
  readonly worktree: Observation;
  readonly branch: BranchObservation;
};

/** Read-only probes only; there is deliberately no WorktreePort or delete operation here. */
export interface ThreadRemovalRecoveryProbe {
  inspectWorktree(plan: WorktreeRemovalPlan): Promise<Observation>;
  inspectUnplannedWorkspace(path: string, repoRoot: string, branch: string): Promise<WorkspaceObservation>;
  inspectBranch(repoRoot: string, commonDir: string, branch: string): Promise<BranchObservation>;
  inspectDirectory(path: string): Promise<Observation>;
  inspectAccessLink(path: string, target: string): Promise<Observation>;
}

/**
 * Recover a conservative partial receipt after an already-confirmed process exit. This path is
 * read-only: it never retries removal, infers complete success, or authorizes archive. Null means
 * identity/evidence conflicts and the lease must remain unknown. Current absence without persisted
 * step progress is reported as un-attributed absence.
 */
export async function recoverExitedThreadRemoval(
  lease: HostRemovalLeaseRecord,
  ownership: ThreadWorkspaceRecord | null,
  probe: ThreadRemovalRecoveryProbe = readOnlyThreadRemovalProbe,
): Promise<HostThreadRemovalOutcome | null> {
  if (
    lease.id.length === 0
    || lease.botUid.length === 0
    || lease.channelId.length === 0
    || lease.sourceId.length === 0
    || lease.phase !== "exited"
    || lease.outcome !== null
    || lease.step === null
    || lease.pid === null
    || !Number.isSafeInteger(lease.pid)
    || lease.pid <= 0
    || lease.pgid === null
    || !Number.isSafeInteger(lease.pgid)
    || lease.pgid <= 0
    || lease.processIdentity === null
    || lease.processIdentity.length === 0
    || lease.commandText === null
    || lease.commandText.length === 0
    || lease.receiptOutboxId.length === 0
    || ownership === null
    || ownership.botUid !== lease.botUid
    || ownership.channelType !== lease.channelType
    || ownership.channelId !== lease.channelId
    || !isCanonicalPath(lease.cwd)
    || lease.resourcePaths.length === 0
    || lease.resourcePaths.some(path => !isCanonicalPath(path))
    || new Set(lease.resourcePaths).size !== lease.resourcePaths.length
  ) return null;

  const lockedPaths = new Set(lease.resourcePaths);
  const currentlyOwned = threadWorkspaceCleanupPaths(ownership, true);
  if (currentlyOwned.some(path => !isCanonicalPath(path) || !lockedPaths.has(path))) return null;
  if (!validWorkspaceLayout(ownership)) return null;
  if (!lockedPaths.has(lease.cwd)) return null;

  const candidates = ownership.projects.filter(project =>
    lease.step === "worktree"
      ? (project.removal?.path ?? project.path) === lease.cwd
      : project.repo === lease.cwd
        && (project.created || project.path !== null || project.branch !== null || project.removal !== undefined),
  );
  if (candidates.length !== 1) return null;
  const activeProject = candidates[0]!;
  if (lease.step === "worktree" && (activeProject.removal?.path ?? activeProject.path) === null) return null;
  if (lease.step === "branch" && !isCanonicalPath(activeProject.repo)) return null;


  const lines: string[] = [
    "原本地清理进程已确认退出；本次恢复只核验持久记录与当前状态，不会继续删除或归档。",
  ];

  for (const project of ownership.projects) {
    const label = display(project.name, 120) || "项目";
    const projectPath = project.removal?.path ?? project.path;
    const plan = project.removal;
    if (plan === undefined) {
      if (projectPath === null || project.branch === null || !isCanonicalPath(projectPath) || !isCanonicalPath(project.repo)) {
        lines.push(project.created || projectPath !== null || project.branch !== null
          ? `${label}：持久归属缺少完整 path/repo/branch，当前 worktree 与分支状态未知；未记录 removal 计划或步骤。`
          : `${label}：持久记录为 created=false，且 path/branch/removal 未登记；原路径与分支不可恢复，不推断由本次命令释放。`);
        continue;
      }
      if (!lockedPaths.has(projectPath) || !lockedPaths.has(project.repo)) {
        lines.push(`${label}：记录了 path 与 branch，但它们不在本次操作锁定资源中；不探测或修改。`);
        continue;
      }
      const current = await probe.inspectUnplannedWorkspace(projectPath, project.repo, project.branch);
      const worktreeText = current.worktree.kind === "present"
        ? "当前工作区路径属于登记仓库且检出的分支匹配"
        : current.worktree.kind === "missing"
          ? "当前工作区路径不存在"
          : "当前工作区身份未知或冲突";
      const branchText = current.branch.kind === "present"
        ? `当前分支引用存在（OID ${display(current.branch.oid, 64)}）`
        : current.branch.kind === "missing"
          ? "当前分支引用不存在"
          : "当前分支引用状态未知或冲突";
      lines.push(
        `${label}：持久记录 path ${display(projectPath, 350)}、分支 ${display(project.branch, 160)}，但未记录 removal 计划/步骤；${worktreeText}，${branchText}。现态不归因于本次命令。`,
      );
      continue;
    }
    if (
      !lockedPaths.has(plan.path)
      || !lockedPaths.has(plan.repoRoot)
      || !validRemovalPlan(project, plan)
    ) return null;

    const worktree = await probe.inspectWorktree(plan);
    if (worktree.kind === "conflict") return null;
    if (plan.worktree === "pending") {
      lines.push(worktree.kind === "present"
        ? `${label} worktree ${display(plan.path, 350)}：当前仍存在，与原计划身份一致；步骤结果未持久化。`
        : `${label} worktree ${display(plan.path, 350)}：当前不存在，但步骤结果未持久化，无法确认是否由本次命令移除。`);
    } else {
      if (worktree.kind !== "missing") return null;
      lines.push(plan.worktree === "removed"
        ? `${label} worktree ${display(plan.path, 350)}：本次步骤结果已持久化为已移除，当前仍不存在。`
        : `${label} worktree ${display(plan.path, 350)}：本次步骤记录为当时已不存在，当前仍不存在。`);
    }

    for (const ref of plan.refs) {
      const current = await probe.inspectBranch(plan.repoRoot, plan.commonDir, ref.branch);
      if (current.kind === "conflict") return null;
      if (ref.state === "pending") {
        if (ref.oid === null) {
          lines.push(current.kind === "present"
            ? `${label} 分支 ${display(ref.branch, 160)}：持久计划未保存原 OID；当前引用存在（OID ${display(current.oid, 64)}），无法核对是否为原引用。`
            : `${label} 分支 ${display(ref.branch, 160)}：持久计划未保存原 OID；当前引用不存在，无法确认它在原计划中已不存在还是后来被移除。`);
          continue;
        }
        if (current.kind === "present" && current.oid.toLowerCase() !== ref.oid.toLowerCase()) return null;
        lines.push(current.kind === "present"
          ? `${label} 分支 ${display(ref.branch, 160)}：当前仍存在且 OID 与原计划一致；步骤结果未持久化。`
          : `${label} 分支 ${display(ref.branch, 160)}：当前不存在，但步骤结果未持久化，无法确认是否由本次命令删除。`);
        continue;
      }
      if (ref.state === "deleted") {
        if (current.kind !== "missing") return null;
        lines.push(`${label} 分支 ${display(ref.branch, 160)}：本次删除步骤已持久化确认，当前仍不存在。`);
      } else if (ref.state === "missing") {
        if (current.kind !== "missing") return null;
        lines.push(`${label} 分支 ${display(ref.branch, 160)}：本次步骤记录为当时已不存在，当前仍不存在。`);
      } else {
        lines.push(current.kind === "present"
          ? `${label} 分支 ${display(ref.branch, 160)}：本次步骤记录因引用变化而保留；当前引用仍存在（OID ${display(current.oid, 64)}）。`
          : `${label} 分支 ${display(ref.branch, 160)}：本次步骤记录因引用变化而保留；当前已不存在，后续变化无法归因。`);
      }
    }
  }

  const directories = ownedDirectories(ownership);
  const directoryStates = new Map<string, Observation>();
  for (const directory of directories) {
    if (!isCanonicalPath(directory.path)) return null;
    const state = await probe.inspectDirectory(directory.path);
    if (state.kind === "conflict") return null;
    directoryStates.set(directory.path, state);
    lines.push(state.kind === "present"
      ? `${directory.label} ${display(directory.path, 350)}：当前存在。`
      : `${directory.label} ${display(directory.path, 350)}：当前不存在，不能据此认定由本次命令删除。`);
  }
  if (
    ownership.layout === "shared"
    && ownership.workspaceRoot != null
    && ownership.entryPath !== null
    && directoryStates.get(ownership.workspaceRoot)?.kind === "missing"
    && directoryStates.get(ownership.entryPath)?.kind === "present"
  ) return null;
  for (const project of ownership.projects) {
    if (project.accessPath === undefined && project.accessTarget === undefined) continue;
    if (project.accessPath == null || project.accessTarget == null || !isCanonicalPath(project.accessPath) || !isCanonicalPath(project.accessTarget)) {
      return null;
    }
    const state = await probe.inspectAccessLink(project.accessPath, project.accessTarget);
    if (state.kind === "conflict") return null;
    lines.push(state.kind === "present"
      ? `${display(project.name, 120) || "项目"} 原入口链接 ${display(project.accessPath, 350)}：当前仍指向登记目标。`
      : `${display(project.name, 120) || "项目"} 原入口链接 ${display(project.accessPath, 350)}：当前不存在，不能据此认定由本次命令移除。`);
  }

  lines.push("原命令结果仍不能确认为完整成功；本次只补发部分核验回执，不归档。请按上述当前状态核对后再决定是否发送新命令。");
  return { kind: "partial", receiptText: lines.join("\n") };
}

const readOnlyThreadRemovalProbe: ThreadRemovalRecoveryProbe = {
  inspectWorktree: inspectRecordedWorktree,
  inspectUnplannedWorkspace,
  inspectBranch: inspectRecordedBranch,
  inspectDirectory: inspectOwnedDirectory,
  inspectAccessLink: inspectOwnedAccessLink,
};

async function inspectRecordedWorktree(plan: WorktreeRemovalPlan): Promise<Observation> {
  if (
    !isCanonicalPath(plan.path)
    || !isCanonicalPath(plan.repoRoot)
    || !isCanonicalPath(plan.commonDir)
  ) return { kind: "conflict" };

  let info;
  try {
    info = await lstat(plan.path);
  } catch (error) {
    if (!isMissing(error)) return { kind: "conflict" };
    try {
      const repoRoot = await readGitPath(plan.repoRoot, "--show-toplevel");
      const commonDir = await readGitPath(plan.repoRoot, "--git-common-dir");
      if (repoRoot !== plan.repoRoot || commonDir !== plan.commonDir) return { kind: "conflict" };
      const listed = await listedWorktree(plan.repoRoot, plan.path);
      return listed === false ? { kind: "missing" } : { kind: "conflict" };
    } catch {
      return { kind: "conflict" };
    }
  }
  if (info.isSymbolicLink() || !info.isDirectory() || plan.worktree !== "pending") {
    return { kind: "conflict" };
  }
  if (
    plan.actualBranch === null
    || plan.headOid === null
    || plan.pathDevice === null
    || plan.pathInode === null
  ) return { kind: "conflict" };
  try {
    if (await realpath(plan.path) !== plan.path) return { kind: "conflict" };
    if (String(info.dev) !== plan.pathDevice || String(info.ino) !== plan.pathInode) return { kind: "conflict" };
    const repoRoot = await readGitPath(plan.repoRoot, "--show-toplevel");
    const sourceCommonDir = await readGitPath(plan.repoRoot, "--git-common-dir");
    const topLevel = await readGitPath(plan.path, "--show-toplevel");
    const worktreeCommonDir = await readGitPath(plan.path, "--git-common-dir");
    const branch = await gitOutput(plan.path, ["symbolic-ref", "--quiet", "--short", "HEAD"]);
    const head = await gitOutput(plan.path, ["rev-parse", "--verify", "--quiet", "HEAD"]);
    if (
      repoRoot !== plan.repoRoot
      || sourceCommonDir !== plan.commonDir
      || topLevel !== plan.path
      || worktreeCommonDir !== plan.commonDir
      || branch !== plan.actualBranch
      || head !== plan.headOid
    ) return { kind: "conflict" };
    const listed = await listedWorktree(plan.repoRoot, plan.path);
    return listed === true ? { kind: "present" } : { kind: "conflict" };
  } catch {
    return { kind: "conflict" };
  }
}

async function inspectUnplannedWorkspace(
  path: string,
  repoRoot: string,
  branch: string,
): Promise<WorkspaceObservation> {
  if (!isCanonicalPath(path) || !isCanonicalPath(repoRoot) || branch.length === 0) {
    return { worktree: { kind: "conflict" }, branch: { kind: "conflict" } };
  }
  let commonDir: string;
  try {
    if (await readGitPath(repoRoot, "--show-toplevel") !== repoRoot) {
      return { worktree: { kind: "conflict" }, branch: { kind: "conflict" } };
    }
    commonDir = await readGitPath(repoRoot, "--git-common-dir");
  } catch {
    return { worktree: { kind: "conflict" }, branch: { kind: "conflict" } };
  }
  const branchState = await inspectRecordedBranch(repoRoot, commonDir, branch);
  let worktreeState: Observation;
  try {
    const info = await lstat(path);
    if (info.isSymbolicLink() || !info.isDirectory() || await realpath(path) !== path) {
      worktreeState = { kind: "conflict" };
    } else {
      const [topLevel, worktreeCommonDir, checkedOutBranch, listed] = await Promise.all([
        readGitPath(path, "--show-toplevel"),
        readGitPath(path, "--git-common-dir"),
        gitOutput(path, ["symbolic-ref", "--quiet", "--short", "HEAD"]),
        listedWorktree(repoRoot, path),
      ]);
      worktreeState = topLevel === path
        && worktreeCommonDir === commonDir
        && checkedOutBranch === branch
        && listed === true
        ? { kind: "present" }
        : { kind: "conflict" };
    }
  } catch (error) {
    if (isMissing(error)) {
      try {
        const listed = await listedWorktree(repoRoot, path);
        worktreeState = listed === false ? { kind: "missing" } : { kind: "conflict" };
      } catch {
        worktreeState = { kind: "conflict" };
      }
    } else {
      worktreeState = { kind: "conflict" };
    }
  }
  if (worktreeState.kind === "present" && branchState.kind === "missing") {
    worktreeState = { kind: "conflict" };
  }
  return { worktree: worktreeState, branch: branchState };
}

async function inspectRecordedBranch(
  repoRoot: string,
  expectedCommonDir: string,
  branch: string,
): Promise<BranchObservation> {
  if (
    !isCanonicalPath(repoRoot)
    || !isCanonicalPath(expectedCommonDir)
    || branch.length === 0
    || branch.includes("\0")
    || branch.includes("\n")
  ) return { kind: "conflict" };
  try {
    if (
      await readGitPath(repoRoot, "--show-toplevel") !== repoRoot
      || await readGitPath(repoRoot, "--git-common-dir") !== expectedCommonDir
    ) return { kind: "conflict" };
    const ref = `refs/heads/${branch}`;
    const valid = await gitResult(repoRoot, ["check-ref-format", ref]);
    if (valid.code !== 0) return { kind: "conflict" };
    const result = await gitResult(repoRoot, [
      "rev-parse",
      "--verify",
      "--quiet",
      "--end-of-options",
      ref,
    ]);
    if (result.code === 1) return { kind: "missing" };
    if (result.code !== 0 || !/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/iu.test(result.stdout.trim())) {
      return { kind: "conflict" };
    }
    return { kind: "present", oid: result.stdout.trim().toLowerCase() };
  } catch {
    return { kind: "conflict" };
  }
}

async function inspectOwnedDirectory(path: string): Promise<Observation> {
  if (!isCanonicalPath(path)) return { kind: "conflict" };
  try {
    const info = await lstat(path);
    if (info.isSymbolicLink() || !info.isDirectory() || await realpath(path) !== path) return { kind: "conflict" };
    return { kind: "present" };
  } catch (error) {
    return isMissing(error) ? { kind: "missing" } : { kind: "conflict" };
  }
}

async function inspectOwnedAccessLink(path: string, target: string): Promise<Observation> {
  if (!isCanonicalPath(path) || !isCanonicalPath(target)) return { kind: "conflict" };
  try {
    const before = await lstat(path);
    if (!before.isSymbolicLink()) return { kind: "conflict" };
    const actualTarget = await readlink(path);
    if (resolve(dirname(path), actualTarget) !== target) return { kind: "conflict" };
    const after = await lstat(path);
    if (!after.isSymbolicLink() || before.dev !== after.dev || before.ino !== after.ino) return { kind: "conflict" };
    return { kind: "present" };
  } catch (error) {
    return isMissing(error) ? { kind: "missing" } : { kind: "conflict" };
  }
}

async function listedWorktree(repoRoot: string, expectedPath: string): Promise<boolean | null> {
  const result = await gitResult(repoRoot, ["worktree", "list", "--porcelain", "-z"]);
  if (result.code !== 0) return null;
  let currentPath: string | null = null;
  for (const field of result.stdout.split("\0")) {
    if (field.length === 0) {
      currentPath = null;
    } else if (field.startsWith("worktree ")) {
      currentPath = resolve(field.slice("worktree ".length));
      if (currentPath === expectedPath) return true;
    }
  }
  return false;
}

async function readGitPath(cwd: string, flag: "--show-toplevel" | "--git-common-dir"): Promise<string> {
  const value = await gitOutput(cwd, ["rev-parse", flag]);
  const candidate = isAbsolute(value) ? value : resolve(cwd, value);
  return await realpath(candidate);
}

async function gitOutput(cwd: string, args: readonly string[]): Promise<string> {
  const result = await gitResult(cwd, args);
  if (result.code !== 0 || result.stdout.trim().length === 0) throw new Error(`git ${args[0] ?? ""} could not confirm state`);
  return result.stdout.trim();
}

async function gitResult(cwd: string, args: readonly string[]): Promise<{ code: number; stdout: string }> {
  try {
    const result = await execFileAsync("git", ["-C", cwd, ...args], {
      timeout: GIT_TIMEOUT_MS,
      maxBuffer: GIT_MAX_BUFFER,
      encoding: "utf8",
    });
    return { code: 0, stdout: result.stdout };
  } catch (error) {
    if (
      typeof error === "object"
      && error !== null
      && "code" in error
      && typeof error.code === "number"
      && "stdout" in error
      && typeof error.stdout === "string"
    ) return { code: error.code, stdout: error.stdout };
    throw error;
  }
}

function ownedDirectories(ownership: ThreadWorkspaceRecord): Array<{ label: string; path: string }> {
  const directories: Array<{ label: string; path: string }> = [];
  if (ownership.workspaceRoot != null) directories.push({ label: "任务目录", path: ownership.workspaceRoot });
  if (ownership.entryPath != null) directories.push({ label: "共享入口目录", path: ownership.entryPath });
  for (const project of ownership.projects) {
    if (project.priorWorkspaceRoot !== undefined) {
      directories.push({ label: `${display(project.name, 120) || "项目"} 原任务目录`, path: project.priorWorkspaceRoot });
    }
  }
  const seen = new Set<string>();
  return directories.filter(directory => {
    if (seen.has(directory.path)) return false;
    seen.add(directory.path);
    return true;
  });
}
function validWorkspaceLayout(ownership: ThreadWorkspaceRecord): boolean {
  const root = ownership.workspaceRoot ?? null;
  const entry = ownership.entryPath;
  if ((root !== null && !isCanonicalPath(root)) || (entry !== null && !isCanonicalPath(entry))) return false;
  if (ownership.layout === "shared") {
    if (root !== null && entry !== null && !isDirectChildPath(root, entry)) return false;
  } else if (root !== null) {
    if (entry !== null) return false;
    for (const project of ownership.projects) {
      const path = project.removal?.path ?? project.path;
      if (path !== null && (!isCanonicalPath(path) || !isDirectChildPath(root, path))) return false;
    }
  }
  for (const project of ownership.projects) {
    const priorRoot = project.priorWorkspaceRoot;
    if (priorRoot !== undefined) {
      if (
        ownership.layout !== "shared"
        || root === null
        || !isCanonicalPath(priorRoot)
        || !isDirectChildPath(dirname(root), priorRoot)
        || priorRoot === root
      ) return false;
      for (const path of [project.path, project.removal?.path, project.accessTarget]) {
        if (path != null && (!isCanonicalPath(path) || !isDirectChildPath(priorRoot, path))) return false;
      }
    }
    if (project.accessPath !== undefined || project.accessTarget !== undefined) {
      if (
        ownership.layout !== "shared"
        || entry === null
        || project.accessPath == null
        || project.accessTarget == null
        || !isCanonicalPath(project.accessPath)
        || !isCanonicalPath(project.accessTarget)
        || (project.path !== null && project.path !== project.accessTarget)
        || !isDirectChildPath(entry, project.accessPath)
      ) return false;
    }
  }
  return true;
}

function isDirectChildPath(parent: string, child: string): boolean {
  const relativePath = relative(parent, child);
  return relativePath !== ""
    && relativePath !== ".."
    && !relativePath.startsWith(`..${sep}`)
    && !relativePath.includes(sep);
}

function validRemovalPlan(
  project: ThreadWorkspaceRecord["projects"][number],
  plan: WorktreeRemovalPlan,
): boolean {
  if (
    !isCanonicalPath(plan.path)
    || !isCanonicalPath(plan.repoRoot)
    || !isCanonicalPath(plan.commonDir)
    || !isCanonicalPath(project.repo)
    || plan.path !== project.path
    || plan.repoRoot !== project.repo
    || plan.registeredBranch.length === 0
    || plan.registeredBranch !== project.branch
    || (plan.actualBranch !== null && plan.actualBranch.length === 0)
    || !["pending", "removed", "missing"].includes(plan.worktree)
    || plan.refs.length === 0
    || new Set(plan.refs.map(ref => ref.branch)).size !== plan.refs.length
  ) return false;
  const expectedBranches = new Set([
    plan.registeredBranch,
    ...(plan.actualBranch === null ? [] : [plan.actualBranch]),
  ]);
  if (
    plan.refs.length !== expectedBranches.size
    || plan.refs.some(ref =>
      !expectedBranches.has(ref.branch)
      || ref.branch.length === 0
      || ref.branch.includes("\0")
      || ref.branch.includes("\n")
      || !["pending", "deleted", "missing", "retained"].includes(ref.state)
      || (ref.oid !== null && !/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/iu.test(ref.oid))
      || ((ref.state === "deleted" || ref.state === "retained") && ref.oid === null)
    )
  ) return false;
  if (
    plan.worktree === "pending"
    && (plan.actualBranch === null || plan.headOid === null || plan.pathDevice === null || plan.pathInode === null)
  ) return false;
  if (plan.headOid !== null && !/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/iu.test(plan.headOid)) return false;
  return true;
}

function isCanonicalPath(path: string): boolean {
  return isAbsolute(path) && resolve(path) === path;
}

function isMissing(error: unknown): boolean {
  return typeof error === "object"
    && error !== null
    && "code" in error
    && (error.code === "ENOENT" || error.code === "ENOTDIR");
}

function display(value: string, max: number): string {
  return safeDisplayText(value, max) ?? "(无法显示)";
}
