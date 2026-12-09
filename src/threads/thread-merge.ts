import { throwIfAborted } from "../abort.ts";
import type {
  ChatTarget,
  HostMergeOutcome,
  WorktreeMergeLifecycle,
  WorktreeMergeOutcome,
  WorktreeMergePlan,
  WorktreeMergeRequest,
  WorktreeMergeSummary,
  WorktreePort,
} from "../contracts.ts";
import { threadWorkspaceIsAvailable } from "../session/session-lifecycle.ts";
import type { ChannelStore } from "../store/index.ts";
import { threadParentGroupId, threadShortId } from "./thread-target.ts";
import { WorktreeMergeExecutionError, worktrunkUnavailableText } from "../workspace/worktrunk.ts";
import { reconcileMergedThreadWorkspace } from "./thread-workspace-cleanup.ts";

export { WorktreeMergeExecutionError };

export class HostMergeNotStartedError extends Error {
  constructor(
    message: string,
    readonly outcome: Extract<HostMergeOutcome, { kind: "not-started" }>,
  ) {
    super(message);
    this.name = "HostMergeNotStartedError";
  }
}

export class HostMergeExecutionFailureError extends WorktreeMergeExecutionError {
  readonly outcome: Extract<HostMergeOutcome, { kind: "execution-failed" }>;

  constructor(outcome: Extract<HostMergeOutcome, { kind: "execution-failed" }>) {
    super(outcome.exitCode, outcome.diagnostic);
    this.name = "HostMergeExecutionFailureError";
    this.outcome = outcome;
  }
}

export interface ThreadMergeHost {
  readonly botUid: string;
  readonly store: Pick<
    ChannelStore,
    | "getThreadWorkspace"
    | "getBinding"
    | "isThreadWorkspaceIntentBlocked"
    | "saveThreadWorkspace"
  >;
  readonly worktrees: WorktreePort | undefined;
  readonly sourceId?: string;
  /** Host-tool merges require OMP's stable toolCallId so a retry can replay a persisted outcome. */
  readonly requireStableSourceId?: boolean;
  readonly worktreeMergeLifecycle?: (
    target: ChatTarget,
    cwd: string,
    sourceId: string | undefined,
    resourceCwds: readonly string[],
    archiveGeneration: number,
  ) => WorktreeMergeLifecycle;
  readonly planThreadArchive: (
    target: ChatTarget,
    groupId: string,
    shortId: string,
    generation: number,
  ) => boolean | void;
  /** Generation captured by the command turn; an intervening inbound prevents stale archival. */
  readonly archiveGeneration: () => number;
  /**
   * Called after every qualification and plan check, immediately before the merge process may
   * start. It persists the provisional child-route ending so racing Loop inputs reselect the
   * parent while the destructive operation is in flight.
   */
  readonly beginEnding?: () => void;
  /**
   * Optional caller preflight after qualification and ownership checks, before the merge port runs:
   * host tools persist listen provenance here. Merge suppression belongs to
   * WorktreeMergeLifecycle.beforeSpawn, after worktree identity validation.
   */
  readonly beforeMerge?: () => void;
}

/**
 * The host owns one merge attempt from qualification through result persistence and archive
 * scheduling. Source identity is derived only from durable workspace ownership; legacy workspaces
 * without an ownership row retain the WorktreePort's linked-worktree validation.
 */
export async function mergeThreadWorkspace(
  host: ThreadMergeHost,
  target: ChatTarget,
  options: Omit<WorktreeMergeRequest, "cwd" | "repo" | "branch" | "lifecycle">,
  signal?: AbortSignal,
  preplanned?: WorktreeMergePlan,
): Promise<WorktreeMergeSummary & { archive?: "scheduled" }> {
  const archiveGeneration = host.archiveGeneration();
  if (signal !== undefined) throwIfAborted(signal);
  if (target.channelType !== 5) throw new Error("thread-merge 只能在子区中调用");
  const groupId = threadParentGroupId(target.channelId);
  const shortId = threadShortId(target.channelId);
  if (groupId === null || shortId === null) {
    throw new Error("thread-merge 只能在子区中调用");
  }

  const binding = host.store.getBinding(host.botUid, target);
  const hasStableSourceId = typeof host.sourceId === "string" && host.sourceId.length > 0;
  const replayLifecycle = hasStableSourceId
    ? host.worktreeMergeLifecycle?.(target, binding?.cwd ?? "", host.sourceId, [], archiveGeneration)
    : undefined;
  const replayOutcome = async (outcome: HostMergeOutcome): Promise<WorktreeMergeSummary & { archive?: "scheduled" }> => {
    if (outcome.kind === "not-started") {
      throw new HostMergeNotStartedError(outcome.diagnostic, outcome);
    }
    if (outcome.kind === "execution-failed") {
      throw new HostMergeExecutionFailureError(outcome);
    }
    const replayOwnership = host.store.getThreadWorkspace(host.botUid, target);
    let replaySummary = outcome.summary;
    if (replaySummary.removed && replayOwnership !== null) {
      const project = replayOwnership.projects.find(candidate =>
        candidate.created && candidate.branch === replaySummary.branch,
      );
      const mergedPath = project?.path ?? binding?.cwd;
      if (mergedPath != null) {
        const retainedRoot = await reconcileMergedThreadWorkspace(
          replayOwnership,
          mergedPath,
          replaySummary.branch,
          host.store,
        );
        replaySummary = retainedRoot === null ? replaySummary : { ...replaySummary, workspaceRootRetained: retainedRoot };
      }
    }
    if (replaySummary.removed) {
      const replayGeneration = replayLifecycle?.archiveGeneration === undefined
        ? archiveGeneration
        : replayLifecycle.archiveGeneration;
      if (replayGeneration === null) return replaySummary;
      const scheduled = host.planThreadArchive(target, groupId, shortId, replayGeneration);
      return scheduled === false ? replaySummary : { ...replaySummary, archive: "scheduled" };
    }
    return replaySummary;
  };
  if (replayLifecycle?.existingOutcome !== undefined) return replayOutcome(replayLifecycle.existingOutcome);

  const ownership = host.store.getThreadWorkspace(host.botUid, target);
  if (ownership?.layout === "shared") {
    throw new Error("当前为多项目工作区，不支持 /thread merge。");
  }
  if (host.store.isThreadWorkspaceIntentBlocked(host.botUid, target)) {
    throw new Error("当前子区工作区未就绪，无法合并");
  }
  if (ownership !== null && !(await threadWorkspaceIsAvailable(ownership))) {
    throw new Error("当前子区工作区未就绪，无法合并");
  }
  if (!binding || binding.cwdPinned !== true) {
    throw new Error("当前子区未绑定隔离工作区，无法合并");
  }
  const worktrees = host.worktrees;
  if (!worktrees) throw new Error("本部署未配置隔离工作区能力");
  const worktrunk = await worktrees.worktrunk(signal);
  if (!worktrunk.available) throw new Error(worktrunkUnavailableText());

  let ownedProjectIndex = -1;
  if (ownership !== null) {
    ownedProjectIndex = ownership.projects.findIndex(
      (project) => project.created && project.path === binding.cwd && project.branch !== null,
    );
    if (ownedProjectIndex < 0) {
      throw new Error("当前子区隔离工作区与持久化所有权不匹配，无法合并");
    }
  }

  if (host.requireStableSourceId === true && !hasStableSourceId) {
    throw new Error("thread-merge 缺少可用于安全重试的 toolCallId，拒绝执行");
  }

  const request: WorktreeMergeRequest = { ...options, cwd: binding.cwd };
  if (ownership !== null) {
    const project = ownership.projects[ownedProjectIndex];
    if (!project || project.path !== binding.cwd || project.branch === null) {
      throw new Error("当前子区隔离工作区与持久化所有权不匹配，无法合并");
    }
    request.repo = project.repo;
    request.branch = project.branch;
  }
  const plan = preplanned ?? await worktrees.planMerge(request, signal);
  request.target = plan.target;

  if (signal !== undefined) throwIfAborted(signal);
  const currentPlan = await worktrees.planMerge(request, signal);
  if (
    currentPlan.target !== plan.target
    || currentPlan.cwds.length !== plan.cwds.length
    || currentPlan.cwds.some((cwd, index) => cwd !== plan.cwds[index])
    || currentPlan.commonDir !== plan.commonDir
    || currentPlan.sourceIdentity?.path !== plan.sourceIdentity?.path
    || currentPlan.sourceIdentity?.device !== plan.sourceIdentity?.device
    || currentPlan.sourceIdentity?.inode !== plan.sourceIdentity?.inode
  ) {
    throw new Error("执行合并前工作区目标已变化，未执行合并。");
  }
  if (signal !== undefined) throwIfAborted(signal);

  const lifecycle = hasStableSourceId
    ? host.worktreeMergeLifecycle?.(target, binding.cwd, host.sourceId, plan.cwds, archiveGeneration)
    : undefined;
  if (lifecycle?.existingOutcome !== undefined) return replayOutcome(lifecycle.existingOutcome);
  // Keep the persisted execution request separate from the one that receives lifecycle callbacks.
  lifecycle?.bindExecution?.(plan, { ...request });
  let confirmedExit = false;
  let outcomePersisted = false;
  if (lifecycle) {
    request.lifecycle = {
      ...lifecycle,
      onConfirmedExit: () => {
        lifecycle.onConfirmedExit();
        confirmedExit = true;
      },
    };
  }
  host.beginEnding?.();
  host.beforeMerge?.();
  try {
    const summary = await worktrees.merge(request, signal);
    const outcome: WorktreeMergeOutcome = { kind: "succeeded", summary };
    if (lifecycle) {
      lifecycle.complete(outcome);
      outcomePersisted = true;
    }
    let mergedSummary = summary;
    if (summary.removed && ownership !== null) {
      const retainedRoot = await reconcileMergedThreadWorkspace(ownership, binding.cwd, summary.branch, host.store);
      mergedSummary = retainedRoot === null ? summary : { ...summary, workspaceRootRetained: retainedRoot };
    }
    let archiveScheduled: boolean | void = false;
    if (summary.removed) {
      archiveScheduled = host.planThreadArchive(target, groupId, shortId, archiveGeneration);
    }
    return summary.removed && archiveScheduled !== false
      ? { ...mergedSummary, archive: "scheduled" }
      : mergedSummary;
  } catch (error) {
    if (error instanceof WorktreeMergeExecutionError && confirmedExit) {
      if (lifecycle) {
        const outcome: Extract<HostMergeOutcome, { kind: "execution-failed" }> = {
          kind: "execution-failed",
          exitCode: error.exitCode,
          diagnostic: error.diagnostic,
        };
        try {
          lifecycle.complete(outcome);
          outcomePersisted = true;
        } catch (persistError) {
          try {
            lifecycle.onUnknown();
          } catch {
            // Preserve the original persistence failure.
          }
          throw persistError;
        }
        throw new HostMergeExecutionFailureError(outcome);
      }
    } else if (!outcomePersisted) {
      const terminalOutcome = lifecycle?.onUnknown();
      if (terminalOutcome !== undefined && terminalOutcome.kind === "not-started") {
        throw new HostMergeNotStartedError(
          error instanceof Error ? error.message : String(error),
          terminalOutcome,
        );
      }
    }
    throw error;
  }
}
