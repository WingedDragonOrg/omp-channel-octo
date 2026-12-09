import { createHash, randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import type { ChannelTransport, ChatTarget, InboundMessage, ThreadSummary, WorkerFactory } from "../contracts.ts";
import { safeDisplayText } from "../cards/execution-text.ts";
import { OctoError } from "../octo/error.ts";
import { isTransientServerFailure } from "../errors.ts";
import { loadValidatedSessionState } from "../session/project-session.ts";
import type { ChannelStore } from "../store/index.ts";
import type { QuestionRecord, TaskRecord, TanOperation, ThreadForkRecord, WorkerLedgerRecord } from "../store/store-records.ts";
import type { DestructiveResourceLease, TaskScheduler } from "../tasks/task-scheduler.ts";
import { targetKey, taskTarget } from "../target.ts";
import { openTrackedWorker } from "../runtime/worker-lease.ts";
import { canonicalExistingDirectory } from "../workspace/workdir.ts";
import { threadChannelId, threadParentGroupId, threadShortId } from "./thread-target.ts";

const FORK_NAME_LIMIT = 200;
const FORK_LEDGER_PREFIX = "thread-fork:";
const FORK_UNCERTAIN_PREP_TEXT = "分叉准备进程退出结果未确认；候选会话保持不可用，本次不会重试。";
const FORK_UNKNOWN_CREATE_TEXT = "远端子区创建结果不明；本次不会重复创建，目标保持不可用。";
const FORK_KNOWN_CREATE_FAILURE_TEXT = "远端明确拒绝创建子区；本次不会自动重试。";
const FORK_RECOVERY_TEXT = "分叉操作结果尚未确认；目标保持不可用，本次不会重复分叉或创建。";
const FORK_OWNER_DUPLICATE_DISPOSITION_PREFIX = "owner-approved-duplicate-risk:";
const FORK_DUPLICATE_APPROVE_LABEL = "我理解原结果未知，允许一次新的分叉";
const FORK_DUPLICATE_REJECT_LABEL = "保持未知，不再创建";

interface ForkSource {
  readonly target: ChatTarget & { channelType: 2 | 5 };
  readonly groupId: string;
  readonly sessionId: string;
  readonly sessionFile: string;
  readonly cwd: string;
}

interface ActiveFork {
  readonly target: ChatTarget;
  readonly controller: AbortController;
  readonly operation: Promise<unknown>;
}

interface ForkRemoteCandidate {
  readonly channelId: string;
  readonly shortId: string;
  readonly groupId: string;
  readonly name: string;
}

interface ForkDuplicateRiskAuthorization {
  readonly original: ThreadForkRecord;
  readonly planId: string;
  readonly candidates: readonly ForkRemoteCandidate[];
  readonly questionId: string;
}

interface ForkDuplicateRiskAssessment {
  readonly snapshotHash: string;
  readonly planId: string;
  readonly candidates: readonly ForkRemoteCandidate[];
  readonly question: string;
  readonly sourceId: string;
}

function forkReconcileStableJson(value: unknown): string {
  if (value === undefined || value === null || typeof value !== "object") {
    return JSON.stringify(value) ?? "null";
  }
  if (Array.isArray(value)) return `[${value.map(forkReconcileStableJson).join(",")}]`;
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).filter(key => record[key] !== undefined).sort();
  return `{${keys.map(key => `${JSON.stringify(key)}:${forkReconcileStableJson(record[key])}`).join(",")}}`;
}

function forkReconcileHash(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

function forkIdentitySnapshot(record: ThreadForkRecord): readonly unknown[] {
  return [
    record.id,
    record.botUid,
    record.sourceChannelType,
    record.sourceChannelId,
    record.sourceSessionId,
    record.sourceSessionFile,
    record.cwd,
    record.groupId,
    record.name,
    record.preparationDir,
    record.preparationStarted,
    record.phase,
    record.sessionId,
    record.sessionFile,
    record.thread,
  ];
}

function boundedForkError(error: unknown): string {
  return safeDisplayText(error instanceof Error ? error.message : String(error), 256) || "unknown error";
}

export interface ThreadForkControllerDeps {
  readonly store: Pick<
    ChannelStore,
    | "getBinding"
    | "saveThreadFork"
    | "getThreadFork"
    | "listThreadForks"
    | "getOwnerId"
    | "listTaskQuestions"
    | "saveThreadWorkspaceIntent"
    | "getThreadWorkspaceIntent"
    | "addThreadWorkspaceIntentChannel"
    | "failThreadWorkspaceIntent"
    | "completeThreadFork"
    | "getWorkerLedger"
    | "recordWorker"
    | "markWorkerStopped"
  >;
  readonly workerFactory: WorkerFactory;
  readonly transport: Pick<
    ChannelTransport,
    "getGroupInfo" | "getThread" | "listThreads" | "createThread" | "updateGroupContext"
  >;
  readonly askQuestions: (
    task: TaskRecord,
    target: ChatTarget,
    args: Record<string, unknown>,
    signal: AbortSignal,
    toolCallId?: string,
  ) => Promise<string>;
  readonly scheduler: Pick<TaskScheduler, "tryAcquireSharedResources">;
  readonly botUid: () => string | undefined;
  readonly stateDir: string;
  readonly shutdownSignal: AbortSignal;
  readonly blockDirectory: (cwd: string) => void;
}

/** Shared command/tool orchestration for durable, prompt-free native session forks. */
export class ThreadForkController {
  private readonly active = new Map<string, ActiveFork>();
  /** Held until the fork is ready, or permanently if its preparation process is uncertain. */
  private readonly sharedLeases = new Map<string, DestructiveResourceLease>();
  /** A successful HTTP response known only in memory after a local persistence error. */
  private readonly unpersistedRemoteResults = new Map<string, ThreadSummary>();

  constructor(private readonly deps: ThreadForkControllerDeps) {}

  command(message: InboundMessage, argument: string, onIntentReady?: () => void): Promise<string> {
    const requestedName = argument.trim().length === 0 ? undefined : argument;
    return this.start(message, `command:${message.messageId}`, requestedName, undefined, onIntentReady);
  }

  /** Stable operation key shared by `/fork` and `/tan` for the same command message. */
  commandOperationId(message: InboundMessage): string {
    if (!this.sourceLocation(message)) throw new Error("/tan 仅支持已授权主群或有效子区");
    const botUid = this.deps.botUid();
    if (botUid === undefined) throw new Error("Bot 身份未注册，无法分叉会话");
    return this.operationId(botUid, message, `command:${message.messageId}`);
  }

  async tan(operation: TanOperation): Promise<ThreadForkRecord> {
    const botUid = this.deps.botUid();
    if (botUid === undefined || botUid !== operation.botUid) {
      throw new Error("Bot 身份不可用，无法恢复 TAN 分叉");
    }
    const target = {
      channelType: operation.sourceChannelType,
      channelId: operation.sourceChannelId,
    };
    const sourceLocation = this.sourceLocation(target);
    if (!sourceLocation) throw new Error("/tan 仅支持主群或有效子区");
    if (
      operation.id !== this.operationId(botUid, target, `command:${operation.messageId}`)
    ) {
      throw new Error("TAN operation identity does not match its captured source");
    }
    const capturedSource: ForkSource = {
      target: sourceLocation.target,
      groupId: sourceLocation.groupId,
      sessionId: operation.sourceSessionId,
      sessionFile: operation.sourceSessionFile,
      cwd: operation.cwd,
    };
    const current = this.active.get(operation.id);
    if (current) {
      await current.operation;
    } else {
      await this.runActive<string>(operation.id, target, undefined, signal =>
        this.runById(botUid, sourceLocation, operation.id, undefined, signal, capturedSource));
    }
    const record = this.deps.store.getThreadFork(botUid, operation.id);
    if (
      record === null
      || record.phase !== "ready"
      || record.sourceSessionId !== capturedSource.sessionId
      || record.sourceSessionFile !== capturedSource.sessionFile
      || record.cwd !== await canonicalExistingDirectory(capturedSource.cwd)
    ) {
      throw new Error(record?.error ?? "TAN 分叉未能发布为 ready");
    }
    return record;
  }

  tool(
    task: TaskRecord,
    args: Record<string, unknown>,
    signal: AbortSignal,
    toolCallId?: string,
  ): Promise<string> {
    if (toolCallId === undefined || toolCallId.length === 0) {
      return Promise.reject(new Error("fork tool requires the native toolCallId"));
    }
    const name = this.readToolName(args);
    return this.start(taskTarget(task), `tool:${toolCallId}`, name, signal);
  }
  async reconcileTool(
    task: TaskRecord,
    args: Record<string, unknown>,
    signal: AbortSignal,
    toolCallId?: string,
  ): Promise<string> {
    for (const key of Object.keys(args)) {
      if (key !== "action" && key !== "mode" && key !== "operation_id" && key !== "plan_id") {
        throw new Error(`thread-fork-reconcile 不接受参数 ${key}`);
      }
    }
    const mode = args.mode;
    const operationId = args.operation_id;
    const planId = args.plan_id;
    if (
      args.action !== "thread-fork-reconcile"
      || (mode !== "inspect" && mode !== "verify" && mode !== "preview" && mode !== "execute")
      || typeof operationId !== "string"
      || operationId.trim().length === 0
      || (planId !== undefined && typeof planId !== "string")
    ) throw new Error("thread-fork-reconcile requires a mode and exact operation_id");
    if (mode === "execute") {
      if (typeof planId !== "string" || planId.length === 0) throw new Error("execute requires plan_id");
    } else if (planId !== undefined) {
      throw new Error(`${mode} does not accept plan_id`);
    }
    const botUid = this.deps.botUid();
    if (botUid === undefined || botUid !== task.botUid) {
      return JSON.stringify({ mode, operation_id: operationId, state: "blocked", reason: "Bot identity does not match the task" });
    }
    const record = this.deps.store.getThreadFork(botUid, operationId);
    if (
      record === null
      || record.botUid !== botUid
      || (record.sourceChannelType === 2
        ? record.groupId !== record.sourceChannelId
        : threadParentGroupId(record.sourceChannelId) !== record.groupId)
      || !this.taskCanReconcileFork(task, record)
    ) {
      return JSON.stringify({ mode, operation_id: operationId, state: "blocked", reason: "exact fork operation does not belong to the current group or source thread" });
    }
    if (mode === "inspect") {
      const intent = this.deps.store.getThreadWorkspaceIntent(botUid, record.id);
      return JSON.stringify({
        mode,
        operation: record,
        workspace_intent: intent,
        remote_identity: record.thread === null
          ? "unknown; no exact server-returned target was durably recorded"
          : { channel_id: record.thread.channelId, short_id: record.thread.shortId, group_id: record.thread.groupId },
      });
    }
    if (mode === "verify") return await this.verifyRemoteFork(record, signal);
    if (record.phase !== "creating" || record.thread !== null) {
      return JSON.stringify({
        mode,
        operation_id: record.id,
        state: "blocked",
        reason: "duplicate-risk approval applies only to the exact unresolved remote-create operation with no persisted target identity",
      });
    }
    try {
      await this.validateSnapshot(record.sourceSessionFile, record.sourceSessionId, record.cwd);
    } catch (error) {
      return JSON.stringify({ mode, operation_id: record.id, state: "blocked", reason: `captured source session is no longer exact: ${boundedForkError(error)}` });
    }
    let candidates: ForkRemoteCandidate[];
    try {
      candidates = await this.sameNameRemoteCandidates(record.groupId, record.name, signal);
    } catch (error) {
      return JSON.stringify({ mode, operation_id: record.id, state: "blocked", reason: `cannot read current remote candidate snapshot: ${boundedForkError(error)}` });
    }
    const assessment = this.assessDuplicateRisk(task, record, candidates, mode === "execute" ? planId as string : undefined);
    if (assessment === null) {
      return JSON.stringify({ mode, operation_id: record.id, plan_id: planId, state: "stale", reason: "owner plan id does not match the exact current operation and same-name remote candidate snapshot" });
    }
    const ownerId = this.deps.store.getOwnerId(botUid);
    if (ownerId === null || ownerId.length === 0) {
      return JSON.stringify({ mode, operation_id: record.id, plan_id: assessment.planId, state: "blocked", reason: "persisted channel owner is unavailable" });
    }
    if (mode === "preview") {
      await this.deps.askQuestions(
        task,
        { channelType: 2, channelId: record.groupId },
        {
          questions: [{
            id: assessment.sourceId,
            question: assessment.question,
            options: [
              { id: "1", label: FORK_DUPLICATE_APPROVE_LABEL },
              { id: "2", label: FORK_DUPLICATE_REJECT_LABEL },
            ],
            multi: false,
            allowFreeText: false,
          }],
        },
        signal,
        `${toolCallId ?? task.id}:fork-duplicate-risk:${assessment.planId}`,
      );
      const question = this.exactDuplicateRiskQuestion(task, record, assessment);
      const authorized = question !== null
        && question.state === "answered"
        && question.answeredBy === ownerId
        && question.answer === "1";
      return JSON.stringify({
        mode,
        operation_id: record.id,
        plan_id: assessment.planId,
        state: authorized ? "owner-approved" : "previewed",
        authorization: authorized ? "persisted channel owner answered the exact duplicate-risk plan" : "not authorized; only the persisted channel owner may approve",
        same_name_candidates: assessment.candidates,
        next: authorized ? "call mode=execute with this operation_id and plan_id" : "original result remains unknown; no create or bind was attempted",
      });
    }
    const question = this.exactDuplicateRiskQuestion(task, record, assessment);
    if (
      question === null
      || question.state !== "answered"
      || question.answeredBy !== ownerId
      || question.answer !== "1"
    ) {
      return JSON.stringify({ mode, operation_id: record.id, plan_id: assessment.planId, state: "blocked", reason: "no exact persisted owner approval for this operation and remote-list snapshot" });
    }
    const authorization: ForkDuplicateRiskAuthorization = {
      original: record,
      planId: assessment.planId,
      candidates: assessment.candidates,
      questionId: question.id,
    };
    return await this.startOwnerApprovedDuplicateFork(botUid, authorization, signal);
  }

  get running(): boolean {
    return this.active.size > 0;
  }

  runningTargets(): string[] {
    return [...new Set([...this.active.values()].map(operation => targetKey(operation.target)))];
  }

  abortTarget(target: ChatTarget, reason: Error): boolean {
    let aborted = false;
    const key = targetKey(target);
    for (const operation of this.active.values()) {
      if (targetKey(operation.target) !== key) continue;
      operation.controller.abort(reason);
      aborted = true;
    }
    return aborted;
  }

  async settleTarget(target: ChatTarget): Promise<void> {
    const key = targetKey(target);
    const operations = [...this.active.values()]
      .filter(operation => targetKey(operation.target) === key)
      .map(operation => operation.operation);
    await Promise.allSettled(operations);
  }

  abortAll(reason: Error): void {
    for (const operation of this.active.values()) operation.controller.abort(reason);
  }

  async settle(): Promise<void> {
    await Promise.allSettled([...this.active.values()].map(operation => operation.operation));
  }

  /** Must run after every existing worker-ledger recovery and before queued tasks are staged. */
  async recoverStartup(botUid: string, tanOperationIds: ReadonlySet<string> = new Set()): Promise<void> {
    for (const record of this.deps.store.listThreadForks(botUid)) {
      const isTan = tanOperationIds.has(record.id);
      if (record.phase === "preparing") {
        const recovered = await this.recoverPreparing(
          record,
          this.deps.store.getWorkerLedger(botUid, this.ledgerId(record)) ?? undefined,
        );
        if (recovered.phase === "prepared") {
          if (isTan) {
            const active = this.runActive(record.id, {
              channelType: record.sourceChannelType,
              channelId: record.sourceChannelId,
            }, undefined, signal => this.continueAfterPreparation(recovered, signal));
            await active.catch(() => {});
          } else {
            this.terminalizePrepared(recovered);
          }
        }
        continue;
      }
      if (record.phase === "prepared") {
        if (isTan) {
          const active = this.runActive(record.id, {
            channelType: record.sourceChannelType,
            channelId: record.sourceChannelId,
          }, undefined, signal => this.continueAfterPreparation(record, signal));
          await active.catch(() => {});
        } else {
          this.terminalizePrepared(record);
        }
        continue;
      }
      if (record.phase === "creating") {
        this.deps.store.saveThreadFork({
          ...record,
          error: record.thread
            ? "远端子区已确认，但绑定尚未完成；不会重复创建，请显式恢复。"
            : "远端创建结果不确定；不会自动重试创建，请显式恢复。",
        });
        continue;
      }
      if (record.phase === "remote-created") {
        const active = this.runActive(record.id, {
          channelType: record.sourceChannelType,
          channelId: record.sourceChannelId,
        }, undefined, signal => this.finishRemoteCreated(record, signal));
        await active.catch(() => {});
      }
    }
  }

  private start(
    target: ChatTarget,
    operationKey: string,
    requestedName?: string,
    externalSignal?: AbortSignal,
    onIntentReady?: () => void,
  ): Promise<string> {
    const botUid = this.deps.botUid();
    if (botUid === undefined) return Promise.reject(new Error("Bot 身份未注册，无法分叉会话"));
    const source = this.sourceLocation(target);
    if (!source) return Promise.reject(new Error("/fork 仅支持已授权主群或子区"));
    const id = this.operationId(botUid, target, operationKey);
    const current = this.active.get(id);
    if (current) return current.operation as Promise<string>;
    return this.runActive<string>(id, target, externalSignal, signal =>
      this.runById(botUid, source, id, requestedName, signal, undefined, onIntentReady));
  }


  private runActive<T>(
    id: string,
    target: ChatTarget,
    externalSignal: AbortSignal | undefined,
    work: (signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    const current = this.active.get(id);
    if (current) return current.operation as Promise<T>;
    const controller = new AbortController();
    const listeners: Array<() => void> = [];
    const abortFrom = (signal: AbortSignal, reason: Error): void => {
      const abort = (): void => controller.abort(signal.reason ?? reason);
      if (signal.aborted) abort();
      else {
        signal.addEventListener("abort", abort, { once: true });
        listeners.push(() => signal.removeEventListener("abort", abort));
      }
    };
    abortFrom(this.deps.shutdownSignal, new Error("channel stopping"));
    if (externalSignal !== undefined) abortFrom(externalSignal, new Error("fork tool cancelled"));
    const operation = work(controller.signal);
    const active = { target: { ...target }, controller, operation };
    this.active.set(id, active);
    const cleanup = (): void => {
      for (const remove of listeners) remove();
      if (this.active.get(id) === active) this.active.delete(id);
    };
    void operation.then(cleanup, cleanup);
    return operation;
  }

  private async runById(
    botUid: string,
    sourceLocation: Pick<ForkSource, "target" | "groupId">,
    id: string,
    requestedName: string | undefined,
    signal: AbortSignal,
    capturedSource?: ForkSource,
    onIntentReady?: () => void,
    duplicateRisk?: ForkDuplicateRiskAuthorization,
  ): Promise<string> {
    this.throwIfAborted(signal);
    // The durable identity lookup precedes source-binding validation: a redelivery after /new must
    // continue or report the captured operation rather than silently forking the new session.
    const existing = this.deps.store.getThreadFork(botUid, id);
    if (existing !== null) {
      if (
        existing.sourceChannelType !== sourceLocation.target.channelType
        || existing.sourceChannelId !== sourceLocation.target.channelId
        || existing.groupId !== sourceLocation.groupId
      ) {
        throw new Error("fork operation identity does not match its captured source");
      }
      if (
        capturedSource !== undefined
        && (
          existing.sourceSessionId !== capturedSource.sessionId
          || existing.sourceSessionFile !== capturedSource.sessionFile
          || existing.cwd !== await canonicalExistingDirectory(capturedSource.cwd)
        )
      ) {
        throw new Error("fork source snapshot does not match its durable operation");
      }
      if (requestedName !== undefined && this.validateName(requestedName) !== existing.name) {
        throw new Error("同一分叉操作的子区名称不能更改");
      }
      if (duplicateRisk !== undefined) this.disposeOriginalUnknownFork(botUid, id, duplicateRisk);
      onIntentReady?.();
      return this.continueExisting(existing, signal, duplicateRisk);
    }

    const pendingFork = this.deps.store.listThreadForks(botUid)
      .some((fork) => fork.groupId === sourceLocation.groupId
        && fork.id !== duplicateRisk?.original.id
        && this.deps.store.getThreadWorkspaceIntent(botUid, fork.id)?.status === "preparing");
    if (pendingFork) {
      throw new Error("该群已有未完成的分叉创建操作；先恢复或确认原操作，再发起新的分叉。");
    }
    const requested = requestedName === undefined ? undefined : this.validateName(requestedName);
    const source = capturedSource === undefined
      ? await this.resolveSource(sourceLocation.target, sourceLocation.groupId)
      : {
          ...capturedSource,
          cwd: await canonicalExistingDirectory(capturedSource.cwd),
        };
    this.throwIfAborted(signal);
    const name = requested ?? await this.defaultName(source, signal);
    this.throwIfAborted(signal);
    const lease = await this.deps.scheduler.tryAcquireSharedResources(this.resourceOwner(id), [source.cwd]);
    if (!lease) throw new Error("源目录正被未确认 worker 或破坏性操作占用；本次未开始分叉。");
    this.sharedLeases.set(id, lease);

    let record: ThreadForkRecord = {
      id,
      botUid,
      sourceChannelType: source.target.channelType,
      sourceChannelId: source.target.channelId,
      sourceSessionId: source.sessionId,
      sourceSessionFile: source.sessionFile,
      cwd: source.cwd,
      groupId: source.groupId,
      name,
      preparationDir: join(this.deps.stateDir, "fork-preparations", id),
      preparationStarted: false,
      phase: "preparing",
      sessionId: null,
      sessionFile: null,
      thread: null,
      error: null,
    };
    try {
      // Revalidate the exact captured source after publishing shared resource use; this does not
      // inspect or replace a newer chat binding created by an explicit concurrent /new.
      await this.validateSnapshot(record.sourceSessionFile, record.sourceSessionId, record.cwd);
    } catch (error) {
      this.releaseSharedLease(id);
      throw error;
    }
    try {
      this.deps.store.saveThreadFork(record);
    } catch (error) {
      this.releaseSharedLease(id);
      throw new Error("无法持久记录分叉操作，未启动原生准备。", { cause: error });
    }
    try {
      this.deps.store.saveThreadWorkspaceIntent({
        id,
        botUid,
        groupId: record.groupId,
        kind: "workspace",
        creatorChannelType: record.sourceChannelType,
        creatorChannelId: record.sourceChannelId,
        status: "preparing",
        channelIds: [],
      });
    } catch (error) {
      record = { ...record, phase: "failed", error: "分叉创建意图无法持久化，未启动原生准备。" };
      try {
        this.deps.store.saveThreadFork(record);
      } catch {
        // The initial preparing row and absent intent still prohibit an automatic retry by ID.
      }
      this.releaseSharedLease(id);
      throw new Error(record.error!, { cause: error });
    }
    if (duplicateRisk !== undefined) {
      try {
        this.disposeOriginalUnknownFork(botUid, id, duplicateRisk);
      } catch (error) {
        const failed = this.failBeforeRemote(record, boundedForkError(error), true);
        throw new Error(this.formatPartialFailure(failed, FORK_RECOVERY_TEXT), { cause: error });
      }
    }
    onIntentReady?.();
    record = await this.prepare(record, signal);
    return this.continueAfterPreparation(record, signal, duplicateRisk);
  }

  private async continueExisting(
    record: ThreadForkRecord,
    signal: AbortSignal,
    duplicateRisk?: ForkDuplicateRiskAuthorization,
  ): Promise<string> {
    if (record.phase === "ready") return this.formatReady(record);
    if (record.phase === "failed") {
      throw new Error(this.formatPartialFailure(record, record.error ?? FORK_RECOVERY_TEXT));
    }
    if (record.phase === "preparing") {
      const ledger = this.deps.store.getWorkerLedger(record.botUid, this.ledgerId(record)) ?? undefined;
      record = await this.recoverPreparing(record, ledger);
      if (record.phase !== "prepared") throw new Error(this.formatPartialFailure(record, record.error ?? FORK_RECOVERY_TEXT));
    }
    if (record.phase === "creating") {
      const thread = this.unpersistedRemoteResults.get(record.id);
      if (thread === undefined || !this.validRemoteThread(thread, record.groupId)) {
        throw new Error(this.formatPartialFailure(record, FORK_UNKNOWN_CREATE_TEXT));
      }
      record = { ...record, phase: "remote-created", thread, error: null };
      this.deps.store.saveThreadFork(record);
      this.unpersistedRemoteResults.delete(record.id);
      this.deps.store.addThreadWorkspaceIntentChannel(record.botUid, record.id, thread.channelId);
    }
    return this.continueAfterPreparation(record, signal, duplicateRisk);
  }

  private async continueAfterPreparation(
    record: ThreadForkRecord,
    signal: AbortSignal,
    duplicateRisk?: ForkDuplicateRiskAuthorization,
  ): Promise<string> {
    if (record.phase === "prepared") {
      await this.ensureSharedLease(record);
      if (signal.aborted) {
        if (this.deps.shutdownSignal.aborted) throw this.abortError(signal);
        record = this.failBeforeRemote(record, "分叉操作已取消；未创建远端子区。", true);
        throw new Error(this.formatPartialFailure(record, record.error ?? "分叉操作已取消；未创建远端子区。"));
      }
      if (duplicateRisk !== undefined) {
        try {
          const candidates = await this.sameNameRemoteCandidates(record.groupId, record.name, signal);
          const originalNow = this.deps.store.getThreadFork(record.botUid, duplicateRisk.original.id);
          if (
            originalNow === null
            || originalNow.phase !== "creating"
            || originalNow.thread !== null
            || forkReconcileStableJson(forkIdentitySnapshot(originalNow))
              !== forkReconcileStableJson(forkIdentitySnapshot(duplicateRisk.original))
            || forkReconcileStableJson(candidates) !== forkReconcileStableJson(duplicateRisk.candidates)
          ) {
            throw new Error("the original operation or same-name remote candidates changed after owner approval");
          }
        } catch (error) {
          record = this.failBeforeRemote(record, `owner-approved duplicate-risk snapshot became stale: ${boundedForkError(error)}`, true);
          throw new Error(this.formatPartialFailure(record, FORK_RECOVERY_TEXT), { cause: error });
        }
      }
      record = await this.createRemoteThread(record, signal);
    }

    if (record.phase === "remote-created") {
      record = await this.finishRemoteCreated(record, signal);
    }
    if (record.phase === "ready") return this.formatReady(record);
    throw new Error(this.formatPartialFailure(record, record.error ?? FORK_RECOVERY_TEXT));
  }

  private async prepare(record: ThreadForkRecord, signal: AbortSignal): Promise<ThreadForkRecord> {
    let tracked: Awaited<ReturnType<typeof openTrackedWorker>> | undefined;
    let candidate: { sessionId: string; sessionFile: string } | undefined;
    let confirmedStopped = false;
    let processUncertain = false;
    const markBlocked = (cwd: string): void => {
      processUncertain = true;
      this.deps.blockDirectory(cwd);
    };
    try {
      await mkdir(record.preparationDir, { recursive: true, mode: 0o700 });
      record = { ...record, preparationStarted: true };
      this.deps.store.saveThreadFork(record);
      tracked = await openTrackedWorker({
        workerFactory: this.deps.workerFactory,
        store: this.deps.store,
        worker: {
          cwd: record.cwd,
          sessionDir: record.preparationDir,
          forkFrom: record.sourceSessionFile,
          signal,
        },
        ledger: {
          id: this.ledgerId(record),
          botUid: record.botUid,
          sessionId: record.id,
          sessionFile: null,
        },
        blockDirectory: markBlocked,
      });
      const state = await this.waitForAbort(tracked.worker.refreshState(), signal);
      const loaded = await this.validateSnapshot(state.sessionFile, state.sessionId, record.cwd);
      if (
        state.sessionId === record.sourceSessionId
        || loaded.sessionFile === record.sourceSessionFile
      ) throw new Error("native fork reused the source session identity or file");
      candidate = { sessionId: state.sessionId, sessionFile: loaded.sessionFile };
      record = { ...record, sessionId: candidate.sessionId, sessionFile: candidate.sessionFile, error: null };
      // Candidate identity is durable before attempting to stop the worker or finalize its ledger.
      this.deps.store.saveThreadFork(record);
      confirmedStopped = await tracked.close(true);
      tracked = undefined;
      if (!confirmedStopped) {
        processUncertain = true;
        markBlocked(record.cwd);
        record = { ...record, phase: "preparing", error: FORK_UNCERTAIN_PREP_TEXT };
        this.deps.store.saveThreadFork(record);
        throw new Error(FORK_UNCERTAIN_PREP_TEXT);
      }
      record = { ...record, phase: "prepared", error: null };
      this.deps.store.saveThreadFork(record);
      return record;
    } catch (error) {
      if (tracked !== undefined) {
        try {
          confirmedStopped = await tracked.close(true);
        } catch {
          confirmedStopped = false;
        }
        tracked = undefined;
      }
      if (!confirmedStopped && tracked === undefined && candidate !== undefined && !processUncertain) {
        // A ledger finalization error can leave process shutdown uncertain; keep the candidate and
        // shared-use block until startup verifies the persisted stopped ledger.
        markBlocked(record.cwd);
        record = {
          ...record,
          sessionId: candidate.sessionId,
          sessionFile: candidate.sessionFile,
          phase: "preparing",
          error: FORK_RECOVERY_TEXT,
        };
        try {
          this.deps.store.saveThreadFork(record);
        } catch {
          // The already-persisted candidate still prevents another native fork.
        }
        throw new Error(this.formatPartialFailure(record, FORK_RECOVERY_TEXT), { cause: error });
      }
      if (!confirmedStopped && processUncertain) {
        if (candidate !== undefined) {
          record = { ...record, sessionId: candidate.sessionId, sessionFile: candidate.sessionFile };
        }
        record = { ...record, phase: "preparing", error: FORK_UNCERTAIN_PREP_TEXT };
        try {
          this.deps.store.saveThreadFork(record);
        } catch {
          // The original preparing intent remains fail-closed if candidate persistence also failed.
        }
        throw new Error(this.formatPartialFailure(record, FORK_UNCERTAIN_PREP_TEXT), { cause: error });
      }
      record = this.failBeforeRemote(record, "原生分叉准备失败；本次不会重复启动准备进程。", true);
      throw new Error(this.formatPartialFailure(record, record.error ?? "原生分叉准备失败。"), { cause: error });
    }
  }

  private async createRemoteThread(record: ThreadForkRecord, signal: AbortSignal): Promise<ThreadForkRecord> {
    if (signal.aborted) {
      if (this.deps.shutdownSignal.aborted) throw this.abortError(signal);
      record = this.failBeforeRemote(record, "分叉操作已取消；未创建远端子区。", true);
      throw new Error(this.formatPartialFailure(record, record.error ?? "分叉操作已取消；未创建远端子区。"));
    }
    record = { ...record, phase: "creating", error: null };
    this.deps.store.saveThreadFork(record);
    let thread: ThreadSummary;
    try {
      thread = await this.deps.transport.createThread(record.groupId, record.name, signal);
    } catch (error) {
      const definitiveRejection = error instanceof OctoError
        && error.status !== undefined
        && error.permanent
        && error.code !== undefined
        && !isTransientServerFailure(error);
      const message = definitiveRejection ? FORK_KNOWN_CREATE_FAILURE_TEXT : FORK_UNKNOWN_CREATE_TEXT;
      record = { ...record, phase: definitiveRejection ? "failed" : "creating", error: message };
      this.deps.store.saveThreadFork(record);
      if (definitiveRejection) this.deps.store.failThreadWorkspaceIntent(record.botUid, record.id, message);
      this.releaseSharedLease(record.id);
      throw new Error(this.formatPartialFailure(record, message), { cause: error });
    }

    if (!this.validRemoteThread(thread, record.groupId)) {
      const message = "远端返回的子区身份与计划父群不一致；目标不会绑定，且不会重试创建。";
      record = { ...record, phase: "failed", thread, error: message };
      this.deps.store.saveThreadFork(record);
      this.deps.store.failThreadWorkspaceIntent(record.botUid, record.id, message);
      this.unpersistedRemoteResults.delete(record.id);
      this.releaseSharedLease(record.id);
      throw new Error(this.formatPartialFailure(record, message));
    }

    record = { ...record, phase: "remote-created", thread, error: null };
    let recordPersisted = false;
    try {
      this.deps.store.saveThreadFork(record);
      recordPersisted = true;
      this.unpersistedRemoteResults.delete(record.id);
      this.deps.store.addThreadWorkspaceIntentChannel(record.botUid, record.id, thread.channelId);
    } catch (error) {
      if (!recordPersisted) this.unpersistedRemoteResults.set(record.id, thread);
      throw new Error(this.formatPartialFailure(record, "远端子区已创建，但本地持久记录失败；目标保持不可用。"), { cause: error });
    }
    if (signal.aborted) {
      throw new Error(this.formatPartialFailure(record, "远端子区已创建，操作已中断；保留部分结果供安全恢复。"));
    }
    return record;
  }
  private async finishRemoteCreated(record: ThreadForkRecord, signal: AbortSignal): Promise<ThreadForkRecord> {
    const botUid = this.deps.botUid();
    if (botUid === undefined || botUid !== record.botUid) {
      throw new Error(this.formatPartialFailure(record, "Bot 身份不可用，无法完成分叉绑定"));
    }
    if (record.phase !== "remote-created" || !record.thread || !record.sessionId || !record.sessionFile) {
      throw new Error(this.formatPartialFailure(record, FORK_RECOVERY_TEXT));
    }
    try {
      await this.ensureSharedLease(record);
      this.throwIfAborted(signal);
    } catch (error) {
      throw new Error(this.formatPartialFailure(record, "已知远端子区尚未完成本地绑定；目标保持不可用。"), { cause: error });
    }
    let loaded: Awaited<ReturnType<typeof this.validateSnapshot>>;
    try {
      loaded = await this.validateSnapshot(record.sessionFile, record.sessionId, record.cwd);
    } catch (error) {
      throw new Error(this.formatPartialFailure(record, "分叉候选 session 在发布前验证失败；目标保持不可用。"), { cause: error });
    }
    if (
      record.sessionId === record.sourceSessionId
      || loaded.sessionFile !== record.sessionFile
      || loaded.sessionFile === record.sourceSessionFile
    ) {
      throw new Error(this.formatPartialFailure(record, "分叉候选 session 在发布前验证失败；目标保持不可用。"));
    }
    if (!this.validRemoteThread(record.thread, record.groupId)) {
      throw new Error(this.formatPartialFailure(record, "已知远端子区身份与分叉父群不一致；目标保持不可用。"));
    }
    const target: ChatTarget = { channelType: 5, channelId: record.thread.channelId };
    try {
      this.deps.store.addThreadWorkspaceIntentChannel(record.botUid, record.id, record.thread.channelId);
      await this.deps.transport.updateGroupContext(
        target,
        `用途：沿用分叉源的共享目录 ${record.cwd}`,
        signal,
      );
      this.throwIfAborted(signal);
      const ready = this.deps.store.completeThreadFork(record.botUid, record.id);
      this.releaseSharedLease(record.id);
      return ready;
    } catch (error) {
      const message = signal.aborted
        ? "已知远端子区尚未完成本地绑定；操作已中断，保留部分结果供安全恢复。"
        : "已知远端子区的说明或绑定尚未完成；目标保持不可用，可安全恢复而不会重新创建。";
      const latest = this.deps.store.getThreadFork(record.botUid, record.id) ?? record;
      if (latest.phase === "remote-created") {
        try {
          this.deps.store.saveThreadFork({ ...latest, error: message });
        } catch {
          // The remote-created row itself is already the durable no-recreate boundary.
        }
      }
      throw new Error(this.formatPartialFailure(latest, message), { cause: error });
    }
  }

  private async recoverPreparing(
    record: ThreadForkRecord,
    ledger: WorkerLedgerRecord | undefined,
  ): Promise<ThreadForkRecord> {
    if (ledger === undefined) {
      if (record.preparationStarted) {
        this.deps.blockDirectory(record.cwd);
        return record;
      }
      return this.failBeforeRemote(record, "原生分叉准备尚未启动；本次不会重试。", true);
    }
    if (ledger.state !== "stopped") {
      this.deps.blockDirectory(record.cwd);
      return record;
    }
    if (record.sessionId === null || record.sessionFile === null) {
      const failed = { ...record, phase: "failed" as const, error: "准备进程已停止，但没有可验证的新 session；不会重新分叉。" };
      this.deps.store.saveThreadFork(failed);
      this.deps.store.failThreadWorkspaceIntent(record.botUid, record.id, failed.error);
      return failed;
    }
    let loaded: Awaited<ReturnType<typeof this.validateSnapshot>>;
    try {
      loaded = await this.validateSnapshot(record.sessionFile, record.sessionId, record.cwd);
      if (
        record.sessionId === record.sourceSessionId
        || loaded.sessionFile !== record.sessionFile
        || loaded.sessionFile === record.sourceSessionFile
      ) {
        throw new Error("candidate identity mismatch");
      }
    } catch {
      const failed = { ...record, phase: "failed" as const, error: "准备 session 未通过身份核验；不会重新分叉。" };
      this.deps.store.saveThreadFork(failed);
      this.deps.store.failThreadWorkspaceIntent(record.botUid, record.id, failed.error);
      return failed;
    }
    const prepared = { ...record, phase: "prepared" as const, error: null };
    this.deps.store.saveThreadFork(prepared);
    try {
      await this.ensureSharedLease(prepared);
    } catch {
      // Durable prepared state plus the workspace intent prevents publication without a lease.
    }
    return prepared;
  }

  private async ensureSharedLease(record: ThreadForkRecord): Promise<void> {
    if (this.sharedLeases.has(record.id)) return;
    const lease = await this.deps.scheduler.tryAcquireSharedResources(this.resourceOwner(record.id), [record.cwd]);
    if (!lease) throw new Error("源目录当前不可安全共享；分叉目标保持不可用。");
    this.sharedLeases.set(record.id, lease);
  }

  private terminalizePrepared(record: ThreadForkRecord): ThreadForkRecord {
    return this.failBeforeRemote(
      record,
      "原生分叉准备已完成，但远端子区尚未创建；重启后不会自动续建。",
      true,
    );
  }

  private failBeforeRemote(
    record: ThreadForkRecord,
    message: string,
    failIntent: boolean,
  ): ThreadForkRecord {
    const failed = { ...record, phase: "failed" as const, error: message };
    this.deps.store.saveThreadFork(failed);
    if (failIntent && this.deps.store.getThreadWorkspaceIntent(record.botUid, record.id) !== null) {
      this.deps.store.failThreadWorkspaceIntent(record.botUid, record.id, message);
    }
    this.releaseSharedLease(record.id);
    return failed;
  }

  private taskCanReconcileFork(task: TaskRecord, record: ThreadForkRecord): boolean {
    if (task.botUid !== record.botUid) return false;
    const target = taskTarget(task);
    return (target.channelType === 2 && target.channelId === record.groupId)
      || (target.channelType === record.sourceChannelType && target.channelId === record.sourceChannelId);
  }

  private async verifyRemoteFork(record: ThreadForkRecord, signal: AbortSignal): Promise<string> {
    if (record.thread !== null) {
      try {
        const remote = await this.deps.transport.getThread(record.groupId, record.thread.shortId, signal);
        const exact = this.validRemoteThread(remote, record.groupId)
          && remote.channelId === record.thread.channelId
          && remote.shortId === record.thread.shortId;
        return JSON.stringify({
          mode: "verify",
          operation_id: record.id,
          state: exact ? "exact-target-present" : "identity-conflict",
          exact_operation_target: exact ? remote : null,
          stored_target: record.thread,
          original_request_result: exact ? "identified by the exact target durably returned for this operation" : "unknown",
          next: exact ? "continue recovery of this exact persisted target; do not create another" : "no target was claimed or changed",
        });
      } catch (error) {
        return JSON.stringify({
          mode: "verify",
          operation_id: record.id,
          state: "unknown",
          stored_target: record.thread,
          remote_read_error: boundedForkError(error),
          next: "the exact persisted target could not be verified; no create or deletion was attempted",
        });
      }
    }
    try {
      const candidates = await this.sameNameRemoteCandidates(record.groupId, record.name, signal);
      return JSON.stringify({
        mode: "verify",
        operation_id: record.id,
        state: "unknown",
        exact_operation_target: null,
        same_name_candidates: candidates,
        next: "same-name results are observations, not proof of this operation; no candidate was claimed, deleted, or retried",
      });
    } catch (error) {
      return JSON.stringify({
        mode: "verify",
        operation_id: record.id,
        state: "unknown",
        exact_operation_target: null,
        remote_list_error: boundedForkError(error),
        next: "no exact remote identity is persisted; do not infer absence or retry",
      });
    }
  }

  private async sameNameRemoteCandidates(
    groupId: string,
    name: string,
    signal: AbortSignal,
  ): Promise<ForkRemoteCandidate[]> {
    const remote = await this.deps.transport.listThreads(groupId, signal);
    const candidates: ForkRemoteCandidate[] = [];
    for (const thread of remote) {
      if (
        thread === null
        || typeof thread !== "object"
        || typeof thread.groupId !== "string"
        || typeof thread.name !== "string"
      ) throw new Error("remote thread list contains an incomplete identity");
      if (thread.groupId !== groupId || thread.name !== name) continue;
      if (!this.validRemoteThread(thread, groupId)) {
        throw new Error("same-name remote candidate has an incomplete or inconsistent thread identity");
      }
      candidates.push({
        channelId: thread.channelId,
        shortId: thread.shortId,
        groupId: thread.groupId,
        name: thread.name,
      });
    }
    return candidates.sort((left, right) => left.channelId.localeCompare(right.channelId));
  }

  private assessDuplicateRisk(
    task: TaskRecord,
    record: ThreadForkRecord,
    candidates: readonly ForkRemoteCandidate[],
    requestedPlanId?: string,
  ): ForkDuplicateRiskAssessment | null {
    const snapshotHash = forkReconcileHash(forkReconcileStableJson([
      task.botUid,
      task.id,
      forkIdentitySnapshot(record),
      candidates,
    ]));
    const prefix = `fork-duplicate:${snapshotHash}:`;
    const planId = requestedPlanId ?? `${prefix}${randomUUID()}`;
    if (!planId.startsWith(prefix) || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(planId.slice(prefix.length))) {
      return null;
    }
    const sourceId = `fork-duplicate:${forkReconcileHash(forkReconcileStableJson([
      task.botUid,
      task.id,
      record.id,
      planId,
    ]))}`;
    const shownCandidates = candidates.slice(0, 12).map(candidate =>
      `${safeDisplayText(candidate.channelId, 96)} / ${safeDisplayText(candidate.shortId, 48)} / ${safeDisplayText(candidate.name, 120)}`);
    const omitted = Math.max(0, candidates.length - shownCandidates.length);
    const candidateText = candidates.length === 0
      ? "当前精确同名列表为空（这仍不能证明原操作没有创建后又被移除）。"
      : `当前精确同名候选（${candidates.length} 项）：
${shownCandidates.map(candidate => `- ${candidate}`).join("\n")}${omitted > 0 ? `\n- 另有 ${omitted} 项未逐项显示；完整列表已绑定到 plan_id。` : ""}`;
    const question = [
      `原分叉 operation_id=${record.id} 的远端创建结果仍未知；没有原调用的权威远端请求身份/回执，任何同名子区都不会被认领或删除。`,
      `如选择允许，只会从捕获的原 session_id=${safeDisplayText(record.sourceSessionId, 128)}、session_file=${safeDisplayText(record.sourceSessionFile, 320)}、cwd=${safeDisplayText(record.cwd, 320)}，为名称「${safeDisplayText(record.name, 120)}」发起一个新的分叉操作；它可能与原操作已创建的子区重复。原 operation 保持 unknown，不会重放原请求。`,
      candidateText,
      "此确认只适用于本精确 operation、源 session 和当前同名候选快照；任何变化都必须重新预览。拒绝则保持未知且不做创建。",
    ].join("\n\n");
    return { snapshotHash, planId, candidates: [...candidates], question, sourceId };
  }

  private exactDuplicateRiskQuestion(
    task: TaskRecord,
    record: ThreadForkRecord,
    assessment: ForkDuplicateRiskAssessment,
  ): QuestionRecord | null {
    const botUid = this.deps.botUid();
    if (botUid === undefined) return null;
    const matches = this.deps.store.listTaskQuestions(task.id).filter((entry) => {
      if (
        entry.botUid !== botUid
        || entry.taskId !== task.id
        || entry.channelType !== 2
        || entry.channelId !== record.groupId
      ) return false;
      try {
        const payload = JSON.parse(entry.payload) as Record<string, unknown>;
        const options = payload.options;
        return payload.sourceId === assessment.sourceId
          && payload.question === assessment.question
          && payload.multi === false
          && payload.allowFreeText === false
          && Array.isArray(options)
          && options.length === 2
          && (options[0] as Record<string, unknown>)?.id === "1"
          && (options[0] as Record<string, unknown>)?.label === FORK_DUPLICATE_APPROVE_LABEL
          && (options[1] as Record<string, unknown>)?.id === "2"
          && (options[1] as Record<string, unknown>)?.label === FORK_DUPLICATE_REJECT_LABEL;
      } catch {
        return false;
      }
    });
    return matches.length === 1 ? matches[0]! : null;
  }

  private async startOwnerApprovedDuplicateFork(
    botUid: string,
    authorization: ForkDuplicateRiskAuthorization,
    signal: AbortSignal,
  ): Promise<string> {
    const original = authorization.original;
    const target: ChatTarget = {
      channelType: original.sourceChannelType,
      channelId: original.sourceChannelId,
    };
    const sourceLocation = this.sourceLocation(target);
    if (!sourceLocation || sourceLocation.groupId !== original.groupId) {
      return JSON.stringify({ state: "blocked", operation_id: original.id, reason: "captured source target no longer resolves to the exact parent group" });
    }
    const key = `owner-duplicate:${original.id}:${authorization.planId}`;
    const id = this.operationId(botUid, target, key);
    const capturedSource: ForkSource = {
      target: sourceLocation.target,
      groupId: original.groupId,
      sessionId: original.sourceSessionId,
      sessionFile: original.sourceSessionFile,
      cwd: original.cwd,
    };
    const current = this.active.get(id);
    const operation = current
      ? current.operation as Promise<string>
      : this.runActive<string>(id, target, signal, operationSignal =>
          this.runById(
            botUid,
            sourceLocation,
            id,
            original.name,
            operationSignal,
            capturedSource,
            undefined,
            authorization,
          ));
    try {
      const result = await operation;
      return JSON.stringify({
        state: "new-fork-operation",
        original_operation_id: original.id,
        original_result: "still unknown and unclaimed",
        new_operation_id: id,
        authorization_question_id: authorization.questionId,
        result,
      });
    } catch (error) {
      return JSON.stringify({
        state: "new-fork-operation-stopped",
        original_operation_id: original.id,
        original_result: "still unknown and unclaimed",
        new_operation_id: id,
        authorization_question_id: authorization.questionId,
        error: boundedForkError(error),
        next: "inspect/verify this new operation; do not repeat it unless a fresh owner preview is required",
      });
    }
  }

  private disposeOriginalUnknownFork(
    botUid: string,
    newOperationId: string,
    authorization: ForkDuplicateRiskAuthorization,
  ): void {
    const original = this.deps.store.getThreadFork(botUid, authorization.original.id);
    if (
      original === null
      || original.phase !== "creating"
      || original.thread !== null
      || forkReconcileStableJson(forkIdentitySnapshot(original))
        !== forkReconcileStableJson(forkIdentitySnapshot(authorization.original))
    ) throw new Error("the exact original unknown fork changed; no new fork may be prepared");
    const intent = this.deps.store.getThreadWorkspaceIntent(botUid, original.id);
    if (intent === null) return;
    if (intent.status === "preparing") {
      const disposition = `${FORK_OWNER_DUPLICATE_DISPOSITION_PREFIX}${newOperationId}:plan=${authorization.planId}:question=${authorization.questionId}; original ${original.id} remains unknown and unclaimed`;
      this.deps.store.failThreadWorkspaceIntent(botUid, original.id, disposition);
      const settled = this.deps.store.getThreadWorkspaceIntent(botUid, original.id);
      if (settled?.status !== "failed" || settled.error !== disposition) {
        throw new Error("the exact original operation could not be durably dispositioned");
      }
      return;
    }
    if (
      intent.status === "failed"
      && intent.error?.startsWith(FORK_OWNER_DUPLICATE_DISPOSITION_PREFIX)
    ) return;
    throw new Error("the original operation is no longer the exact pending or owner-dispositioned unknown fork");
  }

  private async resolveSource(target: ChatTarget & { channelType: 2 | 5 }, groupId: string): Promise<ForkSource> {
    const botUid = this.deps.botUid();
    if (botUid === undefined) throw new Error("Bot 身份未注册，无法读取分叉来源");
    const binding = this.deps.store.getBinding(botUid, target);
    if (!binding || !binding.sessionId || !binding.sessionFile) {
      throw new Error("当前聊天没有可验证的持久 session 文件，未开始分叉。");
    }
    const cwd = await canonicalExistingDirectory(binding.cwd);
    const loaded = await this.validateSnapshot(binding.sessionFile, binding.sessionId, cwd);
    return {
      target,
      groupId,
      sessionId: loaded.sessionId,
      sessionFile: loaded.sessionFile,
      cwd,
    };
  }

  private async validateSnapshot(
    sessionFile: string,
    sessionId: string,
    cwd: string,
  ): Promise<{ sessionId: string; sessionFile: string }> {
    const loaded = await loadValidatedSessionState(sessionFile, sessionId);
    const expectedCwd = await canonicalExistingDirectory(cwd);
    if (loaded.state.cwd !== expectedCwd) throw new Error("session file cwd does not match its binding");
    return { sessionId: loaded.state.sessionId, sessionFile: loaded.state.sessionFile };
  }

  private async defaultName(source: ForkSource, signal: AbortSignal): Promise<string> {
    const existingName = source.target.channelType === 2
      ? (await this.deps.transport.getGroupInfo(source.groupId, signal)).name
      : (await this.deps.transport.getThread(
          source.groupId,
          threadShortId(source.target.channelId)!,
          signal,
        )).name;
    const printable = existingName.replace(/[\p{Cc}\p{Cf}]+/gu, " ").replace(/\s+/gu, " ").trim();
    const base = printable.length === 0 ? "会话" : printable;
    const suffix = " 分叉";
    return `${base.slice(0, FORK_NAME_LIMIT - suffix.length).trimEnd()}${suffix}`;
  }

  private readToolName(args: Record<string, unknown>): string | undefined {
    for (const key of Object.keys(args)) {
      if (key !== "name") throw new Error(`fork contains unsupported field: ${key}`);
    }
    if (args.name === undefined) return undefined;
    if (typeof args.name !== "string") throw new Error("name must be a printable thread name");
    return this.validateName(args.name);
  }

  private validateName(value: string): string {
    const name = value.trim();
    if (
      name.length === 0
      || name.length > FORK_NAME_LIMIT
      || /[\p{Cc}\p{Cf}]/u.test(name)
    ) {
      throw new Error(`子区名称必须为 1-${FORK_NAME_LIMIT} 个 printable 字符`);
    }
    return name;
  }

  private sourceLocation(target: ChatTarget): Pick<ForkSource, "target" | "groupId"> | null {
    if (target.channelType === 2 && target.channelId.length > 0) {
      return { target: { ...target, channelType: 2 }, groupId: target.channelId };
    }
    if (target.channelType !== 5) return null;
    const groupId = threadParentGroupId(target.channelId);
    const shortId = threadShortId(target.channelId);
    if (
      groupId === null
      || shortId === null
      || threadChannelId(groupId, shortId) !== target.channelId
    ) {
      return null;
    }
    return { target: { ...target, channelType: 5 }, groupId };
  }

  private validRemoteThread(thread: ThreadSummary, groupId: string): boolean {
    return typeof thread.shortId === "string"
      && thread.shortId.length > 0
      && typeof thread.name === "string"
      && thread.name.length > 0
      && thread.groupId === groupId
      && threadParentGroupId(thread.channelId) === groupId
      && threadShortId(thread.channelId) === thread.shortId
      && threadChannelId(groupId, thread.shortId) === thread.channelId;
  }

  private operationId(botUid: string, target: ChatTarget, operationKey: string): string {
    return `fork-${createHash("sha256")
      .update(JSON.stringify(["thread-fork", botUid, target.channelType, target.channelId, operationKey]))
      .digest("hex")}`;
  }

  private ledgerId(record: ThreadForkRecord): string {
    return `${FORK_LEDGER_PREFIX}${record.id}`;
  }

  private resourceOwner(id: string): string {
    return `thread-fork:${id}`;
  }

  private releaseSharedLease(id: string): void {
    this.sharedLeases.get(id)?.complete();
    this.sharedLeases.delete(id);
  }

  private formatReady(record: ThreadForkRecord): string {
    if (!record.thread || !record.sessionId) throw new Error(FORK_RECOVERY_TEXT);
    return `已创建子区 ${record.thread.name}（${record.thread.shortId}）；session_id=${record.sessionId}；cwd=${record.cwd}。目录共享，分叉历史已就绪，等待新消息。`;
  }
  private formatPartialFailure(record: ThreadForkRecord, message: string): string {
    const details: string[] = [];
    const sessionId = safeDisplayText(record.sessionId, 128);
    if (sessionId) details.push(`session_id=${sessionId}`);
    const shortId = safeDisplayText(record.thread?.shortId, 128);
    if (shortId) details.push(`short_id=${shortId}`);
    const name = safeDisplayText(record.thread?.name, 200);
    if (name) details.push(`name=${name}`);
    const cwd = safeDisplayText(record.cwd, 384);
    if (cwd) details.push(`cwd=${cwd}`);
    return details.length === 0 ? message : `${message} 已知部分结果：${details.join("；")}。`;
  }


  private throwIfAborted(signal: AbortSignal): void {
    if (signal.aborted) throw this.abortError(signal);
  }

  private abortError(signal: AbortSignal): Error {
    return signal.reason instanceof Error ? signal.reason : new Error("fork operation aborted");
  }

  private async waitForAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
    if (signal.aborted) throw this.abortError(signal);
    let onAbort: (() => void) | undefined;
    const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(this.abortError(signal));
      signal.addEventListener("abort", onAbort, { once: true });
    });
    try {
      return await Promise.race([operation, aborted]);
    } finally {
      if (onAbort) signal.removeEventListener("abort", onAbort);
    }
  }
}
