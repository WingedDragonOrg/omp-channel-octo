/**
 * `ChannelStore` 门面：SQLite 之上的一层持久化 API。物理形状与 db 辅助在 `store-schema.ts`，
 * 记录类型在 `store-records.ts`，各领域读写分布在 `store-chats/grants/tasks/tan/cards/workers/ledgers/outbox/questions/references.ts`。
 */

import { Database } from "bun:sqlite";
import { readdirSync, rmSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { basename, dirname, join, resolve } from "node:path";
import type { ChatAppendMode, ChatTarget, HostMergeOutcome, HostMergeProgressPhase, ThreadListenLevel, ThreadSummary, WorkerGoal, WorkerProcess, WorktreeMergeOutcome } from "../contracts.ts";
import type { HostMergeExecutionBinding, HostMergeRunEvidence, WorktreeMergeProcessIdentity } from "../contracts.ts";
import type { BindingRecord, GoalSessionRecord, GoalStopIntent, GoalTaskRecord, GoalTaskRequest, InboundClaim, TaskRecord, TaskRestartRecovery, TaskStopIntent, ProgressCardRecord, OutboxRecord, OutboxInsert, TextStreamOutboxCommit, QuestionCloseReason, QuestionInsert, QuestionRecord, WorkerLedgerInput, WorkerLedgerRecord, ContextLedgerRecord, HistoryLedgerRecord, AllowedChatRecord, ChatGrantOperationInput, ChatGrantOperationRecord, CommandClaimState, ThreadWorkspaceRecord, ThreadWorkspaceCleanupInput, ThreadWorkspaceCleanupRecord, ThreadWorkspaceIntentRecord, ThreadWorkspaceIntentInput, ThreadWorkspaceOperationInput, ThreadWorkspaceOperationRecord, ThreadForkInput, ThreadForkRecord, ThreadListenRecord, ThreadMergeEventRecord, ThreadTaskEventRecord, HostMergeLeaseRecord, HostMergeLeaseInput, HostMergeProgressCardInput, HostMergeProgressCardRecord, HostRemovalLeaseInput, HostRemovalLeaseRecord, HostThreadRemovalOutcome, ReviewJobRecord } from "./store-records.ts";
import type { TaskFileLinkContext } from "./store-records.ts";
import type { LoopBinding, LoopInput, LoopTask, LoopTaskKey, LoopTaskRoute, LoopTaskRouteEnding, LoopTaskRouteEndingReason, LoopTaskRouteEndingState, LoopThreadCreation, LoopThreadCreationAttempt, LoopWorkspace } from "../loop/types.ts";
import type { SessionContextSnapshotRecord, TanOperation, ReferenceHistoryEntry, ReferenceHistorySnapshot } from "./store-records.ts";
export type { OutboxInsert, TanOperation, ReferenceHistoryEntry, ReferenceHistorySnapshot } from "./store-records.ts";
export type { ThreadWorkspaceCleanupInput, ThreadWorkspaceCleanupLocalOutcome, ThreadWorkspaceCleanupPhase, ThreadWorkspaceCleanupRecord, ThreadWorkspaceCleanupRemoteOutcome } from "./store-records.ts";
export type { TaskSettlementEvidence, TaskSettlementHostCallReceiptRecord, TaskSettlementReceiptRecord, TaskSettlementReceiptSettledBy } from "./store-records.ts";
import type { ThreadWorkspaceProjectRecord } from "./store-records.ts";
import type {
  LoopThreadReconciliationCleanupState,
  LoopThreadReconciliationInput,
  LoopThreadReconciliationProcessEvidence,
  LoopThreadReconciliationRecord,
} from "./store-loop.ts";
import type {
  TaskSessionHoldRecord,
  TaskSettlementEvidence,
  TaskSettlementHostCallReceiptRecord,
  TaskSettlementReceiptRecord,
  TaskSettlementReceiptSettledBy,
} from "./store-records.ts";
import { deleteTaskSessionHold, listTaskSessionHolds, markTaskOutcomeUnknown, saveTaskSessionHold } from "./store-task-session-holds.ts";
import {
  ensureTaskFileLinkContext as persistTaskFileLinkContext,
  getTaskFileLinkContext as readTaskFileLinkContext,
} from "./store-task-file-links.ts";
import {
  getSessionContextSnapshot as readSessionContextSnapshot,
  saveSessionContextSnapshot as writeSessionContextSnapshot,
} from "./store-session-context.ts";
import type {
  IngressConsumer,
  IngressJobInput,
  IngressJobRecord,
  IngressOperationCheckpoint,
  IngressSessionHandoff,
  IngressSessionRecoveryResult,
  IngressSourceKey,
} from "../inbound/ingress-types.ts";
import { allocateScheduleOrder, applySchema, transaction } from "./store-schema.ts";
import { claimOwnerEnrollment, clearChatModel, clearThreadModel, ensureBinding, ensureBindingIfMatches, getBinding, getBotUid, getChatMode, getChatModel, getOwnerId, getThreadModel, grantAllowedChat, hasOwnerEnrollment, initializeBindingSessionFromTask, listAllowedChats, resolveChatModel, setBotUid, setChatMode, setChatModel, setOwnerId, setThreadModel, updateBindingSession } from "./store-chats.ts";
import { acceptCommitTask, acceptTask, acceptTaskIf, cancelQueued, claimCommand, clearRestartNotices, clearTaskStopIntent, completeCommand, countQueuedTasks, failCommand, getActiveTask, getCommandClaimState, getLatestTask, getTask, getTaskByMessageId, getTaskFinalResultText, getTaskScheduleOrder, hasTaskStopIntent, isCommitTask, isTaskResuming, listQueuedTasks, listTasksWithCancelIntent, listTransferredLoopTasks, listUndispatchedLoopTasks, markCancelled, markCompleted, markFailed, markInterrupted, markStarted, markTaskPromptAccepted, markTaskPromptStarted, markTaskScheduleIdentityMixed, markTaskStopIntent, prepareTasksForRestart, releaseClaim, setTaskFinalResultText, suppressTaskRelay, cancelUndispatchedTask, LOOP_TRANSFER_ERROR_TEXT } from "./store-tasks.ts";
import { deferRuntimeRecovery, hasAcceptedTaskPrompt, hasRatchetSession, hasUnconfirmedTaskPrompt, markNativeCommitGateClosed, markNativeCommitGateOpen, settleUndispatchedStartupFailure } from "./store-tasks.ts";
import {
  beginTaskHostToolCall as recordTaskHostToolCallStarted,
  getTaskSettlementEvidence as readTaskSettlementEvidence,
  getTaskSettlementReceipt as readTaskSettlementReceipt,
  listTaskSettlementReceipts as readTaskSettlementReceipts,
  markTaskHostCallTrackingStarted as startTaskHostCallTracking,
  markTaskSettlementReceiptReleased as setTaskSettlementReceiptReleased,
  saveTaskSettlementReceipt as writeTaskSettlementReceipt,
  settleTaskHostToolCall as recordTaskHostToolCallSettled,
  taskSettlementResultHash as readTaskSettlementResultHash,
} from "./store-tasks.ts";
import { bindGoalTaskSession, clearGoalSession, finishGoalTaskProgress, getGoalSession, getGoalTask, isGoalTaskResuming, markGoalTaskAccepted, markGoalTaskAgentAccepted, markGoalTaskDispatched, saveGoalSessionProgress, stopGoalContinuation, updateGoalTaskProgress } from "./store-goals.ts";
import { clearProgressCard, listProgressCards, recordProgressCardAttempt, saveProgressCard } from "./store-cards.ts";
import { getWorkerLedger, getWorkerLedgerForTask, hasUnstoppedWorkerForTask, listWorkerLedger, markWorkerStopped, recordWorker } from "./store-workers.ts";
import { beginHostMergeAutoCommitMerge, beginHostRemovalStep, bindHostMergeProgressCardMessage, clearHostMergeProgressCard, completeHostMergeLease, getHostMergeLeaseBySourceId, getHostMergeProgressCard, getHostRemovalLeaseBySourceId, listHostMergeLeases, listHostMergeProgressCards, listHostRemovalLeases, markHostMergeAutoCommitDispatched, markHostMergeAutoCommitMergeReady, markHostMergeLeaseUnknown, markHostMergeProcessExited, markHostMergeProgressCardAttempted, markHostMergeProgressCardUnavailable, markHostMergeProgressCardUnknown, markHostRemovalLeaseUnknown, markHostRemovalProcessExited, persistHostMergeOutcome, persistHostMergeResultHash as storeHostMergeResultHash, persistHostRemovalOutcome, recordHostMergeAutoCommitResult, recordHostMergeProcess, recordHostMergeProgressCardAttempt, recordHostRemovalProcess, releaseHostRemovalLease, requestHostMergeStop, reserveHostMergeLease, reserveHostMergeProgressCard, reserveHostRemovalLease, settleHostMergeLease, settleHostRemovalLease, updateHostMergeProgressCard, type HostMergeLeaseCompletion } from "./store-host-merges.ts";
import { confirmHostRemovalProcessExited, persistHostMergeRunEvidence as storePersistHostMergeRunEvidence } from "./store-host-merges.ts";
import { bindHostMergeLeaseExecution as bindHostMergeExecution } from "./store-host-merges.ts";
import { advanceHistoryLedger, clearContextLedger, commitContextInjection, commitHistoryInjection, getContextLedger, getHistoryLedger, prepareContextInjection, prepareHistoryInjection, pruneHistoryLedger } from "./store-ledgers.ts";
import { acknowledgeTextOutbox, beginTextCreate, bindTextOutbox, commitTextStream, countPendingOutbox, countUnknownOutbox, enqueueOutbox, failTextOutbox, getBotEventCursor, getLatestFinalAssistantText, getOutbox, listPendingOutbox, listPendingOutboxTargets, listTextStream, markOutboxDead, markOutboxFailure, markOutboxSent, recordOutboxNoticeCheckFailure, setBotEventCursor, updateTextOutbox } from "./store-outbox.ts";
import { answerClosedQuestion, answerQuestion, answerQuestions, cancelQuestion, cancelQuestions, cancelTaskQuestions, createQuestion, failQuestionTextDelivery, getQuestion, listPendingQuestions, listQuestionsByCard, listTaskQuestions, markQuestionsSettled, pendingQuestionIds, reserveQuestionCardSeq, setQuestionCard, setQuestionsCard, updateQuestionPayloads } from "./store-questions.ts";
import { acceptChatGrantOperation, getChatGrantOperation, getChatGrantOperationByEvent, listPendingChatGrantOperations, markChatGrantConfigMirror, markChatGrantResultDelivered, nextChatGrantCardEditSeq } from "./store-grants.ts";
import { acceptThreadWorkspaceOperation, addThreadWorkspaceIntentChannel, commitThreadWorkspaceBatch, completeThreadCreatorIntent, completeThreadWorkspaceIntent, failThreadWorkspaceIntent, finishThreadWorkspaceCleanup, finishThreadWorkspaceOperation, getLatestThreadWorkspaceOperation, getThreadWorkspace, getThreadWorkspaceCleanup, getThreadWorkspaceIntent, getThreadWorkspaceOperation, isThreadWorkspaceCleanupBlocked, isThreadWorkspaceIntentBlocked, isThreadWorkspaceOperationBlocked, isWorkspaceDirectoryOwned, listThreadWorkspaceCleanups, listThreadWorkspaceIntents, listThreadWorkspaceOperations, listThreadWorkspaces, listWorkspaceCwds, markThreadWorkspaceCleanupDeleted, markThreadWorkspaceCleanupUnknown, reconcileThreadWorkspaceCleanupDeleted, recoverThreadWorkspaceCleanups, releaseThreadWorkspaceCleanup, requestThreadWorkspaceOperationCancellation, reserveThreadWorkspaceCleanup, saveThreadWorkspace, saveThreadWorkspaceIntent, saveThreadWorkspaceWithOutbox, saveThreadWorkspaces, updateThreadWorkspaceOperation, updateThreadWorkspaceProjectIfMatches, workspaceDirectories } from "./store-workspaces.ts";
import { completeThreadFork, getThreadFork, getThreadForkByTarget, listThreadForks, saveThreadFork } from "./store-forks.ts";
import { advanceThreadArchiveGeneration, beginThreadMerge, claimThreadTaskDispatchIntent, claimThreadMergeDispatchIntent, ensureThreadListen, getThreadArchiveGeneration, getThreadListen, getThreadMergeEvent, getThreadTaskEvent, isThreadMergeEventPending, isThreadTaskEventPending, listPendingThreadMergeEvents, listPendingThreadTaskEvents, listThreadMergeEvents, listThreadTaskEvents, markThreadMergeEventDelivered, markThreadTaskEventDelivered, recordCreatedThreadListen, saveThreadMergeEvent, saveThreadTaskEvent, setThreadListen } from "./store-thread-listen.ts";
import { addThreadReferences, captureReferenceHistorySnapshot as captureHistorySnapshot, deleteThreadReferences, getThreadReferences, isThreadReferencesDeleted, listReferenceHistory as readReferenceHistory } from "./store-references.ts";
import { findDiscoveryAssociations } from "./store-discovery.ts";
import type { DiscoveryAssociation, DiscoveryQuery } from "./store-discovery.ts";
import * as storeWatch from "./store-watch.ts";
import type { WatchCheckCompletion, WatchCreateResult, WatchListItem, WatchRecord } from "../watch/types.ts";
import * as storeWatchSources from "./store-watch-sources.ts";
import type {
  SourceWatchCreateResult,
  SourceWatchDecision,
  SourceWatchDecisionIntent,
  SourceWatchEventRecord,
  SourceWatchJudgmentState,
  SourceWatchListItem,
  SourceWatchRecord,
  WatchSourceCursor,
  WatchSourceEvent,
  WatchSourceSnapshot,
} from "../watch/source-types.ts";
import * as storeSchedule from "../scheduler/store.ts";
import type {
  ScheduleArtifact,
  ScheduleCreateResult,
  ScheduleOccurrenceResult,
  ScheduleRecord,
  ScheduleRunRecord,
  ScheduleRunSettlement,
  ScheduleStatus,
} from "../scheduler/types.ts";
import type { ThreadReference, ThreadReferences } from "../references/types.ts";
import { attachLoopThreadReconciliationQuestion, authorizeLoopThreadReconciliation, bindLoopTask, bindLoopWorkspace, blockLoopThreadReconciliation, claimLoopInputIntent, claimLoopThreadReconciliation, commitLoopScan, completeLoopThreadCreation, confirmLoopThreadReconciliationRemoteDeleted, createLoopThreadReconciliation, getLoopBinding, getLoopInput, getLoopTaskRoute, getLoopTaskSummary as readLoopTaskSummary, getLoopThreadCreation, getLoopThreadReconciliation, isLoopInputObserved, isLoopThreadReconciliationActive, isLoopThreadReconciliationActiveForThread, listLoopBindings, listLoopInputs, listLoopThreadCreationAttempts, listLoopThreadCreations, listLoopThreadReconciliations, listLoopThreadTasks, markLoopInputDelivered, markLoopInputFault, markLoopInputPending, markLoopInputSuperseded, markLoopInputUnknown, markLoopThreadCreationUnknown, markLoopThreadReconciliationRemoteDeleteIntent, markLoopThreadReconciliationRemoteDeleteUnknown, markLoopThreadReconciliationUnknown, prepareLoopInput, recordLoopThreadAllocated, recordLoopThreadReconciliationCleanupId, recordLoopThreadReconciliationCleanupState, recordLoopThreadReconciliationProcess, releaseLoopThreadCreation, reserveLoopThreadCreation, settleLoopThreadReconciliation } from "./store-loop.ts";
import { clearLoopTaskRouteEnding, clearPendingLoopThreadRoutesEnding, getLoopTaskRouteEnding, listLoopTaskRouteEndings, markLoopThreadRoutesEnding } from "./store-loop-endings.ts";
import { acceptTanOperation, acceptTanTask, cancelTanOperation, finishTanOperation, finishTanOperationWithOutbox, getTanOperation, listCancelledTanOperations, listPendingTanOperations, reclaimTanCommand } from "./store-tan.ts";
import { acceptReviewJob, bindReviewSession, getActiveReviewJob, getReviewJob, listRecoverableReviewJobs, listTerminalReviewJobs, markReviewCompleted, markReviewDispatchStarted, markReviewFailed, markReviewPromptAccepted, markReviewStarted, markReviewStopped, persistReviewRecoveryNotices, prepareReviewJobsForRestart, releaseOrphanedReviewClaims, requestReviewStop, requestReviewStopForClaim } from "./store-reviews.ts";
import {
  acceptIngressJob,
  acceptAndHandoffIngressJob,
  cancelIngressJob,
  cancelIngressJobAfterCancellationRequest,
  cancelIngressJobBySource,
  countPendingIngressJobs,
  getIngressJob,
  getIngressJobBySource,
  ensureBindingIfMatchesIfNoUnresolvedSessionTransition,
  handoffIngressJob,
  isIngressCancellationRequested,
  listRecoverableIngressJobs,
  listUnknownIngressJobs,
  markIngressCommandDispatchIntent,
  markIngressDispatchIntent,
  markIngressConfigActionApplied,
  markIngressConfigActionDispatchIntent,
  markIngressPrepared,
  finishIngressRecoveryPreparation,
  markIngressUnknown,
  recordIngressWorker,
  saveIngressCheckpoint,
  handoffSessionIngressJob,
  prepareIngressSessionRecovery,
  cancelIngressJobAfterSessionRecovery,
  recoverUnknownSessionMove,
  type UnknownSessionMoveRecoveryInput,
} from "./store-ingress.ts";

export class ChannelStore {
  private readonly db: Database;

  private constructor(readonly path: string) {
    this.db = new Database(path);
    applySchema(this.db);
  }

  static async open(path: string): Promise<ChannelStore> {
    await mkdir(dirname(path), { recursive: true });
    return new ChannelStore(path);
  }

  close(): void {
    this.db.close(false);
  }

  setBotUid(botUid: string): void {
    setBotUid(this.db, botUid);
  }

  getBotUid(): string | null {
    return getBotUid(this.db);
  }

  getOwnerId(botUid: string): string | null {
    return getOwnerId(this.db, botUid);
  }

  setOwnerId(botUid: string, ownerId: string): void {
    setOwnerId(this.db, botUid, ownerId);
  }

  hasOwnerEnrollment(botUid: string, target: ChatTarget, messageId: string): boolean {
    return hasOwnerEnrollment(this.db, botUid, target, messageId);
  }

  claimOwnerEnrollment(
    botUid: string,
    target: ChatTarget,
    messageId: string,
    senderId: string,
    text: string,
    outbox: OutboxInsert,
  ): boolean {
    return claimOwnerEnrollment(this.db, botUid, target, messageId, senderId, text, outbox);
  }

  /**
   * Records one chat the owner enabled at runtime. Idempotent: a replayed passphrase or a second
   * grant keeps the first row, so `granted_at`/`granted_by` stay the original decision.
   */

  grantAllowedChat(record: {
    botUid: string;
    channelType: 2 | 5;
    channelId: string;
    grantedBy: string;
  }): boolean {
    return grantAllowedChat(this.db, record);
  }

  listAllowedChats(botUid: string): AllowedChatRecord[] {
    return listAllowedChats(this.db, botUid);
  }

  /** Atomically records the accepted owner action and grants its target chat. */
  acceptChatGrantOperation(operation: ChatGrantOperationInput): boolean {
    return acceptChatGrantOperation(this.db, operation);
  }

  getChatGrantOperation(botUid: string, actionId: string): ChatGrantOperationRecord | null {
    return getChatGrantOperation(this.db, botUid, actionId);
  }

  getChatGrantOperationByEvent(botUid: string, eventId: number): ChatGrantOperationRecord | null {
    return getChatGrantOperationByEvent(this.db, botUid, eventId);
  }

  /** Operations with an unfinished config mirror or result receipt, oldest first. */
  listPendingChatGrantOperations(botUid: string): ChatGrantOperationRecord[] {
    return listPendingChatGrantOperations(this.db, botUid);
  }

  markChatGrantConfigMirror(botUid: string, actionId: string, state: "succeeded" | "failed", error?: string): boolean {
    return markChatGrantConfigMirror(this.db, botUid, actionId, state, error);
  }

  markChatGrantResultDelivered(botUid: string, actionId: string): boolean {
    return markChatGrantResultDelivered(this.db, botUid, actionId);
  }

  nextChatGrantCardEditSeq(botUid: string, actionId: string): number {
    return nextChatGrantCardEditSeq(this.db, botUid, actionId);
  }

  ensureBinding(
    binding: BindingRecord,
    options?: { clearSessionInitialization?: boolean },
  ): void {
    ensureBinding(this.db, binding, options);
  }

  getBinding(botUid: string, target: ChatTarget): BindingRecord | null {
    return getBinding(this.db, botUid, target);
  }

  ensureBindingIfMatches(
    binding: BindingRecord,
    expected: BindingRecord | null,
    options?: { clearSessionInitialization?: boolean },
  ): boolean {
    return ensureBindingIfMatches(this.db, binding, expected, options);
  }
  ensureBindingIfMatchesIfNoUnresolvedSessionTransition(
    binding: BindingRecord,
    expected: BindingRecord | null,
    options?: { clearSessionInitialization?: boolean },
  ): boolean {
    return transaction(this.db, () => {
      if (isThreadWorkspaceOperationBlocked(this.db, binding.botUid, binding)) return false;
      return ensureBindingIfMatchesIfNoUnresolvedSessionTransition(this.db, binding, expected, options);
    });
  }

  saveSessionContextSnapshot(snapshot: SessionContextSnapshotRecord): void {
    writeSessionContextSnapshot(this.db, snapshot);
  }

  getSessionContextSnapshot(botUid: string, target: ChatTarget): SessionContextSnapshotRecord | null {
    return readSessionContextSnapshot(this.db, botUid, target);
  }

  saveThreadWorkspace(record: ThreadWorkspaceRecord): void {
    saveThreadWorkspace(this.db, record);
  }

  updateThreadWorkspaceProjectIfMatches(
    expected: ThreadWorkspaceRecord,
    projectName: string,
    changes: Partial<Pick<ThreadWorkspaceProjectRecord, "createProcess" | "error" | "syncState">>,
  ): ThreadWorkspaceRecord | null {
    return updateThreadWorkspaceProjectIfMatches(this.db, expected, projectName, changes);
  }

  saveThreadWorkspaces(records: readonly ThreadWorkspaceRecord[]): void {
    saveThreadWorkspaces(this.db, records);
  }
  saveThreadWorkspaceWithOutbox(record: ThreadWorkspaceRecord, outbox: readonly OutboxInsert[]): void {
    saveThreadWorkspaceWithOutbox(this.db, record, outbox);
  }

  commitThreadWorkspaceBatch(
    botUid: string,
    records: readonly ThreadWorkspaceRecord[],
    intents: readonly {
      id: string;
      status: "complete" | "failed";
      error?: string | null;
    }[],
  ): void {
    commitThreadWorkspaceBatch(this.db, botUid, records, intents);
  }

  getThreadWorkspace(botUid: string, target: ChatTarget): ThreadWorkspaceRecord | null {
    return getThreadWorkspace(this.db, botUid, target);
  }

  listThreadWorkspaces(botUid: string): ThreadWorkspaceRecord[] {
    return listThreadWorkspaces(this.db, botUid);
  }

  reserveThreadWorkspaceCleanup(input: ThreadWorkspaceCleanupInput): ThreadWorkspaceCleanupRecord {
    return reserveThreadWorkspaceCleanup(this.db, input);
  }

  markThreadWorkspaceCleanupDeleted(botUid: string, id: string): ThreadWorkspaceCleanupRecord {
    return markThreadWorkspaceCleanupDeleted(this.db, botUid, id);
  }

  reconcileThreadWorkspaceCleanupDeleted(botUid: string, id: string): ThreadWorkspaceCleanupRecord {
    return reconcileThreadWorkspaceCleanupDeleted(this.db, botUid, id);
  }

  markThreadWorkspaceCleanupUnknown(botUid: string, id: string, localResult?: string | null): void {
    markThreadWorkspaceCleanupUnknown(this.db, botUid, id, localResult);
  }
  finishThreadWorkspaceCleanup(botUid: string, id: string, result?: string | null): void {
    finishThreadWorkspaceCleanup(this.db, botUid, id, result);
  }

  releaseThreadWorkspaceCleanup(botUid: string, id: string): void {
    releaseThreadWorkspaceCleanup(this.db, botUid, id);
  }

  getThreadWorkspaceCleanup(botUid: string, id: string): ThreadWorkspaceCleanupRecord | null {
    return getThreadWorkspaceCleanup(this.db, botUid, id);
  }

  listThreadWorkspaceCleanups(botUid: string): ThreadWorkspaceCleanupRecord[] {
    return listThreadWorkspaceCleanups(this.db, botUid);
  }

  recoverThreadWorkspaceCleanups(botUid: string): ThreadWorkspaceCleanupRecord[] {
    return recoverThreadWorkspaceCleanups(this.db, botUid);
  }

  isThreadWorkspaceCleanupBlocked(botUid: string, target: ChatTarget): boolean {
    return isThreadWorkspaceCleanupBlocked(this.db, botUid, target);
  }
  acceptThreadWorkspaceOperation(input: ThreadWorkspaceOperationInput): {
    operation: ThreadWorkspaceOperationRecord;
    created: boolean;
  } {
    return acceptThreadWorkspaceOperation(this.db, input);
  }

  getThreadWorkspaceOperation(botUid: string, id: string): ThreadWorkspaceOperationRecord | null {
    return getThreadWorkspaceOperation(this.db, botUid, id);
  }
  requestThreadWorkspaceOperationCancellation(botUid: string, id: string): boolean {
    return requestThreadWorkspaceOperationCancellation(this.db, botUid, id);
  }
  getLatestThreadWorkspaceOperation(
    botUid: string,
    target: ChatTarget,
  ): ThreadWorkspaceOperationRecord | null {
    return getLatestThreadWorkspaceOperation(this.db, botUid, target);
  }

  listThreadWorkspaceOperations(botUid: string): ThreadWorkspaceOperationRecord[] {
    return listThreadWorkspaceOperations(this.db, botUid);
  }

  updateThreadWorkspaceOperation(
    operation: ThreadWorkspaceOperationRecord,
  ): ThreadWorkspaceOperationRecord | null {
    return updateThreadWorkspaceOperation(this.db, operation);
  }

  finishThreadWorkspaceOperation(
    operation: ThreadWorkspaceOperationRecord,
    status: "complete" | "failed" | "cancelled",
    publishCandidate: boolean,
    publishBinding: boolean,
  ): ThreadWorkspaceOperationRecord | null {
    return finishThreadWorkspaceOperation(
      this.db,
      operation,
      status,
      publishCandidate,
      publishBinding,
    );
  }

  isThreadWorkspaceOperationBlocked(botUid: string, target: ChatTarget): boolean {
    return isThreadWorkspaceOperationBlocked(this.db, botUid, target);
  }


  saveThreadWorkspaceIntent(record: ThreadWorkspaceIntentInput): boolean {
    return saveThreadWorkspaceIntent(this.db, record);
  }

  addThreadWorkspaceIntentChannel(botUid: string, id: string, channelId: string): void {
    addThreadWorkspaceIntentChannel(this.db, botUid, id, channelId);
  }

  completeThreadCreatorIntent(botUid: string, id: string, thread: ThreadSummary, listen: ThreadListenLevel): void {
    completeThreadCreatorIntent(this.db, botUid, id, thread, listen);
  }
  completeThreadWorkspaceIntent(botUid: string, id: string): void {
    completeThreadWorkspaceIntent(this.db, botUid, id);
  }

  failThreadWorkspaceIntent(botUid: string, id: string, error: string | null = null): void {
    failThreadWorkspaceIntent(this.db, botUid, id, error);
  }

  getThreadWorkspaceIntent(botUid: string, id: string): ThreadWorkspaceIntentRecord | null {
    return getThreadWorkspaceIntent(this.db, botUid, id);
  }
  saveThreadFork(record: ThreadForkInput): void {
    saveThreadFork(this.db, record);
  }

  getThreadFork(botUid: string, id: string): ThreadForkRecord | null {
    return getThreadFork(this.db, botUid, id);
  }

  getThreadForkByTarget(botUid: string, target: ChatTarget): ThreadForkRecord | null {
    return getThreadForkByTarget(this.db, botUid, target);
  }

  listThreadForks(botUid: string): ThreadForkRecord[] {
    return listThreadForks(this.db, botUid);
  }

  completeThreadFork(botUid: string, id: string): ThreadForkRecord {
    return completeThreadFork(this.db, botUid, id);
  }

  listThreadWorkspaceIntents(botUid: string, groupId: string): ThreadWorkspaceIntentRecord[] {
    return listThreadWorkspaceIntents(this.db, botUid, groupId);
  }

  isThreadWorkspaceIntentBlocked(botUid: string, target: ChatTarget): boolean {
    return isThreadWorkspaceIntentBlocked(this.db, botUid, target);
  }

  isWorkspaceDirectoryOwned(cwd: string): boolean {
    return isWorkspaceDirectoryOwned(this.db, cwd);
  }

  workspaceDirectories(cwd: string): string[] {
    return workspaceDirectories(this.db, cwd);
  }

  /** Absolute, deduplicated cwds of this bot's chat bindings and ready thread workspaces. */
  listWorkspaceCwds(botUid: string): string[] {
    return listWorkspaceCwds(this.db, botUid);
  }

  ensureThreadListen(record: Omit<ThreadListenRecord, "mergePending">): ThreadListenRecord {
    return ensureThreadListen(this.db, record);
  }
  recordCreatedThreadListen(record: Omit<ThreadListenRecord, "mergePending">): ThreadListenRecord {
    return recordCreatedThreadListen(this.db, record);
  }


  getThreadListen(botUid: string, target: ChatTarget): ThreadListenRecord | null {
    return getThreadListen(this.db, botUid, target);
  }

  setThreadListen(botUid: string, target: ChatTarget, listen: ThreadListenLevel): ThreadListenRecord {
    return setThreadListen(this.db, botUid, target, listen);
  }

  captureReferenceHistorySnapshot(botUid: string, target: ChatTarget): ReferenceHistorySnapshot {
    return captureHistorySnapshot(this.db, botUid, target);
  }

  listReferenceHistory(
    botUid: string,
    target: ChatTarget,
    candidateUrls: readonly string[],
    snapshot?: ReferenceHistorySnapshot,
  ): ReferenceHistoryEntry[] {
    return readReferenceHistory(this.db, botUid, target, candidateUrls, snapshot);
  }

  getThreadReferences(botUid: string, target: ChatTarget): ThreadReferences {
    return getThreadReferences(this.db, botUid, target);
  }

  addThreadReferences(botUid: string, target: ChatTarget, references: readonly ThreadReference[]): void {
    addThreadReferences(this.db, botUid, target, references);
  }

  isThreadReferencesDeleted(botUid: string, target: ChatTarget): boolean {
    return isThreadReferencesDeleted(this.db, botUid, target);
  }

  deleteThreadReferences(botUid: string, target: ChatTarget): void {
    deleteThreadReferences(this.db, botUid, target);
  }

  beginThreadMerge(botUid: string, target: ChatTarget): void {

    beginThreadMerge(this.db, botUid, target);
  }
  getThreadArchiveGeneration(botUid: string, target: ChatTarget): number {
    return getThreadArchiveGeneration(this.db, botUid, target);
  }

  advanceThreadArchiveGeneration(botUid: string, target: ChatTarget): number {
    return advanceThreadArchiveGeneration(this.db, botUid, target);
  }

  saveThreadMergeEvent(record: ThreadMergeEventRecord): void {
    saveThreadMergeEvent(this.db, record);
  }

  getThreadMergeEvent(eventId: string): ThreadMergeEventRecord | null {
    return getThreadMergeEvent(this.db, eventId);
  }

  listThreadMergeEvents(botUid: string): ThreadMergeEventRecord[] {
    return listThreadMergeEvents(this.db, botUid);
  }

  listPendingThreadMergeEvents(botUid: string): ThreadMergeEventRecord[] {
    return listPendingThreadMergeEvents(this.db, botUid);
  }

  isThreadMergeEventPending(eventId: string): boolean {
    return isThreadMergeEventPending(this.db, eventId);
  }

  claimThreadMergeDispatchIntent(eventId: string): boolean {
    return claimThreadMergeDispatchIntent(this.db, eventId);
  }

  markThreadMergeEventDelivered(eventId: string): void {
    markThreadMergeEventDelivered(this.db, eventId);
  }

  saveThreadTaskEvent(record: ThreadTaskEventRecord): void {
    saveThreadTaskEvent(this.db, record);
  }

  getThreadTaskEvent(taskId: string): ThreadTaskEventRecord | null {
    return getThreadTaskEvent(this.db, taskId);
  }

  listThreadTaskEvents(botUid: string): ThreadTaskEventRecord[] {
    return listThreadTaskEvents(this.db, botUid);
  }

  listPendingThreadTaskEvents(botUid: string): ThreadTaskEventRecord[] {
    return listPendingThreadTaskEvents(this.db, botUid);
  }

  isThreadTaskEventPending(taskId: string): boolean {
    return isThreadTaskEventPending(this.db, taskId);
  }

  claimThreadTaskDispatchIntent(taskId: string): boolean {
    return claimThreadTaskDispatchIntent(this.db, taskId);
  }

  markThreadTaskEventDelivered(taskId: string): void {
    markThreadTaskEventDelivered(this.db, taskId);
  }

  getLatestFinalAssistantText(botUid: string, taskId: string): string | null {
    return getLatestFinalAssistantText(this.db, botUid, taskId);
  }

  getTaskFinalResultText(taskId: string): string | null {
    return getTaskFinalResultText(this.db, taskId);
  }

  setTaskFinalResultText(taskId: string, text: string | null): void {
    setTaskFinalResultText(this.db, taskId, text);
  }

  acceptTask(claim: InboundClaim, task: TaskRecord, goalRequest?: GoalTaskRequest, ingressJobId?: number): boolean {
    return acceptTask(this.db, claim, task, goalRequest, ingressJobId);
  }
  acceptTaskIf(claim: InboundClaim, task: TaskRecord, guard: () => boolean): boolean {
    return acceptTaskIf(this.db, claim, task, guard);
  }


  reclaimTanCommand(claim: InboundClaim): boolean {
    return reclaimTanCommand(this.db, claim);
  }

  acceptTanOperation(claim: InboundClaim, operation: TanOperation): boolean {
    return acceptTanOperation(this.db, claim, operation);
  }

  getTanOperation(botUid: string, id: string): TanOperation | null {
    return getTanOperation(this.db, botUid, id);
  }

  listPendingTanOperations(botUid: string): TanOperation[] {
    return listPendingTanOperations(this.db, botUid);
  }

  listCancelledTanOperations(botUid: string): TanOperation[] {
    return listCancelledTanOperations(this.db, botUid);
  }

  finishTanOperation(botUid: string, id: string): void {
    finishTanOperation(this.db, botUid, id);
  }

  finishTanOperationWithOutbox(
    botUid: string,
    id: string,
    phase: "failed" | "cancelled",
    error: string,
    records: readonly OutboxInsert[],
  ): boolean {
    return finishTanOperationWithOutbox(this.db, botUid, id, phase, error, records);
  }

  cancelTanOperation(botUid: string, id: string): boolean {
    return cancelTanOperation(this.db, botUid, id);
  }

  acceptTanTask(claim: InboundClaim, operationId: string, task: TaskRecord): boolean {
    return acceptTanTask(this.db, claim, operationId, task);
  }

  suppressTaskRelay(taskId: string): void {
    suppressTaskRelay(this.db, taskId);
  }

  getGoalTask(taskId: string): GoalTaskRecord | null {
    return getGoalTask(this.db, taskId);
  }

  getGoalSession(botUid: string, target: ChatTarget, sessionId: string): GoalSessionRecord | null {
    return getGoalSession(this.db, botUid, target, sessionId);
  }
  bindGoalTaskSession(taskId: string, expectedSessionId: string, sessionId: string, sessionFile: string): void {
    bindGoalTaskSession(this.db, taskId, expectedSessionId, sessionId, sessionFile);
  }

  clearGoalSession(botUid: string, target: ChatTarget, sessionId: string): void {
    clearGoalSession(this.db, botUid, target, sessionId);
  }

  markGoalTaskDispatched(taskId: string, sessionId: string, dispatchOp?: "create" | "resume" | "recover"): void {
    markGoalTaskDispatched(this.db, taskId, sessionId, dispatchOp);
  }

  markGoalTaskAccepted(taskId: string, goalId: string): void {
    markGoalTaskAccepted(this.db, taskId, goalId);
  }
  markGoalTaskAgentAccepted(taskId: string): void {
    markGoalTaskAgentAccepted(this.db, taskId);
  }

  updateGoalTaskProgress(taskId: string, goal: WorkerGoal | null): void {
    updateGoalTaskProgress(this.db, taskId, goal);
  }

  finishGoalTaskProgress(taskId: string, goal: WorkerGoal): void {
    finishGoalTaskProgress(this.db, taskId, goal);
  }

  saveGoalSessionProgress(botUid: string, target: ChatTarget, sessionId: string, goal: WorkerGoal): void {
    saveGoalSessionProgress(this.db, botUid, target, sessionId, goal);
  }

  isGoalTaskResuming(taskId: string): boolean {
    return isGoalTaskResuming(this.db, taskId);
  }

  stopGoalContinuation(
    botUid: string,
    target: ChatTarget,
    sessionId: string | null,
    intent: GoalStopIntent,
  ): string[] {
    return stopGoalContinuation(this.db, botUid, target, sessionId, intent);
  }

  acceptCommitTask(claim: InboundClaim, task: TaskRecord, ingressJobId?: number): boolean {
    return acceptCommitTask(this.db, claim, task, ingressJobId);
  }

  isCommitTask(taskId: string): boolean {
    return isCommitTask(this.db, taskId);
  }

  getCommandClaimState(botUid: string, target: ChatTarget, messageId: string): CommandClaimState | null {
    return getCommandClaimState(this.db, botUid, target, messageId);
  }
  claimCommand(claim: InboundClaim): boolean {
    return claimCommand(this.db, claim);
  }

  completeCommand(claim: InboundClaim): void {
    completeCommand(this.db, claim);
  }

  failCommand(claim: InboundClaim): void {
    failCommand(this.db, claim);
  }

  acceptIngressJob(input: IngressJobInput): { job: IngressJobRecord; created: boolean } {
    return acceptIngressJob(this.db, input);
  }

  acceptAndHandoffIngressJob(
    input: IngressJobInput,
    consumer: IngressConsumer,
    persistConsumer: () => boolean,
  ): boolean {
    return acceptAndHandoffIngressJob(this.db, input, consumer, persistConsumer);
  }

  getIngressJob(id: number): IngressJobRecord | null {
    return getIngressJob(this.db, id);
  }

  getTaskScheduleOrder(taskId: string): number | null {
    return getTaskScheduleOrder(this.db, taskId);
  }

  allocateScheduleOrder(): number {
    return allocateScheduleOrder(this.db);
  }

  prepareIngressSessionRecovery(
    recoveryJobId: number,
    barrierJobIds: readonly number[],
  ): IngressSessionRecoveryResult {
    return prepareIngressSessionRecovery(this.db, recoveryJobId, barrierJobIds);
  }

  getIngressJobBySource(key: IngressSourceKey): IngressJobRecord | null {
    return getIngressJobBySource(this.db, key);
  }

  listRecoverableIngressJobs(botUid: string): IngressJobRecord[] {
    return listRecoverableIngressJobs(this.db, botUid);
  }

  listUnknownIngressJobs(botUid: string): IngressJobRecord[] {
    return listUnknownIngressJobs(this.db, botUid);
  }

  countPendingIngressJobs(botUid: string): number {
    return countPendingIngressJobs(this.db, botUid);
  }

  markIngressPrepared(id: number, preparedText: string, spoolPaths: readonly string[]): boolean {
    return markIngressPrepared(this.db, id, preparedText, spoolPaths);
  }
  finishIngressRecoveryPreparation(
    id: number,
    consumer: IngressConsumer,
    persistConsumer?: () => boolean,
  ): boolean {
    return finishIngressRecoveryPreparation(this.db, id, consumer, persistConsumer);
  }

  saveIngressCheckpoint(id: number, checkpoint: IngressOperationCheckpoint): boolean {
    return saveIngressCheckpoint(this.db, id, checkpoint);
  }

  markIngressDispatchIntent(id: number): boolean {
    return markIngressDispatchIntent(this.db, id);
  }

  markIngressCommandDispatchIntent(
    id: number,
    checkpoint: IngressOperationCheckpoint,
  ): boolean {
    return markIngressCommandDispatchIntent(this.db, id, checkpoint);
  }

  markIngressConfigActionDispatchIntent(id: number): boolean {
    return markIngressConfigActionDispatchIntent(this.db, id);
  }

  markIngressConfigActionApplied(id: number, appliedResult: string): boolean {
    return markIngressConfigActionApplied(this.db, id, appliedResult);
  }

  markIngressUnknown(id: number, persistUnknownOutcome?: () => boolean): boolean {
    return markIngressUnknown(this.db, id, persistUnknownOutcome);
  }
  isIngressCancellationRequested(id: number): boolean {
    return isIngressCancellationRequested(this.db, id);
  }

  cancelIngressJobAfterCancellationRequest(id: number): boolean {
    return cancelIngressJobAfterCancellationRequest(this.db, id);
  }

  cancelIngressJob(id: number): boolean {
    return cancelIngressJob(this.db, id);
  }

  cancelIngressJobBySource(
    key: IngressSourceKey,
    attribution: ChatTarget & { messageId: string },
    cancellationJobId?: number,
  ): boolean {
    return cancelIngressJobBySource(this.db, key, attribution, cancellationJobId);
  }
  cancelIngressJobAfterSessionRecovery(
    key: IngressSourceKey,
    target: ChatTarget,
    messageId: string,
    barrierJobId: number,
  ): IngressJobRecord | null {
    return cancelIngressJobAfterSessionRecovery(this.db, key, target, messageId, barrierJobId);
  }


  handoffSessionIngressJob(
    id: number,
    consumer: IngressConsumer,
    persistConsumer: () => boolean,
    handoff: IngressSessionHandoff,
  ): { handedOff: boolean; cancelledJobIds: readonly number[] } {
    return handoffSessionIngressJob(this.db, id, consumer, persistConsumer, handoff);
  }

  recoverUnknownSessionMove(input: UnknownSessionMoveRecoveryInput): boolean {
    return recoverUnknownSessionMove(this.db, input);
  }

  handoffIngressJob(
    id: number,
    consumer: IngressConsumer,
    persistConsumer: () => boolean,
    preservedCheckpoint?: IngressOperationCheckpoint,
  ): boolean {
    return handoffIngressJob(this.db, id, consumer, persistConsumer, preservedCheckpoint);
  }

  /**
   * The chat's append mode, defaulting to `steer` for every chat that never set one.
   * A stored value is durable across restarts; there is no per-bot default row.
   */

  getChatMode(botUid: string, target: ChatTarget): ChatAppendMode {
    return getChatMode(this.db, botUid, target);
  }

  setChatMode(botUid: string, target: ChatTarget, mode: ChatAppendMode): void {
    setChatMode(this.db, botUid, target, mode);
  }

  /** The chat's explicit model preference; null means no local override. */
  getChatModel(botUid: string, target: ChatTarget): string | null {
    return getChatModel(this.db, botUid, target);
  }

  setChatModel(botUid: string, target: ChatTarget, model: string): void {
    setChatModel(this.db, botUid, target, model);
  }

  clearChatModel(botUid: string, target: ChatTarget): void {
    clearChatModel(this.db, botUid, target);
  }

  getThreadModel(botUid: string, groupId: string): string | null {
    return getThreadModel(this.db, botUid, groupId);
  }

  setThreadModel(botUid: string, groupId: string, model: string): void {
    setThreadModel(this.db, botUid, groupId, model);
  }

  clearThreadModel(botUid: string, groupId: string): void {
    clearThreadModel(this.db, botUid, groupId);
  }

  resolveChatModel(
    botUid: string,
    target: ChatTarget,
  ): { model: string | null; source: "chat" | "thread" | "omp" } {
    return resolveChatModel(this.db, botUid, target);
  }

  /**
   * Drops a command-class inbound claim so the same message can be claimed again,
   * used when a claim was taken for a delivery path that then fell back.
   */

  releaseClaim(claim: InboundClaim): void {
    releaseClaim(this.db, claim);
  }

  getTask(taskId: string): TaskRecord | null {
    return getTask(this.db, taskId);
  }

  getTaskFileLinkContext(taskId: string): TaskFileLinkContext | null {
    return readTaskFileLinkContext(this.db, taskId);
  }

  ensureTaskFileLinkContext(context: TaskFileLinkContext): TaskFileLinkContext {
    return persistTaskFileLinkContext(this.db, context);
  }

  getLatestTask(botUid: string, target: ChatTarget): TaskRecord | null {
    return getLatestTask(this.db, botUid, target);
  }
  getTaskByMessageId(botUid: string, target: ChatTarget, messageId: string): TaskRecord | null {
    return getTaskByMessageId(this.db, botUid, target, messageId);
  }

  getActiveTask(botUid: string, target: ChatTarget): TaskRecord | null {
    return getActiveTask(this.db, botUid, target);
  }

  countQueuedTasks(botUid: string, target: ChatTarget): number {
    return countQueuedTasks(this.db, botUid, target);
  }

  listQueuedTasks(): TaskRecord[] {
    return listQueuedTasks(this.db);
  }
  listTasksWithCancelIntent(botUid: string): TaskRecord[] {
    return listTasksWithCancelIntent(this.db, botUid);
  }


  markTaskOutcomeUnknown(taskId: string, errorText: string, retainSession: boolean): boolean {
    return markTaskOutcomeUnknown(this.db, taskId, errorText, retainSession);
  }

  saveTaskSessionHold(hold: TaskSessionHoldRecord): void {
    saveTaskSessionHold(this.db, hold);
  }

  listTaskSessionHolds(botUid: string): TaskSessionHoldRecord[] {
    return listTaskSessionHolds(this.db, botUid);
  }

  deleteTaskSessionHold(taskId: string, sessionId: string): void {
    deleteTaskSessionHold(this.db, taskId, sessionId);
  }

  markStarted(taskId: string): boolean {
    return markStarted(this.db, taskId);
  }

  markCompleted(taskId: string, resultText: string | null, settledBy?: TaskSettlementReceiptSettledBy): void {
    markCompleted(this.db, taskId, resultText, settledBy);
  }

  markFailed(taskId: string, errorText: string, settledBy?: TaskSettlementReceiptSettledBy): void {
    markFailed(this.db, taskId, errorText, settledBy);
  }

  getTaskSettlementResultHash(taskId: string, terminalState: TaskSettlementReceiptRecord["terminalState"]): string | null {
    return readTaskSettlementResultHash(this.db, taskId, terminalState);
  }

  listTaskSettlementReceipts(botUid: string): TaskSettlementReceiptRecord[] {
    return readTaskSettlementReceipts(this.db, botUid);
  }
  getTaskSettlementReceipt(botUid: string, taskId: string): TaskSettlementReceiptRecord | null {
    return readTaskSettlementReceipt(this.db, botUid, taskId);
  }

  saveTaskSettlementReceipt(receipt: TaskSettlementReceiptRecord): boolean {
    return writeTaskSettlementReceipt(this.db, receipt);
  }

  markTaskSettlementReceiptReleased(taskId: string, resultHash: string): boolean {
    return setTaskSettlementReceiptReleased(this.db, taskId, resultHash);
  }
  markTaskHostCallTrackingStarted(taskId: string): number {
    return startTaskHostCallTracking(this.db, taskId);
  }

  beginTaskHostToolCall(
    taskId: string,
    call: Omit<Pick<TaskSettlementHostCallReceiptRecord,
      "runtimeCallId" | "runtimeId" | "runId" | "dispatchId" | "toolCallId" | "toolName">, "runtimeCallId">
      & { readonly runtimeCallId: string },
  ): "execute" | "pending" | "settled" {
    return recordTaskHostToolCallStarted(this.db, taskId, call);
  }

  settleTaskHostToolCall(
    taskId: string,
    call: Omit<Pick<TaskSettlementHostCallReceiptRecord,
      "runtimeCallId" | "runtimeId" | "runId" | "dispatchId" | "toolCallId" | "toolName" | "state" | "resultHash">,
      "runtimeCallId" | "state" | "resultHash">
      & { readonly runtimeCallId: string; readonly state: "returned" | "rejected"; readonly resultHash: string },
  ): boolean {
    return recordTaskHostToolCallSettled(this.db, taskId, call);
  }

  getTaskSettlementEvidence(taskId: string): TaskSettlementEvidence {
    return readTaskSettlementEvidence(this.db, taskId);
  }
  settleUndispatchedStartupFailure(
    botUid: string,
    taskId: string,
    cwd: string,
    errorText: string,
    notice: string,
  ): boolean {
    return settleUndispatchedStartupFailure(this.db, botUid, taskId, cwd, errorText, notice);
  }

  deferRuntimeRecovery(taskId: string): boolean {
    return deferRuntimeRecovery(this.db, taskId);
  }


  markCancelled(
    taskId: string,
    errorText = "cancelled",
    settledBy?: TaskSettlementReceiptSettledBy,
  ): void {
    markCancelled(this.db, taskId, errorText, settledBy);
  }

  markInterrupted(
    taskId: string,
    errorText: string,
    settledBy?: TaskSettlementReceiptSettledBy,
  ): void {
    markInterrupted(this.db, taskId, errorText, settledBy);
  }

  /**
   * 启动恢复：一次事务内规范化该 Bot 的遗留任务。`hotTasks` 返回独立 runtime 确认仍存活的 started 任务，
   * 附原 `stopIntent` 供 service 接回原 worker 后处理；这些任务不被停止、标 uncertain 或重新排队。其余返回
   * `stopped`（本次按持久停止意图结算）、`uncertain`（本次 fail-closed 的已派发行）、`goalStopped`（已撤销的目标执行）
   * 与 `queued`（按接受顺序待执行）。冷恢复状态变更与现有逻辑一致，不调度、不取消提问，元数据随行保留。
   * `queued` 里用 {@link isTaskResuming} 决定重放原文还是续接会话；停止文案由调用方传入。
   */
  prepareTasksForRestart(
    botUid: string,
    reasonTexts: Record<TaskStopIntent, string>,
    hotTaskIds?: readonly string[],
  ): TaskRestartRecovery {
    return prepareTasksForRestart(this.db, botUid, reasonTexts, hotTaskIds);
  }

  /**
   * 记下用户已确认的停止意图（先落库再动手）：`interrupt`/`question_timeout` 在进程被 SIGKILL 时
   * 仍是重启恢复的依据。只对仍在途的行生效，终态行静默 no-op 返回 false（此时连题也不动）。
   * `cancelQuestionIds` 只给 `question_timeout` 传（恢复快照里没人接手的遗留 pending 题）：与意图写入
   * 同一事务取消，逐行校验归属与状态；本回合正在等的那批题不传进来、保持可答。
   */

  markTaskStopIntent(taskId: string, intent: TaskStopIntent, cancelQuestionIds?: readonly string[]): boolean {
    return markTaskStopIntent(this.db, taskId, intent, cancelQuestionIds);
  }

  /** 停止意图被真实工作结果覆盖时清除（无条件清 NULL）；cancel 由在线路径直接落终态，不走这里。 */

  clearTaskStopIntent(taskId: string): void {
    clearTaskStopIntent(this.db, taskId);
  }
  hasTaskStopIntent(taskId: string): boolean {
    return hasTaskStopIntent(this.db, taskId);
  }

  hasRatchetSession(botUid: string, target: ChatTarget, sessionId: string): boolean {
    return hasRatchetSession(this.db, botUid, target, sessionId);
  }

  markNativeCommitGateClosed(taskId: string, process: WorkerProcess): boolean {
    return markNativeCommitGateClosed(this.db, taskId, process);
  }

  markNativeCommitGateOpen(taskId: string, process: WorkerProcess): boolean {
    return markNativeCommitGateOpen(this.db, taskId, process);
  }

  /**
   * 发出 prompt 前调用：置 `prompt_started` 并记录真实会话身份（同时清掉旧的接受回执）。行必须
   * 处于 `started` 且未标记过，否则抛错（拿错行或重复标记都会覆盖恢复所需的会话身份）。
   */

  markTaskPromptStarted(taskId: string, sessionId: string): void {
    markTaskPromptStarted(this.db, taskId, sessionId);
  }

  /**
   * 收到 worker 的 `prompt_accepted` 事件时调用：确认这次派发真的进了会话。只要求派发标记已落账，
   * 晚到或重复到达都幂等。
   */

  markTaskPromptAccepted(taskId: string): void {
    markTaskPromptAccepted(this.db, taskId);
  }

  /** 在途任务是否必须续接既有会话（prompt 已落账且已收到 OMP 接受回执）；终态任务一律为 false。 */

  isTaskResuming(taskId: string): boolean {
    return isTaskResuming(this.db, taskId);
  }
  hasUnconfirmedTaskPrompt(taskId: string): boolean {
    return hasUnconfirmedTaskPrompt(this.db, taskId);
  }
  hasAcceptedTaskPrompt(taskId: string): boolean {
    return hasAcceptedTaskPrompt(this.db, taskId);
  }


  acceptReviewJob(claim: InboundClaim, job: ReviewJobRecord): boolean {
    return acceptReviewJob(this.db, claim, job);
  }

  getActiveReviewJob(botUid: string, target: ChatTarget): ReviewJobRecord | null {
    return getActiveReviewJob(this.db, botUid, target);
  }

  getReviewJob(id: string): ReviewJobRecord | null {
    return getReviewJob(this.db, id);
  }

  listRecoverableReviewJobs(botUid: string): ReviewJobRecord[] {
    return listRecoverableReviewJobs(this.db, botUid);
  }

  listTerminalReviewJobs(botUid: string): ReviewJobRecord[] {
    return listTerminalReviewJobs(this.db, botUid);
  }

  prepareReviewJobsForRestart(botUid: string) {
    return prepareReviewJobsForRestart(this.db, botUid);
  }

  persistReviewRecoveryNotices(
    botUid: string,
    entries: readonly { job: ReviewJobRecord; text: string; kind: "uncertain" | "stopped" }[],
  ): void {
    persistReviewRecoveryNotices(this.db, botUid, entries);
  }

  markReviewStarted(id: string): boolean {
    return markReviewStarted(this.db, id);
  }

  bindReviewSession(id: string, sessionId: string, sessionFile: string): void {
    bindReviewSession(this.db, id, sessionId, sessionFile);
  }

  markReviewDispatchStarted(id: string): void {
    markReviewDispatchStarted(this.db, id);
  }

  markReviewPromptAccepted(id: string): void {
    markReviewPromptAccepted(this.db, id);
  }

  requestReviewStop(id: string): boolean {
    return requestReviewStop(this.db, id);
  }

  requestReviewStopForClaim(claim: InboundClaim, id: string): boolean {
    return requestReviewStopForClaim(this.db, claim, id);
  }

  markReviewCompleted(id: string, text: string | null): void {
    markReviewCompleted(this.db, id, text);
  }

  markReviewFailed(id: string, error: string): void {
    markReviewFailed(this.db, id, error);
  }

  markReviewStopped(id: string): void {
    markReviewStopped(this.db, id);
  }

  releaseOrphanedReviewClaims(botUid: string): void {
    releaseOrphanedReviewClaims(this.db, botUid);
  }

  /**
   * Records the card frame the server accepted. Reads back through {@link listProgressCards} when
   * a later process has to finalize a card this one cannot.
   */

  saveProgressCard(record: Omit<ProgressCardRecord, "attempts">): void {
    saveProgressCard(this.db, record);
  }

  listProgressCards(botUid: string): ProgressCardRecord[] {
    return listProgressCards(this.db, botUid);
  }

  /**
   * Counts a spent recovery attempt and returns the new total. The sequence advances too: an
   * attempt whose response was lost may already have been accepted, so the next one must stay
   * strictly above every sequence the server has seen.
   */

  recordProgressCardAttempt(botUid: string, taskId: string, messageId: string): number {
    return recordProgressCardAttempt(this.db, botUid, taskId, messageId);
  }

  clearProgressCard(botUid: string, taskId: string, messageId: string): void {
    clearProgressCard(this.db, botUid, taskId, messageId);
  }

  clearRestartNotices(botUid: string): void {
    clearRestartNotices(this.db, botUid);
  }

  cancelQueued(botUid: string, target: ChatTarget): string[] {
    return cancelQueued(this.db, botUid, target);
  }

  listUndispatchedLoopTasks(botUid: string, target: ChatTarget): TaskRecord[] {
    return listUndispatchedLoopTasks(this.db, botUid, target);
  }

  listTransferredLoopTasks(botUid: string, target: ChatTarget): TaskRecord[] {
    return listTransferredLoopTasks(this.db, botUid, target);
  }

  cancelUndispatchedTask(taskId: string, reason: string): boolean {
    return cancelUndispatchedTask(this.db, taskId, reason);
  }

  get loopTransferErrorText(): string {
    return LOOP_TRANSFER_ERROR_TEXT;
  }

  recordWorker(worker: WorkerLedgerInput): void {
    recordWorker(this.db, worker);
  }

  /** Records a spawned session worker only while its exact ingress dispatch-intent still owns it. */
  recordIngressWorker(jobId: number, worker: WorkerLedgerInput): boolean {
    return recordIngressWorker(this.db, jobId, worker);
  }

  listWorkerLedger(botUid: string): WorkerLedgerRecord[] {
    return listWorkerLedger(this.db, botUid);
  }
  getWorkerLedger(botUid: string, id: string): WorkerLedgerRecord | null {
    return getWorkerLedger(this.db, botUid, id);
  }
  getWorkerLedgerForTask(id: string): WorkerLedgerRecord | null {
    return getWorkerLedgerForTask(this.db, id);
  }

  hasUnstoppedWorkerForTask(id: string): boolean {
    return hasUnstoppedWorkerForTask(this.db, id);
  }
  reserveHostMergeLease(input: HostMergeLeaseInput): void {
    if (
      input.executionBinding !== undefined
      && input.executionBinding !== null
      && input.executionBinding.journalPath !== this.getHostMergeRunEvidencePath(input.id)
    ) throw new Error("Host merge execution journal path is not bound to its lease.");
    reserveHostMergeLease(this.db, input);
  }
  bindHostMergeLeaseExecution(id: string, binding: HostMergeExecutionBinding): void {
    if (binding.journalPath !== this.getHostMergeRunEvidencePath(id)) {
      throw new Error("Host merge execution journal path is not bound to its lease.");
    }
    bindHostMergeExecution(this.db, id, binding);
  }

  recordHostMergeAutoCommitResult(
    id: string,
    result: { exitCode: number; headBefore: string | null; headAfter: string | null },
  ): void {
    recordHostMergeAutoCommitResult(this.db, id, result);
  }
  markHostMergeAutoCommitDispatched(id: string): boolean {
    return markHostMergeAutoCommitDispatched(this.db, id);
  }


  markHostMergeAutoCommitMergeReady(id: string): boolean {
    return markHostMergeAutoCommitMergeReady(this.db, id);
  }

  beginHostMergeAutoCommitMerge(id: string): boolean {
    return beginHostMergeAutoCommitMerge(this.db, id);
  }

  requestHostMergeStop(id: string): boolean {
    return requestHostMergeStop(this.db, id);
  }

  recordHostMergeProcess(id: string, process: { pid: number; pgid: number; identity: string }): void {
    recordHostMergeProcess(this.db, id, process);
  }

  markHostMergeProcessExited(id: string): void {
    markHostMergeProcessExited(this.db, id);
  }

  markHostMergeLeaseUnknown(id: string): void {
    markHostMergeLeaseUnknown(this.db, id);
  }

  getHostMergeRunEvidencePath(id: string): string {
    return resolve(dirname(this.path), "host-merge-results", `${encodeURIComponent(id)}.json`);
  }

  persistHostMergeRunEvidence(id: string, evidence: HostMergeRunEvidence): boolean {
    if (evidence.binding.leaseId !== id || evidence.binding.journalPath !== this.getHostMergeRunEvidencePath(id)) {
      return false;
    }
    return storePersistHostMergeRunEvidence(this.db, id, evidence);
  }

  confirmHostRemovalProcessExited(id: string, expectedIdentity: WorktreeMergeProcessIdentity): boolean {
    return confirmHostRemovalProcessExited(this.db, id, expectedIdentity);
  }

  completeHostMergeLease(id: string, completion: HostMergeLeaseCompletion): void {
    completeHostMergeLease(this.db, id, completion);
  }

  persistHostMergeOutcome(id: string, outcome: WorktreeMergeOutcome): void {
    persistHostMergeOutcome(this.db, id, outcome);
  }

  persistHostMergeResultHash(id: string, resultHash: string, expectedOutcome: HostMergeOutcome): boolean {
    return storeHostMergeResultHash(this.db, id, resultHash, expectedOutcome);
  }

  settleHostMergeLease(id: string, acceptedResultHash?: string): void {
    settleHostMergeLease(this.db, id, acceptedResultHash);
    const evidencePath = this.getHostMergeRunEvidencePath(id);
    try {
      rmSync(evidencePath, { force: true });
      const prefix = `${basename(evidencePath)}.`;
      for (const entry of readdirSync(dirname(evidencePath))) {
        if (entry.startsWith(prefix) && entry.endsWith(".tmp")) {
          rmSync(join(dirname(evidencePath), entry), { force: true });
        }
      }
    } catch {
      // The durable outcome is already settled; leftover private journals have no matching lease.
    }
  }

  getHostMergeLeaseBySourceId(botUid: string, target: ChatTarget, sourceId: string): HostMergeLeaseRecord | null {
    return getHostMergeLeaseBySourceId(this.db, botUid, target, sourceId);
  }

  listHostMergeLeases(botUid: string): HostMergeLeaseRecord[] {
    return listHostMergeLeases(this.db, botUid);
  }

  reserveHostMergeProgressCard(input: HostMergeProgressCardInput): HostMergeProgressCardRecord {
    return reserveHostMergeProgressCard(this.db, input);
  }

  getHostMergeProgressCard(botUid: string, target: ChatTarget, sourceId: string): HostMergeProgressCardRecord | null {
    return getHostMergeProgressCard(this.db, botUid, target, sourceId);
  }

  listHostMergeProgressCards(botUid: string): HostMergeProgressCardRecord[] {
    return listHostMergeProgressCards(this.db, botUid);
  }

  updateHostMergeProgressCard(
    botUid: string,
    target: ChatTarget,
    sourceId: string,
    phase: HostMergeProgressPhase,
    endedAt: number | null,
    result: string | null,
  ): void {
    updateHostMergeProgressCard(this.db, botUid, target, sourceId, phase, endedAt, result);
  }

  markHostMergeProgressCardAttempted(botUid: string, target: ChatTarget, sourceId: string): void {
    markHostMergeProgressCardAttempted(this.db, botUid, target, sourceId);
  }

  markHostMergeProgressCardUnknown(botUid: string, target: ChatTarget, sourceId: string): void {
    markHostMergeProgressCardUnknown(this.db, botUid, target, sourceId);
  }

  markHostMergeProgressCardUnavailable(botUid: string, target: ChatTarget, sourceId: string): void {
    markHostMergeProgressCardUnavailable(this.db, botUid, target, sourceId);
  }

  bindHostMergeProgressCardMessage(
    botUid: string,
    target: ChatTarget,
    sourceId: string,
    messageId: string,
  ): string {
    return bindHostMergeProgressCardMessage(this.db, botUid, target, sourceId, messageId);
  }

  recordHostMergeProgressCardAttempt(botUid: string, target: ChatTarget, sourceId: string): number {
    return recordHostMergeProgressCardAttempt(this.db, botUid, target, sourceId);
  }

  clearHostMergeProgressCard(botUid: string, target: ChatTarget, sourceId: string): void {
    clearHostMergeProgressCard(this.db, botUid, target, sourceId);
  }

  reserveHostRemovalLease(input: HostRemovalLeaseInput): void {
    reserveHostRemovalLease(this.db, input);
  }

  beginHostRemovalStep(id: string, step: "worktree" | "branch", cwd: string): void {
    beginHostRemovalStep(this.db, id, step, cwd);
  }

  recordHostRemovalProcess(
    id: string,
    process: { pid: number; pgid: number; identity: string; cwd: string },
  ): void {
    recordHostRemovalProcess(this.db, id, process);
  }

  markHostRemovalProcessExited(id: string): void {
    markHostRemovalProcessExited(this.db, id);
  }

  markHostRemovalLeaseUnknown(id: string): void {
    markHostRemovalLeaseUnknown(this.db, id);
  }

  persistHostRemovalOutcome(id: string, outcome: HostThreadRemovalOutcome): void {
    persistHostRemovalOutcome(this.db, id, outcome);
  }

  releaseHostRemovalLease(id: string): void {
    releaseHostRemovalLease(this.db, id);
  }

  settleHostRemovalLease(id: string): void {
    settleHostRemovalLease(this.db, id);
  }

  getHostRemovalLeaseBySourceId(
    botUid: string,
    target: ChatTarget,
    sourceId: string,
  ): HostRemovalLeaseRecord | null {
    return getHostRemovalLeaseBySourceId(this.db, botUid, target, sourceId);
  }

  listHostRemovalLeases(botUid: string): HostRemovalLeaseRecord[] {
    return listHostRemovalLeases(this.db, botUid);
  }

  initializeBindingSessionFromTask(
    botUid: string,
    target: ChatTarget,
    taskId: string,
    previous: BindingRecord,
    sessionId: string,
    sessionFile: string,
  ): boolean {
    return initializeBindingSessionFromTask(
      this.db,
      botUid,
      target,
      taskId,
      previous,
      sessionId,
      sessionFile,
    );
  }

  updateBindingSession(botUid: string, target: ChatTarget, sessionId: string, sessionFile: string | null): void {
    updateBindingSession(this.db, botUid, target, sessionId, sessionFile);
  }

  getContextLedger(
    botUid: string,
    target: ChatTarget,
    sessionId: string,
  ): ContextLedgerRecord | null {
    return getContextLedger(this.db, botUid, target, sessionId);
  }

  prepareContextInjection(
    botUid: string,
    target: ChatTarget,
    sessionId: string,
    version: number,
    requestedAttemptId?: string,
  ): ContextLedgerRecord {
    return prepareContextInjection(this.db, botUid, target, sessionId, version, requestedAttemptId);
  }

  commitContextInjection(
    botUid: string,
    target: ChatTarget,
    sessionId: string,
    version: number,
    attemptId: string,
  ): boolean {
    return commitContextInjection(this.db, botUid, target, sessionId, version, attemptId);
  }

  clearContextLedger(botUid: string, target: ChatTarget, sessionId?: string): void {
    clearContextLedger(this.db, botUid, target, sessionId);
  }

  getHistoryLedger(botUid: string, target: ChatTarget, sessionId: string): HistoryLedgerRecord | null {
    return getHistoryLedger(this.db, botUid, target, sessionId);
  }

  /**
   * Start or extend the pending injection for this (chat, session).
   * - existing pending row: keep its attemptId and previousSeq, raise lastSeq to max(existing, lastSeq)
   * - otherwise: previousSeq = committed row's lastSeq (or null), fresh attemptId, phase = pending
   * - invalid identity (channelType not 2/5, empty ids, non-integer/negative seq) throws
   */

  prepareHistoryInjection(
    botUid: string,
    target: ChatTarget,
    sessionId: string,
    lastSeq: number,
  ): HistoryLedgerRecord {
    return prepareHistoryInjection(this.db, botUid, target, sessionId, lastSeq);
  }

  /** CAS commit; true only when phase/staleness/attempt all match. */

  commitHistoryInjection(
    botUid: string,
    target: ChatTarget,
    sessionId: string,
    lastSeq: number,
    attemptId: string,
  ): boolean {
    return commitHistoryInjection(this.db, botUid, target, sessionId, lastSeq, attemptId);
  }

  /** Delete rows of the same chat whose session_id differs from keepSessionId. Returns deleted count. */

  pruneHistoryLedger(botUid: string, target: ChatTarget, keepSessionId: string): number {
    return pruneHistoryLedger(this.db, botUid, target, keepSessionId);
  }

  /**
   * Steered message accounting: raise last_seq to max(current, seq), creating a committed
   * row when absent. An existing row keeps its phase, so a pending replay window stays open.
   */

  advanceHistoryLedger(botUid: string, target: ChatTarget, sessionId: string, seq: number): void {
    advanceHistoryLedger(this.db, botUid, target, sessionId, seq);
  }

  markWorkerStopped(id: string): void {
    markWorkerStopped(this.db, id);
  }

  enqueueOutbox(record: OutboxInsert): void {
    enqueueOutbox(this.db, record);
  }

  getOutbox(id: string): OutboxRecord | null {
    return getOutbox(this.db, id);
  }

  beginTextCreate(id: string): boolean {
    return beginTextCreate(this.db, id);
  }

  listTextStream(botUid: string, taskId: string, streamMessageId: string): OutboxRecord[] {
    return listTextStream(this.db, botUid, taskId, streamMessageId);
  }
  commitTextStream(stream: TextStreamOutboxCommit): boolean {
    return commitTextStream(this.db, stream);
  }


  updateTextOutbox(id: string, text: string, desiredVersion: number): boolean {
    return updateTextOutbox(this.db, id, text, desiredVersion);
  }

  bindTextOutbox(id: string, remoteMessageId: string): boolean {
    return bindTextOutbox(this.db, id, remoteMessageId);
  }

  acknowledgeTextOutbox(
    id: string,
    attemptedVersion: number,
    remoteMessageId: string | null,
  ): boolean {
    return acknowledgeTextOutbox(this.db, id, attemptedVersion, remoteMessageId);
  }

  failTextOutbox(id: string, attemptedVersion: number, errorText: string): boolean {
    return failTextOutbox(this.db, id, attemptedVersion, errorText);
  }

  listPendingOutbox(botUid: string, target?: ChatTarget): OutboxRecord[] {
    return listPendingOutbox(this.db, botUid, target);
  }

  listPendingOutboxTargets(botUid: string): ChatTarget[] {
    return listPendingOutboxTargets(this.db, botUid);
  }

  countPendingOutbox(botUid: string, target: ChatTarget): number {
    return countPendingOutbox(this.db, botUid, target);
  }

  countUnknownOutbox(botUid: string, target: ChatTarget): number {
    return countUnknownOutbox(this.db, botUid, target);
  }

  markOutboxSent(id: string): void {
    markOutboxSent(this.db, id);
  }

  markOutboxFailure(id: string, errorText: string): void {
    markOutboxFailure(this.db, id, errorText);
  }
  recordOutboxNoticeCheckFailure(id: string, errorText: string): number | null {
    return recordOutboxNoticeCheckFailure(this.db, id, errorText);
  }

  markOutboxDead(id: string, errorText: string): void {
    markOutboxDead(this.db, id, errorText);
  }

  createQuestion(record: QuestionInsert): void {
    createQuestion(this.db, record);
  }

  getQuestion(id: string): QuestionRecord | null {
    return getQuestion(this.db, id);
  }

  listPendingQuestions(botUid: string, target: ChatTarget): QuestionRecord[] {
    return listPendingQuestions(this.db, botUid, target);
  }

  failQuestionTextDelivery(
    botUid: string,
    target: ChatTarget,
    taskId: string,
    questionIds: readonly string[],
    notice: OutboxInsert,
  ): number {
    return failQuestionTextDelivery(this.db, botUid, target, taskId, questionIds, notice);
  }

  answerQuestion(id: string, botUid: string, target: ChatTarget, answer: string, answeredBy: string | null): boolean {
    return answerQuestion(this.db, id, botUid, target, answer, answeredBy);
  }

  /**
   * Applies one answer per question inside a single transaction. Every row still compares-and-sets
   * on its own `pending` state, so a question that another path already answered is left alone;
   * the returned ids are the ones that landed.
   */

  answerQuestions(
    botUid: string,
    target: ChatTarget,
    answers: ReadonlyArray<{ id: string; answer: string; answeredBy: string | null }>,
  ): string[] {
    return answerQuestions(this.db, botUid, target, answers);
  }

  /**
   * 一条关闭后到达的答案：把 `cancelled`/`expired` 行 CAS 成 `answered`（记提交人与关闭原因）。
   * 这是迟到答复的唯一仲裁点——同一提交重投与重启重放都只有一个赢家，其余读到 `answered` 后静默。
   */

  answerClosedQuestion(id: string, botUid: string, target: ChatTarget, answer: string, answeredBy: string | null): boolean {
    return answerClosedQuestion(this.db, id, botUid, target, answer, answeredBy);
  }

  cancelQuestions(botUid: string, target: ChatTarget, reason: QuestionCloseReason): void {
    cancelQuestions(this.db, botUid, target, reason);
  }

  cancelQuestion(id: string, reason: QuestionCloseReason): boolean {
    return cancelQuestion(this.db, id, reason);
  }

  /**
   * 取消一个任务的全部待答提问并记下关闭原因，返回取消的行数；只把 `pending` 行置 `cancelled`，
   * 不涉卡片 UI。服务侧收尾（关卡片）需要「pending ∪ cancelled」这批行时，用这一条替掉逐行 CAS：
   * 单语句原子，不会在中途崩溃时留下半批仍可答的旧卡。
   */

  cancelTaskQuestions(taskId: string, reason: QuestionCloseReason): number {
    return cancelTaskQuestions(this.db, taskId, reason);
  }

  pendingQuestionIds(botUid: string, target: ChatTarget): string[] {
    return pendingQuestionIds(this.db, botUid, target);
  }

  /**
   * 该卡下一帧要用的编辑序号：单事务内取同卡同聊天已用过的最大值 + 1，并写回该卡的所有行。序号
   * 持久在行上，重启不会归零；首帧用的是 1，因此下一次编辑至少从 2 起。
   */

  reserveQuestionCardSeq(botUid: string, target: ChatTarget, cardMessageId: string): number {
    return reserveQuestionCardSeq(this.db, botUid, target, cardMessageId);
  }

  /**
   * 一轮 ask 调用的收场：只给尚未落定（`settled_at IS NULL`）的行盖时间，重复调用不改写已有时间戳，
   * 空数组 no-op。停机挂起时不调用，正是重开进程要认领的那批行。
   */

  markQuestionsSettled(ids: readonly string[]): void {
    markQuestionsSettled(this.db, ids);
  }

  /** Records the remote message id once the server accepted the question card. */

  setQuestionCard(id: string, messageId: string): void {
    setQuestionCard(this.db, id, messageId);
  }

  /** Records the same card message id on every row of one multi-question card. */

  setQuestionsCard(ids: readonly string[], messageId: string): void {
    setQuestionsCard(this.db, ids, messageId);
  }

  /**
   * 按行改写提问行的 payload（认领者身份写回）：每行带自己的 payload，一次事务内整批更新，只写
   * payload 列。All-or-none：行数对不上（行被并发删掉）抛错并回滚整批，绝不留下半组新身份；返回
   * 写成功的行数（等于入参行数）。
   */

  updateQuestionPayloads(updates: ReadonlyArray<{ id: string; payload: string }>): number {
    return updateQuestionPayloads(this.db, updates);
  }

  /**
   * Every question row one card message carries, oldest first. The state is deliberately
   * unfiltered: a click on an answered or expired card is a distinct outcome from a click on a
   * foreign card, and one submission of a multi-question card needs all of its rows.
   */

  listQuestionsByCard(botUid: string, target: ChatTarget, messageId: string): QuestionRecord[] {
    return listQuestionsByCard(this.db, botUid, target, messageId);
  }

  /**
   * 一个任务的全部提问行，写入顺序（created_at, rowid），状态不过滤：恢复时既能看到仍然挂着的
   * 等待，也能看到已经答复/取消的行，据此决定继续等还是重开问题。
   */

  listTaskQuestions(taskId: string): QuestionRecord[] {
    return listTaskQuestions(this.db, taskId);
  }

  createWatch(record: WatchRecord): WatchCreateResult {
    return storeWatch.createWatch(this.db, record);
  }

  claimDueWatches(now: number, limit = 2, botUid?: string): WatchRecord[] {
    return storeWatch.claimDueWatches(this.db, now, limit, botUid);
  }

  setWatchProcess(id: string, generation: number, process: WatchRecord["process"]): boolean {
    return storeWatch.setWatchProcess(this.db, id, generation, process);
  }

  finishWatchCheck(id: string, generation: number, completion: WatchCheckCompletion, finishedAt: number): WatchRecord | null {
    return storeWatch.finishWatchCheck(this.db, id, generation, completion, finishedAt);
  }

  stopWatches(botUid: string, target: ChatTarget, id: string | "all", now: number, reason: string): WatchRecord[] {
    return storeWatch.stopWatches(this.db, botUid, target, id, now, reason);
  }

  wakeAllowed(id: string, now: number): boolean {
    return storeWatch.wakeAllowed(this.db, id, now);
  }

  markWatchWakeTask(id: string, taskId: string, now?: number): boolean {
    return storeWatch.markWatchWakeTask(this.db, id, taskId, now);
  }

  markWatchWakeDispatched(id: string, taskId: string, now: number): boolean {
    return storeWatch.markWatchWakeDispatched(this.db, id, taskId, now);
  }

  markWatchWakeFailed(id: string, reason: string): boolean {
    return storeWatch.markWatchWakeFailed(this.db, id, reason);
  }

  deleteWatchChat(botUid: string, target: ChatTarget, now: number): void {
    storeWatch.deleteWatchChat(this.db, botUid, target, now);
  }

  isWatchChatDeleted(botUid: string, target: ChatTarget): boolean {
    return storeWatch.isWatchChatDeleted(this.db, botUid, target);
  }

  getWatch(botUid: string, id: string): WatchRecord | null {
    return storeWatch.getWatch(this.db, botUid, id);
  }

  listWatches(botUid: string, target: ChatTarget, limit: number, offset: number): WatchListItem[] {
    return storeWatch.listWatches(this.db, botUid, target, limit, offset);
  }

  listWatchRecords(botUid?: string): WatchRecord[] {
    return storeWatch.listWatchRecords(this.db, botUid);
  }
  listWatchFailureNotices(botUid: string, limit: number, afterId?: string): WatchRecord[] {
    return storeWatch.listWatchFailureNotices(this.db, botUid, limit, afterId);
  }

  isCurrentWatchFailureNotice(botUid: string, target: ChatTarget, watchId: string): boolean {
    return storeWatch.isCurrentWatchFailureNotice(this.db, botUid, target, watchId);
  }

  listActiveWatchRecords(botUid?: string): WatchRecord[] {
    return storeWatch.listActiveWatchRecords(this.db, botUid);
  }

  listWatchProcessRecords(botUid?: string): WatchRecord[] {
    return storeWatch.listWatchProcessRecords(this.db, botUid);
  }

  markWatchUnknown(id: string, generation: number, reason: string, now: number): boolean {
    return storeWatch.markWatchUnknown(this.db, id, generation, reason, now);
  }

  recoverWatchProcess(id: string, generation: number, now: number): WatchRecord | null {
    return storeWatch.recoverWatchProcess(this.db, id, generation, now);
  }

  expireWatchRecords(now: number): void {
    storeWatch.expireWatchRecords(this.db, now);
  }

  markTaskScheduleIdentityMixed(taskId: string): boolean {
    return markTaskScheduleIdentityMixed(this.db, taskId);
  }

  createSchedule(record: ScheduleRecord): ScheduleCreateResult {
    return storeSchedule.createSchedule(this.db, record);
  }

  getSchedule(botUid: string, id: string): ScheduleRecord | null {
    return storeSchedule.getSchedule(this.db, botUid, id);
  }

  listSchedules(botUid: string, source: ChatTarget, limit: number, offset: number): ScheduleRecord[] {
    return storeSchedule.listSchedules(this.db, botUid, source, limit, offset);
  }

  listActiveSchedules(botUid: string): ScheduleRecord[] {
    return storeSchedule.listActiveSchedules(this.db, botUid);
  }

  setScheduleStatus(
    botUid: string,
    id: string,
    source: ChatTarget,
    status: ScheduleStatus,
    now: number,
  ): ScheduleRecord | null {
    return storeSchedule.setScheduleStatus(this.db, botUid, id, source, status, now);
  }

  claimScheduleOccurrence(
    scheduleId: string,
    scheduledAt: number,
    now: number,
    maxConcurrent: number,
  ): ScheduleOccurrenceResult {
    return storeSchedule.claimScheduleOccurrence(this.db, scheduleId, scheduledAt, now, maxConcurrent);
  }

  beginScheduleDispatch(runId: string, now: number): boolean {
    return storeSchedule.beginScheduleDispatch(this.db, runId, now);
  }

  setScheduleProcess(runId: string, process: WorkerProcess): boolean {
    return storeSchedule.setScheduleProcess(this.db, runId, process);
  }

  setScheduleAgentSession(runId: string, sessionId: string, sessionFile: string): boolean {
    return storeSchedule.setScheduleAgentSession(this.db, runId, sessionId, sessionFile);
  }

  markSchedulePromptAccepted(runId: string, now: number): boolean {
    return storeSchedule.markSchedulePromptAccepted(this.db, runId, now);
  }

  markScheduleProcessExited(runId: string, now: number): boolean {
    return storeSchedule.markScheduleProcessExited(this.db, runId, now);
  }

  addScheduleArtifact(runId: string, artifact: ScheduleArtifact, toolCallId: string, now: number): boolean {
    return storeSchedule.addScheduleArtifact(this.db, runId, artifact, toolCallId, now);
  }

  settleScheduleRun(runId: string, settlement: ScheduleRunSettlement, now: number): ScheduleRunRecord | null {
    return storeSchedule.settleScheduleRun(this.db, runId, settlement, now);
  }

  getScheduleRun(botUid: string, runId: string): ScheduleRunRecord | null {
    return storeSchedule.getScheduleRun(this.db, botUid, runId);
  }

  listScheduleRuns(botUid: string, scheduleId: string, limit: number, offset: number): ScheduleRunRecord[] {
    return storeSchedule.listScheduleRuns(this.db, botUid, scheduleId, limit, offset);
  }

  listRecoverableScheduleRuns(botUid: string): ScheduleRunRecord[] {
    return storeSchedule.listRecoverableScheduleRuns(this.db, botUid);
  }
  listScheduleRunsNeedingStop(botUid: string, scheduleId: string): ScheduleRunRecord[] {
    return storeSchedule.listScheduleRunsNeedingStop(this.db, botUid, scheduleId);
  }
  createSourceWatch(record: SourceWatchRecord): SourceWatchCreateResult {
    return storeWatchSources.createSourceWatch(this.db, record);
  }

  getSourceWatch(botUid: string, id: string): SourceWatchRecord | null {
    return storeWatchSources.getSourceWatch(this.db, botUid, id);
  }

  listSourceWatches(botUid?: string): SourceWatchRecord[] {
    return storeWatchSources.listSourceWatches(this.db, botUid);
  }

  listActiveSourceWatches(botUid?: string): SourceWatchRecord[] {
    return storeWatchSources.listActiveSourceWatches(this.db, botUid);
  }

  listSourceWatchesForChat(botUid: string, target: ChatTarget, limit: number, offset: number): SourceWatchListItem[] {
    return storeWatchSources.listSourceWatchesForChat(this.db, botUid, target, limit, offset);
  }

  listSourceWatchEvents(id: string, dueAt: number): SourceWatchEventRecord[] {
    return storeWatchSources.listSourceWatchEvents(this.db, id, dueAt);
  }

  stopSourceWatches(botUid: string, target: ChatTarget, id: string | "all", now: number, reason: string): SourceWatchRecord[] {
    return storeWatchSources.stopSourceWatches(this.db, botUid, target, id, now, reason);
  }

  deleteSourceWatchChat(botUid: string, target: ChatTarget, now: number): SourceWatchRecord[] {
    return storeWatchSources.deleteSourceWatchChat(this.db, botUid, target, now);
  }

  expireSourceWatches(now: number): void {
    storeWatchSources.expireSourceWatches(this.db, now);
  }

  initializeSourceWatch(id: string, generation: number, cursor: WatchSourceCursor, snapshot: WatchSourceSnapshot, events: readonly WatchSourceEvent[], observedAt: number): boolean {
    return storeWatchSources.initializeSourceWatch(this.db, id, generation, cursor, snapshot, events, observedAt);
  }

  commitSourceObservation(id: string, generation: number, cursor: WatchSourceCursor, snapshot: WatchSourceSnapshot, events: readonly WatchSourceEvent[], observedAt: number): boolean {
    return storeWatchSources.commitSourceObservation(this.db, id, generation, cursor, snapshot, events, observedAt);
  }

  failSourceWatch(id: string, generation: number, reason: string, now: number, gap?: string): boolean {
    return storeWatchSources.failSourceWatch(this.db, id, generation, reason, now, gap);
  }

  reserveSourceRequest(id: string, generation: number, now: number): boolean {
    return storeWatchSources.reserveSourceRequest(this.db, id, generation, now);
  }

  beginSourceDecision(id: string, eventId: string, kind: "consume" | "end", generation: number, now: number): SourceWatchDecisionIntent | null {
    return storeWatchSources.beginSourceDecision(this.db, id, eventId, kind, generation, now);
  }

  finishSourceDecision(intent: SourceWatchDecisionIntent, decision: SourceWatchDecision | null, error: string | null, now: number): SourceWatchEventRecord | null {
    return storeWatchSources.finishSourceDecision(this.db, intent, decision, error, now);
  }

  completeSourceEvent(id: string, generation: number, eventId: string, consumeState: SourceWatchJudgmentState, endState: SourceWatchJudgmentState, endSatisfied: boolean, now: number): boolean {
    return storeWatchSources.completeSourceEvent(this.db, id, generation, eventId, consumeState, endState, endSatisfied, now);
  }

  markSourceEventFailure(id: string, eventId: string, error: string, nextAttemptAt: number): boolean {
    return storeWatchSources.markSourceEventFailure(this.db, id, eventId, error, nextAttemptAt);
  }

  markSourceBudgetExhausted(id: string, generation: number, now: number): boolean {
    return storeWatchSources.markSourceBudgetExhausted(this.db, id, generation, now);
  }

  markSourceWakeTask(eventId: string, taskId: string, now: number): boolean {
    return storeWatchSources.markSourceWakeTask(this.db, eventId, taskId, now);
  }

  sourceWakeAllowed(eventId: string, now: number): boolean {
    return storeWatchSources.sourceWakeAllowed(this.db, eventId, now);
  }
  holdSourceWakeForBindingChange(eventId: string, taskId: string | null, now: number, force = false): boolean {
    return storeWatchSources.holdSourceWakeForBindingChange(this.db, eventId, taskId, now, force);
  }

  markSourceWakeDispatched(eventId: string, taskId: string, sessionId: string, now: number): boolean {
    return storeWatchSources.markSourceWakeDispatched(this.db, eventId, taskId, sessionId, now);
  }

  markSourceWakeFailed(eventId: string, reason: string, now: number): boolean {
    return storeWatchSources.markSourceWakeFailed(this.db, eventId, reason, now);
  }

  getSourceWakeByMessageId(botUid: string, target: ChatTarget, messageId: string): SourceWatchEventRecord | null {
    return storeWatchSources.getSourceWakeByMessageId(this.db, botUid, target, messageId);
  }

  recoverSourceWatch(id: string, now: number): SourceWatchRecord | null {
    return storeWatchSources.recoverSourceWatch(this.db, id, now);
  }

  getWatchMatchEvent(id: string): storeWatch.WatchMatchEvent | null {
    return storeWatch.getWatchMatchEvent(this.db, id);
  }

  getBotEventCursor(botUid: string): number {
    return getBotEventCursor(this.db, botUid);
  }

  /** Advances the Bot event cursor; a lower id never overwrites a higher one. */

  setBotEventCursor(botUid: string, eventId: number): void {
    setBotEventCursor(this.db, botUid, eventId);
  }

  getLoopBinding(botUid: string, groupId: string): LoopBinding | null {
    return getLoopBinding(this.db, botUid, groupId);
  }

  listLoopBindings(botUid: string): LoopBinding[] {
    return listLoopBindings(this.db, botUid);
  }

  bindLoopWorkspace(
    botUid: string,
    groupId: string,
    workspace: LoopWorkspace,
    tasks: readonly LoopTask[],
  ): { binding: LoopBinding; changed: boolean } {
    return bindLoopWorkspace(this.db, botUid, groupId, workspace, tasks);
  }

  commitLoopScan(binding: LoopBinding, tasks: readonly LoopTask[]): boolean {
    return commitLoopScan(this.db, binding, tasks);
  }

  listLoopInputs(botUid: string): LoopInput[] {
    return listLoopInputs(this.db, botUid);
  }

  getLoopInput(id: string): LoopInput | null {
    return getLoopInput(this.db, id);
  }

  prepareLoopInput(id: string): LoopInput | null {
    return prepareLoopInput(this.db, id);
  }

  isLoopInputObserved(input: LoopInput): boolean {
    return isLoopInputObserved(this.db, input);
  }


  claimLoopInputIntent(id: string, target: ChatTarget): boolean {
    return claimLoopInputIntent(this.db, id, target);
  }

  markLoopInputDelivered(id: string): void {
    markLoopInputDelivered(this.db, id);
  }

  markLoopInputPending(id: string): void {
    markLoopInputPending(this.db, id);
  }

  markLoopInputSuperseded(input: LoopInput, target: ChatTarget): boolean {
    return markLoopInputSuperseded(this.db, input, target);
  }

  markLoopInputUnknown(id: string): void {
    markLoopInputUnknown(this.db, id);
  }

  markLoopInputFault(id: string, notified: boolean): boolean {
    return markLoopInputFault(this.db, id, notified);
  }

  getLoopTaskRoute(key: LoopTaskKey): LoopTaskRoute | null {
    return getLoopTaskRoute(this.db, key);
  }

  getLoopTaskSummary(key: LoopTaskKey): (Pick<LoopTask, "title" | "status" | "identifier"> & { workspaceSlug: string | null }) | null {
    return readLoopTaskSummary(this.db, key);
  }

  bindLoopTask(key: LoopTaskKey, threadChannelId: string): LoopTaskRoute {
    const route = bindLoopTask(this.db, key, threadChannelId);
    clearLoopTaskRouteEnding(this.db, key);
    return route;
  }

  getLoopTaskRouteEnding(key: LoopTaskKey): LoopTaskRouteEnding | null {
    return getLoopTaskRouteEnding(this.db, key);
  }

  listLoopTaskRouteEndings(botUid: string): LoopTaskRouteEnding[] {
    return listLoopTaskRouteEndings(this.db, botUid);
  }

  markLoopThreadRoutesEnding(
    botUid: string,
    groupId: string,
    threadChannelId: string,
    reason: LoopTaskRouteEndingReason,
    state: LoopTaskRouteEndingState,
  ): number {
    return markLoopThreadRoutesEnding(
      this.db,
      botUid,
      groupId,
      threadChannelId,
      reason,
      state,
    );
  }

  clearPendingLoopThreadRoutesEnding(
    botUid: string,
    groupId: string,
    threadChannelId: string,
  ): number {
    return clearPendingLoopThreadRoutesEnding(this.db, botUid, groupId, threadChannelId);
  }

  clearLoopTaskRouteEnding(key: LoopTaskKey): void {
    clearLoopTaskRouteEnding(this.db, key);
  }

  listLoopThreadTasks(botUid: string, groupId: string, threadChannelId: string): LoopTaskRoute[] {
    return listLoopThreadTasks(this.db, botUid, groupId, threadChannelId);
  }

  getLoopThreadCreation(key: LoopTaskKey): LoopThreadCreation | null {
    return getLoopThreadCreation(this.db, key);
  }
  listLoopThreadCreationAttempts(key: LoopTaskKey): LoopThreadCreationAttempt[] {
    return listLoopThreadCreationAttempts(this.db, key);
  }

  getLoopThreadReconciliation(botUid: string, id: string): LoopThreadReconciliationRecord | null {
    return getLoopThreadReconciliation(this.db, botUid, id);
  }

  listLoopThreadReconciliations(key: LoopTaskKey): LoopThreadReconciliationRecord[] {
    return listLoopThreadReconciliations(this.db, key);
  }

  isLoopThreadReconciliationActive(key: LoopTaskKey): boolean {
    return isLoopThreadReconciliationActive(this.db, key);
  }

  isLoopThreadReconciliationActiveForThread(botUid: string, groupId: string, threadChannelId: string): boolean {
    return isLoopThreadReconciliationActiveForThread(this.db, botUid, groupId, threadChannelId);
  }

  createLoopThreadReconciliation(input: LoopThreadReconciliationInput): LoopThreadReconciliationRecord {
    return createLoopThreadReconciliation(this.db, input);
  }

  attachLoopThreadReconciliationQuestion(botUid: string, id: string, questionId: string): boolean {
    return attachLoopThreadReconciliationQuestion(this.db, botUid, id, questionId);
  }

  authorizeLoopThreadReconciliation(
    botUid: string,
    id: string,
    questionId: string,
  ): LoopThreadReconciliationRecord | null {
    return authorizeLoopThreadReconciliation(this.db, botUid, id, questionId);
  }

  claimLoopThreadReconciliation(
    botUid: string,
    id: string,
    questionId: string,
  ): LoopThreadReconciliationRecord | null {
    return claimLoopThreadReconciliation(this.db, botUid, id, questionId);
  }

  recordLoopThreadReconciliationCleanupId(botUid: string, id: string, cleanupId: string): boolean {
    return recordLoopThreadReconciliationCleanupId(this.db, botUid, id, cleanupId);
  }

  markLoopThreadReconciliationRemoteDeleteIntent(botUid: string, id: string): boolean {
    return markLoopThreadReconciliationRemoteDeleteIntent(this.db, botUid, id);
  }

  confirmLoopThreadReconciliationRemoteDeleted(botUid: string, id: string, cleanupId: string): boolean {
    return confirmLoopThreadReconciliationRemoteDeleted(this.db, botUid, id, cleanupId);
  }

  markLoopThreadReconciliationRemoteDeleteUnknown(botUid: string, id: string, error: string): boolean {
    return markLoopThreadReconciliationRemoteDeleteUnknown(this.db, botUid, id, error);
  }

  recordLoopThreadReconciliationCleanupState(
    botUid: string,
    id: string,
    state: LoopThreadReconciliationCleanupState,
    error: string | null = null,
  ): boolean {
    return recordLoopThreadReconciliationCleanupState(this.db, botUid, id, state, error);
  }

  recordLoopThreadReconciliationProcess(
    botUid: string,
    id: string,
    processKey: string,
    evidence: LoopThreadReconciliationProcessEvidence,
  ): boolean {
    return recordLoopThreadReconciliationProcess(this.db, botUid, id, processKey, evidence);
  }

  blockLoopThreadReconciliation(botUid: string, id: string, error: string): boolean {
    return blockLoopThreadReconciliation(this.db, botUid, id, error);
  }

  markLoopThreadReconciliationUnknown(botUid: string, id: string, error: string): boolean {
    return markLoopThreadReconciliationUnknown(this.db, botUid, id, error);
  }

  settleLoopThreadReconciliation(botUid: string, id: string): boolean {
    return settleLoopThreadReconciliation(this.db, botUid, id);
  }


  reserveLoopThreadCreation(key: LoopTaskKey, operationId: string): LoopThreadCreation {
    return reserveLoopThreadCreation(this.db, key, operationId);
  }

  recordLoopThreadAllocated(key: LoopTaskKey, operationId: string, threadChannelId: string): void {
    recordLoopThreadAllocated(this.db, key, operationId, threadChannelId);
  }

  completeLoopThreadCreation(key: LoopTaskKey, operationId: string): boolean {
    const complete = completeLoopThreadCreation(this.db, key, operationId);
    if (complete) clearLoopTaskRouteEnding(this.db, key);
    return complete;
  }

  markLoopThreadCreationUnknown(key: LoopTaskKey, operationId: string, error: string): void {
    markLoopThreadCreationUnknown(this.db, key, operationId, error);
  }
  releaseLoopThreadCreation(key: LoopTaskKey, operationId: string): boolean {
    return releaseLoopThreadCreation(this.db, key, operationId);
  }

  listLoopThreadCreations(botUid: string): LoopThreadCreation[] {
    return listLoopThreadCreations(this.db, botUid);
  }

  /**
   * Read-only local association lookup for the discovery host tool. Every clue is optional, but at
   * least one structured clue is required; an empty query returns no rows instead of enumerating
   * the bot's records. Results stay strictly scoped to `botUid`.
   */
  findDiscoveryAssociations(botUid: string, query: DiscoveryQuery): DiscoveryAssociation[] {
    return findDiscoveryAssociations(this.db, botUid, query);
  }
}

export async function openChannelStore(stateDir: string): Promise<ChannelStore> {
  return ChannelStore.open(`${stateDir}/channel.sqlite`);
}
