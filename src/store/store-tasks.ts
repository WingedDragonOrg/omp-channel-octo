/**
 * 任务与 inbound 认领：去重声明、命令声明与状态、任务状态迁移、重启通知。
 */

import { createHash, randomUUID } from "node:crypto";

import { Database } from "bun:sqlite";
import type { ChatTarget, WorkerProcess } from "../contracts.ts";
import type { CommandClaimState, GoalStoppedRecovery, GoalStopIntent, GoalTaskRequest, InboundClaim, StoppedTaskRecovery, TaskRecord, TaskRestartRecovery, TaskStopIntent } from "./store-records.ts";
import type {
  TaskSettlementEvidence,
  TaskSettlementHostCallReceiptRecord,
  TaskSettlementReceiptRecord,
  TaskSettlementReceiptSettledBy,
} from "./store-records.ts";
import { getGoalSession, getGoalTask, hasActiveGoalTask, insertGoalTask, revokedGoalTaskIds, stopGoalContinuation, stopGoalContinuationForTask, undispatchedGoalAcceptanceIds } from "./store-goals.ts";
import { allocateScheduleOrder, asNumber, asNullableString, asStopIntent, asString, query, run, targetValues, targetWhere, taskFromRow, transaction } from "./store-schema.ts";
import { cancelTaskQuestions } from "./store-questions.ts";
import { enqueueOutbox, listTaskSettlementOutputReceipts } from "./store-outbox.ts";

import { queueThreadTaskEvent } from "./store-thread-listen.ts";

/** Returns the persisted command state; task rows and unknown messages return null. */
export function getCommandClaimState(
  db: Database,
  botUid: string,
  target: ChatTarget,
  messageId: string,
): CommandClaimState | null {
  const row = query(db,
    `SELECT command_state FROM inbound
     WHERE bot_uid = ? AND ${targetWhere(target)} AND message_id = ? AND kind = 'command'`,
    [botUid, ...targetValues(target), messageId],
  )[0];
  if (!row) return null;
  const state = asString(row.command_state);
  return state === "pending" || state === "completed" || state === "failed" ? state : null;
}

export function acceptTask(
  db: Database,
  claim: InboundClaim,
  task: TaskRecord,
  goalRequest?: GoalTaskRequest,
  ingressJobId?: number,
): boolean {
  return transaction(db, () => acceptTaskInTransaction(db, claim, task, goalRequest, ingressJobId));
}
/** Guard and task/inbound insertion share one IMMEDIATE transaction, closing accept-vs-cancel races. */
export function acceptTaskIf(
  db: Database,
  claim: InboundClaim,
  task: TaskRecord,
  guard: () => boolean,
): boolean {
  return transaction(db, () => {
    if (!guard()) return false;
    return acceptTaskInTransaction(db, claim, task);
  });
}


/**
 * Domain-internal task acceptance for a caller that already owns the SQLite transaction. Keeping
 * the insertion primitive here preserves ordinary task semantics without changing transaction().
 */
export function acceptTaskInTransaction(
  db: Database,
  claim: InboundClaim,
  task: TaskRecord,
  goalRequest?: GoalTaskRequest,
  ingressJobId?: number,
): boolean {
  if (!db.inTransaction) throw new Error("task acceptance requires an active transaction");
  if (goalRequest && hasActiveGoalTask(db, task.botUid, task, task.sessionId)) return false;
  const existing = query(db,
    `SELECT 1 FROM inbound WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ?`,
    [claim.botUid, claim.target.channelType, claim.target.channelId, claim.messageId],
  )[0];
  if (existing) return false;
  const scheduleOrder = ingressJobId === undefined
    ? allocateScheduleOrder(db)
    : getIngressScheduleOrder(db, ingressJobId);
  if (scheduleOrder === null) return false;
  const now = Date.now();
  run(db,
    `INSERT INTO inbound(bot_uid, channel_type, channel_id, message_id, sender_id, text, supported, kind, task_id, accepted_at)
     VALUES(?, ?, ?, ?, ?, ?, ?, 'task', ?, ?)`,
    [
      claim.botUid,
      claim.target.channelType,
      claim.target.channelId,
      claim.messageId,
      claim.senderId,
      claim.text,
      claim.supported ? 1 : 0,
      task.id,
      now,
    ],
  );
  insertTask(db, task, now, scheduleOrder);
  if (goalRequest) insertGoalTask(db, task, goalRequest);
  return true;
}

function getIngressScheduleOrder(db: Database, ingressJobId: number): number | null {
  const row = query(
    db,
    `SELECT schedule_order FROM ingress_jobs
     WHERE id = ? AND state IN ('accepted', 'preparing', 'dispatch-intent')`,
    [ingressJobId],
  )[0];
  const order = asNumber(row?.schedule_order);
  return order > 0 ? order : null;
}

/** Suppress one task's completion relay without changing its thread's merge policy. */
export function suppressTaskRelay(db: Database, taskId: string): void {
  run(db, "UPDATE tasks SET relay_suppressed = 1 WHERE id = ?", [taskId]);
}

/**
 * Atomically converts an already-claimed builtin command into a durable task. Unlike releasing
 * and re-claiming the inbound row, this leaves no window where redelivery could repeat the effect.
 */
export function acceptCommitTask(
  db: Database,
  claim: InboundClaim,
  task: TaskRecord,
  ingressJobId?: number,
): boolean {
  const ingressHandoffFailed = Symbol("commit-ingress-handoff-failed");
  try {
    return transaction(db, () => {
      let scheduleOrder: number;
      if (ingressJobId !== undefined) {
        const ingress = query(db,
          "SELECT state, ack_ready, schedule_order FROM ingress_jobs WHERE id = ?",
          [ingressJobId],
        )[0];
        if (
          !ingress
          || (asString(ingress.state) !== "accepted" && asString(ingress.state) !== "dispatch-intent")
          || asNumber(ingress.ack_ready) !== 1
        ) return false;
        scheduleOrder = asNumber(ingress.schedule_order);
        if (scheduleOrder < 1) return false;
      } else {
        scheduleOrder = allocateScheduleOrder(db);
      }
      const now = Date.now();
      const converted = run(db,
        `UPDATE inbound
         SET sender_id = ?, text = ?, supported = ?, kind = 'task', task_id = ?, command_state = 'completed', accepted_at = ?
         WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ?
           AND kind = 'command' AND command_state = 'pending'`,
        [
          claim.senderId,
          claim.text,
          claim.supported ? 1 : 0,
          task.id,
          now,
          claim.botUid,
          claim.target.channelType,
          claim.target.channelId,
          claim.messageId,
        ],
      ).changes === 1;
      if (!converted) {
        if (ingressJobId !== undefined) throw ingressHandoffFailed;
        return false;
      }
      insertTask(db, task, now, scheduleOrder);
      if (ingressJobId !== undefined) {
        const handedOff = run(db,
          `UPDATE ingress_jobs
           SET state = 'handed-off', consumer_kind = 'task', consumer_id = ?, ack_ready = 1,
               payload_json = NULL, route_snapshot_json = NULL, prepared_text = NULL,
               spool_paths_json = '[]', operation_checkpoint_json = NULL, updated_at = ?
           WHERE id = ? AND ack_ready = 1 AND state IN ('accepted', 'dispatch-intent')`,
          [task.id, now, ingressJobId],
        ).changes === 1;
        if (!handedOff) throw ingressHandoffFailed;
      }
      return true;
    });
  } catch (error) {
    if (error === ingressHandoffFailed) return false;
    throw error;
  }
}

/** Recognizes builtin commits and native commits still owned by an automatic thread merge. */
export function isCommitTask(db: Database, taskId: string): boolean {
  return query(db,
    `SELECT 1 FROM tasks t
     JOIN inbound i ON i.bot_uid = t.bot_uid AND i.channel_type = t.channel_type
       AND i.channel_id = t.channel_id AND i.message_id = t.message_id
     WHERE t.id = ? AND i.task_id = t.id AND i.kind = 'task'
       AND (
         (t.text = '/commit' AND i.command_state = 'completed')
         OR EXISTS (
           SELECT 1 FROM host_merge_leases h
           WHERE h.auto_commit_task_id = t.id AND h.operation_kind = 'merge'
             AND h.auto_commit_state IN ('committing', 'result-known', 'merge-ready')
             AND h.stop_requested = 0 AND h.outcome_json IS NULL AND h.not_started_text IS NULL
         )
       )`,
    [taskId],
  )[0] !== undefined;
}

function isNativeUserCommitTask(db: Database, taskId: string): boolean {
  return query(db,
    `SELECT 1 FROM tasks t
     JOIN inbound i ON i.bot_uid = t.bot_uid AND i.channel_type = t.channel_type
       AND i.channel_id = t.channel_id AND i.message_id = t.message_id
     WHERE t.id = ? AND t.text = '/commit' AND i.task_id = t.id
       AND i.kind = 'task' AND i.command_state = 'completed'
       AND NOT EXISTS (
         SELECT 1 FROM host_merge_leases h
         WHERE h.auto_commit_task_id = t.id AND h.operation_kind = 'merge'
       )`,
    [taskId],
  )[0] !== undefined;
}

function validNativeCommitProcess(process: WorkerProcess): boolean {
  return Number.isSafeInteger(process.pid) && process.pid > 0
    && Number.isSafeInteger(process.pgid) && process.pgid > 0
    && process.identity.length > 0 && process.cwd.length > 0;
}

/** Records the exact prepared native process while its stdin execution gate is still closed. */
export function markNativeCommitGateClosed(
  db: Database,
  taskId: string,
  process: WorkerProcess,
): boolean {
  if (!validNativeCommitProcess(process)) return false;
  return transaction(db, () => {
    if (!isNativeUserCommitTask(db, taskId)) return false;
    return run(db,
      `UPDATE tasks SET native_commit_gate = 'closed', native_commit_pid = ?, native_commit_pgid = ?,
         native_commit_process_identity = ?, native_commit_process_cwd = ?
       WHERE id = ? AND state = 'started'
         AND (native_commit_gate IS NULL OR native_commit_gate = 'closed')
         AND EXISTS (
           SELECT 1 FROM worker_ledger w
           WHERE w.id = tasks.id AND w.bot_uid = tasks.bot_uid AND w.state = 'running'
             AND w.pid = ? AND w.pgid = ? AND w.identity = ? AND w.cwd = ?
         )`,
      [
        process.pid, process.pgid, process.identity, process.cwd, taskId,
        process.pid, process.pgid, process.identity, process.cwd,
      ],
    ).changes === 1;
  });
}

/** Persist the fail-closed boundary before the native CLI receives its execution-gate line. */
export function markNativeCommitGateOpen(
  db: Database,
  taskId: string,
  process: WorkerProcess,
): boolean {
  if (!validNativeCommitProcess(process)) return false;
  return transaction(db, () => {
    if (!isNativeUserCommitTask(db, taskId)) return false;
    return run(db,
      `UPDATE tasks SET native_commit_gate = 'open'
       WHERE id = ? AND state = 'started' AND native_commit_gate = 'closed'
         AND native_commit_pid = ? AND native_commit_pgid = ?
         AND native_commit_process_identity = ? AND native_commit_process_cwd = ?
         AND EXISTS (
           SELECT 1 FROM worker_ledger w
           WHERE w.id = tasks.id AND w.bot_uid = tasks.bot_uid AND w.state = 'running'
             AND w.pid = ? AND w.pgid = ? AND w.identity = ? AND w.cwd = ?
         )`,
      [
        taskId, process.pid, process.pgid, process.identity, process.cwd,
        process.pid, process.pgid, process.identity, process.cwd,
      ],
    ).changes === 1;
  });
}

/** Shared insertion for accepted tasks; relay suppression also honors the thread's merge intent. */
function insertTask(db: Database, task: TaskRecord, acceptedAt: number, scheduleOrder: number): void {
  const mergePending = task.channelType === 5 && asNumber(query(db,
    "SELECT merge_pending FROM thread_listens WHERE bot_uid = ? AND channel_id = ?",
    [task.botUid, task.channelId],
  )[0]?.merge_pending) !== 0;
  run(db,
    `INSERT INTO tasks(
       id, bot_uid, channel_type, channel_id, message_id, sender_id, text, session_id, cwd,
       state, accepted_at, schedule_order, message_seq, history_eligible, relay_suppressed
     )
     VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?)`,
    [
      task.id,
      task.botUid,
      task.channelType,
      task.channelId,
      task.messageId,
      task.senderId,
      task.text,
      task.sessionId,
      task.cwd,
      acceptedAt,
      scheduleOrder,
      task.messageSeq,
      task.historyEligible ? 1 : 0,
      task.relaySuppressed || mergePending ? 1 : 0,
    ],
  );
}

export function claimCommand(db: Database, claim: InboundClaim): boolean {
  return transaction(db, () => {
    const existing = query(db,
      `SELECT kind, command_state FROM inbound
       WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ?`,
      [claim.botUid, claim.target.channelType, claim.target.channelId, claim.messageId],
    )[0];
    if (existing) {
      if (existing.kind !== "command" || existing.command_state === "completed" || existing.command_state === "pending") {
        return false;
      }
      run(db,
        `UPDATE inbound SET command_state = 'pending'
         WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ?`,
        [claim.botUid, claim.target.channelType, claim.target.channelId, claim.messageId],
      );
      return true;
    }
    run(db,
      `INSERT INTO inbound(bot_uid, channel_type, channel_id, message_id, sender_id, text, supported, kind, command_state, accepted_at)
       VALUES(?, ?, ?, ?, ?, ?, ?, 'command', 'pending', ?)`,
      [
        claim.botUid,
        claim.target.channelType,
        claim.target.channelId,
        claim.messageId,
        claim.senderId,
        claim.text,
        claim.supported ? 1 : 0,
        Date.now(),
      ],
    );
    return true;
  });
}

export function completeCommand(db: Database, claim: InboundClaim): void {
  run(db,
    `UPDATE inbound SET command_state = 'completed'
     WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ? AND kind = 'command'`,
    [claim.botUid, claim.target.channelType, claim.target.channelId, claim.messageId],
  );
}

export function failCommand(db: Database, claim: InboundClaim): void {
  run(db,
    `UPDATE inbound SET command_state = 'failed'
     WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ? AND kind = 'command'`,
    [claim.botUid, claim.target.channelType, claim.target.channelId, claim.messageId],
  );
}

export function releaseClaim(db: Database, claim: InboundClaim): void {
  run(db,
    `DELETE FROM inbound
     WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ? AND kind = 'command'`,
    [claim.botUid, claim.target.channelType, claim.target.channelId, claim.messageId],
  );
}

/** Find only the durable task claimed by this exact message; recovery never guesses by latest task. */
export function getTaskByMessageId(
  db: Database,
  botUid: string,
  target: ChatTarget,
  messageId: string,
): TaskRecord | null {
  const row = query(db,
    `SELECT * FROM tasks
     WHERE bot_uid = ? AND ${targetWhere(target)} AND message_id = ?
     ORDER BY accepted_at DESC, rowid DESC LIMIT 1`,
    [botUid, ...targetValues(target), messageId],
  )[0];
  return row ? taskFromRow(row) : null;
}
export function getTask(db: Database, taskId: string): TaskRecord | null {
  const row = query(db, "SELECT * FROM tasks WHERE id = ?", [taskId])[0];
  return row ? taskFromRow(row) : null;
}

/** Persist the fail-closed schedule-creation fence once a task turn may contain mixed identities. */
export function markTaskScheduleIdentityMixed(db: Database, taskId: string): boolean {
  return transaction(db, () => {
    if (run(
      db,
      "UPDATE tasks SET schedule_create_identity_mixed = 1 WHERE id = ? AND schedule_create_identity_mixed = 0",
      [taskId],
    ).changes === 1) return true;
    return asNumber(query(
      db,
      "SELECT schedule_create_identity_mixed FROM tasks WHERE id = ?",
      [taskId],
    )[0]?.schedule_create_identity_mixed) === 1;
  });
}

/** A confirmed native ratchet prompt enabled its prelude in this exact chat session. */
export function hasRatchetSession(db: Database, botUid: string, target: ChatTarget, sessionId: string): boolean {
  return query(db,
    `SELECT text FROM tasks WHERE bot_uid = ? AND ${targetWhere(target)} AND session_id = ? AND prompt_accepted = 1 AND message_id NOT LIKE 'dispatch:tan:%' AND text LIKE '%/ratchet%'`,
    [botUid, ...targetValues(target), sessionId],
  ).some(row => /^\/ratchet(?:\s|$)/u.test(asString(row.text).trimStart()));
}
export function getTaskScheduleOrder(db: Database, taskId: string): number | null {
  const row = query(db, "SELECT schedule_order FROM tasks WHERE id = ?", [taskId])[0];
  const order = asNumber(row?.schedule_order);
  return order > 0 ? order : null;
}

export function getLatestTask(db: Database, botUid: string, target: ChatTarget): TaskRecord | null {
  const row = query(db,
    `SELECT * FROM tasks WHERE bot_uid = ? AND ${targetWhere(target)} ORDER BY accepted_at DESC, rowid DESC LIMIT 1`,
    [botUid, ...targetValues(target)],
  )[0];
  return row ? taskFromRow(row) : null;
}

export function getActiveTask(db: Database, botUid: string, target: ChatTarget): TaskRecord | null {
  const row = query(db,
    `SELECT * FROM tasks WHERE bot_uid = ? AND ${targetWhere(target)} AND state IN ('queued', 'started')
     ORDER BY accepted_at ASC, rowid ASC LIMIT 1`,
    [botUid, ...targetValues(target)],
  )[0];
  return row ? taskFromRow(row) : null;
}

export function countQueuedTasks(db: Database, botUid: string, target: ChatTarget): number {
  const row = query(db,
    `SELECT COUNT(*) AS count FROM tasks WHERE bot_uid = ? AND ${targetWhere(target)} AND state = 'queued'`,
    [botUid, ...targetValues(target)],
  )[0];
  return asNumber(row?.count);
}

export function listQueuedTasks(db: Database): TaskRecord[] {
  return query(db,
    "SELECT * FROM tasks WHERE state = 'queued' ORDER BY accepted_at ASC, rowid ASC",
  ).map((row) => taskFromRow(row));
}

export function markStarted(db: Database, taskId: string): boolean {
  return run(db,
    "UPDATE tasks SET state = 'started', started_at = ? WHERE id = ? AND state = 'queued'",
    [Date.now(), taskId],
  ).changes === 1;
}

/**
 * Latest finalized assistant body for this task, persisted on the task itself so a resumed
 * turn without new assistant text still reports the last real output. `null` means never
 * recorded; an empty string means the last finalized assistant frame was empty.
 */
export function getTaskFinalResultText(db: Database, taskId: string): string | null {
  const row = query(db, "SELECT final_result_text FROM tasks WHERE id = ?", [taskId])[0];
  return row ? asNullableString(row.final_result_text) : null;
}

/** Writes only for a live relay candidate; settled or suppressed tasks keep their previous value. */
export function setTaskFinalResultText(db: Database, taskId: string, text: string | null): void {
  run(db,
    `UPDATE tasks SET final_result_text = ?
     WHERE id = ? AND state IN ('queued', 'started')
       AND channel_type = 5 AND relay_suppressed = 0
       AND (
         message_id LIKE 'dispatch:%'
         OR message_id LIKE 'loop:%'
         OR EXISTS (
           SELECT 1
           FROM source_watch_events AS e
           JOIN source_watches AS w ON w.id = e.watch_id AND w.bot_uid = tasks.bot_uid
           WHERE e.wake_task_id = tasks.id
             AND tasks.message_id = 'watch:event:' || w.id || ':' || e.id
             AND e.wake_status = 'dispatched'
             AND json_extract(w.spec_json, '$.purpose') = 'pr-review'
             AND json_extract(w.spec_json, '$.mode') = 'auto'
             AND tasks.prompt_started = 1
         )
       )`,
    [text, taskId],
  );
}

export function markCompleted(
  db: Database,
  taskId: string,
  resultText: string | null,
  settledBy?: TaskSettlementReceiptSettledBy,
): void {
  transaction(db, () => {
    const completed = run(db,
      "UPDATE tasks SET state = 'completed', finished_at = ?, result_text = ?, error_text = NULL, stop_intent = NULL WHERE id = ?",
      [Date.now(), resultText, taskId],
    ).changes === 1;
    if (completed) {
      clearTaskSettlementReceipt(db, taskId);
      if (settledBy !== undefined) writeTaskSettlementReceiptDraft(db, taskId, "completed", settledBy);
      queueThreadTaskEvent(db, taskId);
      cancelTaskQuestions(db, taskId, "ended");
    }
  });
}

export function markFailed(
  db: Database,
  taskId: string,
  errorText: string,
  settledBy?: TaskSettlementReceiptSettledBy,
): void {
  transaction(db, () => {
    const failed = run(db,
      "UPDATE tasks SET state = 'failed', finished_at = ?, error_text = ?, result_text = NULL, stop_intent = NULL WHERE id = ?",
      [Date.now(), errorText, taskId],
    ).changes === 1;
    if (failed) {
      clearTaskSettlementReceipt(db, taskId);
      if (settledBy !== undefined) writeTaskSettlementReceiptDraft(db, taskId, "failed", settledBy);
      queueThreadTaskEvent(db, taskId);
      cancelTaskQuestions(db, taskId, "ended");
    }
  });
}

export function markTaskHostCallTrackingStarted(db: Database, taskId: string): number {
  return transaction(db, () => {
    const row = query(db,
      "SELECT state, host_call_tracking_started_at FROM tasks WHERE id = ?",
      [taskId],
    )[0];
    if (row === undefined || asString(row.state) !== "started") {
      throw new Error(`task ${taskId} is not started; host call tracking must precede worker execution`);
    }
    if (typeof row.host_call_tracking_started_at === "number") return row.host_call_tracking_started_at;
    const startedAt = Date.now();
    const marked = run(db,
      "UPDATE tasks SET host_call_tracking_started_at = ? WHERE id = ? AND state = 'started' AND host_call_tracking_started_at IS NULL",
      [startedAt, taskId],
    ).changes === 1;
    if (!marked) throw new Error(`task ${taskId} host call tracking marker changed concurrently`);
    return startedAt;
  });
}

export function beginTaskHostToolCall(
  db: Database,
  taskId: string,
  input: {
    readonly runtimeCallId: string;
    readonly runtimeId: string | null;
    readonly runId: string | null;
    readonly dispatchId: string | null;
    readonly toolCallId: string | null;
    readonly toolName: string;
  },
): "execute" | "pending" | "settled" {
  if (input.runtimeCallId.trim().length === 0 || input.toolName.trim().length === 0
    || input.runtimeId === null || input.runtimeId.trim().length === 0
    || input.runId === null || input.runId.trim().length === 0
    || input.dispatchId === null || input.dispatchId.trim().length === 0
    || (input.toolCallId !== null && input.toolCallId.trim().length === 0)) {
    throw new Error("runtime host call identity is incomplete");
  }
  return transaction(db, () => {
    const task = query(db,
      "SELECT state, host_call_tracking_started_at FROM tasks WHERE id = ?",
      [taskId],
    )[0];
    const alreadyRecorded = query(db,
      "SELECT runtime_call_id FROM task_host_tool_calls WHERE task_id = ? AND runtime_call_id = ?",
      [taskId, input.runtimeCallId],
    )[0] !== undefined;
    if (task === undefined || typeof task.host_call_tracking_started_at !== "number"
      || (asString(task.state) !== "started" && !alreadyRecorded)) {
      throw new Error(`task ${taskId} has no active host call tracking ledger`);
    }
    const inserted = run(db,
      `INSERT INTO task_host_tool_calls(
         task_id, runtime_call_id, runtime_id, run_id, dispatch_id, tool_call_id,
         tool_name, state, result_hash, started_at, settled_at
       ) VALUES(?, ?, ?, ?, ?, ?, ?, 'pending', NULL, ?, NULL)
       ON CONFLICT(task_id, runtime_call_id) DO NOTHING`,
      [
        taskId,
        input.runtimeCallId,
        input.runtimeId,
        input.runId,
        input.dispatchId,
        input.toolCallId,
        input.toolName,
        Date.now(),
      ],
    ).changes === 1;
    const persisted = query(db,
      `SELECT runtime_id, run_id, dispatch_id, tool_call_id, tool_name, state
       FROM task_host_tool_calls WHERE task_id = ? AND runtime_call_id = ?`,
      [taskId, input.runtimeCallId],
    )[0];
    const persistedState = asString(persisted?.state);
    if (persisted === undefined
      || asNullableString(persisted.runtime_id) !== input.runtimeId
      || asNullableString(persisted.run_id) !== input.runId
      || asNullableString(persisted.dispatch_id) !== input.dispatchId
      || asNullableString(persisted.tool_call_id) !== input.toolCallId
      || asString(persisted.tool_name) !== input.toolName
      || (persistedState !== "pending" && persistedState !== "returned" && persistedState !== "rejected")) {
      throw new Error(`runtime host call ${input.runtimeCallId} was replayed with a different identity`);
    }
    return inserted ? "execute" : persistedState === "pending" ? "pending" : "settled";
  });
}

export function settleTaskHostToolCall(
  db: Database,
  taskId: string,
  input: {
    readonly runtimeCallId: string;
    readonly runtimeId: string | null;
    readonly runId: string | null;
    readonly dispatchId: string | null;
    readonly toolCallId: string | null;
    readonly toolName: string;
    readonly state: "returned" | "rejected";
    readonly resultHash: string;
  },
): boolean {
  if (!/^[0-9a-f]{64}$/u.test(input.resultHash)) return false;
  return transaction(db, () => {
    const row = query(db,
      `SELECT runtime_id, run_id, dispatch_id, tool_call_id, tool_name,
              state, result_hash, settled_at
       FROM task_host_tool_calls WHERE task_id = ? AND runtime_call_id = ?`,
      [taskId, input.runtimeCallId],
    )[0];
    if (row === undefined
      || asNullableString(row.runtime_id) !== input.runtimeId
      || asNullableString(row.run_id) !== input.runId
      || asNullableString(row.dispatch_id) !== input.dispatchId
      || asNullableString(row.tool_call_id) !== input.toolCallId
      || asString(row.tool_name) !== input.toolName) return false;
    if (asString(row.state) === input.state) {
      return asNullableString(row.result_hash) === input.resultHash && typeof row.settled_at === "number";
    }
    if (asString(row.state) !== "pending") return false;
    return run(db,
      `UPDATE task_host_tool_calls SET state = ?, result_hash = ?, settled_at = ?
       WHERE task_id = ? AND runtime_call_id = ? AND state = 'pending'`,
      [input.state, input.resultHash, Date.now(), taskId, input.runtimeCallId],
    ).changes === 1;
  });
}

export function getTaskSettlementEvidence(db: Database, taskId: string): TaskSettlementEvidence {
  const task = query(db,
    "SELECT host_call_tracking_started_at FROM tasks WHERE id = ?",
    [taskId],
  )[0];
  const hostCalls: TaskSettlementHostCallReceiptRecord[] = query(db,
    `SELECT runtime_call_id, runtime_id, run_id, dispatch_id, tool_call_id, tool_name,
            state, result_hash, settled_at
     FROM task_host_tool_calls WHERE task_id = ? ORDER BY started_at ASC, runtime_call_id ASC`,
    [taskId],
  ).map((row) => {
    const state = asString(row.state);
    if (state !== "pending" && state !== "returned" && state !== "rejected") {
      throw new Error("runtime host call settlement state is invalid");
    }
    return {
      runtimeCallId: asNullableString(row.runtime_call_id),
      runtimeId: asNullableString(row.runtime_id),
      runId: asNullableString(row.run_id),
      dispatchId: asNullableString(row.dispatch_id),
      toolCallId: asNullableString(row.tool_call_id),
      toolName: asString(row.tool_name),
      state,
      resultHash: asNullableString(row.result_hash),
      settledAt: typeof row.settled_at === "number" ? row.settled_at : null,
    };
  });
  return {
    outputs: listTaskSettlementOutputReceipts(db, taskId),
    hostCallTrackingStartedAt: typeof task?.host_call_tracking_started_at === "number"
      ? task.host_call_tracking_started_at
      : null,
    hostCalls,
  };
}

function settlementEvidenceIsComplete(evidence: TaskSettlementEvidence): boolean {
  return evidence.hostCallTrackingStartedAt !== null
    && evidence.outputs.every(output => output.streamMessageId === null || output.streamFinal === true)
    && evidence.hostCalls.every(call =>
      call.runtimeCallId !== null
      && call.runtimeId !== null
      && call.runId !== null
      && call.dispatchId !== null
      && call.state !== "pending"
      && call.resultHash !== null
      && call.settledAt !== null);
}

function settlementEvidenceMatches(receipt: TaskSettlementReceiptRecord, current: TaskSettlementEvidence): boolean {
  if (receipt.hostCallTrackingStartedAt !== current.hostCallTrackingStartedAt
    || receipt.outputs.length !== current.outputs.length
    || receipt.hostCalls.length !== current.hostCalls.length) return false;
  for (let index = 0; index < receipt.outputs.length; index += 1) {
    const expected = receipt.outputs[index]!;
    const actual = current.outputs[index]!;
    if (expected.outboxId !== actual.outboxId
      || expected.kind !== actual.kind
      || expected.payloadHash !== actual.payloadHash
      || expected.committedAt !== actual.committedAt
      || expected.streamMessageId !== actual.streamMessageId
      || expected.segmentIndex !== actual.segmentIndex
      || expected.desiredVersion !== actual.desiredVersion
      || expected.streamFinal !== actual.streamFinal) return false;
  }
  for (let index = 0; index < receipt.hostCalls.length; index += 1) {
    const expected = receipt.hostCalls[index]!;
    const actual = current.hostCalls[index]!;
    if (expected.runtimeCallId !== actual.runtimeCallId
      || expected.runtimeId !== actual.runtimeId
      || expected.runId !== actual.runId
      || expected.dispatchId !== actual.dispatchId
      || expected.toolCallId !== actual.toolCallId
      || expected.toolName !== actual.toolName
      || expected.state !== actual.state
      || expected.resultHash !== actual.resultHash
      || expected.settledAt !== actual.settledAt) return false;
  }
  return true;
}

function writeTaskSettlementReceiptDraft(
  db: Database,
  taskId: string,
  terminalState: TaskSettlementReceiptRecord["terminalState"],
  settledBy: TaskSettlementReceiptSettledBy,
): void {
  const resultHash = taskSettlementResultHash(db, taskId, terminalState);
  if (resultHash === null) return;
  const receipt: TaskSettlementReceiptRecord = {
    taskId,
    terminalState,
    resultHash,
    settledBy,
    runs: [],
    ...getTaskSettlementEvidence(db, taskId),
  };
  run(db,
    `UPDATE tasks SET settlement_receipt_json = ?, settlement_receipt_released_at = NULL
     WHERE id = ? AND state = ?`,
    [JSON.stringify(receipt), taskId, terminalState],
  );
}

function clearTaskSettlementReceipt(db: Database, taskId: string): void {
  run(db,
    "UPDATE tasks SET settlement_receipt_json = NULL, settlement_receipt_released_at = NULL WHERE id = ?",
    [taskId],
  );
}

export function taskSettlementResultHash(db: Database, taskId: string, terminalState: TaskSettlementReceiptRecord["terminalState"]): string | null {
  const row = query(db,
    `SELECT state, result_text, error_text, final_result_text FROM tasks WHERE id = ?`,
    [taskId],
  )[0];
  if (row === undefined || asString(row.state) !== terminalState) return null;
  return taskSettlementResultHashFromRow(row, terminalState, taskId);
}

function taskSettlementResultHashFromRow(
  row: Record<string, unknown>,
  terminalState: TaskSettlementReceiptRecord["terminalState"],
  taskId: string,
): string | null {
  const result = terminalState === "completed"
    ? asNullableString(row.result_text) ?? asNullableString(row.final_result_text)
    : asNullableString(row.error_text);
  return result === null
    ? createHash("sha256").update(JSON.stringify(["task-terminal-result-absent-v1", taskId, terminalState])).digest("hex")
    : createHash("sha256").update(result).digest("hex");
}

function isTaskSettlementReceiptRun(
  value: unknown,
): value is TaskSettlementReceiptRecord["runs"][number] {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const runEvidence = value as {
    runtimeId?: unknown;
    runId?: unknown;
    stage?: unknown;
    process?: unknown;
    dispatches?: unknown;
  };
  if (typeof runEvidence.runtimeId !== "string" || runEvidence.runtimeId.length === 0
    || typeof runEvidence.runId !== "string" || runEvidence.runId.length === 0
    || (runEvidence.stage !== "exited-confirmed" && runEvidence.stage !== "not-spawned")
    || !Array.isArray(runEvidence.dispatches)) return false;
  if (runEvidence.stage === "not-spawned") {
    if (runEvidence.process !== null || runEvidence.dispatches.length > 0) return false;
  } else {
    const process = runEvidence.process;
    if (typeof process !== "object" || process === null || Array.isArray(process)) return false;
    const processIdentity = process as { pid?: unknown; pgid?: unknown; identity?: unknown };
    if (typeof processIdentity.pid !== "number" || !Number.isSafeInteger(processIdentity.pid)
      || processIdentity.pid <= 0
      || typeof processIdentity.pgid !== "number" || !Number.isSafeInteger(processIdentity.pgid)
      || processIdentity.pgid <= 0
      || typeof processIdentity.identity !== "string" || processIdentity.identity.length === 0) return false;
  }
  return runEvidence.dispatches.every((dispatch: unknown) => {
    if (typeof dispatch !== "object" || dispatch === null || Array.isArray(dispatch)) return false;
    const dispatchSnapshot = dispatch as { dispatchId?: unknown; state?: unknown };
    return typeof dispatchSnapshot.dispatchId === "string" && dispatchSnapshot.dispatchId.length > 0
      && (dispatchSnapshot.state === "completed" || dispatchSnapshot.state === "failed"
        || dispatchSnapshot.state === "unknown");
  });
}

function isTaskSettlementOutputReceipt(value: unknown): value is TaskSettlementEvidence["outputs"][number] {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const output = value as {
    outboxId?: unknown;
    kind?: unknown;
    payloadHash?: unknown;
    deliveryState?: unknown;
    committedAt?: unknown;
    streamMessageId?: unknown;
    segmentIndex?: unknown;
    desiredVersion?: unknown;
    ackedVersion?: unknown;
    streamFinal?: unknown;
  };
  return typeof output.outboxId === "string" && output.outboxId.length > 0
    && (output.kind === "text" || output.kind === "file")
    && typeof output.payloadHash === "string" && /^[0-9a-f]{64}$/u.test(output.payloadHash)
    && (output.deliveryState === "pending" || output.deliveryState === "unknown"
      || output.deliveryState === "sent" || output.deliveryState === "dead")
    && typeof output.committedAt === "number" && Number.isSafeInteger(output.committedAt) && output.committedAt > 0
    && (output.streamMessageId === null || (typeof output.streamMessageId === "string" && output.streamMessageId.length > 0))
    && typeof output.segmentIndex === "number" && Number.isSafeInteger(output.segmentIndex) && output.segmentIndex >= 0
    && typeof output.desiredVersion === "number" && Number.isSafeInteger(output.desiredVersion) && output.desiredVersion >= 0
    && typeof output.ackedVersion === "number" && Number.isSafeInteger(output.ackedVersion) && output.ackedVersion >= 0
    && (output.streamFinal === null || typeof output.streamFinal === "boolean")
    && (output.streamMessageId === null ? output.streamFinal === null : typeof output.streamFinal === "boolean");
}

function isTaskSettlementHostCallReceipt(value: unknown): value is TaskSettlementHostCallReceiptRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const call = value as {
    runtimeCallId?: unknown;
    runtimeId?: unknown;
    runId?: unknown;
    dispatchId?: unknown;
    toolCallId?: unknown;
    toolName?: unknown;
    state?: unknown;
    resultHash?: unknown;
    settledAt?: unknown;
  };
  const optionalId = (id: unknown): boolean => id === null || (typeof id === "string" && id.length > 0);
  const stateValid = call.state === "pending"
    ? call.resultHash === null && call.settledAt === null
    : (call.state === "returned" || call.state === "rejected")
      && typeof call.resultHash === "string" && /^[0-9a-f]{64}$/u.test(call.resultHash)
      && typeof call.settledAt === "number" && Number.isSafeInteger(call.settledAt) && call.settledAt > 0;
  return optionalId(call.runtimeCallId)
    && optionalId(call.runtimeId)
    && optionalId(call.runId)
    && optionalId(call.dispatchId)
    && optionalId(call.toolCallId)
    && typeof call.toolName === "string" && call.toolName.length > 0
    && stateValid;
}

function isTaskSettlementReceipt(value: unknown): value is TaskSettlementReceiptRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const candidate = value as {
    taskId?: unknown;
    terminalState?: unknown;
    resultHash?: unknown;
    settledBy?: unknown;
    runs?: unknown;
    outputs?: unknown;
    hostCallTrackingStartedAt?: unknown;
    hostCalls?: unknown;
  };
  if (typeof candidate.taskId !== "string" || candidate.taskId.length === 0
    || (candidate.terminalState !== "completed" && candidate.terminalState !== "failed"
      && candidate.terminalState !== "cancelled" && candidate.terminalState !== "interrupted")
    || typeof candidate.resultHash !== "string" || !/^[0-9a-f]{64}$/u.test(candidate.resultHash)
    || !Array.isArray(candidate.runs) || !candidate.runs.every(runEvidence => isTaskSettlementReceiptRun(runEvidence))
    || !Array.isArray(candidate.outputs) || !candidate.outputs.every(output => isTaskSettlementOutputReceipt(output))
    || (candidate.hostCallTrackingStartedAt !== null
      && (typeof candidate.hostCallTrackingStartedAt !== "number"
        || !Number.isSafeInteger(candidate.hostCallTrackingStartedAt)
        || candidate.hostCallTrackingStartedAt <= 0))
    || !Array.isArray(candidate.hostCalls) || !candidate.hostCalls.every(call => isTaskSettlementHostCallReceipt(call))) {
    return false;
  }
  const runs = candidate.runs as TaskSettlementReceiptRecord["runs"];
  if (candidate.settledBy === null) {
    return runs.every(runEvidence => runEvidence.dispatches.length === 0);
  }
  if (typeof candidate.settledBy !== "object" || Array.isArray(candidate.settledBy)) return false;
  const settledBy = candidate.settledBy as { runtimeId?: unknown; runId?: unknown; dispatchId?: unknown };
  return typeof settledBy.runtimeId === "string" && settledBy.runtimeId.length > 0
    && typeof settledBy.runId === "string" && settledBy.runId.length > 0
    && typeof settledBy.dispatchId === "string" && settledBy.dispatchId.length > 0;
}

function parseTaskSettlementReceipt(value: string): TaskSettlementReceiptRecord | null {
  try {
    const parsed: unknown = JSON.parse(value);
    return isTaskSettlementReceipt(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function hasSettledByRun(receipt: TaskSettlementReceiptRecord): boolean {
  const settledBy = receipt.settledBy;
  if (settledBy === null) {
    return receipt.runs.every(runEvidence => runEvidence.dispatches.length === 0);
  }
  return receipt.runs.some(runEvidence =>
    runEvidence.runtimeId === settledBy.runtimeId
    && runEvidence.runId === settledBy.runId
    && runEvidence.stage === "exited-confirmed"
    && runEvidence.dispatches.some(dispatch =>
      dispatch.dispatchId === settledBy.dispatchId
      && (dispatch.state === "completed"
        || (receipt.terminalState !== "completed" && dispatch.state === "failed"))));
}
export function listTaskSettlementReceipts(db: Database, botUid: string): TaskSettlementReceiptRecord[] {
  const receipts: TaskSettlementReceiptRecord[] = [];
  for (const row of query(db,
    `SELECT id, state, result_text, error_text, final_result_text, settlement_receipt_json
     FROM tasks
     WHERE bot_uid = ? AND settlement_receipt_json IS NOT NULL
       AND settlement_receipt_released_at IS NULL`,
    [botUid],
  )) {
    const receipt = parseTaskSettlementReceipt(asString(row.settlement_receipt_json));
    if (receipt === null
      || receipt.taskId !== asString(row.id)
      || receipt.terminalState !== asString(row.state)
      || taskSettlementResultHashFromRow(row, receipt.terminalState, receipt.taskId) !== receipt.resultHash) continue;
    receipts.push(receipt);
  }
  return receipts;
}
export function getTaskSettlementReceipt(
  db: Database,
  botUid: string,
  taskId: string,
): TaskSettlementReceiptRecord | null {
  const row = query(db,
    `SELECT id, state, result_text, error_text, final_result_text, settlement_receipt_json
     FROM tasks
     WHERE bot_uid = ? AND id = ? AND settlement_receipt_json IS NOT NULL`,
    [botUid, taskId],
  )[0];
  if (row === undefined) return null;
  const receipt = parseTaskSettlementReceipt(asString(row.settlement_receipt_json));
  if (receipt === null
    || receipt.taskId !== asString(row.id)
    || receipt.terminalState !== asString(row.state)
    || taskSettlementResultHashFromRow(row, receipt.terminalState, receipt.taskId) !== receipt.resultHash) return null;
  return receipt;
}

export function saveTaskSettlementReceipt(db: Database, receipt: TaskSettlementReceiptRecord): boolean {
  return transaction(db, () => {
    if (!isTaskSettlementReceipt(receipt) || !hasSettledByRun(receipt)
      || !settlementEvidenceIsComplete(receipt)) return false;
    const row = query(db,
      `SELECT bot_uid, state, result_text, error_text, final_result_text
       FROM tasks WHERE id = ?`,
      [receipt.taskId],
    )[0];
    if (row === undefined || asString(row.state) !== receipt.terminalState
      || taskSettlementResultHashFromRow(row, receipt.terminalState, receipt.taskId) !== receipt.resultHash
      || !settlementEvidenceMatches(receipt, getTaskSettlementEvidence(db, receipt.taskId))) return false;
    return run(db,
      `UPDATE tasks SET settlement_receipt_json = ?, settlement_receipt_released_at = NULL
       WHERE id = ? AND bot_uid = ? AND state = ?`,
      [JSON.stringify(receipt), receipt.taskId, asString(row.bot_uid), receipt.terminalState],
    ).changes === 1;
  });
}

export function markTaskSettlementReceiptReleased(
  db: Database,
  taskId: string,
  resultHash: string,
): boolean {
  return transaction(db, () => {
    const row = query(db,
      `SELECT state, result_text, error_text, final_result_text,
              settlement_receipt_json, settlement_receipt_released_at
       FROM tasks WHERE id = ?`,
      [taskId],
    )[0];
    if (row === undefined || row.settlement_receipt_released_at !== null) return false;
    const receiptText = asNullableString(row.settlement_receipt_json);
    if (receiptText === null) return false;
    const receipt = parseTaskSettlementReceipt(receiptText);
    if (receipt === null
      || receipt.resultHash !== resultHash
      || asString(row.state) !== receipt.terminalState
      || taskSettlementResultHashFromRow(row, receipt.terminalState, taskId) !== receipt.resultHash
      || !hasSettledByRun(receipt)
      || !settlementEvidenceIsComplete(receipt)
      || !settlementEvidenceMatches(receipt, getTaskSettlementEvidence(db, taskId))) return false;
    return run(db,
      `UPDATE tasks SET settlement_receipt_released_at = ?
       WHERE id = ? AND settlement_receipt_json = ? AND settlement_receipt_released_at IS NULL`,
      [Date.now(), taskId, receiptText],
    ).changes === 1;
  });
}

/** Settle a startup failure only when the runtime proves no prompt or worker was accepted. */
export function settleUndispatchedStartupFailure(
  db: Database,
  botUid: string,
  taskId: string,
  cwd: string,
  errorText: string,
  notice: string,
): boolean {
  return transaction(db, () => {
    const row = query(db,
      `SELECT * FROM tasks WHERE id = ? AND bot_uid = ? AND cwd = ?
       AND state IN ('queued', 'started') AND prompt_started = 0 AND prompt_accepted = 0
       AND stop_intent IS NULL AND NOT EXISTS (SELECT 1 FROM goal_tasks WHERE task_id = tasks.id)
       AND NOT EXISTS (SELECT 1 FROM worker_ledger WHERE id = tasks.id AND state != 'stopped')`,
      [taskId, botUid, cwd],
    )[0];
    if (row === undefined) return false;
    const task = taskFromRow(row);
    run(db,
      "UPDATE tasks SET state = 'failed', finished_at = ?, error_text = ?, result_text = NULL WHERE id = ?",
      [Date.now(), errorText, taskId],
    );
    queueThreadTaskEvent(db, taskId);
    cancelTaskQuestions(db, taskId, "ended");
    enqueueOutbox(db, {
      id: randomUUID(),
      botUid,
      channelId: task.channelId,
      channelType: task.channelType,
      taskId,
      kind: "text",
      text: notice,
      path: null,
      fileKind: null,
      clientMsgNo: randomUUID(),
    });
    return true;
  });
}

/** Return an accepted cold recovery to FIFO while an upgradeable runtime is unavailable. */
export function deferRuntimeRecovery(db: Database, taskId: string): boolean {
  return run(db,
    "UPDATE tasks SET state = 'queued' WHERE id = ? AND state = 'started' AND stop_intent IS NULL",
    [taskId],
  ).changes === 1;
}


export function markCancelled(
  db: Database,
  taskId: string,
  errorText = "cancelled",
  settledBy?: TaskSettlementReceiptSettledBy,
): void {
  transaction(db, () => {
    const cancelled = run(db,
      "UPDATE tasks SET state = 'cancelled', finished_at = ?, error_text = ?, stop_intent = NULL WHERE id = ? AND state IN ('queued', 'started')",
      [Date.now(), errorText, taskId],
    ).changes === 1;
    // 用户取消是终态：待答提问与任务终态同事务关闭，迟到的回答不再唤醒新回合。
    if (cancelled) {
      clearTaskSettlementReceipt(db, taskId);
      if (settledBy !== undefined) writeTaskSettlementReceiptDraft(db, taskId, "cancelled", settledBy);
      queueThreadTaskEvent(db, taskId);
      cancelTaskQuestions(db, taskId, "cancelled");
      stopGoalContinuationForTask(db, taskId, "cancel");
    }
  });
}

/**
 * 停下这一回合。持久停止意图决定遗留提问是否失效；`cancel` 落为 cancelled，`interrupt` 落为
 * interrupted，`question_timeout` 与无意图的中断路径保持提问可答。
 */
export function markInterrupted(
  db: Database,
  taskId: string,
  errorText: string,
  settledBy?: TaskSettlementReceiptSettledBy,
): void {
  transaction(db, () => {
    const intent = asStopIntent(query(db, "SELECT stop_intent FROM tasks WHERE id = ?", [taskId])[0]?.stop_intent);
    const state = intent === "cancel" ? "cancelled" : "interrupted";
    const interrupted = run(db,
      "UPDATE tasks SET state = ?, finished_at = ?, error_text = ?, stop_intent = NULL WHERE id = ? AND state IN ('queued', 'started')",
      [state, Date.now(), errorText, taskId],
    ).changes === 1;
    if (interrupted) {
      clearTaskSettlementReceipt(db, taskId);
      if (settledBy !== undefined) writeTaskSettlementReceiptDraft(db, taskId, state, settledBy);
      if (intent === "cancel") {
        queueThreadTaskEvent(db, taskId);
        cancelTaskQuestions(db, taskId, "cancelled");
      } else if (intent === "interrupt") {
        queueThreadTaskEvent(db, taskId);
        cancelTaskQuestions(db, taskId, "interrupted");
      } else {
        queueThreadTaskEvent(db, taskId);
      }
    }
  });
}

/**
 * 用户已确认的停止意图，先落库再动手：进程被 SIGKILL 时，这一列是「这一回合是被叫停的」唯一证据，
 * 重启恢复据此落终态而不是自动执行或续接。只写仍在途（queued/started）的行——行已终态说明无需再
 * 叫停，静默 no-op 返回 false（命令处理器与 settle 之间存在竞态）；重复写是允许的（再次 /interrupt
 * 重新武装）。
 *
 * `interrupt` 的意图与「关闭本任务待答提问（记 `interrupted`）」在同一事务里提交：这些行对迟到提交
 * 不可接受，而在线中断与重启结算必须给出同一个分流答案。
 *
 * `cancelQuestionIds` 只给 `question_timeout` 用（提问超时的恢复快照遗留题）：意图写入与这批行的取消
 * （记 `ended`）在同一事务里提交，本回合正在等的那批题仍保持可答。
 */
export function markTaskStopIntent(
  db: Database,
  taskId: string,
  intent: TaskStopIntent,
  cancelQuestionIds: readonly string[] = [],
): boolean {
  return transaction(db, () => {
    const written = run(db,
      "UPDATE tasks SET stop_intent = ? WHERE id = ? AND state IN ('queued', 'started')",
      [intent, taskId],
    ).changes === 1;
    // 守卫失败（行已终态）时连题也不动：这次叫停本来就没生效。
    if (!written) return false;
    // Goal continuation has an independent durable authorization and must be revoked before abort.
    stopGoalContinuationForTask(db, taskId, intent);
    if (intent === "cancel") cancelTaskQuestions(db, taskId, "cancelled");
    else if (intent === "interrupt") cancelTaskQuestions(db, taskId, "interrupted");
    // 只有 `question_timeout` 用选择集：它按设计保留本回合正在等的提问（B），却必须原子关闭恢复快照里
    // 没人接手的那批遗留题（A），否则被叫停的回合结束后 A 仍可点开、唤醒新回合。逐行校验归属与状态，
    // 借用调用方传来的 id 不能越界取消别的任务或已收场的行。
    if (intent === "question_timeout") {
      for (const id of cancelQuestionIds) cancelOwnedPendingQuestion(db, taskId, id);
    }
    return true;
  });
}

/** 只取消「id 指向、且确实属于该任务、且仍 pending」的那一行（记 `ended`）；其余情况静默 no-op。 */
function cancelOwnedPendingQuestion(db: Database, taskId: string, id: string): boolean {
  return run(db,
    "UPDATE questions SET state = 'cancelled', answered_at = ?, closed_reason = 'ended' WHERE id = ? AND task_id = ? AND state = 'pending'",
    [Date.now(), id, taskId],
  ).changes === 1;
}

/** 停止意图被真实工作结果覆盖（interrupt 之后这一回合自己跑完了）时清除；无条件清 NULL。 */
export function clearTaskStopIntent(db: Database, taskId: string): void {
  run(db, "UPDATE tasks SET stop_intent = NULL WHERE id = ?", [taskId]);
}
export function hasTaskStopIntent(db: Database, taskId: string): boolean {
  return query(
    db,
    "SELECT 1 FROM tasks WHERE id = ? AND stop_intent IS NOT NULL",
    [taskId],
  )[0] !== undefined;
}
export function listTasksWithCancelIntent(db: Database, botUid: string): TaskRecord[] {
  return query(db,
    "SELECT * FROM tasks WHERE bot_uid = ? AND state = 'started' AND stop_intent = 'cancel' ORDER BY accepted_at ASC, rowid ASC",
    [botUid],
  ).map(taskFromRow);
}


/**
 * 启动恢复入口：一次事务内规范化该 Bot 遗留的在途任务。
 * `hotTasks` 只返回仍处于 started 且由独立 runtime 明确报告存活的任务；它们完全跳过冷恢复结算，
 * 包括持久停止意图、prompt/goal 接受状态与重新排队，原样交给 service 接回原调度。
 * - `stopped`：先结算持久停止意图（`stop_intent`）——进程被 SIGKILL 时它是「这一回合是被叫停的」唯一
 *   证据。`interrupt` 与 `question_timeout` 都落 `interrupted`，说明文案由调用方传入（必须与在线路径
 *   同源，因为它会被回传通知当「原因」原样使用）；结算清列并把原意图随记录交回。intent 为 `interrupt`
 *   的行连同其待答提问一起在本次事务里关闭（迟到答案不能再唤醒新回合）；`question_timeout` 的提问
 *   保持可答，由服务按原因分流。
 * - `uncertain`：本次被 fail-closed 成 `interrupted` 的已派发行（`prompt_started = 1` 且
 *   `prompt_accepted = 0`，含升级时按「接受状态未知」记账的旧库 started 行）。prompt 已经落账却没有
 *   接受回执，无法判定它是否真的进过会话，因此既不重放原文也不错续到别的会话；其待答提问与终态在
 *   同一事务里关闭。
 * - `queued`：重排回队列、按接受顺序待执行的任务。没有派发过的行（`prompt_started = 0`）重放原文；
 *   已有 OMP 接受回执的行（`prompt_started = 1 AND prompt_accepted = 1`）必须续接原会话，调用方用
 *   {@link isTaskResuming} 分流。
 *
 * `hotTasks`、`queued`、`uncertain`、`stopped` 与 `goalStopped` 各自按 accepted_at, rowid 升序。`stopped` 与
 * `uncertain` 只含本次结算的行，后续启动不会重复上报；`queued` 行原样保留，终态行不参与，等待中的
 * 提问不动，调度也不在这里发生；`session_id` 与 relay 等元数据随行保留。
 */
export function prepareTasksForRestart(
  db: Database,
  botUid: string,
  reasonTexts: Record<TaskStopIntent, string>,
  hotTaskIds: readonly string[] = [],
): TaskRestartRecovery {
  return transaction(db, () => {
    const requestedHotTaskIds = new Set(hotTaskIds);
    const hotTasks = query(db,
      `SELECT * FROM tasks
       WHERE bot_uid = ? AND state = 'started'
       ORDER BY accepted_at ASC, rowid ASC`,
      [botUid],
    ).filter((row) => requestedHotTaskIds.has(asString(row.id))).map((row) => ({
      ...taskFromRow(row),
      stopIntent: asStopIntent(row.stop_intent),
    }));
    const persistedHotTaskIdSet = new Set(hotTasks.map(({ id }) => id));
    const persistedHotTaskIds = [...persistedHotTaskIdSet];
    const excludeHotTasks = persistedHotTaskIds.length === 0
      ? ""
      : ` AND id NOT IN (${persistedHotTaskIds.map(() => "?").join(", ")})`;
    const coldTaskParams = [botUid, ...persistedHotTaskIds];

    const stopped: StoppedTaskRecovery[] = [];
    for (const row of query(db,
      `SELECT id, stop_intent FROM tasks
       WHERE bot_uid = ? AND state IN ('queued', 'started') AND stop_intent IS NOT NULL${excludeHotTasks}
       ORDER BY accepted_at ASC, rowid ASC`,
      coldTaskParams,
    )) {
      const stopIntent = asStopIntent(row.stop_intent);
      if (stopIntent === null) continue;
      const taskId = asString(row.id);
      stopGoalContinuationForTask(db, taskId, stopIntent);
      const state = stopIntent === "cancel" ? "cancelled" : "interrupted";
      run(db,
        `UPDATE tasks SET state = ?, finished_at = ?, error_text = ?, stop_intent = NULL
         WHERE id = ?`,
        [state, Date.now(), reasonTexts[stopIntent], taskId],
      );
      const settled = query(db, "SELECT * FROM tasks WHERE id = ?", [taskId])[0];
      if (settled) stopped.push({ ...taskFromRow(settled), stopIntent });
      queueThreadTaskEvent(db, taskId);
      if (stopIntent === "cancel") cancelTaskQuestions(db, taskId, "cancelled");
      else if (stopIntent === "interrupt") cancelTaskQuestions(db, taskId, "interrupted");

    }
    const nativeCommitRows = query(db,
      `SELECT t.* FROM tasks t
       JOIN inbound i ON i.bot_uid = t.bot_uid AND i.channel_type = t.channel_type
         AND i.channel_id = t.channel_id AND i.message_id = t.message_id
       WHERE t.bot_uid = ? AND t.state = 'started' AND t.text = '/commit'
         AND i.task_id = t.id AND i.kind = 'task' AND i.command_state = 'completed'
         AND NOT EXISTS (
           SELECT 1 FROM host_merge_leases h
           WHERE h.auto_commit_task_id = t.id AND h.operation_kind = 'merge'
         )${excludeHotTasks}
       ORDER BY t.accepted_at ASC, t.rowid ASC`,
      coldTaskParams,
    );
    const replayableNativeCommitIds = new Set<string>();
    for (const row of nativeCommitRows) {
      if (row.native_commit_gate !== "closed") continue;
      const process = taskFromRow(row).nativeCommitProcess;
      if (process == null) continue;
      const ledger = query(db,
        `SELECT pid, pgid, identity, cwd FROM worker_ledger
         WHERE id = ? AND bot_uid = ? AND state = 'stopped'`,
        [asString(row.id), botUid],
      )[0];
      if (
        ledger
        && asNumber(ledger.pid) === process.pid
        && asNumber(ledger.pgid) === process.pgid
        && asString(ledger.identity) === process.identity
        && asString(ledger.cwd) === process.cwd
      ) replayableNativeCommitIds.add(asString(row.id));
    }
    const uncertainNativeCommitIds = new Set(nativeCommitRows
      .map(row => asString(row.id))
      .filter(taskId => !replayableNativeCommitIds.has(taskId)));
    const uncertainIdsSet = new Set([
      ...query(db,
        `SELECT id FROM tasks
         WHERE bot_uid = ? AND state = 'started' AND prompt_started = 1 AND prompt_accepted = 0${excludeHotTasks}`,
        coldTaskParams,
      ).map((row) => asString(row.id)).filter(taskId => !replayableNativeCommitIds.has(taskId)),
      ...uncertainNativeCommitIds,
      ...undispatchedGoalAcceptanceIds(db, botUid).filter((taskId) => !persistedHotTaskIdSet.has(taskId)),
    ]);
    const uncertainIds = uncertainIdsSet.size === 0
      ? []
      : query(db,
        `SELECT id FROM tasks WHERE bot_uid = ? AND state = 'started'
         AND id IN (${[...uncertainIdsSet].map(() => "?").join(", ")})
         ORDER BY accepted_at ASC, rowid ASC`,
        [botUid, ...uncertainIdsSet],
      ).map((row) => asString(row.id));
    for (const taskId of uncertainIds) {
      if (getGoalTask(db, taskId)) stopGoalContinuationForTask(db, taskId, "pause");
      run(db,
        `UPDATE tasks SET state = 'interrupted', finished_at = ?, error_text = ?
         WHERE id = ? AND state = 'started'`,
        [
          Date.now(),
          uncertainNativeCommitIds.has(taskId)
            ? "native commit execution gate or stopped process identity is unknown"
            : "goal or prompt dispatch was recorded without a native acceptance receipt",
          taskId,
        ],
      );
      queueThreadTaskEvent(db, taskId);
      cancelTaskQuestions(db, taskId, "ended");
    }

    const goalStopped: GoalStoppedRecovery[] = [];
    for (const taskId of revokedGoalTaskIds(db, botUid)) {
      if (persistedHotTaskIdSet.has(taskId)) continue;
      const request = getGoalTask(db, taskId);
      const session = request
        ? getGoalSession(db, request.botUid, request, request.sessionId)
        : null;
      run(db,
        `UPDATE tasks SET state = 'interrupted', finished_at = ?,
           error_text = 'native goal continuation was revoked before restart'
         WHERE id = ? AND state = 'started'`,
        [Date.now(), taskId],
      );
      queueThreadTaskEvent(db, taskId);
      cancelTaskQuestions(db, taskId, "ended");
      const settled = query(db, "SELECT * FROM tasks WHERE id = ?", [taskId])[0];
      if (settled) {
        goalStopped.push({
          ...taskFromRow(settled),
          goalStopIntent: session?.stopIntent ?? "pause",
          goalStatus: session?.status ?? null,
        });
      }
    }

    run(db,
      `UPDATE tasks SET state = 'queued' WHERE bot_uid = ? AND state = 'started'${excludeHotTasks}`,
      coldTaskParams,
    );
    return {
      hotTasks,
      queued: query(db,
        "SELECT * FROM tasks WHERE bot_uid = ? AND state = 'queued' ORDER BY accepted_at ASC, rowid ASC",
        [botUid],
      ).map((row) => taskFromRow(row)),
      uncertain: uncertainIds.length === 0 ? [] : query(db,
        `SELECT * FROM tasks WHERE id IN (${uncertainIds.map(() => "?").join(", ")})
         ORDER BY accepted_at ASC, rowid ASC`,
        uncertainIds,
      ).map((row) => taskFromRow(row)),
      stopped,
      goalStopped,
    };
  });
}

/**
 * 发出 prompt 之前的一次性落账：置 `prompt_started` 并记录真实会话身份，同时清掉接受回执——
 * 新一次派发默认还没有被 OMP 接受。只有仍在 `started`、且尚未标记过的任务写得进去：其他状态
 * 说明调用方拿错了行，重复标记则是在重放原输入并覆盖恢复所需的会话身份，两者都直接抛错而不是
 * 静默改写。
 */
export function markTaskPromptStarted(db: Database, taskId: string, sessionId: string): void {
  const marked = run(db,
    "UPDATE tasks SET prompt_started = 1, prompt_accepted = 0, session_id = ? WHERE id = ? AND state = 'started' AND prompt_started = 0",
    [sessionId, taskId],
  ).changes === 1;
  if (marked) return;
  const row = query(db, "SELECT state, prompt_started FROM tasks WHERE id = ?", [taskId])[0];
  if (!row) throw new Error(`task ${taskId} does not exist`);
  if (asString(row.state) !== "started") {
    throw new Error(`task ${taskId} is ${asString(row.state)}, not started; the prompt marker follows markStarted`);
  }
  throw new Error(`task ${taskId} already recorded a prompt; resume its session instead of replaying the input`);
}

/**
 * OMP 接受 prompt 的回执（worker 的 `prompt_accepted` 事件）：确认这次派发真的进了会话，重启时才
 * 能安全续接。只要求派发标记已经落账，不校验状态——回执与后续状态迁移在同一事件流里，晚到或重复
 * 到达都是幂等的，写终态行也无害；缺派发标记说明调用方没按「先标记再处理后续事件」的顺序接线。
 */
export function markTaskPromptAccepted(db: Database, taskId: string): void {
  const accepted = run(db,
    "UPDATE tasks SET prompt_accepted = 1 WHERE id = ? AND prompt_started = 1",
    [taskId],
  ).changes === 1;
  if (!accepted) {
    throw new Error(`task ${taskId} has no dispatched prompt; markTaskPromptStarted comes first`);
  }
}

/**
 * 在途任务是否必须续接既有会话：非终态，且 prompt 已落账并收到 OMP 接受回执。缺回执的行在恢复时
 * 会被 fail-closed 成 interrupted，因此恢复流程看到的可续接任务一定满足这里。
 */
export function isTaskResuming(db: Database, taskId: string): boolean {
  const row = query(db,
    `SELECT 1 FROM tasks
     WHERE id = ? AND state IN ('queued', 'started') AND prompt_started = 1 AND prompt_accepted = 1`,
    [taskId],
  )[0];
  return row !== undefined;
}
export function hasUnconfirmedTaskPrompt(db: Database, taskId: string): boolean {
  return query(db,
    "SELECT 1 FROM tasks WHERE id = ? AND prompt_started = 1 AND prompt_accepted = 0",
    [taskId],
  ).length !== 0;
}
export function hasAcceptedTaskPrompt(db: Database, taskId: string): boolean {
  return query(db,
    "SELECT 1 FROM tasks WHERE id = ? AND prompt_started = 1 AND prompt_accepted = 1",
    [taskId],
  ).length !== 0;
}


export function clearRestartNotices(db: Database, botUid: string): void {
  run(db, "DELETE FROM restart_notices WHERE bot_uid = ?", [botUid]);
}

/** Loop inputs persist their own event row; a transferred child task must never notify that ended chat. */
export const LOOP_TRANSFER_ERROR_TEXT = "Loop 关联子区已结束；输入已转交主群处理";

/** Undispatched Loop tasks still owned by one child chat; a prompt_started row is resumable work. */
export function listUndispatchedLoopTasks(
  db: Database,
  botUid: string,
  target: ChatTarget,
): TaskRecord[] {
  return query(db,
    `SELECT * FROM tasks
     WHERE bot_uid = ? AND ${targetWhere(target)} AND state IN ('queued', 'started')
       AND prompt_started = 0 AND message_id LIKE 'loop:%'
     ORDER BY accepted_at ASC, rowid ASC`,
    [botUid, ...targetValues(target)],
  ).map((row) => taskFromRow(row));
}

/** Tasks this process already claimed for parent transfer, used to finish an interrupted handoff. */
export function listTransferredLoopTasks(
  db: Database,
  botUid: string,
  target: ChatTarget,
): TaskRecord[] {
  return query(db,
    `SELECT * FROM tasks
     WHERE bot_uid = ? AND ${targetWhere(target)} AND state = 'cancelled'
       AND error_text = ? AND message_id LIKE 'loop:%'
     ORDER BY accepted_at ASC, rowid ASC`,
    [botUid, ...targetValues(target), LOOP_TRANSFER_ERROR_TEXT],
  ).map((row) => taskFromRow(row));
}

/**
 * Claims an accepted-but-undispatched Loop task for transfer. A `started` row that has not yet
 * recorded its prompt is still undispatched: worker startup may be in flight, and the dispatch
 * gate re-reads this state before `markTaskPromptStarted`. A prompt_started row keeps its existing
 * session contract.
 */
export function cancelUndispatchedTask(db: Database, taskId: string, reason: string): boolean {
  return run(db,
    `UPDATE tasks SET state = 'cancelled', finished_at = ?, error_text = ?, stop_intent = NULL
     WHERE id = ? AND state IN ('queued', 'started') AND prompt_started = 0`,
    [Date.now(), reason, taskId],
  ).changes === 1;
}

export function cancelQueued(db: Database, botUid: string, target: ChatTarget): string[] {
  return transaction(db, () => {
    const goalTaskIds = stopGoalContinuation(db, botUid, target, null, "cancel", false);
    const rows = query(db,
      `SELECT id FROM tasks WHERE bot_uid = ? AND ${targetWhere(target)} AND state = 'queued'`,
      [botUid, ...targetValues(target)],
    );
    const taskIds = [...new Set([...goalTaskIds, ...rows.map((row) => asString(row.id))])];
    // Cancel queued tasks and their unresolved questions in this same transaction.
    run(db,
      `UPDATE tasks SET state = 'cancelled', finished_at = ?, error_text = 'cancelled before start', stop_intent = NULL
       WHERE bot_uid = ? AND ${targetWhere(target)} AND state = 'queued'`,
      [Date.now(), botUid, ...targetValues(target)],
    );
    for (const taskId of taskIds) {
      queueThreadTaskEvent(db, taskId);
      cancelTaskQuestions(db, taskId, "cancelled");
    }
    return taskIds;
  });
}
