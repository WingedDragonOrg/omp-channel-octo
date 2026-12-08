import { randomUUID } from "node:crypto";
import type { Database } from "bun:sqlite";
import type { ChatTarget, WorkerProcess } from "../contracts.ts";
import type { LoopBinding, LoopInput, LoopTask, LoopTaskKey, LoopTaskRoute, LoopThreadCreation, LoopThreadCreationAttempt, LoopWorkspace } from "../loop/types.ts";
import { isLoopTaskAutomaticallyStartable } from "../loop/task-status.ts";
import { getOwnerId } from "./store-chats.ts";
import { getQuestion } from "./store-questions.ts";
import { getLoopTaskRouteEnding as readLoopTaskRouteEnding } from "./store-loop-endings.ts";
import { asNullableString, asNumber, asString, query, run, transaction, type SqlRow, type SqlValue } from "./store-schema.ts";

const BASELINE_BATCH_SIZE = 20;

type StoredLoopInput = {
  botUid: string;
  groupId: string;
  workspaceId: string;
  bindingVersion: number;
  kind: LoopInput["kind"];
  taskId: string | null;
  tasks: readonly LoopTask[];
  previous: LoopTask | null;
};
export type LoopThreadReconciliationState =
  | "previewed"
  | "authorized"
  | "executing"
  | "unknown"
  | "blocked"
  | "stale"
  | "denied"
  | "settled";

export type LoopThreadReconciliationRemoteDeleteState = "pending" | "intent" | "confirmed" | "unknown";
export type LoopThreadReconciliationCleanupState = "pending" | "running" | "complete" | "blocked" | "unknown";

export interface LoopThreadReconciliationProcessEvidence {
  readonly state: "intent" | "running" | "exited" | "not-spawned" | "unknown";
  readonly cwd: string;
  readonly identity: WorkerProcess | null;
}

export interface LoopThreadReconciliationRecord extends LoopTaskKey {
  readonly id: string;
  readonly operationId: string;
  readonly threadChannelId: string;
  readonly approvalTaskId: string;
  readonly creationBindingVersion: number;
  readonly creationRouteVersion: number;
  readonly bindingVersion: number;
  readonly routeVersion: number;
  readonly routeThreadChannelId: string | null;
  readonly planJson: string;
  readonly planHash: string;
  readonly approvalSourceId: string;
  readonly approvalQuestion: string;
  readonly questionId: string | null;
  readonly state: LoopThreadReconciliationState;
  readonly authorizedBy: string | null;
  readonly cleanupId: string | null;
  readonly remoteDeleteState: LoopThreadReconciliationRemoteDeleteState;
  readonly cleanupState: LoopThreadReconciliationCleanupState;
  readonly cleanupProcesses: Readonly<Record<string, LoopThreadReconciliationProcessEvidence>>;
  readonly error: string | null;
  readonly resultJson: string | null;
  readonly version: number;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface LoopThreadReconciliationInput {
  readonly id: string;
  readonly key: LoopTaskKey;
  readonly operationId: string;
  readonly threadChannelId: string;
  readonly approvalTaskId: string;
  readonly bindingVersion: number;
  readonly routeVersion: number;
  readonly routeThreadChannelId: string | null;
  readonly planJson: string;
  readonly planHash: string;
  readonly approvalSourceId: string;
  readonly approvalQuestion: string;
  readonly remoteDeleteState: "pending" | "confirmed";
  readonly cleanupId?: string;
}

export const LOOP_THREAD_RECONCILIATION_APPROVE_LABEL = "批准按此清单删除";
export const LOOP_THREAD_RECONCILIATION_REJECT_LABEL = "拒绝";

const TERMINAL_RECONCILIATION_PROCESS_STATES: Readonly<Record<string, true>> = {
  exited: true,
  "not-spawned": true,
};

function loopThreadReconciliationFromRow(row: SqlRow): LoopThreadReconciliationRecord {
  const processes = JSON.parse(asString(row.cleanup_processes_json)) as unknown;
  if (processes === null || typeof processes !== "object" || Array.isArray(processes)) {
    throw new Error("invalid Loop thread reconciliation process evidence in store");
  }
  return {
    id: asString(row.id),
    botUid: asString(row.bot_uid),
    groupId: asString(row.group_id),
    workspaceId: asString(row.workspace_id),
    taskId: asString(row.task_id),
    operationId: asString(row.operation_id),
    threadChannelId: asString(row.thread_channel_id),
    approvalTaskId: asString(row.approval_task_id),
    creationBindingVersion: asNumber(row.creation_binding_version),
    creationRouteVersion: asNumber(row.creation_route_version),
    bindingVersion: asNumber(row.binding_version),
    routeVersion: asNumber(row.route_version),
    routeThreadChannelId: asNullableString(row.route_thread_channel_id),
    planJson: asString(row.plan_json),
    planHash: asString(row.plan_hash),
    approvalSourceId: asString(row.approval_source_id),
    approvalQuestion: asString(row.approval_question),
    questionId: asNullableString(row.question_id),
    state: asString(row.state) as LoopThreadReconciliationState,
    authorizedBy: asNullableString(row.authorized_by),
    cleanupId: asNullableString(row.cleanup_id),
    remoteDeleteState: asString(row.remote_delete_state) as LoopThreadReconciliationRemoteDeleteState,
    cleanupState: asString(row.cleanup_state) as LoopThreadReconciliationCleanupState,
    cleanupProcesses: processes as Record<string, LoopThreadReconciliationProcessEvidence>,
    error: asNullableString(row.error),
    resultJson: asNullableString(row.result_json),
    version: asNumber(row.version),
    createdAt: asNumber(row.created_at),
    updatedAt: asNumber(row.updated_at),
  };
}

function loopBindingFromRow(row: SqlRow): LoopBinding {
  return {
    botUid: asString(row.bot_uid),
    groupId: asString(row.group_id),
    workspaceId: asString(row.workspace_id),
    name: asString(row.workspace_name),
    slug: asString(row.workspace_slug),
    version: asNumber(row.version),
  };
}

function loopInputFromRow(row: SqlRow): LoopInput {
  const targetChannelType = row.target_channel_type === null
    ? null
    : asNumber(row.target_channel_type) as ChatTarget["channelType"];
  const targetChannelId = asNullableString(row.target_channel_id);
  return {
    id: asString(row.id),
    botUid: asString(row.bot_uid),
    groupId: asString(row.group_id),
    workspaceId: asString(row.workspace_id),
    bindingVersion: asNumber(row.binding_version),
    kind: asString(row.kind) as LoopInput["kind"],
    taskId: asNullableString(row.task_id),
    tasks: JSON.parse(asString(row.tasks_json)) as LoopTask[],
    previous: row.previous_json === null ? null : JSON.parse(asString(row.previous_json)) as LoopTask,
    state: asString(row.state) as LoopInput["state"],
    target: targetChannelType === null || targetChannelId === null
      ? null
      : { channelType: targetChannelType, channelId: targetChannelId },
    faultNotified: asNumber(row.fault_notified) === 1,
  };
}

function loopTaskRouteFromRow(row: SqlRow): LoopTaskRoute {
  return {
    botUid: asString(row.bot_uid),
    groupId: asString(row.group_id),
    workspaceId: asString(row.workspace_id),
    taskId: asString(row.task_id),
    threadChannelId: asString(row.thread_channel_id),
    version: asNumber(row.version),
  };
}

function loopThreadCreationFromRow(row: SqlRow): LoopThreadCreation {
  return {
    botUid: asString(row.bot_uid),
    groupId: asString(row.group_id),
    workspaceId: asString(row.workspace_id),
    taskId: asString(row.task_id),
    operationId: asString(row.operation_id),
    bindingVersion: asNumber(row.binding_version),
    routeVersion: asNumber(row.route_version),
    state: asString(row.state) as LoopThreadCreation["state"],
    threadChannelId: asNullableString(row.thread_channel_id),
    error: asNullableString(row.error),
  };
}

function loopBindingRow(db: Database, botUid: string, groupId: string): SqlRow | undefined {
  return query(db,
    `SELECT bot_uid, group_id, workspace_id, workspace_name, workspace_slug, version
     FROM loop_bindings WHERE bot_uid = ? AND group_id = ?`,
    [botUid, groupId],
  )[0];
}

function loopTaskSnapshotRow(db: Database, key: LoopTaskKey): SqlRow | undefined {
  return query(db,
    `SELECT task_json, business_json FROM loop_task_snapshots
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?`,
    loopTaskKeyValues(key),
  )[0];
}

function loopTaskKeyValues(key: LoopTaskKey): SqlValue[] {
  return [key.botUid, key.groupId, key.workspaceId, key.taskId];
}

function loopTaskRouteRow(db: Database, key: LoopTaskKey): SqlRow | undefined {
  return query(db,
    `SELECT bot_uid, group_id, workspace_id, task_id, thread_channel_id, version
     FROM loop_task_routes
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?`,
    loopTaskKeyValues(key),
  )[0];
}

function loopThreadCreationRow(db: Database, key: LoopTaskKey): SqlRow | undefined {
  return query(db,
    `SELECT bot_uid, group_id, workspace_id, task_id, operation_id, binding_version, route_version,
            state, thread_channel_id, error, updated_at
     FROM loop_thread_creations
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?`,
    loopTaskKeyValues(key),
  )[0];
}
function loopThreadReconciliationRow(db: Database, botUid: string, id: string): SqlRow | undefined {
  return query(db,
    "SELECT * FROM loop_thread_reconciliations WHERE bot_uid = ? AND id = ?",
    [botUid, id],
  )[0];
}

function archiveLoopThreadCreation(
  db: Database,
  row: SqlRow,
  override: { state?: LoopThreadCreation["state"]; error?: string | null; updatedAt?: number } = {},
): void {
  run(db,
    `INSERT INTO loop_thread_creation_attempts(
       bot_uid, group_id, workspace_id, task_id, operation_id, binding_version, route_version,
       state, thread_channel_id, error, updated_at
     ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    [
      asString(row.bot_uid),
      asString(row.group_id),
      asString(row.workspace_id),
      asString(row.task_id),
      asString(row.operation_id),
      asNumber(row.binding_version),
      asNumber(row.route_version),
      override.state ?? asString(row.state),
      asNullableString(row.thread_channel_id),
      override.error === undefined ? asNullableString(row.error) : override.error,
      override.updatedAt ?? asNumber(row.updated_at),
    ],
  );
}

function loopThreadOperationIdExists(db: Database, botUid: string, operationId: string): boolean {
  return query(db,
    `SELECT 1 FROM loop_thread_creations WHERE bot_uid = ? AND operation_id = ?
     UNION ALL
     SELECT 1 FROM loop_thread_creation_attempts WHERE bot_uid = ? AND operation_id = ?
     LIMIT 1`,
    [botUid, operationId, botUid, operationId],
  ).length > 0;
}

function uniqueLoopThreadOperationId(db: Database, botUid: string, operationId: string): string {
  let candidate = operationId;
  while (loopThreadOperationIdExists(db, botUid, candidate)) {
    candidate = `${operationId}:${randomUUID()}`;
  }
  return candidate;
}
function activeLoopThreadReconciliationExists(db: Database, key: LoopTaskKey): boolean {
  return query(db,
    `SELECT 1 FROM loop_thread_reconciliations
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
       AND state IN ('executing', 'unknown') LIMIT 1`,
    loopTaskKeyValues(key),
  ).length > 0;
}

function activeLoopThreadReconciliationForGroupExists(db: Database, botUid: string, groupId: string): boolean {
  return query(db,
    `SELECT 1 FROM loop_thread_reconciliations
     WHERE bot_uid = ? AND group_id = ? AND state IN ('executing', 'unknown') LIMIT 1`,
    [botUid, groupId],
  ).length > 0;
}

function activeLoopThreadReconciliationForThreadExists(
  db: Database,
  botUid: string,
  groupId: string,
  threadChannelId: string,
): boolean {
  return query(db,
    `SELECT 1 FROM loop_thread_reconciliations
     WHERE bot_uid = ? AND group_id = ? AND thread_channel_id = ?
       AND state IN ('executing', 'unknown') LIMIT 1`,
    [botUid, groupId, threadChannelId],
  ).length > 0;
}

function reconciliationSnapshotMatches(db: Database, record: LoopThreadReconciliationRecord): boolean {
  const binding = loopBindingRow(db, record.botUid, record.groupId);
  if (
    binding === undefined
    || asString(binding.workspace_id) !== record.workspaceId
    || asNumber(binding.version) !== record.bindingVersion
  ) return false;
  const routeRow = loopTaskRouteRow(db, record);
  const route = routeRow === undefined ? null : loopTaskRouteFromRow(routeRow);
  if (
    (route?.version ?? 0) !== record.routeVersion
    || (route?.threadChannelId ?? null) !== record.routeThreadChannelId
  ) return false;
  const creationRow = loopThreadCreationRow(db, record);
  if (creationRow === undefined) return false;
  const creation = loopThreadCreationFromRow(creationRow);
  if (
    query(db,
      `SELECT 1 FROM loop_task_routes
       WHERE bot_uid = ? AND group_id = ? AND thread_channel_id = ? LIMIT 1`,
      [record.botUid, record.groupId, record.threadChannelId],
    ).length > 0
  ) return false;
  return creation.operationId === record.operationId
    && creation.state === "allocated"
    && creation.threadChannelId === record.threadChannelId
    && creation.bindingVersion === record.creationBindingVersion
    && creation.routeVersion === record.creationRouteVersion;
}


function cleanupOwnershipIsEmpty(db: Database, record: LoopThreadReconciliationRecord): boolean {
  if (record.cleanupId === null) return false;
  const cleanup = query(db,
    `SELECT channel_id, phase, ownership_json FROM thread_workspace_cleanups
     WHERE bot_uid = ? AND id = ?`,
    [record.botUid, record.cleanupId],
  )[0];
  if (
    cleanup === undefined
    || asString(cleanup.channel_id) !== record.threadChannelId
    || asString(cleanup.phase) !== "settled"
  ) return false;
  const workspace = query(db,
    `SELECT entry_path, workspace_root, projects
     FROM thread_workspaces WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ?`,
    [record.botUid, record.threadChannelId],
  )[0];
  if (workspace === undefined) return cleanup.ownership_json === null;
  if (workspace.entry_path !== null || workspace.workspace_root !== null) return false;
  let projects: unknown;
  try {
    projects = JSON.parse(asString(workspace.projects));
  } catch {
    return false;
  }
  if (!Array.isArray(projects)) return false;
  return projects.every((value) => {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
    const project = value as Record<string, unknown>;
    return project.created === false
      && project.path === null
      && project.branch === null
      && project.removal === undefined
      && project.accessPath == null
      && project.accessTarget == null
      && project.priorWorkspaceRoot === undefined;
  });
}

function reconciliationProcessesSettled(record: LoopThreadReconciliationRecord): boolean {
  return Object.values(record.cleanupProcesses).every((process) =>
    TERMINAL_RECONCILIATION_PROCESS_STATES[process.state] === true
  );
}

function assertReconciliationProcessTransition(
  previous: LoopThreadReconciliationProcessEvidence | undefined,
  next: LoopThreadReconciliationProcessEvidence,
): void {
  if (previous === undefined) {
    if (next.state !== "intent" && next.state !== "not-spawned") {
      throw new Error("cleanup process evidence must begin with a durable intent");
    }
    return;
  }
  if (JSON.stringify(previous) === JSON.stringify(next)) return;
  const allowed: Readonly<Record<LoopThreadReconciliationProcessEvidence["state"], readonly string[]>> = {
    intent: ["running", "exited", "not-spawned", "unknown"],
    running: ["exited", "unknown"],
    exited: [],
    "not-spawned": [],
    unknown: [],
  };
  if (!allowed[previous.state].includes(next.state)) {
    throw new Error("cleanup process evidence cannot move backward or leave an unknown state");
  }
}

export function getLoopThreadReconciliation(
  db: Database,
  botUid: string,
  id: string,
): LoopThreadReconciliationRecord | null {
  if (!botUid || !id) return null;
  const row = loopThreadReconciliationRow(db, botUid, id);
  return row === undefined ? null : loopThreadReconciliationFromRow(row);
}

export function listLoopThreadReconciliations(
  db: Database,
  key: LoopTaskKey,
): LoopThreadReconciliationRecord[] {
  assertLoopTaskKey(key);
  return query(db,
    `SELECT * FROM loop_thread_reconciliations
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
     ORDER BY created_at, id`,
    loopTaskKeyValues(key),
  ).map(loopThreadReconciliationFromRow);
}

export function isLoopThreadReconciliationActive(db: Database, key: LoopTaskKey): boolean {
  assertLoopTaskKey(key);
  return activeLoopThreadReconciliationExists(db, key);
}

export function isLoopThreadReconciliationActiveForThread(
  db: Database,
  botUid: string,
  groupId: string,
  threadChannelId: string,
): boolean {
  return activeLoopThreadReconciliationForThreadExists(db, botUid, groupId, threadChannelId);
}

export function createLoopThreadReconciliation(
  db: Database,
  input: LoopThreadReconciliationInput,
): LoopThreadReconciliationRecord {
  const { id, key } = input;
  assertLoopTaskKey(key);
  if (!id || !input.operationId || !input.threadChannelId || !input.approvalTaskId
    || !input.planJson || !input.planHash || !input.approvalSourceId || !input.approvalQuestion) {
    throw new Error("Loop thread reconciliation identity is incomplete");
  }
  return transaction(db, () => {
    const existing = loopThreadReconciliationRow(db, key.botUid, id);
    if (existing !== undefined) {
      const record = loopThreadReconciliationFromRow(existing);
      if (
        record.groupId !== key.groupId
        || record.workspaceId !== key.workspaceId
        || record.taskId !== key.taskId
        || record.operationId !== input.operationId
        || record.threadChannelId !== input.threadChannelId
        || record.planHash !== input.planHash
        || record.approvalTaskId !== input.approvalTaskId
        || record.cleanupId !== (input.cleanupId ?? null)
      ) throw new Error("Loop thread reconciliation ID was reused for a different plan");
      return record;
    }
    if (activeLoopThreadReconciliationForGroupExists(db, key.botUid, key.groupId)) {
      throw new Error("another Loop thread reconciliation is still active in this group");
    }
    const binding = loopBindingRow(db, key.botUid, key.groupId);
    const routeRow = loopTaskRouteRow(db, key);
    const route = routeRow === undefined ? null : loopTaskRouteFromRow(routeRow);
    const creationRow = loopThreadCreationRow(db, key);
    if (
      binding === undefined
      || asString(binding.workspace_id) !== key.workspaceId
      || asNumber(binding.version) !== input.bindingVersion
      || (route?.version ?? 0) !== input.routeVersion
      || (route?.threadChannelId ?? null) !== input.routeThreadChannelId
      || creationRow === undefined
    ) throw new Error("Loop task binding or route changed before reconciliation preview");
    const creation = loopThreadCreationFromRow(creationRow);
    if (
      creation.operationId !== input.operationId
      || creation.state !== "allocated"
      || creation.threadChannelId !== input.threadChannelId
    ) throw new Error("only the exact allocated Loop thread attempt can be reconciled");
    if (query(db,
      `SELECT 1 FROM loop_task_routes
       WHERE bot_uid = ? AND group_id = ? AND thread_channel_id = ? LIMIT 1`,
      [key.botUid, key.groupId, input.threadChannelId],
    ).length > 0) {
      throw new Error("Loop thread target acquired a task route before reconciliation preview");
    }
    if (input.remoteDeleteState === "confirmed") {
      if (input.cleanupId === undefined) {
        throw new Error("confirmed remote deletion requires an exact cleanup record");
      }
      const cleanup = query(db,
        "SELECT channel_id, phase FROM thread_workspace_cleanups WHERE bot_uid = ? AND id = ?",
        [key.botUid, input.cleanupId],
      )[0];
      if (
        cleanup === undefined
        || asString(cleanup.channel_id) !== input.threadChannelId
        || !["cleaning", "settled"].includes(asString(cleanup.phase))
      ) throw new Error("remote deletion has no exact persisted cleanup evidence");
    }
    const now = Date.now();
    run(db,
      `INSERT INTO loop_thread_reconciliations(
         id, bot_uid, group_id, workspace_id, task_id, approval_task_id,
         operation_id, thread_channel_id, creation_binding_version, creation_route_version,
         binding_version, route_version, route_thread_channel_id, plan_json, plan_hash,
         approval_source_id, approval_question, cleanup_id, state, remote_delete_state, cleanup_state,
         version, created_at, updated_at
       ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'previewed', ?, 'pending', 1, ?, ?)`,
      [
        id,
        key.botUid,
        key.groupId,
        key.workspaceId,
        key.taskId,
        input.approvalTaskId,
        input.operationId,
        input.threadChannelId,
        creation.bindingVersion,
        creation.routeVersion,
        input.bindingVersion,
        input.routeVersion,
        input.routeThreadChannelId,
        input.planJson,
        input.planHash,
        input.approvalSourceId,
        input.approvalQuestion,
        input.cleanupId ?? null,
        input.remoteDeleteState,
        now,
        now,
      ],
    );
    const row = loopThreadReconciliationRow(db, key.botUid, id);
    if (row === undefined) throw new Error("Loop thread reconciliation disappeared after preview");
    return loopThreadReconciliationFromRow(row);
  });
}

export function attachLoopThreadReconciliationQuestion(
  db: Database,
  botUid: string,
  id: string,
  questionId: string,
): boolean {
  if (!botUid || !id || !questionId) return false;
  return transaction(db, () => run(db,
    `UPDATE loop_thread_reconciliations
     SET question_id = ?, version = version + 1, updated_at = ?
     WHERE bot_uid = ? AND id = ? AND state = 'previewed'
       AND question_id IS NULL`,
    [questionId, Date.now(), botUid, id],
  ).changes === 1);
}

export function authorizeLoopThreadReconciliation(
  db: Database,
  botUid: string,
  id: string,
  questionId: string,
): LoopThreadReconciliationRecord | null {
  if (!botUid || !id || !questionId) return null;
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return null;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state === "authorized" && record.questionId === questionId) return record;
    if (record.state !== "previewed" || record.questionId !== questionId) return null;
    const question = getQuestion(db, questionId);
    const ownerId = reconciliationAnsweredByOwner(db, record, questionId);
    if (question === null || ownerId === null) return null;
    if (!reconciliationSnapshotMatches(db, record)) {
      run(db,
        `UPDATE loop_thread_reconciliations SET state = 'stale', error = ?,
           version = version + 1, updated_at = ?
         WHERE bot_uid = ? AND id = ? AND state = 'previewed' AND version = ?`,
        ["binding, route, or allocated operation changed before approval", Date.now(), botUid, id, record.version],
      );
      return null;
    }
    if (question.answer === "2") {
      run(db,
        `UPDATE loop_thread_reconciliations SET state = 'denied', authorized_by = ?,
           version = version + 1, updated_at = ?
         WHERE bot_uid = ? AND id = ? AND state = 'previewed' AND version = ?`,
        [ownerId, Date.now(), botUid, id, record.version],
      );
      return null;
    }
    if (question.answer !== "1") return null;
    const updated = run(db,
      `UPDATE loop_thread_reconciliations SET state = 'authorized', authorized_by = ?,
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'previewed' AND question_id = ? AND version = ?`,
      [ownerId, Date.now(), botUid, id, questionId, record.version],
    );
    if (updated.changes !== 1) return null;
    const saved = loopThreadReconciliationRow(db, botUid, id);
    return saved === undefined ? null : loopThreadReconciliationFromRow(saved);
  });
}

function reconciliationAnsweredByOwner(
  db: Database,
  record: LoopThreadReconciliationRecord,
  questionId: string,
): string | null {
  if (record.questionId !== questionId) return null;
  const question = getQuestion(db, questionId);
  const ownerId = getOwnerId(db, record.botUid);
  if (
    question === null
    || ownerId === null
    || question.state !== "answered"
    || question.botUid !== record.botUid
    || question.taskId !== record.approvalTaskId
    || question.channelType !== 2
    || question.channelId !== record.groupId
    || question.answeredBy !== ownerId
    || (question.answer !== "1" && question.answer !== "2")
  ) return null;
  let payload: Record<string, unknown>;
  try {
    payload = JSON.parse(question.payload) as Record<string, unknown>;
  } catch {
    return null;
  }
  const options = payload.options;
  if (
    payload.sourceId !== record.approvalSourceId
    || payload.question !== record.approvalQuestion
    || payload.multi !== false
    || payload.allowFreeText !== false
    || !Array.isArray(options)
    || options.length !== 2
    || !options.every((option) => option !== null && typeof option === "object" && !Array.isArray(option))
    || (options[0] as Record<string, unknown>).id !== "1"
    || (options[0] as Record<string, unknown>).label !== LOOP_THREAD_RECONCILIATION_APPROVE_LABEL
    || (options[1] as Record<string, unknown>).id !== "2"
    || (options[1] as Record<string, unknown>).label !== LOOP_THREAD_RECONCILIATION_REJECT_LABEL
  ) return null;
  return ownerId;
}

export function claimLoopThreadReconciliation(
  db: Database,
  botUid: string,
  id: string,
  questionId: string,
): LoopThreadReconciliationRecord | null {
  if (!botUid || !id || !questionId) return null;
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return null;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "authorized" || record.questionId !== questionId) return null;
    const ownerId = reconciliationAnsweredByOwner(db, record, questionId);
    if (ownerId === null || record.authorizedBy !== ownerId) return null;
    if (!reconciliationSnapshotMatches(db, record)) {
      run(db,
        `UPDATE loop_thread_reconciliations SET state = 'stale', error = ?,
           version = version + 1, updated_at = ?
         WHERE bot_uid = ? AND id = ? AND state = 'authorized' AND version = ?`,
        ["binding, route, or allocated operation changed before execution", Date.now(), botUid, id, record.version],
      );
      return null;
    }
    if (activeLoopThreadReconciliationForGroupExists(db, record.botUid, record.groupId)) return null;
    const updated = run(db,
      `UPDATE loop_thread_reconciliations SET state = 'executing',
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'authorized' AND question_id = ?
         AND authorized_by = ? AND version = ?`,
      [Date.now(), botUid, id, questionId, ownerId, record.version],
    );
    if (updated.changes !== 1) return null;
    const saved = loopThreadReconciliationRow(db, botUid, id);
    return saved === undefined ? null : loopThreadReconciliationFromRow(saved);
  });
}

export function recordLoopThreadReconciliationCleanupId(
  db: Database,
  botUid: string,
  id: string,
  cleanupId: string,
): boolean {
  if (!botUid || !id || !cleanupId) return false;
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing") return false;
    if (record.cleanupId !== null) return record.cleanupId === cleanupId;
    return run(db,
      `UPDATE loop_thread_reconciliations SET cleanup_id = ?, version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND cleanup_id IS NULL AND version = ?`,
      [cleanupId, Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function markLoopThreadReconciliationRemoteDeleteIntent(
  db: Database,
  botUid: string,
  id: string,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing") return false;
    if (record.remoteDeleteState === "intent") return true;
    if (record.remoteDeleteState !== "pending") return false;
    return run(db,
      `UPDATE loop_thread_reconciliations SET remote_delete_state = 'intent',
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing'
         AND remote_delete_state = 'pending' AND version = ?`,
      [Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function confirmLoopThreadReconciliationRemoteDeleted(
  db: Database,
  botUid: string,
  id: string,
  cleanupId: string,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing" || record.cleanupId !== cleanupId) return false;
    if (record.remoteDeleteState === "confirmed") return true;
    if (record.remoteDeleteState !== "intent") return false;
    const cleanup = query(db,
      `SELECT channel_id, phase FROM thread_workspace_cleanups WHERE bot_uid = ? AND id = ?`,
      [botUid, cleanupId],
    )[0];
    if (
      cleanup === undefined
      || asString(cleanup.channel_id) !== record.threadChannelId
    ) return false;
    return run(db,
      `UPDATE loop_thread_reconciliations SET remote_delete_state = 'confirmed',
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND remote_delete_state = 'intent'
         AND cleanup_id = ? AND version = ?`,
      [Date.now(), botUid, id, cleanupId, record.version],
    ).changes === 1;
  });
}

export function markLoopThreadReconciliationRemoteDeleteUnknown(
  db: Database,
  botUid: string,
  id: string,
  error: string,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing") return false;
    return run(db,
      `UPDATE loop_thread_reconciliations SET state = 'unknown', remote_delete_state = 'unknown',
         error = ?, version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND version = ?`,
      [error, Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function recordLoopThreadReconciliationCleanupState(
  db: Database,
  botUid: string,
  id: string,
  state: LoopThreadReconciliationCleanupState,
  error: string | null = null,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing") return false;
    const allowed: Readonly<Record<LoopThreadReconciliationCleanupState, readonly string[]>> = {
      pending: ["running", "blocked", "unknown"],
      running: ["complete", "blocked", "unknown"],
      complete: [],
      blocked: [],
      unknown: [],
    };
    if (record.cleanupState === state) return record.error === error;
    if (!allowed[record.cleanupState].includes(state)) return false;
    const nextReconciliationState = state === "unknown" ? "unknown" : "executing";
    return run(db,
      `UPDATE loop_thread_reconciliations SET cleanup_state = ?, state = ?, error = ?,
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND version = ?`,
      [state, nextReconciliationState, error, Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function recordLoopThreadReconciliationProcess(
  db: Database,
  botUid: string,
  id: string,
  processKey: string,
  evidence: LoopThreadReconciliationProcessEvidence,
): boolean {
  if (!processKey) return false;
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing" || record.cleanupState !== "running") return false;
    const previous = record.cleanupProcesses[processKey];
    assertReconciliationProcessTransition(previous, evidence);
    if (previous !== undefined && JSON.stringify(previous) === JSON.stringify(evidence)) return true;
    const processes = { ...record.cleanupProcesses, [processKey]: evidence };
    return run(db,
      `UPDATE loop_thread_reconciliations SET cleanup_processes_json = ?,
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND cleanup_state = 'running'
         AND version = ?`,
      [JSON.stringify(processes), Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function blockLoopThreadReconciliation(
  db: Database,
  botUid: string,
  id: string,
  error: string,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state !== "executing") return false;
    return run(db,
      `UPDATE loop_thread_reconciliations SET state = 'blocked', cleanup_state = 'blocked',
         error = ?, version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND version = ?`,
      [error, Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function markLoopThreadReconciliationUnknown(
  db: Database,
  botUid: string,
  id: string,
  error: string,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state === "unknown") return true;
    if (record.state !== "executing") return false;
    return run(db,
      `UPDATE loop_thread_reconciliations SET state = 'unknown', cleanup_state = 'unknown',
         error = ?, version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND version = ?`,
      [error, Date.now(), botUid, id, record.version],
    ).changes === 1;
  });
}

export function settleLoopThreadReconciliation(
  db: Database,
  botUid: string,
  id: string,
): boolean {
  return transaction(db, () => {
    const row = loopThreadReconciliationRow(db, botUid, id);
    if (row === undefined) return false;
    const record = loopThreadReconciliationFromRow(row);
    if (record.state === "settled") return true;
    if (
      record.state !== "executing"
      || record.remoteDeleteState !== "confirmed"
      || record.cleanupState !== "complete"
      || !reconciliationProcessesSettled(record)
      || !cleanupOwnershipIsEmpty(db, record)
      || !reconciliationSnapshotMatches(db, record)
    ) return false;
    const creationRow = loopThreadCreationRow(db, record);
    if (creationRow === undefined) return false;
    const creation = loopThreadCreationFromRow(creationRow);
    if (creation.operationId !== record.operationId || creation.state !== "allocated") return false;
    archiveLoopThreadCreation(db, creationRow, { state: "superseded" });
    const retired = run(db,
      `DELETE FROM loop_thread_creations
       WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
         AND operation_id = ? AND binding_version = ? AND route_version = ?
         AND state = 'allocated' AND thread_channel_id = ?`,
      [
        record.botUid, record.groupId, record.workspaceId, record.taskId,
        record.operationId, record.creationBindingVersion, record.creationRouteVersion,
        record.threadChannelId,
      ],
    );
    if (retired.changes !== 1) throw new Error("Loop thread creation changed before reconciliation retirement");
    const settled = run(db,
      `UPDATE loop_thread_reconciliations SET state = 'settled', result_json = ?,
         version = version + 1, updated_at = ?
       WHERE bot_uid = ? AND id = ? AND state = 'executing' AND version = ?`,
      [
        JSON.stringify({ operationId: record.operationId, threadChannelId: record.threadChannelId, retired: true }),
        Date.now(),
        botUid,
        id,
        record.version,
      ],
    );
    if (settled.changes !== 1) throw new Error("Loop thread reconciliation changed before settlement");
    return true;
  });
}


function assertLoopTaskKey(key: LoopTaskKey): void {
  if (!key.botUid || !key.groupId || !key.workspaceId || !key.taskId) {
    throw new Error("Loop task identity is invalid");
  }
}

function deduplicateTasks(tasks: readonly LoopTask[]): LoopTask[] {
  const unique = new Map<string, LoopTask>();
  for (const task of tasks) {
    if (!task.taskId) throw new Error("Loop task ID is required");
    unique.set(task.taskId, task);
  }
  return [...unique.values()];
}

function isLoopTaskAssignedToOwnerOrBot(task: LoopTask, botUid: string, ownerId: string | null): boolean {
  const assigneeOctoUid = task.assigneeOctoUid ?? null;
  return task.assigneeType === "member"
    && assigneeOctoUid !== null
    && (assigneeOctoUid === ownerId || assigneeOctoUid === botUid);
}


function taskBusinessFields(task: LoopTask): Record<string, unknown> {
  return {
    taskId: task.taskId,
    title: task.title,
    description: task.description,
    status: task.status,
    priority: task.priority,
    assigneeType: task.assigneeType,
    assigneeId: task.assigneeId,
    assigneeOctoUid: task.assigneeOctoUid ?? null,
    projectId: task.projectId,
    parentTaskId: task.parentTaskId,
    startDate: task.startDate,
    dueDate: task.dueDate,
  };
}

interface TaskBusinessChange {
  changed: boolean;
  enteringReview: boolean;
}

/**
 * A transition into `in_review` is not delivered on its own; same-scan changes to any other
 * business field still deliver, with the returned `enteringReview` flag masking that status field.
 */
function taskBusinessChange(previousJson: string, task: LoopTask): TaskBusinessChange {
  const currentFields = taskBusinessFields(task);
  const current = JSON.stringify(currentFields);
  if (previousJson === current) return { changed: false, enteringReview: false };
  const previous = JSON.parse(previousJson) as LoopTask;
  const previousFields = taskBusinessFields(previous);
  if (JSON.stringify(previousFields) === current) return { changed: false, enteringReview: false };
  if (previous.status === "in_review" || task.status !== "in_review") {
    return { changed: true, enteringReview: false };
  }
  delete previousFields.status;
  delete currentFields.status;
  return {
    changed: JSON.stringify(previousFields) !== JSON.stringify(currentFields),
    enteringReview: true,
  };
}

function saveLoopTaskSnapshot(db: Database, key: LoopTaskKey, task: LoopTask, now: number): void {
  run(db,
    `INSERT INTO loop_task_snapshots(
       bot_uid, group_id, workspace_id, task_id, task_json, business_json, updated_at
     ) VALUES(?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(bot_uid, group_id, workspace_id, task_id) DO UPDATE SET
       task_json = excluded.task_json,
       business_json = excluded.business_json,
       updated_at = excluded.updated_at`,
    [key.botUid, key.groupId, key.workspaceId, task.taskId, JSON.stringify(task), JSON.stringify(taskBusinessFields(task)), now],
  );
}

function insertLoopInput(db: Database, input: StoredLoopInput, now: number): string {
  const id = randomUUID();
  run(db,
    `INSERT INTO loop_inputs(
       id, bot_uid, group_id, workspace_id, binding_version, kind, task_id, tasks_json,
       previous_json, state, target_channel_type, target_channel_id, fault_notified, created_at
     ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', NULL, NULL, 0, ?)`,
    [
      id,
      input.botUid,
      input.groupId,
      input.workspaceId,
      input.bindingVersion,
      input.kind,
      input.taskId,
      JSON.stringify(input.tasks),
      input.previous === null ? null : JSON.stringify(input.previous),
      now,
    ],
  );
  return id;
}

function currentBindingMatches(db: Database, binding: LoopBinding): boolean {
  const row = loopBindingRow(db, binding.botUid, binding.groupId);
  return row !== undefined
    && asString(row.workspace_id) === binding.workspaceId
    && asNumber(row.version) === binding.version;
}

export function getLoopBinding(db: Database, botUid: string, groupId: string): LoopBinding | null {
  const row = loopBindingRow(db, botUid, groupId);
  return row ? loopBindingFromRow(row) : null;
}

export function listLoopBindings(db: Database, botUid: string): LoopBinding[] {
  return query(db,
    `SELECT bot_uid, group_id, workspace_id, workspace_name, workspace_slug, version
     FROM loop_bindings WHERE bot_uid = ? ORDER BY group_id ASC`,
    [botUid],
  ).map((row) => loopBindingFromRow(row));
}

export function bindLoopWorkspace(
  db: Database,
  botUid: string,
  groupId: string,
  workspace: LoopWorkspace,
  tasks: readonly LoopTask[],
): { binding: LoopBinding; changed: boolean } {
  if (!botUid || !groupId || !workspace.workspaceId) throw new Error("Loop workspace binding identity is invalid");
  const uniqueTasks = deduplicateTasks(tasks);
  return transaction(db, () => {
    if (activeLoopThreadReconciliationForGroupExists(db, botUid, groupId)) {
      throw new Error("Loop workspace binding is locked by an active thread reconciliation");
    }
    run(db,
      `INSERT INTO loop_workspace_slugs(bot_uid, group_id, workspace_id, workspace_slug) VALUES(?, ?, ?, ?)
       ON CONFLICT(bot_uid, group_id, workspace_id) DO UPDATE SET workspace_slug = excluded.workspace_slug`,
      [botUid, groupId, workspace.workspaceId, workspace.slug],
    );
    const existingRow = loopBindingRow(db, botUid, groupId);
    const existing = existingRow ? loopBindingFromRow(existingRow) : null;
    if (existing?.workspaceId === workspace.workspaceId) {
      run(db,
        `UPDATE loop_bindings SET workspace_name = ?, workspace_slug = ?, updated_at = ?
         WHERE bot_uid = ? AND group_id = ? AND workspace_id = ?`,
        [workspace.name, workspace.slug, Date.now(), botUid, groupId, workspace.workspaceId],
      );
      return {
        binding: { ...existing, name: workspace.name, slug: workspace.slug },
        changed: false,
      };
    }

    const version = existing === null ? 1 : existing.version + 1;
    const now = Date.now();
    run(db,
      `INSERT INTO loop_bindings(bot_uid, group_id, workspace_id, workspace_name, workspace_slug, version, updated_at)
       VALUES(?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(bot_uid, group_id) DO UPDATE SET
         workspace_id = excluded.workspace_id,
         workspace_name = excluded.workspace_name,
         workspace_slug = excluded.workspace_slug,
         version = excluded.version,
         updated_at = excluded.updated_at`,
      [botUid, groupId, workspace.workspaceId, workspace.name, workspace.slug, version, now],
    );
    if (existing !== null) {
      run(db,
        `UPDATE loop_inputs SET state = 'superseded'
         WHERE bot_uid = ? AND group_id = ? AND state IN ('pending', 'intent')`,
        [botUid, groupId],
      );
    }

    const keyBase = { botUid, groupId, workspaceId: workspace.workspaceId, taskId: "" };
    const ownerId = getOwnerId(db, botUid);
    const routedTasks: LoopTask[] = [];
    const unthreadedObservedTasks: LoopTask[] = [];
    for (const task of uniqueTasks) {
      const key = { ...keyBase, taskId: task.taskId };
      saveLoopTaskSnapshot(db, key, task, now);
      if (loopTaskRouteRow(db, key)) {
        if (isLoopTaskAutomaticallyStartable(task.status)) routedTasks.push(task);
      } else if (
        isLoopTaskAutomaticallyStartable(task.status)
        && isLoopTaskAssignedToOwnerOrBot(task, botUid, ownerId)
      ) {
        unthreadedObservedTasks.push(task);
      }
    }
    for (const task of routedTasks) {
      insertLoopInput(db, {
        botUid,
        groupId,
        workspaceId: workspace.workspaceId,
        bindingVersion: version,
        kind: "baseline",
        taskId: task.taskId,
        tasks: [task],
        previous: null,
      }, now);
    }
    const batches = Array.from(
      { length: Math.ceil(unthreadedObservedTasks.length / BASELINE_BATCH_SIZE) },
      (_, index) => unthreadedObservedTasks.slice(
        index * BASELINE_BATCH_SIZE,
        (index + 1) * BASELINE_BATCH_SIZE,
      ),
    );
    for (const batch of batches) {
      insertLoopInput(db, {
        botUid,
        groupId,
        workspaceId: workspace.workspaceId,
        bindingVersion: version,
        kind: "baseline",
        taskId: null,
        tasks: batch,
        previous: null,
      }, now);
    }

    const bindingRow = loopBindingRow(db, botUid, groupId);
    if (!bindingRow) throw new Error("Loop workspace binding disappeared after save");
    return { binding: loopBindingFromRow(bindingRow), changed: true };
  });
}

export function commitLoopScan(db: Database, binding: LoopBinding, tasks: readonly LoopTask[]): boolean {
  const uniqueTasks = deduplicateTasks(tasks);
  return transaction(db, () => {
    if (!currentBindingMatches(db, binding)) return false;
    const now = Date.now();
    const ownerId = getOwnerId(db, binding.botUid);
    const keyBase = {
      botUid: binding.botUid,
      groupId: binding.groupId,
      workspaceId: binding.workspaceId,
      taskId: "",
    };
    for (const task of uniqueTasks) {
      const key = { ...keyBase, taskId: task.taskId };
      const previousRow = loopTaskSnapshotRow(db, key);
      const assigned = isLoopTaskAssignedToOwnerOrBot(task, binding.botUid, ownerId);
      const routed = Boolean(loopTaskRouteRow(db, key));
      if (!previousRow) {
        if (routed || (assigned && isLoopTaskAutomaticallyStartable(task.status))) {
          insertLoopInput(db, {
            botUid: binding.botUid,
            groupId: binding.groupId,
            workspaceId: binding.workspaceId,
            bindingVersion: binding.version,
            kind: "created",
            taskId: task.taskId,
            tasks: [task],
            previous: null,
          }, now);
        }
      } else {
        const previous = JSON.parse(asString(previousRow.task_json)) as LoopTask;
        const change = (routed || assigned)
          ? taskBusinessChange(asString(previousRow.business_json), task)
          : null;
        if (change !== null && change.changed) {
          insertLoopInput(db, {
            botUid: binding.botUid,
            groupId: binding.groupId,
            workspaceId: binding.workspaceId,
            bindingVersion: binding.version,
            kind: "updated",
            taskId: task.taskId,
            tasks: [task],
            previous: change.enteringReview ? { ...previous, status: task.status } : previous,
          }, now);
        }
      }
      saveLoopTaskSnapshot(db, key, task, now);
    }
    return true;
  });
}

export function listLoopInputs(db: Database, botUid: string): LoopInput[] {
  return query(db,
    `SELECT id, bot_uid, group_id, workspace_id, binding_version, kind, task_id, tasks_json,
            previous_json, state, target_channel_type, target_channel_id, fault_notified
     FROM loop_inputs WHERE bot_uid = ? AND state IN ('pending', 'intent') ORDER BY sequence ASC`,
    [botUid],
  ).map((row) => loopInputFromRow(row));
}

export function getLoopInput(db: Database, id: string): LoopInput | null {
  const row = query(db,
    `SELECT id, bot_uid, group_id, workspace_id, binding_version, kind, task_id, tasks_json,
            previous_json, state, target_channel_type, target_channel_id, fault_notified
     FROM loop_inputs WHERE id = ?`,
    [id],
  )[0];
  return row ? loopInputFromRow(row) : null;
}

function latestLoopTaskSnapshot(db: Database, key: LoopTaskKey): LoopTask | null {
  const row = loopTaskSnapshotRow(db, key);
  return row ? JSON.parse(asString(row.task_json)) as LoopTask : null;
}

export function getLoopTaskSummary(
  db: Database,
  key: LoopTaskKey,
): (Pick<LoopTask, "title" | "status" | "identifier"> & { workspaceSlug: string | null }) | null {
  assertLoopTaskKey(key);
  const task = latestLoopTaskSnapshot(db, key);
  if (task === null) return null;
  const row = query(db,
    "SELECT workspace_slug FROM loop_workspace_slugs WHERE bot_uid = ? AND group_id = ? AND workspace_id = ?",
    [key.botUid, key.groupId, key.workspaceId],
  )[0];
  return { title: task.title, status: task.status, ...(task.identifier === undefined ? {} : { identifier: task.identifier }), workspaceSlug: row ? asString(row.workspace_slug) : null };
}

export function isLoopInputObserved(db: Database, input: LoopInput): boolean {
  if (input.tasks.length === 0) return false;
  const ownerId = getOwnerId(db, input.botUid);
  for (const task of input.tasks) {
    const key = {
      botUid: input.botUid,
      groupId: input.groupId,
      workspaceId: input.workspaceId,
      taskId: task.taskId,
    };
    const routed = loopTaskRouteRow(db, key) !== undefined;
    if (input.taskId === null && routed) return false;
    const latest = latestLoopTaskSnapshot(db, key);
    if (!latest) return false;
    if (routed) {
      if (input.kind !== "updated" && !isLoopTaskAutomaticallyStartable(latest.status)) return false;
      continue;
    }
    if ((input.kind !== "updated" && !isLoopTaskAutomaticallyStartable(latest.status)) || !isLoopTaskAssignedToOwnerOrBot(latest, input.botUid, ownerId)) {
      return false;
    }
  }
  return true;
}

export function prepareLoopInput(db: Database, id: string): LoopInput | null {
  return transaction(db, () => {
    let input = getLoopInput(db, id);
    if (!input || input.state !== "pending") return null;
    const binding = loopBindingRow(db, input.botUid, input.groupId);
    if (!binding
      || asString(binding.workspace_id) !== input.workspaceId
      || asNumber(binding.version) !== input.bindingVersion) return null;

    if (input.kind === "updated" && input.previous !== null && input.tasks.length === 1) {
      const current = input.tasks[0]!;
      const change = taskBusinessChange(JSON.stringify(input.previous), current);
      if (change.enteringReview) {
        if (!change.changed) {
          run(db, "UPDATE loop_inputs SET state = 'superseded' WHERE id = ? AND state = 'pending'", [input.id]);
          return null;
        }
        const previous = { ...input.previous, status: current.status };
        run(db,
          "UPDATE loop_inputs SET previous_json = ? WHERE id = ? AND state = 'pending'",
          [JSON.stringify(previous), input.id],
        );
        input = { ...input, previous };
      }
    }

    if (input.kind === "baseline" && input.taskId === null) {
      const ownerId = getOwnerId(db, input.botUid);
      const mainTasks: LoopTask[] = [];
      const routedGroups: LoopTask[][] = [];
      for (const task of deduplicateTasks(input.tasks)) {
        const key = {
          botUid: input.botUid,
          groupId: input.groupId,
          workspaceId: input.workspaceId,
          taskId: task.taskId,
        };
        const latest = latestLoopTaskSnapshot(db, key);
        if (!latest || !isLoopTaskAutomaticallyStartable(latest.status)) continue;
        if (loopTaskRouteRow(db, key)) {
          routedGroups.push([latest]);
          continue;
        }
        if (isLoopTaskAssignedToOwnerOrBot(latest, input.botUid, ownerId)) {
          mainTasks.push(latest);
        }
      }
      const mainGroups: LoopTask[][] = Array.from(
        { length: Math.ceil(mainTasks.length / BASELINE_BATCH_SIZE) },
        (_, index) => mainTasks.slice(
          index * BASELINE_BATCH_SIZE,
          (index + 1) * BASELINE_BATCH_SIZE,
        ),
      );
      const groups = [...mainGroups.map((tasks) => ({ taskId: null, tasks })), ...routedGroups.map((tasks) => ({
        taskId: tasks[0]!.taskId,
        tasks,
      }))];
      if (groups.length === 0) {
        run(db, "UPDATE loop_inputs SET state = 'superseded' WHERE id = ? AND state = 'pending'", [input.id]);
        return null;
      }
      const first = groups[0]!;
      const remaining = groups.slice(1);
      run(db,
        `UPDATE loop_inputs SET task_id = ?, tasks_json = ?, previous_json = NULL
         WHERE id = ? AND state = 'pending'`,
        [first.taskId, JSON.stringify(first.tasks), input.id],
      );
      const now = Date.now();
      for (const group of remaining) {
        insertLoopInput(db, {
          botUid: input.botUid,
          groupId: input.groupId,
          workspaceId: input.workspaceId,
          bindingVersion: input.bindingVersion,
          kind: "baseline",
          taskId: group.taskId,
          tasks: group.tasks,
          previous: null,
        }, now);
      }
      return getLoopInput(db, input.id);
    }

    if (!isLoopInputObserved(db, input)) {
      run(db, "UPDATE loop_inputs SET state = 'superseded' WHERE id = ? AND state = 'pending'", [input.id]);
      return null;
    }
    return input;
  });
}


export function claimLoopInputIntent(db: Database, id: string, target: ChatTarget): boolean {
  return run(db,
    `UPDATE loop_inputs SET state = 'intent', target_channel_type = ?, target_channel_id = ?
     WHERE id = ? AND state = 'pending'`,
    [target.channelType, target.channelId, id],
  ).changes === 1;
}

export function markLoopInputDelivered(db: Database, id: string): void {
  run(db, "UPDATE loop_inputs SET state = 'delivered' WHERE id = ? AND state = 'intent'", [id]);
}

export function markLoopInputPending(db: Database, id: string): void {
  run(db, "UPDATE loop_inputs SET state = 'pending' WHERE id = ? AND state = 'intent'", [id]);
}

export function markLoopInputUnknown(db: Database, id: string): void {
  run(db, "UPDATE loop_inputs SET state = 'unknown' WHERE id = ? AND state = 'intent'", [id]);
}

export function markLoopInputSuperseded(
  db: Database,
  expected: LoopInput,
  target: ChatTarget,
): boolean {
  return transaction(db, () => {
    if (expected.state !== "pending") return false;
    const current = getLoopInput(db, expected.id);
    if (
      current === null
      || current.state !== "pending"
      || current.botUid !== expected.botUid
      || current.groupId !== expected.groupId
      || current.workspaceId !== expected.workspaceId
      || current.bindingVersion !== expected.bindingVersion
      || current.kind !== expected.kind
      || current.taskId !== expected.taskId
      || JSON.stringify(current.tasks) !== JSON.stringify(expected.tasks)
      || JSON.stringify(current.previous) !== JSON.stringify(expected.previous)
      || current.target?.channelType !== expected.target?.channelType
      || current.target?.channelId !== expected.target?.channelId
    ) return false;

    const binding = loopBindingRow(db, current.botUid, current.groupId);
    if (
      !binding
      || asString(binding.workspace_id) !== current.workspaceId
      || asNumber(binding.version) !== current.bindingVersion
      || !isLoopInputObserved(db, current)
    ) return false;

    let currentTarget: ChatTarget = { channelType: 2, channelId: current.groupId };
    if (current.taskId !== null) {
      const key = {
        botUid: current.botUid,
        groupId: current.groupId,
        workspaceId: current.workspaceId,
        taskId: current.taskId,
      };
      const routeRow = loopTaskRouteRow(db, key);
      const route = routeRow ? loopTaskRouteFromRow(routeRow) : null;
      const ending = readLoopTaskRouteEnding(db, key);
      if (
        route !== null
        && (ending === null
          || ending.threadChannelId !== route.threadChannelId
          || ending.routeVersion !== route.version)
      ) currentTarget = { channelType: 5, channelId: route.threadChannelId };
    }
    if (
      target.channelType !== currentTarget.channelType
      || target.channelId !== currentTarget.channelId
    ) return false;

    const tasksJson = JSON.stringify(expected.tasks);
    const previousJson = expected.previous === null ? null : JSON.stringify(expected.previous);
    return run(db,
      `UPDATE loop_inputs SET state = 'superseded'
       WHERE id = ? AND state = 'pending'
         AND bot_uid = ? AND group_id = ? AND workspace_id = ? AND binding_version = ?
         AND kind = ? AND task_id IS ? AND tasks_json = ? AND previous_json IS ?
         AND target_channel_type IS ? AND target_channel_id IS ?`,
      [
        expected.id,
        expected.botUid,
        expected.groupId,
        expected.workspaceId,
        expected.bindingVersion,
        expected.kind,
        expected.taskId,
        tasksJson,
        previousJson,
        expected.target?.channelType ?? null,
        expected.target?.channelId ?? null,
      ],
    ).changes === 1;
  });
}

export function markLoopInputFault(db: Database, id: string, notified: boolean): boolean {
  if (!notified) return false;
  return run(db,
    "UPDATE loop_inputs SET fault_notified = 1 WHERE id = ? AND fault_notified = 0",
    [id],
  ).changes === 1;
}

export function getLoopTaskRoute(db: Database, key: LoopTaskKey): LoopTaskRoute | null {
  assertLoopTaskKey(key);
  const row = loopTaskRouteRow(db, key);
  return row ? loopTaskRouteFromRow(row) : null;
}

export function bindLoopTask(db: Database, key: LoopTaskKey, threadChannelId: string): LoopTaskRoute {
  assertLoopTaskKey(key);
  if (!threadChannelId) throw new Error("Loop thread target is required");
  return transaction(db, () => {
    if (activeLoopThreadReconciliationExists(db, key)) {
      throw new Error("Loop task route is locked by an active thread reconciliation");
    }
    if (activeLoopThreadReconciliationForThreadExists(db, key.botUid, key.groupId, threadChannelId)) {
      throw new Error("Loop task target is locked by an active thread reconciliation");
    }
    const binding = loopBindingRow(db, key.botUid, key.groupId);
    if (!binding || asString(binding.workspace_id) !== key.workspaceId) {
      throw new Error("Loop task workspace is not the current group binding");
    }
    const existingRow = loopTaskRouteRow(db, key);
    const existing = existingRow ? loopTaskRouteFromRow(existingRow) : null;
    if (existing?.threadChannelId === threadChannelId) return existing;
    const version = existing === null ? 1 : existing.version + 1;
    const now = Date.now();
    run(db,
      `INSERT INTO loop_task_routes(
         bot_uid, group_id, workspace_id, task_id, thread_channel_id, version, updated_at
       ) VALUES(?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(bot_uid, group_id, workspace_id, task_id) DO UPDATE SET
         thread_channel_id = excluded.thread_channel_id,
         version = excluded.version,
         updated_at = excluded.updated_at`,
      [...loopTaskKeyValues(key), threadChannelId, version, now],
    );
    const routeRow = loopTaskRouteRow(db, key);
    if (!routeRow) throw new Error("Loop task route disappeared after save");
    return loopTaskRouteFromRow(routeRow);
  });
}

export function listLoopThreadTasks(db: Database, botUid: string, groupId: string, threadChannelId: string): LoopTaskRoute[] {
  return query(db,
    `SELECT bot_uid, group_id, workspace_id, task_id, thread_channel_id, version
     FROM loop_task_routes
     WHERE bot_uid = ? AND group_id = ? AND thread_channel_id = ?
     ORDER BY task_id ASC, workspace_id ASC`,
    [botUid, groupId, threadChannelId],
  ).map((row) => loopTaskRouteFromRow(row));
}

export function getLoopThreadCreation(db: Database, key: LoopTaskKey): LoopThreadCreation | null {
  assertLoopTaskKey(key);
  const row = loopThreadCreationRow(db, key);
  return row ? loopThreadCreationFromRow(row) : null;
}

export function reserveLoopThreadCreation(db: Database, key: LoopTaskKey, operationId: string): LoopThreadCreation {
  assertLoopTaskKey(key);
  if (!operationId) throw new Error("Loop thread creation operation ID is required");
  return transaction(db, () => {
    if (activeLoopThreadReconciliationExists(db, key)) {
      throw new Error("Loop thread creation is locked by an active reconciliation");
    }
    const existingRow = loopThreadCreationRow(db, key);
    const existing = existingRow ? loopThreadCreationFromRow(existingRow) : null;
    if (existing !== null && existing.state !== "unknown") return existing;

    const binding = loopBindingRow(db, key.botUid, key.groupId);
    if (!binding || asString(binding.workspace_id) !== key.workspaceId) {
      throw new Error("Loop task workspace is not the current group binding");
    }
    const routeRow = loopTaskRouteRow(db, key);
    const route = routeRow ? loopTaskRouteFromRow(routeRow) : null;
    const state: LoopThreadCreation["state"] = route ? "ready" : "reserved";
    const attemptOperationId = uniqueLoopThreadOperationId(db, key.botUid, operationId);
    const now = Date.now();
    if (existingRow !== undefined) {
      archiveLoopThreadCreation(db, existingRow);
      const updated = run(db,
        `UPDATE loop_thread_creations SET operation_id = ?, binding_version = ?, route_version = ?,
           state = ?, thread_channel_id = ?, error = NULL, updated_at = ?
         WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
           AND operation_id = ? AND state = 'unknown'`,
        [
          attemptOperationId,
          asNumber(binding.version),
          route?.version ?? 0,
          state,
          route?.threadChannelId ?? null,
          now,
          ...loopTaskKeyValues(key),
          asString(existingRow.operation_id),
        ],
      );
      if (updated.changes !== 1) {
        throw new Error("Loop thread creation changed while reserving a retry");
      }
    } else {
      run(db,
        `INSERT INTO loop_thread_creations(
           bot_uid, group_id, workspace_id, task_id, operation_id, binding_version, route_version,
           state, thread_channel_id, error, updated_at
         ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)`,
        [
          ...loopTaskKeyValues(key),
          attemptOperationId,
          asNumber(binding.version),
          route?.version ?? 0,
          state,
          route?.threadChannelId ?? null,
          now,
        ],
      );
    }
    const creationRow = loopThreadCreationRow(db, key);
    if (!creationRow) throw new Error("Loop thread creation disappeared after reservation");
    return loopThreadCreationFromRow(creationRow);
  });
}

export function listLoopThreadCreationAttempts(
  db: Database,
  key: LoopTaskKey,
): LoopThreadCreationAttempt[] {
  assertLoopTaskKey(key);
  const history = query(db,
    `SELECT bot_uid, group_id, workspace_id, task_id, operation_id, binding_version, route_version,
            state, thread_channel_id, error
     FROM loop_thread_creation_attempts
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
     ORDER BY sequence ASC`,
    loopTaskKeyValues(key),
  ).map((row) => loopThreadCreationFromRow(row));
  const currentRow = loopThreadCreationRow(db, key);
  if (currentRow !== undefined) history.push(loopThreadCreationFromRow(currentRow));
  return history;
}

export function recordLoopThreadAllocated(db: Database, key: LoopTaskKey, operationId: string, threadChannelId: string): void {
  assertLoopTaskKey(key);
  if (!operationId || !threadChannelId) throw new Error("Loop thread allocation identity is invalid");
  transaction(db, () => {
    if (activeLoopThreadReconciliationExists(db, key)) {
      throw new Error("Loop thread allocation is locked by an active reconciliation");
    }
    const row = loopThreadCreationRow(db, key);
    if (!row || asString(row.operation_id) !== operationId) {
      throw new Error("Loop thread creation reservation does not match allocation");
    }
    const creation = loopThreadCreationFromRow(row);
    if (creation.threadChannelId !== null && creation.threadChannelId !== threadChannelId) {
      throw new Error("Loop thread creation already records a different remote resource");
    }
    const state = creation.state === "ready" || creation.state === "superseded" ? creation.state : "allocated";
    run(db,
      `UPDATE loop_thread_creations SET thread_channel_id = ?, state = ?, error = NULL, updated_at = ?
       WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ? AND operation_id = ?`,
      [threadChannelId, state, Date.now(), ...loopTaskKeyValues(key), operationId],
    );
  });
}

export function completeLoopThreadCreation(db: Database, key: LoopTaskKey, operationId: string): boolean {
  assertLoopTaskKey(key);
  if (!operationId) return false;
  return transaction(db, () => {
    if (activeLoopThreadReconciliationExists(db, key)) return false;
    const row = loopThreadCreationRow(db, key);
    if (!row || asString(row.operation_id) !== operationId) return false;
    const creation = loopThreadCreationFromRow(row);
    const bindingRow = loopBindingRow(db, key.botUid, key.groupId);
    const bindingIsCurrent = bindingRow !== undefined
      && asString(bindingRow.workspace_id) === creation.workspaceId
      && asNumber(bindingRow.version) === creation.bindingVersion;
    const routeRow = loopTaskRouteRow(db, key);
    const route = routeRow ? loopTaskRouteFromRow(routeRow) : null;

    if (creation.state === "ready") {
      const publishedOrReused = route?.version === creation.routeVersion
        || route?.version === creation.routeVersion + 1;
      return bindingIsCurrent
        && route !== null
        && publishedOrReused
        && route.threadChannelId === creation.threadChannelId;
    }
    if (creation.state === "superseded") return false;
    if (!bindingIsCurrent || (route?.version ?? 0) !== creation.routeVersion) {
      run(db,
        `UPDATE loop_thread_creations SET state = 'superseded', updated_at = ?
         WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ? AND operation_id = ?
           AND state IN ('reserved', 'allocated', 'unknown')`,
        [Date.now(), ...loopTaskKeyValues(key), operationId],
      );
      return false;
    }
    if (creation.state !== "allocated" || creation.threadChannelId === null) return false;

    const nextRouteVersion = creation.routeVersion + 1;
    const now = Date.now();
    if (route === null) {
      run(db,
        `INSERT INTO loop_task_routes(
           bot_uid, group_id, workspace_id, task_id, thread_channel_id, version, updated_at
         ) VALUES(?, ?, ?, ?, ?, ?, ?)`,
        [...loopTaskKeyValues(key), creation.threadChannelId, nextRouteVersion, now],
      );
    } else {
      const updated = run(db,
        `UPDATE loop_task_routes SET thread_channel_id = ?, version = ?, updated_at = ?
         WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ? AND version = ?`,
        [creation.threadChannelId, nextRouteVersion, now, ...loopTaskKeyValues(key), creation.routeVersion],
      );
      if (updated.changes !== 1) throw new Error("Loop task route changed during creation completion");
    }
    const completed = run(db,
      `UPDATE loop_thread_creations SET state = 'ready', updated_at = ?
       WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ? AND operation_id = ?
         AND binding_version = ? AND route_version = ? AND state = 'allocated'`,
      [now, ...loopTaskKeyValues(key), operationId, creation.bindingVersion, creation.routeVersion],
    );
    if (completed.changes !== 1) throw new Error("Loop thread creation reservation changed during completion");
    return true;
  });
}

export function markLoopThreadCreationUnknown(db: Database, key: LoopTaskKey, operationId: string, error: string): void {
  assertLoopTaskKey(key);
  if (!operationId) throw new Error("Loop thread creation operation ID is required");
  transaction(db, () => {
    if (activeLoopThreadReconciliationExists(db, key)) return;
    const row = loopThreadCreationRow(db, key);
    if (!row || asString(row.operation_id) !== operationId) {
      throw new Error("Loop thread creation reservation does not match failure");
    }
    run(db,
      `UPDATE loop_thread_creations SET state = 'unknown', error = ?, updated_at = ?
       WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ? AND operation_id = ?
         AND state NOT IN ('ready', 'superseded')`,
      [error, Date.now(), ...loopTaskKeyValues(key), operationId],
    );
  });
}
export function releaseLoopThreadCreation(
  db: Database,
  key: LoopTaskKey,
  operationId: string,
): boolean {
  assertLoopTaskKey(key);
  if (!operationId) return false;
  return transaction(db, () => {
    if (activeLoopThreadReconciliationExists(db, key)) return false;
    return run(
      db,
      `DELETE FROM loop_thread_creations
       WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
         AND operation_id = ? AND state = 'reserved' AND thread_channel_id IS NULL`,
      [...loopTaskKeyValues(key), operationId],
    ).changes === 1;
  });
}

export function listLoopThreadCreations(db: Database, botUid: string): LoopThreadCreation[] {
  return query(db,
    `SELECT bot_uid, group_id, workspace_id, task_id, operation_id, binding_version, route_version,
            state, thread_channel_id, error
     FROM loop_thread_creations WHERE bot_uid = ?
     ORDER BY group_id ASC, workspace_id ASC, task_id ASC`,
    [botUid],
  ).map((row) => loopThreadCreationFromRow(row));
}
