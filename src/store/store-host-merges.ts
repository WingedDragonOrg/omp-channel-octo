import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { Database } from "bun:sqlite";
import { isAbsolute } from "node:path";
import type { ChatTarget, HostMergeOutcome, HostMergeProgressPhase, WorktreeMergeOutcome, WorktreeRemovalStep } from "../contracts.ts";
import type {
  HostMergeLeaseInput,
  HostMergeLeaseRecord,
  HostMergeProgressCardInput,
  HostMergeProgressCardRecord,
  HostRemovalLeaseInput,
  HostRemovalLeaseRecord,
  HostThreadRemovalOutcome,
} from "./store-records.ts";
import { asNullableString, asString, query, run, transaction } from "./store-schema.ts";
import type { HostMergeExecutionBinding, HostMergeRunEvidence, WorktreeMergeProcessIdentity } from "../contracts.ts";

export type HostMergeLeaseCompletion = { kind: "not-spawned"; diagnostic: string };

function nullablePositiveInteger(value: unknown): number | null {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : null;
}
function nullableSafeInteger(value: unknown): number | null {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function outcome(row: Record<string, unknown>): HostMergeOutcome | null {
  const notStarted = asNullableString(row.not_started_text);
  const kind = asString(row.outcome_kind);
  const encoded = asString(row.outcome_json);
  if (notStarted !== null) {
    return notStarted.length > 0 && kind.length === 0 && encoded.length === 0
      ? { kind: "not-started", diagnostic: notStarted }
      : null;
  }
  if (kind.length === 0 || encoded.length === 0) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
  const value = parsed as Record<string, unknown>;
  if (kind === "execution-failed" && value.kind === kind) {
    return Number.isSafeInteger(value.exitCode) && typeof value.diagnostic === "string"
      ? { kind, exitCode: value.exitCode as number, diagnostic: value.diagnostic }
      : null;
  }
  if (kind !== "succeeded" || value.kind !== kind) return null;
  const summary = value.summary;
  if (typeof summary !== "object" || summary === null || Array.isArray(summary)) return null;
  const result = summary as Record<string, unknown>;
  if (
    typeof result.branch !== "string"
    || typeof result.target !== "string"
    || typeof result.squashed !== "boolean"
    || typeof result.rebased !== "boolean"
    || typeof result.committed !== "boolean"
    || typeof result.removed !== "boolean"
  ) {
    return null;
  }
  return {
    kind,
    summary: {
      branch: result.branch,
      target: result.target,
      squashed: result.squashed,
      rebased: result.rebased,
      committed: result.committed,
      removed: result.removed,
      ...(typeof result.commit === "string" ? { commit: result.commit } : {}),
    },
  };
}

function autoCommitState(value: unknown): HostMergeLeaseRecord["autoCommitState"] {
  return value === "committing"
    || value === "result-known"
    || value === "merge-ready"
    || value === "merging"
    || value === "unknown"
    || value === "complete"
    ? value
    : null;
}

function autoCommitResult(value: unknown): HostMergeLeaseRecord["autoCommitResult"] {
  if (typeof value !== "string") return null;
  try {
    const parsed: unknown = JSON.parse(value);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
    const result = parsed as Record<string, unknown>;
    if (
      !Number.isSafeInteger(result.exitCode)
      || !(typeof result.headBefore === "string" || result.headBefore === null)
      || !(typeof result.headAfter === "string" || result.headAfter === null)
    ) return null;
    return {
      exitCode: result.exitCode as number,
      headBefore: result.headBefore as string | null,
      headAfter: result.headAfter as string | null,
    };
  } catch {
    return null;
  }
}
function phase(value: unknown): HostMergeLeaseRecord["phase"] {
  return value === "starting" || value === "running" || value === "exited" ? value : "unknown";
}

function resourceCwds(row: Record<string, unknown>, cwd: string): string[] {
  const encoded = asNullableString(row.resource_cwds);
  if (encoded === null) return [cwd];
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded);
  } catch {
    throw new Error("invalid persisted host merge resource paths");
  }
  if (
    !Array.isArray(parsed)
    || parsed.length === 0
    || parsed.some((path) => typeof path !== "string" || path.length === 0 || !isAbsolute(path))
    || !parsed.includes(cwd)
  ) {
    throw new Error("invalid persisted host merge resource paths");
  }
  return parsed as string[];
}

function resultHashes(row: Record<string, unknown>): string[] {
  const encoded = asNullableString(row.result_hashes_json);
  if (encoded === null) return [];
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded);
  } catch {
    throw new Error("invalid persisted host merge result hashes");
  }
  if (
    !Array.isArray(parsed)
    || parsed.some((value) => typeof value !== "string" || !/^[0-9a-f]{64}$/u.test(value))
  ) {
    throw new Error("invalid persisted host merge result hashes");
  }
  return [...new Set(parsed as string[])];
}

function normalizedMergeTarget(value: string): string {
  return value.startsWith("refs/heads/") ? value.slice("refs/heads/".length) : value;
}
function validExecutionBinding(value: unknown): value is HostMergeExecutionBinding {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const binding = value as Record<string, unknown>;
  const target = binding.target;
  const plan = binding.plan;
  const request = binding.request;
  const planned = typeof plan === "object" && plan !== null && !Array.isArray(plan)
    ? plan as Record<string, unknown>
    : null;
  const sourceIdentity = planned?.sourceIdentity;
  const plannedCwds = planned?.cwds;
  const requestTarget = typeof request === "object" && request !== null && !Array.isArray(request)
    ? (request as Record<string, unknown>).target
    : undefined;
  return typeof binding.leaseId === "string" && binding.leaseId.length > 0
    && typeof binding.botUid === "string" && binding.botUid.length > 0
    && typeof target === "object" && target !== null && !Array.isArray(target)
    && (target as Record<string, unknown>).channelType === 5
    && typeof (target as Record<string, unknown>).channelId === "string"
    && typeof binding.sourceId === "string" && binding.sourceId.length > 0
    && typeof binding.cwd === "string" && isAbsolute(binding.cwd)
    && Array.isArray(binding.resourceCwds)
    && binding.resourceCwds.length > 0
    && binding.resourceCwds.every(path => typeof path === "string" && isAbsolute(path))
    && binding.resourceCwds.includes(binding.cwd)
    && typeof plan === "object" && plan !== null && !Array.isArray(plan)
    && typeof (plan as Record<string, unknown>).target === "string"
    && Array.isArray((plan as Record<string, unknown>).cwds)
    && typeof planned?.commonDir === "string" && isAbsolute(planned.commonDir)
    && Array.isArray(plannedCwds)
    && plannedCwds.every(path => typeof path === "string" && isAbsolute(path))
    && plannedCwds.includes(binding.cwd)
    && typeof sourceIdentity === "object" && sourceIdentity !== null && !Array.isArray(sourceIdentity)
    && (sourceIdentity as Record<string, unknown>).path === binding.cwd
    && typeof (sourceIdentity as Record<string, unknown>).device === "string"
    && typeof (sourceIdentity as Record<string, unknown>).inode === "string"
    && (requestTarget === undefined
      || (typeof requestTarget === "string" && normalizedMergeTarget(requestTarget) === normalizedMergeTarget(planned.target as string)))
    && typeof request === "object" && request !== null && !Array.isArray(request)
    && (request as Record<string, unknown>).cwd === binding.cwd
    && typeof binding.journalPath === "string" && isAbsolute(binding.journalPath);
}

function executionBinding(row: Record<string, unknown>): HostMergeExecutionBinding | null {
  const encoded = asNullableString(row.execution_binding_json);
  if (encoded === null) return null;
  try {
    const parsed: unknown = JSON.parse(encoded);
    return validExecutionBinding(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function runEvidence(row: Record<string, unknown>): HostMergeRunEvidence | null {
  const encoded = asNullableString(row.run_evidence_json);
  if (encoded === null) return null;
  try {
    const parsed: unknown = JSON.parse(encoded);
    if (
      typeof parsed !== "object" || parsed === null || Array.isArray(parsed)
      || (parsed as Record<string, unknown>).version !== 2
      || typeof (parsed as Record<string, unknown>).digest !== "string"
      || !validExecutionBinding((parsed as Record<string, unknown>).binding)
      || !verifiedRunEvidence(parsed as HostMergeRunEvidence)
    ) return null;
    return parsed as HostMergeRunEvidence;
  } catch {
    return null;
  }
}

function verifiedRunEvidence(evidence: HostMergeRunEvidence): boolean {
  if (
    evidence.version !== 2
    || !/^[0-9a-f]{64}$/u.test(evidence.digest)
    || !validExecutionBinding(evidence.binding)
    || typeof evidence.result !== "object" || evidence.result === null
    || Array.isArray(evidence.result)
    || "targetCommit" in evidence.result
  ) return false;
  const { digest, ...payload } = evidence;
  return createHash("sha256").update(JSON.stringify(payload)).digest("hex") === digest;
}

function evidenceOutcomeMatches(evidence: HostMergeRunEvidence): boolean {
  const { result, outcome: value } = evidence;
  if (
    !result.processGroupExited || !result.executionStarted || result.timedOut || result.aborted
    || !Number.isSafeInteger(result.completedAt) || result.completedAt <= 0
    || !Number.isSafeInteger(result.exitCode)
  ) return false;
  if (result.exitCode !== 0) {
    return value?.kind === "execution-failed"
      && Number.isSafeInteger(value.exitCode)
      && value.exitCode === result.exitCode
      && typeof value.diagnostic === "string"
      && value.diagnostic.trim().length > 0;
  }
  if (value?.kind !== "succeeded" || result.outputExceeded) return false;
  let parsed: unknown;
  try {
    parsed = JSON.parse(result.stdout.trim());
  } catch {
    return false;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return false;
  const run = parsed as Record<string, unknown>;
  if (typeof value.summary !== "object" || value.summary === null || Array.isArray(value.summary)) return false;
  const summary = value.summary;
  const plannedTarget = evidence.binding.plan.target.startsWith("refs/heads/")
    ? evidence.binding.plan.target.slice("refs/heads/".length)
    : evidence.binding.plan.target;
  const resultTarget = typeof run.target === "string" && run.target.startsWith("refs/heads/")
    ? run.target.slice("refs/heads/".length)
    : run.target;
  return typeof run.branch === "string"
    && typeof run.target === "string"
    && plannedTarget === resultTarget
    && (evidence.binding.request.target === undefined
      || normalizedMergeTarget(evidence.binding.request.target) === plannedTarget)
    && (evidence.binding.request.branch === undefined || run.branch === evidence.binding.request.branch)
    && summary.branch === run.branch
    && summary.target === run.target
    && summary.squashed === ("squashed" in run && run.squashed === true)
    && summary.rebased === ("rebased" in run && run.rebased === true)
    && summary.committed === ("committed" in run && run.committed === true)
    && summary.removed === ("removed" in run && run.removed === true)
    && (evidence.binding.request.squash !== false || !summary.squashed)
    && (evidence.binding.request.rebase !== false || !summary.rebased)
    && (evidence.binding.request.commit !== false || !summary.committed)
    && (evidence.binding.request.remove !== false || !summary.removed)
    && summary.commit === undefined;
}

function decodeHostMergeLease(row: Record<string, unknown>): HostMergeLeaseRecord {
  return {
    id: asString(row.id),
    botUid: asString(row.bot_uid),
    channelType: 5,
    channelId: asString(row.channel_id),
    sourceId: asString(row.source_id),
    cwd: asString(row.cwd),
    resourceCwds: resourceCwds(row, asString(row.cwd)),
    phase: phase(row.phase),
    pid: nullablePositiveInteger(row.pid),
    pgid: nullablePositiveInteger(row.pgid),
    processIdentity: asNullableString(row.process_identity),
    executionBinding: executionBinding(row),
    runEvidence: runEvidence(row),
    commandText: asNullableString(row.source_text),
    operatorNote: asNullableString(row.operator_note),
    senderId: asNullableString(row.sender_id),
    messageSeq: nullableSafeInteger(row.message_seq),
    receiptOutboxId: asNullableString(row.receipt_outbox_id),
    archiveGeneration: nullableSafeInteger(row.archive_generation),
    autoCommitTaskId: asNullableString(row.auto_commit_task_id),
    autoCommitState: autoCommitState(row.auto_commit_state),
    autoCommitDispatched: Number(row.auto_commit_dispatched ?? 1) !== 0,
    autoCommitResult: autoCommitResult(row.auto_commit_result_json),
    stopRequested: Number(row.stop_requested ?? 0) !== 0,
    resultHashes: resultHashes(row),
    outcome: outcome(row),
    createdAt: Number(row.created_at ?? 0),
    updatedAt: Number(row.updated_at ?? 0),
  };
}

function removalOutcome(row: Record<string, unknown>): HostThreadRemovalOutcome | null {
  const encoded = asNullableString(row.removal_outcome_json);
  if (encoded === null) return null;
  try {
    const parsed: unknown = JSON.parse(encoded);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
    const value = parsed as Record<string, unknown>;
    if (
      (value.kind === "complete" || value.kind === "partial")
      && typeof value.receiptText === "string"
    ) {
      return { kind: value.kind, receiptText: value.receiptText };
    }
  } catch {
    return null;
  }
  return null;
}

function removalStep(value: unknown): WorktreeRemovalStep | null {
  return value === "worktree" || value === "branch" ? value : null;
}

function removalResourcePaths(value: unknown): string[] {
  if (typeof value !== "string") return [];
  try {
    const parsed: unknown = JSON.parse(value);
    return Array.isArray(parsed)
      ? parsed.filter((path): path is string => typeof path === "string" && path.length > 0)
      : [];
  } catch {
    return [];
  }
}

function decodeHostRemovalLease(row: Record<string, unknown>): HostRemovalLeaseRecord {
  return {
    id: asString(row.id),
    botUid: asString(row.bot_uid),
    channelType: 5,
    channelId: asString(row.channel_id),
    sourceId: asString(row.source_id),
    cwd: asString(row.cwd),
    phase: phase(row.phase),
    pid: nullablePositiveInteger(row.pid),
    pgid: nullablePositiveInteger(row.pgid),
    processIdentity: asNullableString(row.process_identity),
    step: removalStep(row.removal_step),
    resourcePaths: removalResourcePaths(row.removal_resources_json),
    commandText: asNullableString(row.source_text),
    senderId: asNullableString(row.sender_id),
    messageSeq: nullableSafeInteger(row.message_seq),
    receiptOutboxId: asString(row.receipt_outbox_id),
    archiveGeneration: nullableSafeInteger(row.archive_generation),
    outcome: removalOutcome(row),
    createdAt: Number(row.created_at ?? 0),
    updatedAt: Number(row.updated_at ?? 0),
  };
}

function mergeProgressPhase(value: unknown): HostMergeProgressPhase {
  switch (value) {
    case "preparing":
    case "process-started":
    case "process-exited":
    case "succeeded":
    case "execution-failed":
    case "not-started":
    case "cancelled":
    case "unknown":
      return value;
    default:
      throw new Error("invalid host merge progress phase");
  }
}

function decodeHostMergeProgressCard(row: Record<string, unknown>): HostMergeProgressCardRecord {
  if (Number(row.channel_type) !== 5) throw new Error("invalid host merge progress target");
  const startedAt = nullableSafeInteger(row.started_at);
  const lastSeq = nullableSafeInteger(row.last_seq);
  const updatedAt = nullableSafeInteger(row.updated_at);
  const phase = mergeProgressPhase(row.phase);
  const endedAt = nullableSafeInteger(row.ended_at);
  if (row.ended_at !== null && endedAt === null) {
    throw new Error("invalid host merge progress end timestamp");
  }
  const active = phase === "preparing" || phase === "process-started" || phase === "process-exited";
  if (
    startedAt === null
    || lastSeq === null
    || updatedAt === null
    || (active && endedAt !== null)
    || (!active && endedAt === null)
  ) {
    throw new Error("invalid host merge progress timestamps, state, or sequence");
  }
  const deliveryState = row.delivery_state;
  if (!["ready", "attempted", "unknown", "unavailable", "bound"].includes(String(deliveryState))) {
    throw new Error("invalid host merge progress delivery state");
  }
  const messageId = asNullableString(row.message_id);
  if ((deliveryState === "bound") !== (messageId !== null && messageId.length > 0)) {
    throw new Error("host merge progress message binding is inconsistent");
  }
  return {
    botUid: asString(row.bot_uid),
    channelType: 5,
    channelId: asString(row.channel_id),
    sourceId: asString(row.source_id),
    clientMsgNo: asString(row.client_msg_no),
    messageId,
    deliveryState: deliveryState as HostMergeProgressCardRecord["deliveryState"],
    lastSeq,
    phase,
    startedAt,
    endedAt,
    result: asNullableString(row.result_text),
    updatedAt,
  };
}

/** Insert the fail-closed reservation before a native commit or worktrunk process can start. */
export function reserveHostMergeLease(db: Database, input: HostMergeLeaseInput): void {
  if (
    input.target.channelType !== 5
    || input.id.length === 0
    || input.botUid.length === 0
    || input.target.channelId.length === 0
    || input.sourceId.length === 0
    || input.cwd.length === 0
    || !Array.isArray(input.resourceCwds)
    || input.resourceCwds.length === 0
    || input.resourceCwds.some((path) => typeof path !== "string" || path.length === 0 || !isAbsolute(path))
    || !input.resourceCwds.includes(input.cwd)
    || (input.messageSeq !== undefined && (!Number.isSafeInteger(input.messageSeq) || input.messageSeq < 0))
    || (input.archiveGeneration !== undefined && input.archiveGeneration !== null && (!Number.isSafeInteger(input.archiveGeneration) || input.archiveGeneration < 0))
    || (input.autoCommitTaskId !== undefined && input.autoCommitTaskId.length === 0)
  ) {
    throw new Error("invalid host merge lease identity or resource paths");
  }
  if (
    input.executionBinding !== undefined
    && (
      !validExecutionBinding(input.executionBinding)
      || input.executionBinding.leaseId !== input.id
      || input.executionBinding.botUid !== input.botUid
      || input.executionBinding.target.channelId !== input.target.channelId
      || input.executionBinding.sourceId !== input.sourceId
      || input.executionBinding.cwd !== input.cwd
      || !isDeepStrictEqual(input.executionBinding.resourceCwds, input.resourceCwds)
    )
  ) throw new Error("host merge execution binding does not match lease identity");

  const existing = query(db,
    `SELECT id FROM host_merge_leases
     WHERE operation_kind = 'merge' AND bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ?
     ORDER BY created_at DESC, rowid DESC LIMIT 1`,
    [input.botUid, input.target.channelId, input.sourceId],
  )[0];
  if (existing) throw new Error("host merge source already has a durable lease");
  const now = Date.now();
  run(db,
    `INSERT INTO host_merge_leases(
       id, bot_uid, channel_type, channel_id, source_id, cwd, resource_cwds, phase, pid, pgid, process_identity,
       execution_binding_json, run_evidence_json, source_text, operator_note, sender_id, message_seq,
       receipt_outbox_id, archive_generation, not_started_text, outcome_kind, outcome_json,
       auto_commit_task_id, auto_commit_state, auto_commit_dispatched,
       auto_commit_result_json, stop_requested, created_at, updated_at
     ) VALUES(?, ?, 5, ?, ?, ?, ?, 'starting', NULL, NULL, NULL, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?, 0, NULL, 0, ?, ?)`,
    [
      input.id,
      input.botUid,
      input.target.channelId,
      input.sourceId,
      input.cwd,
      JSON.stringify(input.resourceCwds),
      input.executionBinding === undefined ? null : JSON.stringify(input.executionBinding),
      input.commandText ?? null,
      input.operatorNote ?? null,
      input.senderId ?? null,
      input.messageSeq ?? null,
      input.receiptOutboxId ?? null,
      input.archiveGeneration ?? null,
      input.autoCommitTaskId ?? null,
      input.autoCommitTaskId === undefined ? null : "committing",
      now,
      now,
    ],
  );
}
/** Attach the exact Worktrunk plan/request after native auto-commit, before wt can start. */
export function bindHostMergeLeaseExecution(
  db: Database,
  id: string,
  binding: HostMergeExecutionBinding,
): void {
  const row = query(db,
    "SELECT * FROM host_merge_leases WHERE id = ? AND operation_kind = 'merge'",
    [id],
  )[0];
  const resourcesJson = row === undefined ? null : asNullableString(row.resource_cwds);
  if (
    !validExecutionBinding(binding)
    || binding.leaseId !== id
    || row === undefined
    || asString(row.bot_uid) !== binding.botUid
    || Number(row.channel_type) !== 5
    || asString(row.channel_id) !== binding.target.channelId
    || asString(row.source_id) !== binding.sourceId
    || asString(row.cwd) !== binding.cwd
    || resourcesJson === null
    || !isDeepStrictEqual(resourceCwds(row, binding.cwd), binding.resourceCwds)
    || row.phase !== "starting"
    || row.pid !== null
    || row.pgid !== null
    || asNullableString(row.process_identity) !== null
    || asNullableString(row.execution_binding_json) !== null
    || asNullableString(row.run_evidence_json) !== null
    || asNullableString(row.auto_commit_task_id) === null
    || row.auto_commit_state !== "merge-ready"
    || Number(row.auto_commit_dispatched) !== 1
    || Number(row.stop_requested) !== 0
    || asNullableString(row.outcome_json) !== null
    || asNullableString(row.not_started_text) !== null
  ) {
    throw new Error("host merge execution binding does not match its pending auto-commit lease");
  }
  const updated = run(db,
    `UPDATE host_merge_leases SET execution_binding_json = ?, updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND bot_uid = ? AND channel_type = 5
       AND channel_id = ? AND source_id = ? AND cwd = ? AND resource_cwds = ?
       AND phase = 'starting' AND pid IS NULL AND pgid IS NULL AND process_identity IS NULL
       AND execution_binding_json IS NULL AND run_evidence_json IS NULL
       AND auto_commit_task_id IS NOT NULL AND auto_commit_state = 'merge-ready'
       AND auto_commit_dispatched = 1 AND stop_requested = 0
       AND outcome_json IS NULL AND not_started_text IS NULL`,
    [
      JSON.stringify(binding),
      Date.now(),
      id,
      binding.botUid,
      binding.target.channelId,
      binding.sourceId,
      binding.cwd,
      resourcesJson,
    ],
  );
  if (updated.changes !== 1) {
    throw new Error("host merge execution binding could not be attached to its pending auto-commit lease");
  }
}

export function recordHostMergeAutoCommitResult(
  db: Database,
  id: string,
  result: { exitCode: number; headBefore: string | null; headAfter: string | null },
): void {
  if (
    !Number.isSafeInteger(result.exitCode)
    || !(typeof result.headBefore === "string" || result.headBefore === null)
    || !(typeof result.headAfter === "string" || result.headAfter === null)
  ) {
    throw new Error("invalid native auto-commit result");
  }
  const changed = run(db,
    `UPDATE host_merge_leases
     SET auto_commit_state = 'result-known', auto_commit_result_json = ?, updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND auto_commit_state = 'committing'
       AND auto_commit_dispatched = 1 AND phase = 'starting' AND outcome_json IS NULL AND not_started_text IS NULL`,
    [JSON.stringify(result), Date.now(), id],
  );
  if (changed.changes !== 1) throw new Error("native auto-commit result is not attached to a running lease");
}
/** Persist the native commit dispatch boundary before OMP receives its command. */
export function markHostMergeAutoCommitDispatched(db: Database, id: string): boolean {
  return run(db,
    `UPDATE host_merge_leases SET auto_commit_dispatched = 1, updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND auto_commit_task_id IS NOT NULL
       AND auto_commit_state = 'committing' AND auto_commit_dispatched = 0
       AND stop_requested = 0 AND phase = 'starting'
       AND outcome_json IS NULL AND not_started_text IS NULL`,
    [Date.now(), id],
  ).changes === 1;
}


export function markHostMergeAutoCommitMergeReady(db: Database, id: string): boolean {
  return run(db,
    `UPDATE host_merge_leases SET auto_commit_state = 'merge-ready', updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND auto_commit_state = 'result-known'
       AND stop_requested = 0 AND phase = 'starting' AND outcome_json IS NULL AND not_started_text IS NULL`,
    [Date.now(), id],
  ).changes === 1;
}

export function beginHostMergeAutoCommitMerge(db: Database, id: string): boolean {
  return run(db,
    `UPDATE host_merge_leases SET auto_commit_state = 'merging', updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND auto_commit_state = 'merge-ready'
       AND stop_requested = 0 AND phase = 'starting' AND outcome_json IS NULL AND not_started_text IS NULL`,
    [Date.now(), id],
  ).changes === 1;
}

export function requestHostMergeStop(db: Database, id: string): boolean {
  return run(db,
    `UPDATE host_merge_leases SET stop_requested = 1, updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND auto_commit_task_id IS NOT NULL
       AND outcome_json IS NULL AND not_started_text IS NULL AND stop_requested = 0`,
    [Date.now(), id],
  ).changes === 1;
}

/** Persist the exact worktrunk process-group identity as soon as spawn succeeds. */
export function recordHostMergeProcess(
  db: Database,
  id: string,
  process: { pid: number; pgid: number; identity: string },
): void {
  if (!Number.isSafeInteger(process.pid) || process.pid <= 0 || !Number.isSafeInteger(process.pgid) || process.pgid <= 0 || process.identity.length === 0) {
    throw new Error("invalid host merge process identity");
  }
  const result = run(db,
    `UPDATE host_merge_leases SET phase = 'running', pid = ?, pgid = ?, process_identity = ?, updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND phase = 'starting'
       AND (auto_commit_state IS NULL OR auto_commit_state = 'merging')`,
    [process.pid, process.pgid, process.identity, Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host merge lease disappeared before process identity was recorded");
}

/** Keep the row after a confirmed process exit until its known outcome is durably settled. */
export function markHostMergeProcessExited(db: Database, id: string): void {
  const result = run(db,
    `UPDATE host_merge_leases SET phase = 'exited', updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND phase = 'running'
       AND (auto_commit_state IS NULL OR auto_commit_state = 'merging')
       AND outcome_json IS NULL AND not_started_text IS NULL`,
    [Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host merge process exit did not match a running lease");
}

/** Mark any ambiguous outcome as permanently blocking until operator intervention. */
export function markHostMergeLeaseUnknown(db: Database, id: string): void {
  const result = run(db,
    `UPDATE host_merge_leases
     SET phase = 'unknown',
         auto_commit_state = CASE
           WHEN auto_commit_task_id IS NULL THEN NULL
           WHEN auto_commit_state = 'merging' THEN 'merging'
           ELSE 'unknown'
         END,
         updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND outcome_json IS NULL AND not_started_text IS NULL`,
    [Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host merge lease disappeared or already has a known outcome");
}

/** Persist a verified independent run journal for the exact lease/process, even when its result stays unknown. */
export function persistHostMergeRunEvidence(
  db: Database,
  id: string,
  evidence: HostMergeRunEvidence,
): boolean {
  const resultEvidence = evidence.result;
  if (
    !verifiedRunEvidence(evidence)
    || evidence.binding.leaseId !== id
    || evidence.binding.plan.commonDir === undefined
    || evidence.binding.plan.sourceIdentity === undefined
    || evidence.binding.plan.sourceIdentity.path !== evidence.binding.cwd
    || evidence.binding.plan.sourceIdentity.device.length === 0
    || evidence.binding.plan.sourceIdentity.inode.length === 0
    || evidence.process.cwd !== evidence.binding.cwd
    || typeof resultEvidence.stdout !== "string"
    || typeof resultEvidence.stderr !== "string"
    || typeof resultEvidence.timedOut !== "boolean"
    || typeof resultEvidence.aborted !== "boolean"
    || typeof resultEvidence.outputExceeded !== "boolean"
    || !resultEvidence.processGroupExited
    || !resultEvidence.executionStarted
    || !Number.isSafeInteger(resultEvidence.exitCode)
    || !Number.isSafeInteger(resultEvidence.completedAt)
    || resultEvidence.completedAt <= 0
    || (evidence.outcome !== null && !evidenceOutcomeMatches(evidence))
  ) return false;

  let persisted = false;
  transaction(db, () => {
    const row = query(db, "SELECT * FROM host_merge_leases WHERE id = ? AND operation_kind = 'merge'", [id])[0];
    if (
      !row
      || !["running", "unknown", "exited"].includes(phase(row.phase))
      || asNullableString(row.not_started_text) !== null
      || !isDeepStrictEqual(executionBinding(row), evidence.binding)
      || nullablePositiveInteger(row.pid) !== evidence.process.pid
      || nullablePositiveInteger(row.pgid) !== evidence.process.pgid
      || asNullableString(row.process_identity) !== evidence.process.identity
      || asString(row.cwd) !== evidence.process.cwd
      || !["merging", null].includes(autoCommitState(row.auto_commit_state))
    ) return;

    const rawBinding = asNullableString(row.execution_binding_json);
    if (rawBinding === null) return;
    const storedEvidence = runEvidence(row);
    const rawEvidence = asNullableString(row.run_evidence_json);
    if (rawEvidence !== null) {
      persisted = storedEvidence !== null && isDeepStrictEqual(storedEvidence, evidence);
      return;
    }

    const rawOutcome = asNullableString(row.outcome_json);
    if (rawOutcome !== null) {
      const storedOutcome = outcome(row);
      if (storedOutcome === null || !isDeepStrictEqual(storedOutcome, evidence.outcome)) return;
      persisted = run(db,
        `UPDATE host_merge_leases SET run_evidence_json = ?, updated_at = ?
         WHERE id = ? AND operation_kind = 'merge' AND phase IN ('running', 'unknown', 'exited')
           AND pid = ? AND pgid = ? AND process_identity = ? AND cwd = ?
           AND execution_binding_json = ? AND run_evidence_json IS NULL
           AND outcome_json = ? AND not_started_text IS NULL
           AND (auto_commit_state IS NULL OR auto_commit_state = 'merging')`,
        [
          JSON.stringify(evidence),
          Date.now(),
          id,
          evidence.process.pid,
          evidence.process.pgid,
          evidence.process.identity,
          evidence.process.cwd,
          rawBinding,
          rawOutcome,
        ],
      ).changes === 1;
      return;
    }

    const result = run(db,
      `UPDATE host_merge_leases
       SET phase = 'exited', outcome_kind = ?, outcome_json = ?, run_evidence_json = ?,
           auto_commit_state = CASE
             WHEN ? = 0 THEN auto_commit_state
             WHEN auto_commit_task_id IS NULL THEN NULL
             ELSE 'complete'
           END,
           updated_at = ?
       WHERE id = ? AND operation_kind = 'merge' AND phase IN ('running', 'unknown', 'exited')
         AND pid = ? AND pgid = ? AND process_identity = ? AND cwd = ?
         AND execution_binding_json = ? AND run_evidence_json IS NULL
         AND outcome_json IS NULL AND not_started_text IS NULL
         AND (auto_commit_state IS NULL OR auto_commit_state = 'merging')`,
      [
        evidence.outcome?.kind ?? null,
        evidence.outcome === null ? null : JSON.stringify(evidence.outcome),
        JSON.stringify(evidence),
        evidence.outcome === null ? 0 : 1,
        Date.now(),
        id,
        evidence.process.pid,
        evidence.process.pgid,
        evidence.process.identity,
        evidence.process.cwd,
        rawBinding,
      ],
    );
    persisted = result.changes === 1;
  });
  return persisted;
}

/** Record the known business result without releasing ownership before delivery is accepted. */
export function persistHostMergeOutcome(db: Database, id: string, value: WorktreeMergeOutcome): void {
  const result = run(db,
    `UPDATE host_merge_leases
     SET outcome_kind = ?, outcome_json = ?,
         auto_commit_state = CASE WHEN auto_commit_task_id IS NULL THEN NULL ELSE 'complete' END,
         updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND phase = 'exited'
       AND (auto_commit_state IS NULL OR auto_commit_state = 'merging')
       AND outcome_json IS NULL AND not_started_text IS NULL`,
    [value.kind, JSON.stringify(value), Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host merge outcome is not attached to a confirmed exit");
}

export function completeHostMergeLease(db: Database, id: string, completion: HostMergeLeaseCompletion): void {
  if (completion.kind !== "not-spawned" || completion.diagnostic.trim().length === 0) {
    throw new Error("invalid host merge non-start outcome");
  }
  const result = run(db,
    `UPDATE host_merge_leases
     SET phase = 'exited', not_started_text = ?,
         auto_commit_state = CASE WHEN auto_commit_task_id IS NULL THEN NULL ELSE 'complete' END,
         updated_at = ?
     WHERE id = ? AND operation_kind = 'merge' AND (
       (auto_commit_task_id IS NULL AND phase IN ('starting', 'running'))
       OR (
         auto_commit_task_id IS NOT NULL
         AND phase IN ('starting', 'running', 'unknown')
         AND (
           (auto_commit_dispatched = 0 AND auto_commit_state IN ('committing', 'unknown'))
           OR (auto_commit_dispatched = 1 AND auto_commit_state IN ('result-known', 'merge-ready'))
         )
       )
     )
       AND outcome_json IS NULL AND not_started_text IS NULL`,
    [completion.diagnostic, Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host merge lease is not a proven non-execution");
}


/** Append a result digest only when the caller proves it came from this exact durable outcome. */
export function persistHostMergeResultHash(
  db: Database,
  id: string,
  resultHash: string,
  expectedOutcome: HostMergeOutcome,
): boolean {
  if (!/^[0-9a-f]{64}$/u.test(resultHash)) throw new Error("invalid host merge result hash");
  let persisted = false;
  transaction(db, () => {
    const row = query(db, "SELECT * FROM host_merge_leases WHERE id = ? AND operation_kind = 'merge'", [id])[0];
    if (
      !row
      || asNullableString(row.source_text) !== null
      || asNullableString(row.auto_commit_task_id) !== null
      || phase(row.phase) !== "exited"
      || !isDeepStrictEqual(outcome(row), expectedOutcome)
    ) return;
    const hashes = resultHashes(row);
    if (hashes.includes(resultHash)) {
      persisted = true;
      return;
    }
    const encodedHashes = asNullableString(row.result_hashes_json) ?? "[]";
    const result = run(db,
      `UPDATE host_merge_leases
       SET result_hashes_json = ?, updated_at = ?
       WHERE id = ? AND operation_kind = 'merge' AND source_text IS NULL
         AND auto_commit_task_id IS NULL AND phase = 'exited'
         AND not_started_text IS ? AND outcome_kind IS ? AND outcome_json IS ?
         AND result_hashes_json IS ?`,
      [
        JSON.stringify([...hashes, resultHash]),
        Date.now(),
        id,
        asNullableString(row.not_started_text),
        asNullableString(row.outcome_kind),
        asNullableString(row.outcome_json),
        encodedHashes,
      ],
    );
    persisted = result.changes === 1;
  });
  return persisted;
}

export function settleHostMergeLease(db: Database, id: string, acceptedResultHash?: string): void {
  const row = query(db, "SELECT * FROM host_merge_leases WHERE id = ? AND operation_kind = 'merge'", [id])[0];
  if (!row) return;
  if (phase(row.phase) !== "exited" || outcome(row) === null) {
    throw new Error("host merge result is not durably settleable");
  }
  const persistedHashes = resultHashes(row);
  if (acceptedResultHash !== undefined && (
    !/^[0-9a-f]{64}$/u.test(acceptedResultHash)
    || !persistedHashes.includes(acceptedResultHash)
    || asNullableString(row.source_text) !== null
    || asNullableString(row.auto_commit_task_id) !== null
  )) {
    throw new Error("accepted host merge result does not match its durable lease");
  }
  const notStarted = asNullableString(row.not_started_text);
  const outcomeKind = asNullableString(row.outcome_kind);
  const outcomeJson = asNullableString(row.outcome_json);
  const hashesJson = asNullableString(row.result_hashes_json) ?? "[]";
  const directGuard = acceptedResultHash === undefined
    ? ""
    : "AND source_text IS NULL AND auto_commit_task_id IS NULL";
  const result = run(db,
    `DELETE FROM host_merge_leases
     WHERE id = ? AND operation_kind = 'merge' AND phase = 'exited'
       AND not_started_text IS ? AND outcome_kind IS ? AND outcome_json IS ?
       AND result_hashes_json IS ? ${directGuard}`,
    [id, notStarted, outcomeKind, outcomeJson, hashesJson],
  );
  if (result.changes !== 1 && query(db, "SELECT 1 FROM host_merge_leases WHERE id = ? AND operation_kind = 'merge'", [id]).length > 0) {
    throw new Error("host merge result changed before settlement");
  }
}


export function getHostMergeLeaseBySourceId(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): HostMergeLeaseRecord | null {
  const row = query(db,
    `SELECT * FROM host_merge_leases
     WHERE operation_kind = 'merge' AND bot_uid = ? AND channel_type = ? AND channel_id = ? AND source_id = ?
     ORDER BY created_at DESC, rowid DESC LIMIT 1`,
    [botUid, target.channelType, target.channelId, sourceId],
  )[0];
  return row ? decodeHostMergeLease(row) : null;
}

/** All durable host merge reservations for one Bot. */
export function listHostMergeLeases(db: Database, botUid: string): HostMergeLeaseRecord[] {
  return query(db, "SELECT * FROM host_merge_leases WHERE bot_uid = ? AND operation_kind = 'merge' ORDER BY created_at, id", [botUid])
    .map(decodeHostMergeLease);
}

/** Reserve independent progress delivery; this row intentionally has no task identity or foreign key. */
export function reserveHostMergeProgressCard(
  db: Database,
  input: HostMergeProgressCardInput,
): HostMergeProgressCardRecord {
  if (
    input.target.channelType !== 5
    || input.botUid.length === 0
    || input.target.channelId.length === 0
    || input.sourceId.length === 0
    || input.clientMsgNo.length === 0
    || !Number.isSafeInteger(input.startedAt)
    || input.startedAt < 0
  ) {
    throw new Error("invalid host merge progress card identity");
  }
  run(db,
    `INSERT INTO host_merge_progress_cards(
       bot_uid, channel_type, channel_id, source_id, client_msg_no, message_id, delivery_state, last_seq,
       phase, started_at, ended_at, result_text, updated_at
     ) VALUES(?, 5, ?, ?, ?, NULL, 'ready', 0, 'preparing', ?, NULL, NULL, ?)
     ON CONFLICT(bot_uid, channel_type, channel_id, source_id) DO NOTHING`,
    [input.botUid, input.target.channelId, input.sourceId, input.clientMsgNo, input.startedAt, Date.now()],
  );
  const existing = getHostMergeProgressCard(db, input.botUid, input.target, input.sourceId);
  if (!existing || existing.clientMsgNo !== input.clientMsgNo) {
    throw new Error("host merge progress card identity changed");
  }
  return existing;
}

export function getHostMergeProgressCard(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): HostMergeProgressCardRecord | null {
  if (target.channelType !== 5) return null;
  const row = query(db,
    `SELECT * FROM host_merge_progress_cards
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ?`,
    [botUid, target.channelId, sourceId],
  )[0];
  return row ? decodeHostMergeProgressCard(row) : null;
}

export function listHostMergeProgressCards(
  db: Database,
  botUid: string,
): HostMergeProgressCardRecord[] {
  return query(db,
    "SELECT * FROM host_merge_progress_cards WHERE bot_uid = ? ORDER BY updated_at, source_id",
    [botUid],
  ).map(decodeHostMergeProgressCard);
}

export function updateHostMergeProgressCard(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
  phase: HostMergeProgressPhase,
  endedAt: number | null,
  result: string | null,
): void {
  const validPhase = mergeProgressPhase(phase);
  const active = validPhase === "preparing" || validPhase === "process-started" || validPhase === "process-exited";
  if (
    target.channelType !== 5
    || (endedAt !== null && (!Number.isSafeInteger(endedAt) || endedAt < 0))
    || (active && endedAt !== null)
    || (!active && endedAt === null)
    || (result !== null && typeof result !== "string")
  ) {
    throw new Error("invalid host merge progress state");
  }
  const update = run(db,
    `UPDATE host_merge_progress_cards
     SET phase = ?, ended_at = ?, result_text = ?, updated_at = ?
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ?`,
    [validPhase, endedAt, result, Date.now(), botUid, target.channelId, sourceId],
  );
  if (update.changes !== 1) throw new Error("host merge progress card disappeared");
}

export function markHostMergeProgressCardAttempted(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): void {
  if (target.channelType !== 5) throw new Error("invalid host merge progress card target");
  const update = run(db,
    `UPDATE host_merge_progress_cards SET delivery_state = 'attempted', updated_at = ?
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ? AND delivery_state = 'ready'`,
    [Date.now(), botUid, target.channelId, sourceId],
  );
  if (update.changes !== 1) throw new Error("host merge progress card is not ready for its first send");
}

export function markHostMergeProgressCardUnknown(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): void {
  if (target.channelType !== 5) throw new Error("invalid host merge progress card target");
  const update = run(db,
    `UPDATE host_merge_progress_cards SET delivery_state = 'unknown', updated_at = ?
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ? AND delivery_state = 'attempted'`,
    [Date.now(), botUid, target.channelId, sourceId],
  );
  if (update.changes === 0 && getHostMergeProgressCard(db, botUid, target, sourceId)?.deliveryState !== "unknown") {
    throw new Error("host merge progress card could not be marked unknown");
  }
}

export function markHostMergeProgressCardUnavailable(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): void {
  if (target.channelType !== 5) throw new Error("invalid host merge progress card target");
  const update = run(db,
    `UPDATE host_merge_progress_cards SET delivery_state = 'unavailable', updated_at = ?
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ? AND delivery_state = 'attempted'`,
    [Date.now(), botUid, target.channelId, sourceId],
  );
  if (update.changes === 0 && getHostMergeProgressCard(db, botUid, target, sourceId)?.deliveryState !== "unavailable") {
    throw new Error("host merge progress card could not be marked unavailable");
  }
}

export function bindHostMergeProgressCardMessage(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
  messageId: string,
): string {
  if (target.channelType !== 5 || messageId.length === 0) {
    throw new Error("invalid host merge progress card message identity");
  }
  run(db,
    `UPDATE host_merge_progress_cards
     SET message_id = COALESCE(message_id, ?), delivery_state = 'bound', updated_at = ?
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ?
       AND delivery_state IN ('attempted', 'unknown', 'bound') AND (message_id IS NULL OR message_id = ?)`,
    [messageId, Date.now(), botUid, target.channelId, sourceId, messageId],
  );
  const record = getHostMergeProgressCard(db, botUid, target, sourceId);
  if (!record?.messageId || record.messageId !== messageId) {
    throw new Error("host merge progress message identity changed");
  }
  return record.messageId;
}

export function recordHostMergeProgressCardAttempt(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): number {
  if (target.channelType !== 5) throw new Error("invalid host merge progress card target");
  const update = run(db,
    `UPDATE host_merge_progress_cards SET last_seq = last_seq + 1, updated_at = ?
     WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ? AND message_id IS NOT NULL AND delivery_state = 'bound'`,
    [Date.now(), botUid, target.channelId, sourceId],
  );
  if (update.changes !== 1) throw new Error("host merge progress card is not bound to a message");
  const record = getHostMergeProgressCard(db, botUid, target, sourceId);
  if (!record) throw new Error("host merge progress card disappeared");
  return record.lastSeq;
}

export function clearHostMergeProgressCard(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): void {
  if (target.channelType !== 5) return;
  run(db,
    "DELETE FROM host_merge_progress_cards WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ?",
    [botUid, target.channelId, sourceId],
  );
}

/** Reserve the same managed-process ledger for one owner-triggered local workspace removal. */
export function reserveHostRemovalLease(db: Database, input: HostRemovalLeaseInput): void {
  if (
    input.target.channelType !== 5
    || input.id.length === 0
    || input.botUid.length === 0
    || input.target.channelId.length === 0
    || input.sourceId.length === 0
    || input.cwd.length === 0
    || input.commandText.length === 0
    || input.senderId.length === 0
    || input.receiptOutboxId.length === 0
    || !Number.isSafeInteger(input.archiveGeneration)
    || input.archiveGeneration < 0
    || !Number.isSafeInteger(input.messageSeq)
    || input.messageSeq < 0
    || input.resourcePaths.some(path => path.length === 0)
  ) {
    throw new Error("invalid host removal lease identity");
  }
  transaction(db, () => {
    const addition = query(
      db,
      `SELECT 1 FROM thread_workspace_operations
       WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ?
         AND status IN ('queued', 'running', 'unknown')
       LIMIT 1`,
      [input.botUid, input.target.channelId],
    )[0];
    if (addition) throw new Error("子区工作区追加尚未结算，拒绝清理");
    const workspaceCleanup = query(
      db,
      `SELECT 1 FROM thread_workspace_cleanups
       WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ?
       LIMIT 1`,
      [input.botUid, input.target.channelId],
    )[0];
    if (workspaceCleanup) throw new Error("子区删除或工作区清理尚未结算，拒绝重复清理");

    const existing = query(db,
      `SELECT id FROM host_merge_leases
       WHERE operation_kind = 'thread-remove' AND bot_uid = ? AND channel_type = 5 AND channel_id = ? AND source_id = ?
       ORDER BY created_at DESC, rowid DESC LIMIT 1`,
      [input.botUid, input.target.channelId, input.sourceId],
    )[0];
    if (existing) throw new Error("thread removal source already has a durable lease");
    const now = Date.now();
    run(db,
      `INSERT INTO host_merge_leases(
         id, bot_uid, channel_type, channel_id, operation_kind, source_id, cwd, phase,
         pid, pgid, process_identity, source_text, operator_note, sender_id, message_seq,
         receipt_outbox_id, archive_generation, outcome_kind, outcome_json, removal_step, removal_resources_json,
         removal_outcome_json, created_at, updated_at
       ) VALUES(?, ?, 5, ?, 'thread-remove', ?, ?, 'starting', NULL, NULL, NULL, ?, NULL, ?, ?, ?, ?, NULL, NULL, NULL, ?, NULL, ?, ?)`,
      [
        input.id,
        input.botUid,
        input.target.channelId,
        input.sourceId,
        input.cwd,
        input.commandText,
        input.senderId,
        input.messageSeq,
        input.receiptOutboxId,
        input.archiveGeneration,
        JSON.stringify([...new Set(input.resourcePaths)]),
        now,
        now,
      ],
    );
  });
}

/** Persist the next destructive command only after the prior process is confirmed or absent. */
export function beginHostRemovalStep(
  db: Database,
  id: string,
  step: WorktreeRemovalStep,
  cwd: string,
): void {
  if ((step !== "worktree" && step !== "branch") || cwd.length === 0) {
    throw new Error("invalid host removal step");
  }
  const result = run(db,
    `UPDATE host_merge_leases
     SET phase = 'starting', pid = NULL, pgid = NULL, process_identity = NULL,
         removal_step = ?, cwd = ?, updated_at = ?
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase IN ('starting', 'exited')
       AND removal_outcome_json IS NULL`,
    [step, cwd, Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host removal lease cannot advance from an unconfirmed process");
}

/** Persist the exact process-group identity before a destructive command is allowed to run. */
export function recordHostRemovalProcess(
  db: Database,
  id: string,
  process: { pid: number; pgid: number; identity: string; cwd: string },
): void {
  if (
    !Number.isSafeInteger(process.pid) || process.pid <= 0
    || !Number.isSafeInteger(process.pgid) || process.pgid <= 0
    || process.identity.length === 0 || process.cwd.length === 0
  ) {
    throw new Error("invalid host removal process identity");
  }
  const result = run(db,
    `UPDATE host_merge_leases SET phase = 'running', pid = ?, pgid = ?, process_identity = ?, updated_at = ?
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase = 'starting' AND cwd = ?`,
    [process.pid, process.pgid, process.identity, Date.now(), id, process.cwd],
  );
  if (result.changes !== 1) throw new Error("host removal lease disappeared before process identity was recorded");
}

export function markHostRemovalProcessExited(db: Database, id: string): void {
  const result = run(db,
    `UPDATE host_merge_leases SET phase = 'exited', updated_at = ?
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase = 'running' AND removal_outcome_json IS NULL`,
    [Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host removal process exit did not match a running lease");
}

/** Confirm a recovered removal process exit only against its persisted process-group identity. */
export function confirmHostRemovalProcessExited(
  db: Database,
  id: string,
  expectedIdentity: WorktreeMergeProcessIdentity,
): boolean {
  if (
    !Number.isSafeInteger(expectedIdentity.pid) || expectedIdentity.pid <= 0
    || !Number.isSafeInteger(expectedIdentity.pgid) || expectedIdentity.pgid <= 0
    || expectedIdentity.identity.length === 0 || expectedIdentity.cwd.length === 0
  ) return false;
  return run(db,
    `UPDATE host_merge_leases SET phase = 'exited', updated_at = ?
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase IN ('running', 'unknown')
       AND pid = ? AND pgid = ? AND process_identity = ? AND cwd = ?
       AND removal_outcome_json IS NULL`,
    [
      Date.now(),
      id,
      expectedIdentity.pid,
      expectedIdentity.pgid,
      expectedIdentity.identity,
      expectedIdentity.cwd,
    ],
  ).changes === 1;
}

/** Ambiguous removal processes keep their exact resources blocked until explicit operator action. */
export function markHostRemovalLeaseUnknown(db: Database, id: string): void {
  const result = run(db,
    `UPDATE host_merge_leases SET phase = 'unknown', updated_at = ?
     WHERE id = ? AND operation_kind = 'thread-remove' AND removal_outcome_json IS NULL`,
    [Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host removal lease disappeared or already has a known outcome");
}

/** Persist command-level receipt intent only after all known per-resource outcomes are saved. */
export function persistHostRemovalOutcome(
  db: Database,
  id: string,
  value: HostThreadRemovalOutcome,
): void {
  if (
    (value.kind !== "complete" && value.kind !== "partial")
    || value.receiptText.length === 0
  ) {
    throw new Error("invalid host removal outcome");
  }
  const result = run(db,
    `UPDATE host_merge_leases
     SET phase = 'exited', removal_outcome_json = ?, updated_at = ?
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase IN ('starting', 'exited')
       AND removal_outcome_json IS NULL`,
    [JSON.stringify(value), Date.now(), id],
  );
  if (result.changes !== 1) throw new Error("host removal outcome is not attached to a confirmed process state");
}

/** Drop only a process-free removal with no durable receipt result. */
export function releaseHostRemovalLease(db: Database, id: string): void {
  const result = run(db,
    `DELETE FROM host_merge_leases
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase IN ('starting', 'exited')
       AND removal_outcome_json IS NULL`,
    [id],
  );
  if (result.changes !== 1 && query(db, "SELECT 1 FROM host_merge_leases WHERE id = ? AND operation_kind = 'thread-remove'", [id]).length > 0) {
    throw new Error("host removal lease is still running or has an unresolved outcome");
  }
}

/** Release a known removal only after its durable receipt and archive barrier have settled. */
export function settleHostRemovalLease(db: Database, id: string): void {
  const row = query(db,
    "SELECT * FROM host_merge_leases WHERE id = ? AND operation_kind = 'thread-remove'",
    [id],
  )[0];
  if (!row) return;
  if (phase(row.phase) !== "exited" || removalOutcome(row) === null) {
    throw new Error("host removal result is not durably settleable");
  }
  const result = run(db,
    `DELETE FROM host_merge_leases
     WHERE id = ? AND operation_kind = 'thread-remove' AND phase = 'exited' AND removal_outcome_json = ?`,
    [id, asString(row.removal_outcome_json)],
  );
  if (
    result.changes !== 1
    && query(db, "SELECT 1 FROM host_merge_leases WHERE id = ? AND operation_kind = 'thread-remove'", [id]).length > 0
  ) {
    throw new Error("host removal result changed before settlement");
  }
}

export function getHostRemovalLeaseBySourceId(
  db: Database,
  botUid: string,
  target: ChatTarget,
  sourceId: string,
): HostRemovalLeaseRecord | null {
  const row = query(db,
    `SELECT * FROM host_merge_leases
     WHERE operation_kind = 'thread-remove' AND bot_uid = ? AND channel_type = ? AND channel_id = ? AND source_id = ?
     ORDER BY created_at DESC, rowid DESC LIMIT 1`,
    [botUid, target.channelType, target.channelId, sourceId],
  )[0];
  return row ? decodeHostRemovalLease(row) : null;
}

export function listHostRemovalLeases(db: Database, botUid: string): HostRemovalLeaseRecord[] {
  return query(db,
    "SELECT * FROM host_merge_leases WHERE bot_uid = ? AND operation_kind = 'thread-remove' ORDER BY created_at, id",
    [botUid],
  ).map(decodeHostRemovalLease);
}
