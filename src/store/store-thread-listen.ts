import { Database } from "bun:sqlite";
import type { ChatTarget, ThreadListenLevel } from "../contracts.ts";
import type { ThreadListenRecord, ThreadMergeEventRecord, ThreadTaskEventRecord } from "./store-records.ts";
import { asNumber, asString, query, run, transaction } from "./store-schema.ts";

export function ensureThreadListen(
  db: Database,
  record: Omit<ThreadListenRecord, "mergePending">,
): ThreadListenRecord {
  run(db,
    `INSERT OR IGNORE INTO thread_listens(
       bot_uid, channel_id, creator_channel_type, creator_channel_id, thread_name, listen, merge_pending, policy_confirmed
     ) VALUES(?, ?, ?, ?, ?, ?, 0, 0)`,
    [
      record.botUid,
      record.channelId,
      record.creatorChannelType,
      record.creatorChannelId,
      record.threadName,
      record.listen,
    ],
  );
  const stored = threadListen(db, record.botUid, record.channelId);
  if (!stored) throw new Error("thread listen policy was not stored");
  return stored;
}
/**
 * A creator known from a successful create operation is authoritative, but may not silently replace
 * a listen row inserted by an earlier inbound fallback. Comparing and inserting under one write
 * transaction makes that race fail closed instead of redirecting creator-bound input.
 */
export function recordCreatedThreadListen(
  db: Database,
  record: Omit<ThreadListenRecord, "mergePending">,
): ThreadListenRecord {
  return transaction(db, () => {
    const existing = threadListen(db, record.botUid, record.channelId);
    if (
      existing !== null
      && (
        existing.creatorChannelType !== record.creatorChannelType
        || existing.creatorChannelId !== record.creatorChannelId
      )
    ) {
      throw new Error("thread creator conflicts with an existing listen record; refusing to overwrite");
    }
    ensureThreadListen(db, record);
    run(db,
      `UPDATE thread_listens SET thread_name = ?, listen = ?, policy_confirmed = 1
       WHERE bot_uid = ? AND channel_id = ? AND policy_confirmed = 0`,
      [record.threadName, record.listen, record.botUid, record.channelId],
    );
    return threadListen(db, record.botUid, record.channelId)!;
  });
}


export function getThreadListen(
  db: Database,
  botUid: string,
  target: ChatTarget,
): ThreadListenRecord | null {
  if (target.channelType !== 5) return null;
  const row = query(db,
    "SELECT * FROM thread_listens WHERE bot_uid = ? AND channel_id = ?",
    [botUid, target.channelId],
  )[0];
  return row ? threadListenFromRow(row) : null;
}

export function setThreadListen(
  db: Database,
  botUid: string,
  target: ChatTarget,
  listen: ThreadListenLevel,
): ThreadListenRecord {
  if (target.channelType !== 5) throw new Error("thread listen policies require a thread target");
  run(db,
    "UPDATE thread_listens SET listen = ?, policy_confirmed = 1 WHERE bot_uid = ? AND channel_id = ?",
    [listen, botUid, target.channelId],
  );
  const stored = threadListen(db, botUid, target.channelId);
  if (!stored) throw new Error("thread listen policy must be ensured before it is changed");
  return stored;
}

export function getThreadArchiveGeneration(
  db: Database,
  botUid: string,
  target: ChatTarget,
): number {
  if (target.channelType !== 5) throw new Error("thread archive generations require a thread target");
  const row = query(db,
    "SELECT generation FROM thread_archive_generations WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ?",
    [botUid, target.channelId],
  )[0];
  const generation = row?.generation ?? 0;
  if (typeof generation !== "number" || !Number.isSafeInteger(generation) || generation < 0) {
    throw new Error("invalid persisted thread archive generation");
  }
  return generation;
}

export function advanceThreadArchiveGeneration(
  db: Database,
  botUid: string,
  target: ChatTarget,
): number {
  if (target.channelType !== 5 || botUid.length === 0 || target.channelId.length === 0) {
    throw new Error("invalid thread archive generation target");
  }
  run(db,
    `INSERT INTO thread_archive_generations(bot_uid, channel_type, channel_id, generation)
     VALUES(?, 5, ?, 1)
     ON CONFLICT(bot_uid, channel_type, channel_id)
     DO UPDATE SET generation = generation + 1`,
    [botUid, target.channelId],
  );
  return getThreadArchiveGeneration(db, botUid, target);
}

export function beginThreadMerge(db: Database, botUid: string, target: ChatTarget): void {
  if (target.channelType !== 5) throw new Error("thread merge intent requires a thread target");
  transaction(db, () => {
    const policy = threadListen(db, botUid, target.channelId);
    if (!policy) throw new Error("thread listen policy must be ensured before merge intent");
    run(db,
      "UPDATE thread_listens SET merge_pending = 1 WHERE bot_uid = ? AND channel_id = ?",
      [botUid, target.channelId],
    );
    run(db,
      `UPDATE tasks SET relay_suppressed = 1
       WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND state IN ('queued', 'started')`,
      [botUid, target.channelId],
    );
  });
}

export function saveThreadMergeEvent(db: Database, event: ThreadMergeEventRecord): void {
  transaction(db, () => {
    if (!threadListen(db, event.botUid, event.channelId)) {
      throw new Error("thread listen policy must be ensured before merge completion");
    }
    const inserted = run(db,
      `INSERT OR IGNORE INTO thread_merge_events(
         id, bot_uid, channel_id, target_branch, commit_hash, removed, archive
       ) VALUES(?, ?, ?, ?, ?, ?, ?)`,
      [
        event.id,
        event.botUid,
        event.channelId,
        event.targetBranch,
        event.commit,
        event.removed ? 1 : 0,
        event.archive,
      ],
    );
    if (inserted.changes === 0) return;
    run(db,
      `UPDATE tasks SET relay_suppressed = 1
       WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ? AND state IN ('queued', 'started')`,
      [event.botUid, event.channelId],
    );
    run(db,
      "UPDATE thread_listens SET merge_pending = 0 WHERE bot_uid = ? AND channel_id = ?",
      [event.botUid, event.channelId],
    );
  });
}

export function getThreadMergeEvent(db: Database, eventId: string): ThreadMergeEventRecord | null {
  const row = query(db, "SELECT * FROM thread_merge_events WHERE id = ?", [eventId])[0];
  return row ? threadMergeEventFromRow(row) : null;
}

export function listThreadMergeEvents(db: Database, botUid: string): ThreadMergeEventRecord[] {
  return query(db,
    "SELECT * FROM thread_merge_events WHERE bot_uid = ? ORDER BY rowid",
    [botUid],
  ).map(threadMergeEventFromRow);
}

export function listPendingThreadMergeEvents(db: Database, botUid: string): ThreadMergeEventRecord[] {
  return query(db,
    "SELECT * FROM thread_merge_events WHERE bot_uid = ? AND delivery_state = 'pending' ORDER BY rowid",
    [botUid],
  ).map(threadMergeEventFromRow);
}

export function isThreadMergeEventPending(db: Database, eventId: string): boolean {
  return query(db,
    "SELECT 1 FROM thread_merge_events WHERE id = ? AND delivery_state = 'pending'",
    [eventId],
  ).length > 0;
}

export function claimThreadMergeDispatchIntent(db: Database, eventId: string): boolean {
  return run(db,
    "UPDATE thread_merge_events SET delivery_state = 'intent' WHERE id = ? AND delivery_state = 'pending'",
    [eventId],
  ).changes === 1;
}

export function markThreadMergeEventDelivered(db: Database, eventId: string): void {
  run(db,
    `UPDATE thread_merge_events SET delivery_state = 'delivered'
     WHERE id = ? AND delivery_state IN ('pending', 'intent')`,
    [eventId],
  );
}

export function saveThreadTaskEvent(db: Database, event: ThreadTaskEventRecord): void {
  run(db,
    `INSERT OR IGNORE INTO thread_task_events(task_id, bot_uid, channel_id, created_at)
     VALUES(?, ?, ?, ?)`,
    [event.taskId, event.botUid, event.channelId, Date.now()],
  );
}

/**
 * Registers the durable notice for one terminal task. Called from the same transaction that
 * settles the task, so a crash after settlement cannot lose the notice. Independent dispatch,
 * Loop, and explicitly dispatched PR-auto tasks qualify; merge suppression and merge intent skip it.
 */
export function queueThreadTaskEvent(db: Database, taskId: string): void {
  const row = query(db,
    `SELECT t.bot_uid, t.channel_type, t.channel_id, t.message_id, t.relay_suppressed,
            t.prompt_started, COALESCE(l.merge_pending, 0) AS merge_pending,
            COALESCE((
              SELECT 1
              FROM source_watch_events AS e
              JOIN source_watches AS w ON w.id = e.watch_id AND w.bot_uid = t.bot_uid
              WHERE e.wake_task_id = t.id
                AND t.message_id = 'watch:event:' || w.id || ':' || e.id
                AND e.wake_status = 'dispatched'
                AND json_extract(w.spec_json, '$.purpose') = 'pr-review'
                AND json_extract(w.spec_json, '$.mode') = 'auto'
                AND t.prompt_started = 1
              LIMIT 1
            ), 0) AS pr_review_auto
     FROM tasks AS t
     LEFT JOIN thread_listens AS l
       ON l.bot_uid = t.bot_uid AND l.channel_id = t.channel_id
     WHERE t.id = ?`,
    [taskId],
  )[0];
  if (row === undefined || asNumber(row.channel_type) !== 5) return;
  const messageId = asString(row.message_id);
  const prReviewAuto = asNumber(row.pr_review_auto) === 1;
  if (!messageId.startsWith("dispatch:") && !messageId.startsWith("loop:") && !prReviewAuto) return;
  if (asNumber(row.relay_suppressed) !== 0 || asNumber(row.merge_pending) !== 0) return;
  saveThreadTaskEvent(db, {
    taskId,
    botUid: asString(row.bot_uid),
    channelId: asString(row.channel_id),
  });
}

export function getThreadTaskEvent(db: Database, taskId: string): ThreadTaskEventRecord | null {
  const row = query(db, "SELECT * FROM thread_task_events WHERE task_id = ?", [taskId])[0];
  return row ? threadTaskEventFromRow(row) : null;
}

export function listThreadTaskEvents(db: Database, botUid: string): ThreadTaskEventRecord[] {
  return query(db,
    "SELECT * FROM thread_task_events WHERE bot_uid = ? ORDER BY rowid",
    [botUid],
  ).map(threadTaskEventFromRow);
}

export function listPendingThreadTaskEvents(db: Database, botUid: string): ThreadTaskEventRecord[] {
  return query(db,
    `SELECT * FROM thread_task_events
     WHERE bot_uid = ? AND delivery_state = 'pending' ORDER BY created_at, rowid`,
    [botUid],
  ).map(threadTaskEventFromRow);
}

export function isThreadTaskEventPending(db: Database, taskId: string): boolean {
  return query(db,
    "SELECT 1 FROM thread_task_events WHERE task_id = ? AND delivery_state = 'pending'",
    [taskId],
  ).length > 0;
}

export function claimThreadTaskDispatchIntent(db: Database, taskId: string): boolean {
  return run(db,
    "UPDATE thread_task_events SET delivery_state = 'intent' WHERE task_id = ? AND delivery_state = 'pending'",
    [taskId],
  ).changes === 1;
}

export function markThreadTaskEventDelivered(db: Database, taskId: string): void {
  run(db,
    `UPDATE thread_task_events SET delivery_state = 'delivered'
     WHERE task_id = ? AND delivery_state IN ('pending', 'intent')`,
    [taskId],
  );
}

function threadListen(db: Database, botUid: string, channelId: string): ThreadListenRecord | null {
  const row = query(db,
    "SELECT * FROM thread_listens WHERE bot_uid = ? AND channel_id = ?",
    [botUid, channelId],
  )[0];
  return row ? threadListenFromRow(row) : null;
}

function threadListenFromRow(row: Record<string, unknown>): ThreadListenRecord {
  return {
    botUid: asString(row.bot_uid),
    channelId: asString(row.channel_id),
    creatorChannelType: asNumber(row.creator_channel_type) as 2 | 5,
    creatorChannelId: asString(row.creator_channel_id),
    threadName: asString(row.thread_name),
    listen: asString(row.listen) as ThreadListenLevel,
    mergePending: asNumber(row.merge_pending) !== 0,
  };
}

function threadTaskEventFromRow(row: Record<string, unknown>): ThreadTaskEventRecord {
  return {
    taskId: asString(row.task_id),
    botUid: asString(row.bot_uid),
    channelId: asString(row.channel_id),
  };
}

function threadMergeEventFromRow(row: Record<string, unknown>): ThreadMergeEventRecord {
  return {
    id: asString(row.id),
    botUid: asString(row.bot_uid),
    channelId: asString(row.channel_id),
    targetBranch: asString(row.target_branch),
    commit: typeof row.commit_hash === "string" ? row.commit_hash : null,
    removed: asNumber(row.removed) !== 0,
    archive: asString(row.archive) as ThreadMergeEventRecord["archive"],
  };
}
