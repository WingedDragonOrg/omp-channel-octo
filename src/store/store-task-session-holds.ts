/** Durable exact-session holds for task outcomes whose worker exit is unconfirmed. */

import { Database } from "bun:sqlite";
import type { TaskSessionHoldRecord } from "./store-records.ts";
import { asNumber, asString, query, run } from "./store-schema.ts";
import { cancelTaskQuestions } from "./store-questions.ts";
import { queueThreadTaskEvent } from "./store-thread-listen.ts";
import { transaction } from "./store-schema.ts";

export function saveTaskSessionHold(db: Database, hold: TaskSessionHoldRecord): void {
  run(db,
    `INSERT INTO task_session_holds(
       task_id, bot_uid, channel_type, channel_id, session_id, schedule_order, created_at
     ) VALUES(?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(task_id, session_id) DO UPDATE SET
       bot_uid = excluded.bot_uid,
       channel_type = excluded.channel_type,
       channel_id = excluded.channel_id,
       schedule_order = excluded.schedule_order`,
    [
      hold.taskId,
      hold.botUid,
      hold.channelType,
      hold.channelId,
      hold.sessionId,
      hold.scheduleOrder,
      Date.now(),
    ],
  );
}

export function listTaskSessionHolds(db: Database, botUid: string): TaskSessionHoldRecord[] {
  return query(db,
    `SELECT * FROM task_session_holds WHERE bot_uid = ? ORDER BY schedule_order, created_at, task_id`,
    [botUid],
  ).map(row => ({
    taskId: asString(row.task_id),
    botUid: asString(row.bot_uid),
    channelType: asNumber(row.channel_type) as TaskSessionHoldRecord["channelType"],
    channelId: asString(row.channel_id),
    sessionId: asString(row.session_id),
    scheduleOrder: asNumber(row.schedule_order),
  }));
}

export function deleteTaskSessionHold(db: Database, taskId: string, sessionId: string): void {
  run(db,
    "DELETE FROM task_session_holds WHERE task_id = ? AND session_id = ?",
    [taskId, sessionId],
  );
}

/** Settle a task as unknown without making its prompt replayable after restart. */
export function markTaskOutcomeUnknown(
  db: Database,
  taskId: string,
  errorText: string,
  retainSession: boolean,
): boolean {
  return transaction(db, () => {
    const row = query(db,
      `SELECT bot_uid, channel_type, channel_id, session_id, schedule_order, state
       FROM tasks WHERE id = ?`,
      [taskId],
    )[0];
    if (row === undefined) return false;
    const state = asString(row.state);
    if (state !== "queued" && state !== "started" && state !== "completed") return false;
    const changed = run(db,
      `UPDATE tasks SET state = 'failed', finished_at = ?, error_text = ?,
         result_text = NULL, final_result_text = NULL, stop_intent = NULL
       WHERE id = ? AND state IN ('queued', 'started', 'completed')`,
      [Date.now(), errorText, taskId],
    ).changes === 1;
    if (!changed) return false;
    if (retainSession) {
      saveTaskSessionHold(db, {
        taskId,
        botUid: asString(row.bot_uid),
        channelType: asNumber(row.channel_type) as TaskSessionHoldRecord["channelType"],
        channelId: asString(row.channel_id),
        sessionId: asString(row.session_id),
        scheduleOrder: asNumber(row.schedule_order),
      });
    }
    queueThreadTaskEvent(db, taskId);
    cancelTaskQuestions(db, taskId, "ended");
    return true;
  });
}
