import { createHash } from "node:crypto";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChannelStore } from "../src/store/index.ts";
import { openChannelStore } from "../src/store/index.ts";
import type { InboundClaim, OutboxInsert, TaskRecord, TaskSettlementReceiptRecord } from "../src/store/store-records.ts";

const botUid = "bot-settlement-receipt";
const target = { channelId: "settlement-receipt", channelType: 1 as const };

function taskFor(overrides: Partial<TaskRecord> = {}): TaskRecord {
  return {
    id: "task-settlement-receipt",
    botUid,
    ...target,
    messageId: "message-settlement-receipt",
    senderId: "owner-1",
    text: "run settlement receipt test",
    sessionId: "session-settlement-receipt",
    cwd: "/tmp/settlement-receipt",
    state: "queued",
    resultText: null,
    errorText: null,
    messageSeq: 0,
    historyEligible: true,
    relaySuppressed: false,
    ...overrides,
  };
}

test("runtime task settlement receipt is durably drafted with terminal output and survives release recovery", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-task-settlement-receipt-"));
  const stateDir = join(root, "state");
  let store: ChannelStore | undefined;
  try {
    await mkdir(stateDir, { recursive: true });
    store = await openChannelStore(stateDir);
    const task = taskFor();
    const claim: InboundClaim = {
      botUid,
      target,
      messageId: task.messageId,
      senderId: task.senderId,
      text: task.text,
      supported: true,
      kind: "task",
    };
    expect(store.acceptTask(claim, task)).toBe(true);
    expect(store.markStarted(task.id)).toBe(true);
    store.markTaskPromptStarted(task.id, task.sessionId);
    store.markTaskPromptAccepted(task.id);
    store.markTaskHostCallTrackingStarted(task.id);
    const output: OutboxInsert = {
      id: "outbox-settlement-final",
      botUid,
      channelId: target.channelId,
      channelType: target.channelType,
      taskId: task.id,
      kind: "text",
      text: "persisted final output",
      path: null,
      fileKind: null,
      clientMsgNo: "outbox-client-message",
    };
    store.enqueueOutbox(output);

    const settledBy = {
      runtimeId: "runtime-settlement-receipt",
      runId: "run-settlement-receipt",
      dispatchId: task.id,
    };
    const hostCall = {
      runtimeCallId: "runtime-call-settlement",
      runtimeId: settledBy.runtimeId,
      runId: settledBy.runId,
      dispatchId: task.id,
      toolCallId: null,
      toolName: "ask",
    };
    expect(store.beginTaskHostToolCall(task.id, hostCall)).toBe("execute");
    expect(store.beginTaskHostToolCall(task.id, hostCall)).toBe("pending");
    const hostResultHash = createHash("sha256").update("private answer").digest("hex");
    expect(store.settleTaskHostToolCall(task.id, {
      ...hostCall,
      state: "returned",
      resultHash: hostResultHash,
    })).toBe(true);
    expect(store.beginTaskHostToolCall(task.id, hostCall)).toBe("settled");
    store.markCompleted(task.id, "persisted final output", settledBy);
    const draftedReceipts = store.listTaskSettlementReceipts(botUid);
    expect(draftedReceipts).toHaveLength(1);
    expect(draftedReceipts[0]).toMatchObject({ taskId: task.id, settledBy, runs: [] });

    const db = new Database(join(stateDir, "channel.sqlite"));
    try {
      const row = db.query(
        "SELECT state, result_text, settlement_receipt_json FROM tasks WHERE id = ?",
      ).get(task.id) as {
        state: string;
        result_text: string | null;
        settlement_receipt_json: string | null;
      } | null;
      expect(row).not.toBeNull();
      expect(row).toMatchObject({ state: "completed", result_text: "persisted final output" });
      expect(JSON.parse(row!.settlement_receipt_json ?? "null")).toMatchObject({
        taskId: task.id,
        terminalState: "completed",
        settledBy,
        runs: [],
      });
      const drafted = JSON.parse(row!.settlement_receipt_json ?? "null") as TaskSettlementReceiptRecord;
      expect(drafted).toMatchObject({
        taskId: task.id,
        terminalState: "completed",
        settledBy,
        runs: [],
        outputs: [{
          outboxId: output.id,
          kind: "text",
          deliveryState: "pending",
          streamMessageId: null,
          streamFinal: null,
        }],
        hostCalls: [{
          runtimeCallId: hostCall.runtimeCallId,
          runtimeId: hostCall.runtimeId,
          runId: hostCall.runId,
          dispatchId: hostCall.dispatchId,
          toolCallId: null,
          toolName: "ask",
          state: "returned",
          resultHash: hostResultHash,
        }],
      });
      expect(JSON.stringify(drafted)).not.toContain("private answer");
    } finally {
      db.close();
    }

    const resultHash = createHash("sha256").update("persisted final output").digest("hex");
    const receipt: TaskSettlementReceiptRecord = {
      taskId: task.id,
      terminalState: "completed",
      resultHash,
      settledBy,
      runs: [{
        runtimeId: settledBy.runtimeId,
        runId: settledBy.runId,
        stage: "exited-confirmed",
        process: { pid: 4210, pgid: 4210, identity: "fixture-process-identity" },
        dispatches: [{ dispatchId: task.id, state: "completed" }],
      }],
      ...store.getTaskSettlementEvidence(task.id),
    };
    expect(store.saveTaskSettlementReceipt({ ...receipt, resultHash: "0".repeat(64) })).toBe(false);
    expect(store.saveTaskSettlementReceipt(receipt)).toBe(true);

    store.close();
    store = await openChannelStore(stateDir);
    expect(store.listTaskSettlementReceipts(botUid)).toEqual([receipt]);
    expect(store.markTaskSettlementReceiptReleased(task.id, resultHash)).toBe(true);
    expect(store.listTaskSettlementReceipts(botUid)).toEqual([]);
    expect(store.getTaskSettlementReceipt(botUid, task.id)).toEqual(receipt);
    expect(store.markTaskSettlementReceiptReleased(task.id, resultHash)).toBe(false);
  } finally {
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});
test("not-spawned receipt without dispatch uses null settledBy and rejects dispatched history", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-task-settlement-not-spawned-"));
  const stateDir = join(root, "state");
  let store: ChannelStore | undefined;
  try {
    await mkdir(stateDir, { recursive: true });
    store = await openChannelStore(stateDir);
    const task = taskFor({
      id: "task-settlement-not-spawned",
      messageId: "message-settlement-not-spawned",
      text: "worker failed before prompt dispatch",
    });
    const claim: InboundClaim = {
      botUid,
      target,
      messageId: task.messageId,
      senderId: task.senderId,
      text: task.text,
      supported: true,
      kind: "task",
    };
    expect(store.acceptTask(claim, task)).toBe(true);
    expect(store.markStarted(task.id)).toBe(true);
    store.markTaskHostCallTrackingStarted(task.id);
    const errorText = "OMP worker startup failed";
    store.markFailed(task.id, errorText, null);

    const db = new Database(join(stateDir, "channel.sqlite"));
    try {
      const row = db.query(
        "SELECT state, error_text, settlement_receipt_json FROM tasks WHERE id = ?",
      ).get(task.id) as {
        state: string;
        error_text: string;
        settlement_receipt_json: string;
      } | null;
      expect(row).toMatchObject({ state: "failed", error_text: errorText });
      expect(JSON.parse(row!.settlement_receipt_json)).toMatchObject({ settledBy: null, runs: [] });
    } finally {
      db.close();
    }

    const receipt: TaskSettlementReceiptRecord = {
      taskId: task.id,
      terminalState: "failed",
      resultHash: createHash("sha256").update(errorText).digest("hex"),
      settledBy: null,
      runs: [{
        runtimeId: "runtime-not-spawned",
        runId: "run-not-spawned",
        stage: "not-spawned",
        process: null,
        dispatches: [],
      }],
      ...store.getTaskSettlementEvidence(task.id),
    };
    expect(store.saveTaskSettlementReceipt(receipt)).toBe(true);
    expect(store.listTaskSettlementReceipts(botUid)).toContainEqual(receipt);
    const claimOnlyTask = taskFor({
      id: "task-settlement-claim-only",
      messageId: "message-settlement-claim-only",
      text: "worker was never created",
    });
    const claimOnlyClaim: InboundClaim = {
      botUid,
      target,
      messageId: claimOnlyTask.messageId,
      senderId: claimOnlyTask.senderId,
      text: claimOnlyTask.text,
      supported: true,
      kind: "task",
    };
    expect(store.acceptTask(claimOnlyClaim, claimOnlyTask)).toBe(true);
    expect(store.markStarted(claimOnlyTask.id)).toBe(true);
    store.markTaskHostCallTrackingStarted(claimOnlyTask.id);
    const claimOnlyError = "runtime claim remained before worker creation";
    store.markFailed(claimOnlyTask.id, claimOnlyError, null);
    const claimOnlyReceipt: TaskSettlementReceiptRecord = {
      taskId: claimOnlyTask.id,
      terminalState: "failed",
      resultHash: createHash("sha256").update(claimOnlyError).digest("hex"),
      settledBy: null,
      runs: [],
      ...store.getTaskSettlementEvidence(claimOnlyTask.id),
    };
    expect(store.saveTaskSettlementReceipt(claimOnlyReceipt)).toBe(true);
    expect(store.listTaskSettlementReceipts(botUid)).toContainEqual(claimOnlyReceipt);
    expect(store.saveTaskSettlementReceipt({
      ...receipt,
      runs: [{
        ...receipt.runs[0]!,
        dispatches: [{ dispatchId: task.id, state: "unknown" }],
      }],
    })).toBe(false);
  } finally {
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});
