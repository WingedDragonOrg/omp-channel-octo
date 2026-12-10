import { expect } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatTarget, InboundMessage } from "../../src/contracts.ts";
import {
  createQuestionDesk,
  type QuestionDesk,
  type QuestionDeskDeps,
  type TextQuestionConsumeOutcome,
  type TextQuestionRouteSnapshot,
} from "../../src/questions.ts";
import { splitUtf8, stableTextOutboxIds, type OutboxTextEnqueueReceipt } from "../../src/outbox.ts";
import { openChannelStore, type ChannelStore } from "../../src/store/index.ts";
import type { InboundClaim, TaskRecord } from "../../src/store/store-records.ts";
import { FakeTransport, inbound } from "./core-fakes.ts";
export const BOT_UID = "nonblocking-domain-bot";
export const OWNER_UID = "owner-1";
export const GROUP_TARGET: ChatTarget = { channelType: 2, channelId: "group-question" };
export const TARGET: ChatTarget = { channelType: 1, channelId: "question-owner" };

export function ownerMessage(
  messageId = "owner-text-answer",
  text = "answer",
  target: ChatTarget = TARGET,
): InboundMessage {
  return inbound({ ...target, messageId, senderId: OWNER_UID, text });
}

export async function flushMicrotasks(): Promise<void> {
  for (let index = 0; index < 20; index += 1) await Promise.resolve();
}



export async function withStore(
  name: string,
  run: (store: ChannelStore, root: string) => Promise<void>,
): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), `${name}-`));
  const store = await openChannelStore(root);
  store.setBotUid(BOT_UID);
  store.setOwnerId(BOT_UID, OWNER_UID);
  store.ensureBinding({
    botUid: BOT_UID,
    ...TARGET,
    sessionId: "session-1",
    sessionFile: null,
    cwd: root,
  });
  try {
    await run(store, root);
  } finally {
    store.close();
    await rm(root, { recursive: true, force: true });
  }
}

export function seedTask(store: ChannelStore, id: string, target: ChatTarget = TARGET): TaskRecord {
  const task: TaskRecord = {
    id,
    botUid: BOT_UID,
    ...target,
    messageId: `message-${id}`,
    senderId: OWNER_UID,
    text: `task-${id}`,
    sessionId: "session-1",
    cwd: "/tmp",
    state: "queued",
    resultText: null,
    errorText: null,
    messageSeq: 0,
    historyEligible: true,
    relaySuppressed: false,
  };
  const claim: InboundClaim = {
    botUid: BOT_UID,
    target,
    messageId: task.messageId,
    senderId: task.senderId,
    text: task.text,
    supported: true,
    kind: "task",
  };
  expect(store.acceptTask(claim, task)).toBe(true);
  return task;
}

export function seedQuestion(
  store: ChannelStore,
  id: string,
  task: TaskRecord,
  options: readonly string[] = [],
  extraPayload: Record<string, unknown> = {},
  target: ChatTarget = TARGET,
): void {
  const question = `question-${id}`;
  const optionRows = options.map((label) => ({ label }));
  const optionText = optionRows.map(({ label }, index) => `${index + 1}. ${label}`).join("\n");
  const text = `问题：${question}\n${optionText.length === 0 ? "" : `${optionText}\n`}${
    optionText.length === 0
      ? "直接回复即可，内容会作为答案返回。"
      : "直接回复选项编号作为答案，或自填答案。"
  }`;
  const outboxId = `ask-text:${id}`;
  store.createQuestion({
    id,
    taskId: task.id,
    botUid: BOT_UID,
    ...target,
    payload: JSON.stringify({
      sourceId: id,
      question,
      options: optionRows,
      multi: false,
      textOutboxIds: [outboxId],
      textOutboxHash: createHash("sha256").update(text).digest("hex"),
      ...extraPayload,
    }),
  });
  store.enqueueOutbox({
    id: outboxId,
    botUid: BOT_UID,
    ...target,
    taskId: task.id,
    kind: "text",
    text,
    path: null,
    fileKind: null,
    clientMsgNo: outboxId,
  });
  store.markOutboxSent(outboxId);
}


function enqueueTrackedText(
  store: ChannelStore,
  target: ChatTarget,
  text: string,
  taskId: string | null,
  stableIdPrefix: string,
): OutboxTextEnqueueReceipt {
  const chunks = splitUtf8(text);
  const ids = stableTextOutboxIds(stableIdPrefix, text);
  for (const [index, id] of ids.entries()) {
    const chunk = chunks[index]!;
    const existing = store.getOutbox(id);
    if (existing === null) {
      store.enqueueOutbox({
        id,
        botUid: BOT_UID,
        ...target,
        taskId,
        kind: "text",
        text: chunk,
        path: null,
        fileKind: null,
        clientMsgNo: id,
      });
    } else if (
      existing.botUid !== BOT_UID
      || existing.channelType !== target.channelType
      || existing.channelId !== target.channelId
      || existing.taskId !== taskId
      || existing.kind !== "text"
      || existing.text !== chunk
      || existing.clientMsgNo !== id
    ) {
      throw new Error("tracked question text identity conflicts with a different delivery");
    }
    if (store.getOutbox(id)?.state === "pending") store.markOutboxSent(id);
  }
  return {
    ids,
    wait: async (signal) => {
      if (signal.aborted) throw signal.reason;
      const rows = ids.map((id) => store.getOutbox(id));
      return rows.every((row) => row?.state === "sent") ? "sent" : "dead";
    },
  };
}

export function questionDesk(
  store: ChannelStore,
  transport: FakeTransport = new FakeTransport({ bot: { uid: BOT_UID, name: "Fixture" } }),
  operations: Promise<void>[] = [],
  memberAllowed = false,
): { desk: QuestionDesk; texts: string[]; wakeTexts: string[] } {
  const texts: string[] = [];
  const wakeTexts: string[] = [];
  const pendingNotices = new Map<string, string>();
  const deps: QuestionDeskDeps = {
    store,
    transport,
    botUid: () => BOT_UID,
    stopping: () => false,
    enqueueText: (_target, text) => { texts.push(text); },
    enqueueTrackedText: (target, text, taskId, stableIdPrefix) => {
      texts.push(text);
      return enqueueTrackedText(store, target, text, taskId, stableIdPrefix);
    },
    persistWakeTurn: (_message, text, sourceId) => {
      wakeTexts.push(text);
      return sourceId;
    },
    publishWakeTurn: () => {},
    persistNotice: (_message, text, sourceId) => {
      pendingNotices.set(sourceId, text);
      return sourceId;
    },
    publishNotice: () => {
      texts.push(...pendingNotices.values());
      pendingNotices.clear();
    },
    operationSet: (operation) => { operations.push(operation); },
    askTimeoutMs: () => 60_000,
    displayNames: async (uids) => new Map(uids.map((uid) => [uid, uid])),
    stopTurnForQuestion: () => {},
    wakeTurn: () => {},
    memberAnswerAllowed: () => memberAllowed,
  };
  return { desk: createQuestionDesk(deps), texts, wakeTexts };
}

export function durableQuestionDesk(
  store: ChannelStore,
  transport: FakeTransport,
  memberAllowed = false,
): {
  desk: QuestionDesk;
  wakeTaskIds: string[];
  publishedWakeTaskIds: string[];
  texts: string[];
  operations: Promise<void>[];
} {
  const wakeTaskIds: string[] = [];
  const publishedWakeTaskIds: string[] = [];
  const texts: string[] = [];
  const operations: Promise<void>[] = [];
  const desk = createQuestionDesk({
    store,
    transport,
    botUid: () => BOT_UID,
    stopping: () => false,
    enqueueText: (_target, text) => { texts.push(text); },
    enqueueTrackedText: (target, text, taskId, stableIdPrefix) => {
      texts.push(text);
      return enqueueTrackedText(store, target, text, taskId, stableIdPrefix);
    },
    persistWakeTurn: (message, text, sourceId) => {
      const taskId = `ask-wake:${sourceId}`;
      const messageId = `answer:${taskId}`;
      const senderId = store.getOwnerId(BOT_UID)?.trim() || BOT_UID;
      const binding = store.getBinding(BOT_UID, message);
      if (binding === null) throw new Error("question wake has no durable session binding");
      const task: TaskRecord = {
        id: taskId,
        botUid: BOT_UID,
        channelType: message.channelType,
        channelId: message.channelId,
        messageId,
        senderId,
        text,
        sessionId: binding.sessionId,
        cwd: binding.cwd,
        state: "queued",
        resultText: null,
        errorText: null,
        messageSeq: message.messageSeq,
        historyEligible: true,
        relaySuppressed: false,
      };
      const claim: InboundClaim = {
        botUid: BOT_UID,
        target: message,
        messageId,
        senderId,
        text,
        supported: true,
        kind: "task",
      };
      const existing = store.getTask(taskId);
      if (existing === null && !store.acceptTask(claim, task)) {
        throw new Error("question wake task could not be durably accepted");
      }
      const persisted = store.getTask(taskId);
      if (persisted === null || persisted.text !== text || persisted.messageId !== messageId) {
        throw new Error("stable question wake identity conflicts with a different task");
      }
      wakeTaskIds.push(taskId);
      return taskId;
    },
    publishWakeTurn: (taskId) => { publishedWakeTaskIds.push(taskId); },
    persistNotice: (_message, _text, sourceId) => sourceId,
    publishNotice: () => {},
    operationSet: (operation) => { operations.push(operation); },
    askTimeoutMs: () => 60_000,
    displayNames: async (uids) => new Map(uids.map((uid) => [uid, uid])),
    stopTurnForQuestion: () => {},
    wakeTurn: () => {},
    memberAnswerAllowed: () => memberAllowed,
  });
  return { desk, wakeTaskIds, publishedWakeTaskIds, texts, operations };
}


export function persistQuestionAnswer(
  desk: QuestionDesk,
  message: InboundMessage,
  text: string,
  snapshot: Extract<TextQuestionRouteSnapshot, { kind: "questions" }>,
  invalidation?: "session-switched",
): TextQuestionConsumeOutcome {
  const prepared = desk.prepareTextSnapshot(message, text, snapshot, invalidation);
  if (!prepared.persist()) throw new Error("question answer persistence refused");
  return prepared.publishAfterCommit();
}
