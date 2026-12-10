import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { rm } from "node:fs/promises";
import { join } from "node:path";
import type { BotCardAction, ChatTarget, InboundMessage } from "../src/contracts";
import { createQuestionDesk, type QuestionDesk } from "../src/questions";
import { openChannelStore, type ChannelStore } from "../src/store";
import type { InboundClaim, OutboxInsert, TaskRecord } from "../src/store/store-records.ts";
import { splitUtf8, stableTextOutboxIds, type OutboxTextEnqueueReceipt } from "../src/outbox.ts";
import {
  FakeTransport,
  type CoreHarness,
  cardActionEvent,
  closeCoreHarness,
  createCoreHarness,
  inbound,
  waitForStatus,
} from "./fixtures/core-fakes";

/**
 * 重启前后的 ask：第一段进程用真服务把问题发出去然后停机，第二段进程用真 store、真卡片构造
 * 认领遗留问题行（服务侧端口换成记录器；`beginRecovery` 由服务在 worker.resume 前调用）。
 */
const TARGET: ChatTarget = { channelId: "dm-restart-question", channelType: 1 };
const OWNER = "owner-1";
const BOT_UID = "bot-restart-question";

/** 一次 ask 的参数：续跑里 OMP 重新发起的就是同一份。 */
function args(questions: Array<Record<string, unknown>>): Record<string, unknown> {
  return { questions };
}

type Answers = Array<{ id: string; questionId: string; answer: string; answeredBy: string | null }>;

function answers(json: string): Answers {
  return (JSON.parse(json) as { answers: Answers }).answers;
}

interface InterruptedAsk {
  readonly root: string;
  readonly stateDir: string;
  readonly questionIds: readonly string[];
  readonly cardMessageId: string;
  /** 停机前那段进程的传输记录：卡片发送与改写都留在这里。 */
  readonly transport: FakeTransport;
}

/**
 * 第一段进程：真服务里发起一次 ask，随后按停机收场（`closeCoreHarness` → `service.stop()`）。
 * 停机只撤回内存等待者，问题行与卡片留在库里，交给恢复端认领。
 */
async function interruptAsk(
  questions: Array<Record<string, unknown>>,
  options: {
    /** OMP 给这次工具调用的身份：宿主把它透传给 `ask`，retry 重执行时同一个 id。 */
    toolCallId?: string;
    /** 只拒绝首次整组卡：用于模拟旧部署回退到逐题卡片的中断。 */
    refuseSetCard?: boolean;
    beforeStop?: (harness: CoreHarness) => Promise<void>;
  } = {},
): Promise<InterruptedAsk> {
  const transport = new FakeTransport({ bot: { uid: BOT_UID, name: "Fixture Bot" } });
  transport.cardSupported = true;
  if (options.refuseSetCard) {
    let refused = false;
    transport.cardSendRefusal = () => {
      if (refused) return false;
      refused = true;
      return true;
    };
  }
  const harness = await createCoreHarness({
    transport,
    ask: { timeoutMs: 600_000 },
    prompt: async ({ promptContext }) => {
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      try {
        await ask.execute(args(questions), new AbortController().signal, options.toolCallId);
      } catch {
        // 停机撤回了等待：问题保持待答，由恢复端认领。
      }
    },
  });
  let questionIds: string[] = [];
  let cardMessageId: string | null = null;
  try {
    await harness.service.submitInbound(
      inbound({ messageId: "restart-ask", ...TARGET, text: "ask the owner" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      TARGET,
      (status) => status.pendingQuestionIds.length === questions.length,
    );
    questionIds = [...pending.pendingQuestionIds];
    cardMessageId = transport.sentCards[0]?.messageId ?? null;
    await options.beforeStop?.(harness);
  } finally {
    await closeCoreHarness(harness, { remove: false });
  }
  if (cardMessageId === null) throw new Error("ask card was not sent");
  return { root: harness.root, stateDir: harness.stateDir, questionIds, cardMessageId, transport };
}

interface DeskRecord {
  readonly texts: Array<{ target: ChatTarget; text: string; taskId: string | null }>;
  readonly wakes: Array<{ target: ChatTarget; text: string; taskId?: string }>;
  readonly persistedNotices: Array<{ id: string; messageId: string }>;
  readonly notices: Array<{ id: string; target: ChatTarget; text: string }>;
  readonly stops: string[];
  /** 每次停回合交出的待取消旧问题行：服务侧本应与停止意图写进同一事务。 */
  readonly stopIntents: Array<{ taskId: string; ids: readonly string[] }>;
}

function enqueueQuestionText(
  store: ChannelStore,
  record: DeskRecord,
  target: ChatTarget,
  text: string,
  taskId: string,
  stableIdPrefix: string,
): OutboxTextEnqueueReceipt {
  const chunks = splitUtf8(text);
  const ids = stableTextOutboxIds(stableIdPrefix, text);
  for (const [index, id] of ids.entries()) {
    const chunk = chunks[index]!;
    const existing = store.getOutbox(id);
    if (existing === null) {
      const outbox: OutboxInsert = {
        id,
        botUid: BOT_UID,
        ...target,
        taskId,
        kind: "text",
        text: chunk,
        path: null,
        fileKind: null,
        clientMsgNo: id,
      };
      store.enqueueOutbox(outbox);
    } else if (
      existing.botUid !== BOT_UID
      || existing.channelType !== target.channelType
      || existing.channelId !== target.channelId
      || existing.taskId !== taskId
      || existing.kind !== "text"
      || existing.text !== chunk
      || existing.clientMsgNo !== id
    ) {
      throw new Error("stable question text identity conflicts with different content");
    }
    if (store.getOutbox(id)?.state === "pending") store.markOutboxSent(id);
  }
  record.texts.push({ target, text, taskId });
  return {
    ids,
    wait: async (signal) => {
      if (signal.aborted) throw signal.reason ?? new Error("question text wait aborted");
      return ids.every((id) => store.getOutbox(id)?.state === "sent") ? "sent" : "dead";
    },
  };
}

/** 第二段进程的问答子系统：真 store、真卡片构造，服务侧端口换成记录器。 */
function resumeDesk(
  store: ChannelStore,
  options: {
    stopping?: boolean;
    timeoutMs?: number;
    transport?: FakeTransport;
    memberAnswerAllowed?: () => boolean;
    onTrackedText?: (text: string) => void;
  } = {},
) {
  const transport = options.transport ?? new FakeTransport({ bot: { uid: BOT_UID, name: "Fixture Bot" } });
  transport.cardSupported = true;
  const record: DeskRecord = { texts: [], wakes: [], persistedNotices: [], notices: [], stops: [], stopIntents: [] };
  const desk = createQuestionDesk({
    store,
    transport,
    botUid: () => BOT_UID,
    stopping: () => options.stopping ?? false,
    enqueueText: (target, text, taskId) => {
      record.texts.push({ target, text, taskId });
    },
    enqueueTrackedText: (target, text, taskId, stableIdPrefix) => {
      const receipt = enqueueQuestionText(store, record, target, text, taskId, stableIdPrefix);
      options.onTrackedText?.(text);
      return receipt;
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
        channelId: message.channelId,
        channelType: message.channelType,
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
      if (
        persisted === null
        || persisted.botUid !== BOT_UID
        || persisted.channelType !== message.channelType
        || persisted.channelId !== message.channelId
        || persisted.messageId !== messageId
        || persisted.text !== text
      ) {
        throw new Error("stable question wake identity conflicts with different task");
      }
      return taskId;
    },
    publishWakeTurn: (taskId) => {
      const task = store.getTask(taskId);
      if (task === null) throw new Error("durable question wake task disappeared before publication");
      record.wakes.push({
        target: { channelType: task.channelType, channelId: task.channelId },
        text: task.text,
        taskId,
      });
    },
    persistNotice: (message, text, sourceId) => {
      const id = `ask-notice:${sourceId}`;
      const existing = store.getOutbox(id);
      if (existing === null) {
        const notice: OutboxInsert = {
          id,
          botUid: BOT_UID,
          channelType: message.channelType,
          channelId: message.channelId,
          taskId: null,
          kind: "text",
          text,
          path: null,
          fileKind: null,
          clientMsgNo: `${id}:client`,
        };
        store.enqueueOutbox(notice);
      } else if (
        existing.botUid !== BOT_UID
        || existing.channelType !== message.channelType
        || existing.channelId !== message.channelId
        || existing.kind !== "text"
        || existing.taskId !== null
        || existing.text !== text
      ) {
        throw new Error("stable question notice identity conflicts with different content");
      }
      record.persistedNotices.push({ id, messageId: message.messageId });
      return id;
    },
    publishNotice: (message) => {
      for (const effect of record.persistedNotices) {
        if (effect.messageId !== message.messageId || record.notices.some(({ id }) => id === effect.id)) continue;
        const notice = store.getOutbox(effect.id);
        if (notice === null) throw new Error("durable question notice disappeared before publication");
        record.notices.push({
          id: notice.id,
          target: { channelType: notice.channelType, channelId: notice.channelId },
          text: notice.text ?? "",
        });
      }
    },
    operationSet: () => {},
    askTimeoutMs: () => options.timeoutMs ?? 600_000,
    displayNames: async (uids) => new Map(uids.map((uid) => [uid, uid])),
    stopTurnForQuestion: (taskId, cancelQuestionIds) => {
      record.stops.push(taskId);
      record.stopIntents.push({ taskId, ids: cancelQuestionIds });
    },
    wakeTurn: (target, text) => {
      record.wakes.push({ target, text });
    },
    memberAnswerAllowed: options.memberAnswerAllowed ?? (() => false),
  });
  return { desk, transport, record };
}

async function consumeCurrentText(
  desk: QuestionDesk,
  message: InboundMessage,
  text: string,
): Promise<boolean> {
  const snapshot = desk.captureTextRoute(message);
  if (snapshot.kind === "none") return false;
  const prepared = desk.prepareTextSnapshot(message, text, snapshot);
  if (!prepared.persist()) return false;
  return prepared.publishAfterCommit() !== "none";
}

/** 恢复端的任务行：同一个聊天最后持久接受的那个。 */
function latestTask(store: ChannelStore): TaskRecord {
  const task = store.getLatestTask(BOT_UID, TARGET);
  if (task === null) throw new Error("task row missing");
  return task;
}

/** 一张卡片里的已回复行，按其 runs 拼回整句（回复者名字是独立的 run）。 */
function answeredLines(card: Record<string, unknown>): string[] {
  const body = Array.isArray(card.body) ? (card.body as Record<string, unknown>[]) : [];
  return body.flatMap((element) => {
    if (element.type !== "RichTextBlock" || !Array.isArray(element.inlines)) return [];
    return [(element.inlines as Record<string, unknown>[]).map((run) => String(run.text ?? "")).join("")];
  });
}

/** 一次卡片点击，按 Bot 事件队列交付的形状。 */
function click(messageId: string, actionId: string, inputs: Record<string, string> = {}): BotCardAction {
  return {
    messageId,
    channelType: TARGET.channelType,
    channelId: TARGET.channelId,
    actionId,
    operatorUid: OWNER,
    inputs,
  };
}

async function withStore<T>(interrupted: InterruptedAsk, work: (store: ChannelStore) => Promise<T>): Promise<T> {
  const store = await openChannelStore(interrupted.stateDir);
  try {
    return await work(store);
  } finally {
    store.close();
    await rm(interrupted.root, { recursive: true, force: true });
  }
}

const SINGLE = [
  {
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  },
];
const SET = [
  { id: "target", question: "Which deployment target?", options: [{ label: "staging" }, { label: "production" }] },
  { id: "window", question: "When do we ship?" },
];
const EDITOR = [
  {
    id: "editor-value",
    question: "Edit the configuration value",
    defaultValue: "before restart",
    allowEmpty: true,
  },
];

const SELECT = [
  {
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  },
];
const SELECT_ONLY = [{ ...SELECT[0]!, allowFreeText: false }];

test("停机不吊销待答问题：同一原生 toolCallId 跨进程认领原行，原卡片点击照旧作答", async () => {
  const toolCallId = "call-pending-restart-replay";
  const interrupted = await interruptAsk(SINGLE, { toolCallId });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const [row] = store.listTaskQuestions(task.id);
    if (row === undefined) throw new Error("question row missing");
    expect(row.state).toBe("pending");
    expect(row.cardMessageId).toBe(interrupted.cardMessageId);

    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, toolCallId);

    // 认领：不新建行、不重发卡。
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([row.id]);
    expect(transport.sentCards).toHaveLength(0);

    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: row.id, answer: "2", answeredBy: OWNER },
    ]);
    // 改写的是原来那张卡，没有第二张。
    const edit = await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    expect(edit.cardSeq).toBeGreaterThan(1);
    expect(transport.sentCards).toHaveLength(0);
  });
});

test("an exact trusted owner replay upgrades a legacy approval row without treating model fields as authority", async () => {
  const toolCallId = "call-legacy-owner-audience";
  const modelQuestion = [{ ...SINGLE[0]!, audience: "owner" }];
  const interrupted = await interruptAsk(modelQuestion, { toolCallId });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const row = store.getQuestion(interrupted.questionIds[0]!);
    if (row === null) throw new Error("legacy approval question row missing");
    expect(JSON.parse(row.payload)).not.toHaveProperty("audience");

    const { desk } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(
      task,
      TARGET,
      args(SINGLE),
      new AbortController().signal,
      toolCallId,
      "owner",
    );
    expect(JSON.parse(store.getQuestion(row.id)!.payload)).toMatchObject({ audience: "owner" });

    const member = inbound({
      ...TARGET,
      messageId: "member-legacy-approval-text",
      senderId: "member-2",
      text: "1",
    });
    expect(desk.captureTextRoute(member)).toEqual({ kind: "none" });
    const owner = inbound({
      ...TARGET,
      messageId: "owner-legacy-approval-text",
      senderId: OWNER,
      text: "2",
    });
    const snapshot = desk.captureTextRoute(owner);
    expect(snapshot).toEqual({ kind: "questions", questionIds: [row.id] });
    if (snapshot.kind !== "questions") throw new Error("owner approval question snapshot missing");
    const prepared = desk.prepareTextSnapshot(owner, "2", snapshot);
    expect(prepared.persist()).toBe(true);
    expect(prepared.publishAfterCommit()).toBe("answered");
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: row.id, answer: "2", answeredBy: OWNER },
    ]);
  });
});

test("a legacy per-question text receipt is reused after restart, then only the remaining question is shown", async () => {
  const toolCallId = "call-legacy-per-question-text";
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "seed-only-for-task" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const oldQuestion = store.getQuestion(interrupted.questionIds[0]!);
    if (oldQuestion === null) throw new Error("seed question row missing");
    expect(store.cancelQuestion(oldQuestion.id, "ended")).toBe(true);

    const legacyText = [
      "问题 1/2：Which deployment target?",
      "1. staging\n2. production",
      "直接回复本消息即作为整组答案（一次回答全部问题）；也可以点击卡片一次提交。",
    ].join("\n");
    const seedRecord: DeskRecord = {
      texts: [],
      wakes: [],
      persistedNotices: [],
      notices: [],
      stops: [],
      stopIntents: [],
    };
    const receipt = enqueueQuestionText(
      store,
      seedRecord,
      TARGET,
      legacyText,
      task.id,
      "ask-text:legacy-first-question",
    );
    const firstId = `${task.id}:legacy-first`;
    const secondId = `${task.id}:legacy-second`;
    const questionPayload = (id: string, question: Record<string, unknown>, index: number) => ({
      id,
      sourceId: question.id,
      question: question.question,
      ...(question.options === undefined ? {} : { options: question.options }),
      multi: question.multi === true,
      askGroup: toolCallId,
      toolCallId,
      cardIndex: index,
      cardSize: SET.length,
    });
    const firstPayload = {
      ...questionPayload(firstId, SET[0]!, 1),
      textOutboxIds: receipt.ids,
      textOutboxHash: createHash("sha256").update(legacyText).digest("hex"),
    };
    store.createQuestion({
      id: firstId,
      taskId: task.id,
      botUid: BOT_UID,
      ...TARGET,
      payload: JSON.stringify(firstPayload),
    });
    store.createQuestion({
      id: secondId,
      taskId: task.id,
      botUid: BOT_UID,
      ...TARGET,
      payload: JSON.stringify(questionPayload(secondId, SET[1]!, 2)),
    });

    const secondTextQueued = Promise.withResolvers<void>();
    const { desk, transport, record } = resumeDesk(store, {
      onTrackedText: (text) => {
        if (text.includes("When do we ship?")) secondTextQueued.resolve();
      },
    });
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SET), new AbortController().signal, toolCallId);
    expect(record.texts).toEqual([]);
    expect(transport.sentCards).toHaveLength(0);

    const firstReply = inbound({
      messageId: "legacy-first-question-answer",
      ...TARGET,
      senderId: OWNER,
      text: "1",
    });
    expect(desk.captureTextRoute(firstReply)).toEqual({ kind: "questions", questionIds: [firstId] });
    expect(await consumeCurrentText(desk, firstReply, "1")).toBe(true);
    await secondTextQueued.promise;
    expect(record.texts).toHaveLength(1);
    expect(record.texts[0]!.text).toContain("When do we ship?");
    expect(record.texts[0]!.text).not.toContain("Which deployment target?");
    expect(record.texts[0]!.text).not.toContain("整组答案");

    const secondReply = inbound({
      messageId: "legacy-second-question-answer",
      ...TARGET,
      senderId: OWNER,
      text: "tonight",
    });
    expect(desk.captureTextRoute(secondReply)).toEqual({ kind: "questions", questionIds: [secondId] });
    expect(await consumeCurrentText(desk, secondReply, "tonight")).toBe(true);
    expect(answers(await call)).toEqual([
      { id: "target", questionId: firstId, answer: "1", answeredBy: OWNER },
      { id: "window", questionId: secondId, answer: "tonight", answeredBy: OWNER },
    ]);
  });
});

test("a bound single-question card is not resent while the recovered set continues with its remaining question", async () => {
  const toolCallId = "call-single-card-recovery";
  const interrupted = await interruptAsk(SET, { toolCallId, refuseSetCard: true });
  expect(interrupted.transport.sentCards).toHaveLength(1);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const firstId = interrupted.questionIds[0]!;
    const secondId = interrupted.questionIds[1]!;
    expect(store.getQuestion(firstId!)?.cardMessageId).toBe(interrupted.cardMessageId);
    expect(store.getQuestion(secondId!)?.cardMessageId).toBeNull();

    const { desk, transport, record } = resumeDesk(store);
    transport.cardMessageIdPrefix = "recovery-card";
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SET), new AbortController().signal, toolCallId);
    expect(transport.sentCards).toHaveLength(0);
    expect(record.texts).toEqual([]);

    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_1"))).toBe("handled");
    const remaining = await transport.waitForCardSend(() => true);
    expect(transport.sentCards).toHaveLength(1);
    expect(remaining.messageId).not.toBe(interrupted.cardMessageId);
    expect(store.getQuestion(firstId!)?.cardMessageId).toBe(interrupted.cardMessageId);
    expect(store.getQuestion(secondId!)?.cardMessageId).toBe(remaining.messageId);
    expect(await desk.answerFromCard(click(remaining.messageId, "ask_submit", { ask_text: "tonight" })))
      .toBe("handled");
    expect(answers(await call)).toEqual([
      { id: "target", questionId: firstId, answer: "1", answeredBy: OWNER },
      { id: "window", questionId: secondId, answer: "tonight", answeredBy: OWNER },
    ]);
  });
});
test("editor defaults and explicit empty answers survive restart recovery", async () => {
  const interrupted = await interruptAsk(EDITOR);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const [row] = store.listTaskQuestions(task.id);
    if (row === undefined) throw new Error("editor question row missing");
    expect(JSON.parse(row.payload)).toMatchObject({
      defaultValue: "before restart",
      allowEmpty: true,
    });

    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(EDITOR), new AbortController().signal);
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([row.id]);
    expect(transport.sentCards).toHaveLength(0);
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_submit", { ask_empty: "empty" })))
      .toBe("handled");
    expect(answers(await call)).toEqual([
      { id: "editor-value", questionId: row.id, answer: "", answeredBy: OWNER },
    ]);
    await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
  });
});

test("a no-Other select remains strict and answerable after restart", async () => {
  const interrupted = await interruptAsk(SELECT_ONLY);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const [row] = store.listTaskQuestions(task.id);
    if (row === undefined) throw new Error("select question row missing");
    expect(JSON.parse(row.payload)).toMatchObject({ allowFreeText: false });
    expect(JSON.stringify(interrupted.transport.sentCards[0]!.frame.card)).not.toContain("Input.Text");

    const { desk, transport, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SELECT_ONLY), new AbortController().signal);
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([row.id]);
    expect(transport.sentCards).toHaveLength(0);

    expect(await consumeCurrentText(
      desk,
      inbound({ messageId: "restart-select-write-in", ...TARGET, text: "write-in" }),
      "write-in",
    )).toBe(true);
    expect(store.getQuestion(row.id)?.state).toBe("pending");
    expect(record.wakes).toEqual([]);
    expect(record.notices.map(({ text }) => text).join("\n"))
      .toContain("答案无效：此题只接受有效选项编号");

    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_submit", {
      ask_choices: "2",
    }))).toBe("handled");
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: row.id, answer: "2", answeredBy: OWNER },
    ]);
  });
});

test("recovery identity does not reuse a select row when allowFreeText changes", async () => {
  const interrupted = await interruptAsk(SELECT);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const originalId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const abort = new AbortController();
    const call = desk.askQuestions(task, TARGET, args(SELECT_ONLY), abort.signal);
    const fresh = await transport.waitForCardSend(() => true);

    const rows = store.listTaskQuestions(task.id);
    expect(rows).toHaveLength(2);
    expect(rows[0]?.id).toBe(originalId);
    expect(rows[1]?.id).not.toBe(originalId);
    expect(JSON.parse(rows[1]?.payload ?? "{}")).toMatchObject({ allowFreeText: false });
    expect(JSON.stringify(fresh.frame.card)).not.toContain("Input.Text");

    abort.abort();
    await expect(call).rejects.toThrow();
  });
});

test.each([
  {
    field: "defaultValue",
    changed: [{ ...EDITOR[0]!, defaultValue: "after restart" }],
    expectedValue: "after restart",
  },
  {
    field: "allowEmpty",
    changed: [{ ...EDITOR[0]!, allowEmpty: false }],
    expectedValue: "before restart",
  },
])("recovery identity does not reuse an editor row when $field changes", async ({ changed, expectedValue }) => {
  const interrupted = await interruptAsk(EDITOR);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const originalId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const abort = new AbortController();
    const call = desk.askQuestions(task, TARGET, args([changed[0]!]), abort.signal);
    const fresh = await transport.waitForCardSend(() => true);

    const rows = store.listTaskQuestions(task.id);
    expect(rows).toHaveLength(2);
    expect(rows[0]?.id).toBe(originalId);
    expect(rows[1]?.id).not.toBe(originalId);
    expect(transport.sentCards).toHaveLength(1);
    expect(JSON.stringify(fresh.frame.card)).toContain(expectedValue);
    if (changed[0]?.allowEmpty === false) {
      expect(JSON.stringify(fresh.frame.card)).not.toContain("ask_empty");
    } else {
      expect(JSON.stringify(fresh.frame.card)).toContain("ask_empty");
    }

    abort.abort();
    await expect(call).rejects.toThrow();
  });
});


test("恢复端重挂后普通回复即答案，且不另起回合", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal);

    const answered = await consumeCurrentText(
      desk,
      inbound({ messageId: "restart-reply", ...TARGET, text: "2" }),
      "2",
    );
    expect(answered).toBe(true);
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    expect(record.wakes).toHaveLength(0);
    expect(transport.sent).toHaveLength(0);
  });
});

test("停机窗口内的答复由认领方消费，且同一身份只消费一次", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport, record } = resumeDesk(store);
    desk.beginRecovery(task.id);

    // 续跑的 ask 还没重挂：这条答复不能另起一个回合，它属于即将认领这行的那次调用。
    const answered = await consumeCurrentText(
      desk,
      inbound({ messageId: "restart-race", ...TARGET, text: "2" }),
      "2",
    );
    expect(answered).toBe(true);
    expect(record.wakes).toHaveLength(0);
    expect(store.getQuestion(rowId)?.state).toBe("answered");

    const call = desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal);
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    expect(transport.sentCards).toHaveLength(0);
    expect(store.listTaskQuestions(task.id)).toHaveLength(1);

    // 认领一次即消费：同一任务里以后的同类提问重新建行，不会拿到旧答案。
    const abandoned = new AbortController();
    abandoned.abort();
    const later = desk.askQuestions(task, TARGET, args(SINGLE), abandoned.signal);
    await expect(later).rejects.toThrow();
    const rows = store.listTaskQuestions(task.id);
    expect(rows).toHaveLength(2);
    expect(rows[1]!.id).not.toBe(rowId);
    // 答案已经交付给那次调用：任务收束时不会再补投一遍。
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(record.wakes).toHaveLength(0);
  });
});

test("停机窗口内的答复在任务收束时补投新回合", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    // 答复在续跑 ask 重挂之前落地：先不另起回合，等认领。
    await consumeCurrentText(desk, inbound({ messageId: "restart-orphan", ...TARGET, text: "2" }), "2");
    expect(record.wakes).toHaveLength(0);
    // 续跑回合始终没来认领就收束：这时补投，答复与署名都不会丢。
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(record.wakes).toHaveLength(1);
    expect(record.wakes[0]?.text).toContain("production");
    expect(record.wakes[0]?.text).toContain(OWNER);
    const wakeTaskId = record.wakes[0]?.taskId;
    expect(wakeTaskId).toBeDefined();
    expect(store.getTask(wakeTaskId!)).toMatchObject({
      botUid: BOT_UID,
      channelType: TARGET.channelType,
      channelId: TARGET.channelId,
      text: record.wakes[0]?.text,
      state: "queued",
    });
    expect(store.getQuestion(rowId)?.state).toBe("answered");
  });
});

test("显式 /cancel 的问题在重启后仍是终态，不被认领复活", async () => {
  const interrupted = await interruptAsk(SINGLE, {
    beforeStop: async (harness) => {
      await harness.service.submitInbound(
        inbound({ messageId: "restart-cancel", ...TARGET, text: "/cancel" }),
      );
      await harness.transport.waitForCardEdit(({ messageId, frame }) =>
        messageId === harness.transport.sentCards[0]?.messageId && JSON.stringify(frame.card).includes("任务已取消"));
    },
  });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    // 显式取消同时封闭卡片。
    const closed = await interrupted.transport.waitForCardEdit(
      ({ messageId }) => messageId === interrupted.cardMessageId,
    );
    expect(JSON.stringify(closed.frame.card)).toContain("任务已取消");

    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const abandoned = new AbortController();
    abandoned.abort();
    const call = desk.askQuestions(task, TARGET, args(SINGLE), abandoned.signal);
    await expect(call).rejects.toThrow();
    const rows = store.listTaskQuestions(task.id);
    expect(rows).toHaveLength(2);
    expect(rows[0]?.id).toBe(rowId);
    expect(rows[0]?.state).toBe("cancelled");
    expect(rows[1]!.id).not.toBe(rowId);
    expect(transport.sentCards).toHaveLength(0);
  });
});

test("多问卡跨重启保持部分答案、原行与卡片", async () => {
  const interrupted = await interruptAsk(SET, {
    beforeStop: async (harness) => {
      harness.transport.pushBotEvent(
        cardActionEvent(11, click(interruptedCardMessageId(harness), "ask_submit", { ask_choices_1: "1" })),
      );
      await waitForStatus(harness.service, TARGET, (status) => status.pendingQuestionIds.length === 1);
    },
  });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const before = store.listTaskQuestions(task.id);
    expect(before.map(({ state }) => state)).toEqual(["answered", "pending"]);

    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SET), new AbortController().signal);
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual(before.map(({ id }) => id));
    expect(transport.sentCards).toHaveLength(0);

    // 上一段进程已经把卡片改写到第 2 代，恢复端接着同一张卡的代次继续。
    const submit = click(interrupted.cardMessageId, "ask_submit#2", { ask_text_2: "tonight" });
    expect(await desk.answerFromCard(submit)).toBe("handled");
    expect(answers(await call)).toEqual([
      { id: "target", questionId: before[0]!.id, answer: "1", answeredBy: OWNER },
      { id: "window", questionId: before[1]!.id, answer: "tonight", answeredBy: OWNER },
    ]);
    const edit = await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    // 帧序号必须严格大于上一段进程在这张卡上用过的值，否则服务器会拒收这次编辑。
    const lastSeq = interrupted.transport.cardEdits.at(-1)?.cardSeq ?? 0;
    expect(edit.cardSeq).toBeGreaterThan(lastSeq);
    expect(store.listTaskQuestions(task.id).map(({ state }) => state)).toEqual(["answered", "answered"]);
  });
});

test("答复已落盘但结果从未交付：同一个工具调用重复执行拿回原结果，不重新提问", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-undelivered" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    // 旧进程在把结果交回 OMP 之前就死了：行上的答复已经落盘，等待者却没有兑现（结果没交付）。
    expect(store.answerQuestion(rowId, BOT_UID, TARGET, "2", OWNER)).toBe(true);

    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(
      task,
      TARGET,
      args(SINGLE),
      new AbortController().signal,
      "call-undelivered",
    );
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    expect(store.listTaskQuestions(task.id)).toHaveLength(1);
    expect(transport.sentCards).toHaveLength(0);
  });
});

test("多问卡全部答复落盘、结果未交付时，整组认领而不重新提问", async () => {
  const interrupted = await interruptAsk(SET, { toolCallId: "call-set-undelivered" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const [firstRow, secondRow] = interrupted.questionIds;
    const landed = store.answerQuestions(BOT_UID, TARGET, [
      { id: firstRow!, answer: "1", answeredBy: OWNER },
      { id: secondRow!, answer: "tonight", answeredBy: OWNER },
    ]);
    expect(landed).toHaveLength(2);

    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(
      task,
      TARGET,
      args(SET),
      new AbortController().signal,
      "call-set-undelivered",
    );
    expect(answers(await call)).toEqual([
      { id: "target", questionId: firstRow!, answer: "1", answeredBy: OWNER },
      { id: "window", questionId: secondRow!, answer: "tonight", answeredBy: OWNER },
    ]);
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([firstRow!, secondRow!]);
    expect(transport.sentCards).toHaveLength(0);
  });
});

test("同一次工具调用的重复执行是幂等的，即使上次已经交回结果", async () => {
  const interrupted = await interruptAsk(SINGLE, {
    toolCallId: "call-replay",
    beforeStop: async (harness) => {
      const card = interruptedCardMessageId(harness);
      harness.transport.pushBotEvent(cardActionEvent(21, click(card, "ask_opt_2")));
      await waitForStatus(harness.service, TARGET, (status) => status.state === "completed");
    },
  });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    // OMP 可能还没把这轮的结果落盘，同一个 toolCallId 的重执行必须拿回同一份答案。
    const { desk, transport, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const call = desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-replay");
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    expect(store.listTaskQuestions(task.id)).toHaveLength(1);
    expect(transport.sentCards).toHaveLength(0);

    // 已经被这一次重放消费：另一个身份的同类提问不许再拿走这行。
    const abandoned = new AbortController();
    abandoned.abort();
    await expect(
      desk.askQuestions(task, TARGET, args(SINGLE), abandoned.signal, "call-other"),
    ).rejects.toThrow();
    expect(store.listTaskQuestions(task.id)).toHaveLength(2);
    // 结果已经交付过，任务收束时不再补投同一个答复。
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(record.wakes).toHaveLength(0);
  });
});

for (const scenario of [
  { name: "owner rejection", toolCallId: "call-reuse-owner-rejection", actionId: "ask_opt_2", answer: "2", answerer: OWNER },
  { name: "non-owner answer", toolCallId: "call-reuse-member-answer", actionId: "ask_opt_1", answer: "1", answerer: "member-2" },
] as const) {
  test(`same native toolCallId reuses an already answered question without asking again (${scenario.name})`, async () => {
    const interrupted = await interruptAsk(SELECT_ONLY, { toolCallId: scenario.toolCallId });
    await withStore(interrupted, async (store) => {
      const task = latestTask(store);
      const rowId = interrupted.questionIds[0]!;
      const { desk, transport } = resumeDesk(store, {
        memberAnswerAllowed: () => scenario.answerer !== OWNER,
      });
      const firstReplay = desk.askQuestions(
        task,
        TARGET,
        args(SELECT_ONLY),
        new AbortController().signal,
        scenario.toolCallId,
      );
      expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([rowId]);
      expect(transport.sentCards).toHaveLength(0);

      expect(await desk.answerFromCard({
        ...click(interrupted.cardMessageId, scenario.actionId),
        operatorUid: scenario.answerer,
      })).toBe("handled");
      const expected = [{
        id: "deployment-target",
        questionId: rowId,
        answer: scenario.answer,
        answeredBy: scenario.answerer,
      }];
      expect(answers(await firstReplay)).toEqual(expected);

      const replay = desk.askQuestions(
        task,
        TARGET,
        args(SELECT_ONLY),
        new AbortController().signal,
        scenario.toolCallId,
      );
      expect(answers(await replay)).toEqual(expected);
      expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([rowId]);
      expect(transport.sentCards).toHaveLength(0);
    });
  });
}

test("落定写不进库：答复不当作交付，本次 ask 明确失败", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    // 与停机前那段进程共用一条传输：卡片 id 才会接着编，新卡不撞旧卡的号。
    const { desk, transport } = resumeDesk(store, { transport: interrupted.transport });
    Object.assign(store, {
      markQuestionsSettled: () => {
        throw new Error("settle write failed");
      },
    });
    const call = desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-settle-fail");
    const { messageId } = await transport.waitForCardSend(({ messageId: id }) => id !== interrupted.cardMessageId);
    expect(await desk.answerFromCard(click(messageId, "ask_opt_2"))).toBe("handled");
    await expect(call).rejects.toThrow("settle write failed");
    // 答案本身已经记在行上，丢的只是「这次交付已落定」的凭据。
    expect(store.listTaskQuestions(task.id).at(-1)!.state).toBe("answered");
  });
});

test("超时路径的落定再失败也不掩盖原来的超时错误", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const { desk } = resumeDesk(store, { timeoutMs: 20 });
    Object.assign(store, {
      markQuestionsSettled: () => {
        throw new Error("settle write failed");
      },
    });
    await expect(
      desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-timeout-settle-fail"),
    ).rejects.toThrow("ask wait stopped: the turn was halted after the question timeout");
  });
});

test("语义认领的身份写不进库：本次 ask 明确失败，行保持可重试且不发新卡", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-adopt-fail" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const cardsBefore = transport.sentCards.length;
    // 故障注入：身份写回失败（事务因缺行回滚）。
    const healthyWrite = store.updateQuestionPayloads.bind(store);
    Object.assign(store, {
      updateQuestionPayloads: () => {
        throw new Error("question payload update touched 0 of 1 rows");
      },
    });
    let failure: unknown;
    try {
      await desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-adopt-fail-next");
    } catch (error) {
      failure = error;
    }
    expect(String(failure)).toContain("question payload update touched 0 of 1 rows");
    // 没有消费恢复组：行仍是原样、仍待答，一个新行、一张新卡都没有。
    const rows = store.listTaskQuestions(task.id);
    expect(rows.map(({ id }) => id)).toEqual([rowId]);
    expect(rows[0]!.state).toBe("pending");
    expect(payloadOf(store, rowId)).toMatchObject({ toolCallId: "call-adopt-fail" });
    expect(transport.sentCards).toHaveLength(cardsBefore);
    expect(record.wakes).toHaveLength(0);
    // 写回恢复后，同一个调用重执行仍能认回原行：没有新题、没有新卡。
    Object.assign(store, { updateQuestionPayloads: healthyWrite });
    const healthy = resumeDesk(store, { transport });
    healthy.desk.beginRecovery(task.id);
    const retry = healthy.desk.askQuestions(
      task, TARGET, args(SINGLE), new AbortController().signal, "call-adopt-fail-next");
    // 复用原行就是复用原卡：点击落在停机前那张卡上。
    expect(await healthy.desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2")))
      .toBe("handled");
    expect(answers(await retry)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([rowId]);
    expect(transport.sentCards).toHaveLength(cardsBefore);
    expect(payloadOf(store, rowId)).toMatchObject({ toolCallId: "call-adopt-fail-next" });
  });
});

test("同一个工具调用 id 重执行但参数不同：明确失败，不另起新题", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-args-drift" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const cardsBefore = transport.sentCards.length;
    await expect(
      desk.askQuestions(
        task,
        TARGET,
        args([{ id: "deployment-target", question: "Another deployment target?", options: [{ label: "staging" }, { label: "production" }] }]),
        new AbortController().signal,
        "call-args-drift",
      ),
    ).rejects.toThrow("同一工具调用的重执行与原提问不一致");
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([rowId]);
    expect(transport.sentCards).toHaveLength(cardsBefore);
  });
});

test("重复执行认回窗口里的答复后，任务收束时不再补投", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-window-replay" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    // 答复在重挂之前落地：先不另起回合，留给这次执行认领。
    await consumeCurrentText(desk, inbound({ messageId: "restart-window-replay", ...TARGET, text: "2" }), "2");
    expect(record.wakes).toHaveLength(0);
    const call = desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-window-replay");
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    // 答复已经交付给这次执行：任务收束时不能再补投一遍。
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(record.wakes).toHaveLength(0);
  });
});

test("重复执行的等待超时后，待答行不被收束关闭，迟到答复仍唤醒回合", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-replay-timeout" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store, { timeoutMs: 20 });
    desk.beginRecovery(task.id);
    await expect(
      desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-replay-timeout"),
    ).rejects.toThrow();
    expect(record.stops).toEqual([task.id]);
    expect(store.getQuestion(rowId)?.state).toBe("pending");
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(store.getQuestion(rowId)?.state).toBe("pending");
    await consumeCurrentText(desk, inbound({ messageId: "restart-late-replay", ...TARGET, text: "2" }), "2");
    expect(record.wakes).toHaveLength(1);
  });
});

test("同形的两个被中断调用各自认回自己的行", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    // 旧的进程里有两个同形调用同时挂着（并行工具调用），各自带着自己的工具调用 id。
    // 两张卡共用一个传输，卡片 id 因此在同一个命名空间里递增，不会互相顶替。
    const first = resumeDesk(store, { transport: interrupted.transport });
    const firstCall = first.desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-a");
    const rowA = store.listTaskQuestions(task.id).at(-1)!.id;
    const cardA = await first.transport.waitForCardSend(({ messageId }) => messageId !== interrupted.cardMessageId)
      .then(({ messageId }) => messageId);
    const second = resumeDesk(store, { transport: first.transport });
    const secondCall = second.desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-b");
    const rowB = store.listTaskQuestions(task.id).at(-1)!.id;
    const cardB = await second.transport
      .waitForCardSend(({ messageId }) => messageId !== cardA && messageId !== interrupted.cardMessageId)
      .then(({ messageId }) => messageId);
    expect(rowA).not.toBe(rowB);
    expect(cardA).not.toBe(cardB);

    const resumed = resumeDesk(store);
    resumed.desk.beginRecovery(task.id);
    const replayA = resumed.desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-a");
    expect(await resumed.desk.answerFromCard(click(cardA, "ask_opt_2"))).toBe("handled");
    expect(answers(await replayA)).toEqual([
      { id: "deployment-target", questionId: rowA, answer: "2", answeredBy: OWNER },
    ]);
    const replayB = resumed.desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-b");
    expect(await resumed.desk.answerFromCard(click(cardB, "ask_opt_2"))).toBe("handled");
    expect(answers(await replayB)).toEqual([
      { id: "deployment-target", questionId: rowB, answer: "2", answeredBy: OWNER },
    ]);
    expect(store.listTaskQuestions(task.id).map(({ id }) => id)).toEqual([...interrupted.questionIds, rowA, rowB]);
    void firstCall;
    void secondCall;
  });
});

test("语义认领把新调用身份写回行：再次重启后同一个 id 仍认回原结果", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-adopted-source" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const adopted = resumeDesk(store);
    adopted.desk.beginRecovery(task.id);
    // 兜底续跑换了工具调用 id：语义认领 A 留下的行。
    const call = adopted.desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-adopted");
    expect(await adopted.desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(answers(await call)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    // 认领者身份已经落盘。
    expect(payloadOf(store, rowId).toolCallId).toBe("call-adopted");

    // 再一次重启：同一个工具调用 id 的重执行仍然拿回同一份答案。
    const later = resumeDesk(store);
    later.desk.beginRecovery(task.id);
    const replay = later.desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal, "call-adopted");
    expect(answers(await replay)).toEqual([
      { id: "deployment-target", questionId: rowId, answer: "2", answeredBy: OWNER },
    ]);
    expect(store.listTaskQuestions(task.id)).toHaveLength(1);
    expect(later.transport.sentCards).toHaveLength(0);
  });
});

test("重启窗口里被答复后 /cancel：不再补投任何新回合", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store);
    desk.beginRecovery(task.id);
    // 答复在续跑 ask 重挂之前落地（先不另起回合）。
    await consumeCurrentText(desk, inbound({ messageId: "restart-cancel-window", ...TARGET, text: "2" }), "2");
    expect(record.wakes).toHaveLength(0);
    // 显式取消：该聊天的恢复快照全部作废，已答复的行也不该被补投。
    desk.cancelForTarget(TARGET);
    desk.rejectForTask(task.id, new Error("task cancelled"));
    expect(record.wakes).toHaveLength(0);
    expect(store.getQuestion(rowId)?.state).toBe("answered");
  });
});

/** 一段提问行的 payload，按行读回。 */
function payloadOf(store: ChannelStore, questionId: string): Record<string, unknown> {
  const row = store.getQuestion(questionId);
  if (row === null) throw new Error("question row missing");
  return JSON.parse(row.payload) as Record<string, unknown>;
}

test("已交付的历史不被新的工具调用复用", async () => {
  const interrupted = await interruptAsk(SINGLE, {
    toolCallId: "call-done",
    beforeStop: async (harness) => {
      const card = interruptedCardMessageId(harness);
      harness.transport.pushBotEvent(cardActionEvent(22, click(card, "ask_opt_2")));
      await waitForStatus(harness.service, TARGET, (status) => status.state === "completed");
    },
  });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    const abandoned = new AbortController();
    abandoned.abort();
    await expect(
      desk.askQuestions(task, TARGET, args(SINGLE), abandoned.signal, "call-new"),
    ).rejects.toThrow();
    // 新的调用重新提问，不会拿旧答案顶替。
    const rows = store.listTaskQuestions(task.id);
    expect(rows).toHaveLength(2);
    expect(rows[1]!.id).not.toBe(rowId);
    expect(rows[0]!.state).toBe("answered");
    expect(transport.sentCards).toHaveLength(0);
  });
});

/** 第一段进程发出的那张卡片的远端 id。 */
function interruptedCardMessageId(harness: CoreHarness): string {
  const card = harness.transport.sentCards[0];
  if (card === undefined) throw new Error("ask card was not sent");
  return card.messageId;
}

test("任务不再恢复时 cancelForTask 关闭它遗留的问题与卡片，说明随关闭原因", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    desk.cancelForTask(task.id, "interrupted");
    desk.cancelForTask(task.id, "interrupted");
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    expect(store.getQuestion(rowId)?.closedReason).toBe("interrupted");
    const edit = await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    expect(JSON.stringify(edit.frame.card)).toContain("任务已中断");
  });
});

test("生命周期收尾关闭的行说明「仍可提交」，并在行上留下关闭原因", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.cancelForTask(task.id, "ended");
    expect(store.getQuestion(rowId)?.closedReason).toBe("ended");
    const edit = await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    expect(JSON.stringify(edit.frame.card)).toContain("之后在这里提交会作为新消息交给助手");
  });
});

test("提问超时把未认领的旧问题交给服务落库：A 按迟到提交接受，B 照旧等答复", async () => {
  const interrupted = await interruptAsk(SINGLE, { toolCallId: "call-old-a" });
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowA = interrupted.questionIds[0]!;
    // 与停机前那段进程共用一条传输：新问题的卡片不会撞旧卡的号。
    const { desk, transport, record } = resumeDesk(store, {
      timeoutMs: 20,
      transport: interrupted.transport,
    });
    desk.beginRecovery(task.id);
    // 新的一轮提问是另一个问题：停机留下的 A 不会被这次调用认领。
    const fresh = [{
      id: "rollout-window",
      question: "Which rollout window?",
      options: [{ label: "tonight" }, { label: "tomorrow" }],
    }];
    await expect(
      desk.askQuestions(task, TARGET, args(fresh), new AbortController().signal, "call-new-b"),
    ).rejects.toThrow("ask wait stopped");
    // 契约：停回合时交出的名单里只有未认领且仍待答的旧行 A；本轮超时的 B 不在其中（它要保持可答）。
    expect(record.stops).toEqual([task.id]);
    expect(record.stopIntents).toEqual([{ taskId: task.id, ids: [rowA] }]);
    const rowB = store.listTaskQuestions(task.id).at(-1)!.id;
    expect(rowB).not.toBe(rowA);
    expect(store.getQuestion(rowB)?.state).toBe("pending");
    // 服务侧：这份 id 与停止意图写进同一事务——真调用 store，不模拟。
    expect(store.markTaskStopIntent(task.id, "question_timeout", record.stopIntents[0]!.ids)).toBe(true);
    // 同一事务的效果：旧行 A 被取消，本轮超时的 B 仍可答。
    expect(store.getQuestion(rowA)?.state).toBe("cancelled");
    expect(store.getQuestion(rowB)?.state).toBe("pending");
    // 再次恢复：A 是取消掉的历史，B 照旧等答复，迟到答复唤醒新回合。
    const again = resumeDesk(store, { transport });
    again.desk.beginRecovery(task.id);
    const cardB = (await transport.waitForCardSend(({ messageId }) => messageId !== interrupted.cardMessageId))
      .messageId;
    // A 是超时清扫关闭的旧行（`ended`）：提交按迟到答复记录，并作为该聊天的新输入投递一次。
    expect(await again.desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(store.getQuestion(rowA)?.state).toBe("answered");
    expect(store.getQuestion(rowA)?.answer).toBe("2");
    expect(store.getQuestion(rowA)?.answeredBy).toBe(OWNER);
    expect(store.getQuestion(rowA)?.closedReason).toBe("ended");
    expect(again.record.texts).toEqual([]);
    expect(again.record.wakes).toHaveLength(1);
    expect(again.record.wakes[0]?.text).toContain("原等待已结束");
    expect(again.record.wakes[0]?.text).toContain("Which deployment target?");
    expect(again.record.wakes[0]?.text).toContain("答案（由 owner-1 回复）：2. production");
    // 同一提交重投：行已是 answered，静默、不重记也不重投。
    expect(await again.desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(again.record.wakes).toHaveLength(1);
    expect(again.record.texts).toEqual([]);
    // 迟到答复落盘后卡片随即改写成已回复行。
    const lateEdit = await again.transport.waitForCardEdit(({ messageId, frame }) =>
      messageId === interrupted.cardMessageId && JSON.stringify(frame.card).includes("已由"));
    expect(answeredLines(lateEdit.frame.card as Record<string, unknown>)).toEqual([
      "已由 owner-1 回复：2. production",
    ]);
    expect(await again.desk.answerFromCard(click(cardB, "ask_opt_1"))).toBe("handled");
    expect(store.getQuestion(rowB)?.state).toBe("answered");
    expect(again.record.wakes).toHaveLength(2);
    expect(again.record.wakes[1]?.text).toContain("先前询问的等待已超时停住");
    // 收束投影：A 的行已按迟到答复落定，任务收尾不再把它的卡片改回关闭。
    const editsBefore = transport.cardEdits.length;
    desk.rejectForTask(task.id, new Error("task finished"));
    const aEdits = transport.cardEdits
      .slice(editsBefore)
      .filter(({ messageId }) => messageId === interrupted.cardMessageId);
    expect(aEdits).toEqual([]);
    // A's ended-row answer already became a late-answer task; the stale recovery snapshot must not wake it again.
    expect(record.wakes).toEqual([]);
  });
});

test("用户停止或中断关闭的行：点击得到失效说明，不落答案也不投递", async () => {
  for (const reason of ["cancelled", "interrupted"] as const) {
    const interrupted = await interruptAsk(SINGLE, { toolCallId: `call-${reason}` });
    await withStore(interrupted, async (store) => {
      const task = latestTask(store);
      const rowId = interrupted.questionIds[0]!;
      const { desk, transport, record } = resumeDesk(store);
      desk.cancelForTask(task.id, reason);
      expect(store.getQuestion(rowId)?.closedReason).toBe(reason);
      await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
      expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
      expect(record.texts.map(({ text }) => text)).toEqual(["该问题已失效，本次点击未作为答案。"]);
      expect(record.wakes).toEqual([]);
      expect(store.getQuestion(rowId)?.state).toBe("cancelled");
      expect(store.getQuestion(rowId)?.answer).toBeNull();
      // 同一失效点击重投：行不动，说明照旧（这条提示本来就是「什么也没发生」的回执）。
      expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
      expect(record.texts).toHaveLength(2);
      expect(record.wakes).toEqual([]);
      expect(store.getQuestion(rowId)?.state).toBe("cancelled");
      expect(store.getQuestion(rowId)?.answer).toBeNull();
    });
  }
});

test("已答行的点击：维持已落定的答案、静默，改答走普通消息", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store);
    expect(store.answerQuestion(rowId, BOT_UID, TARGET, "1", OWNER)).toBe(true);
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(store.getQuestion(rowId)?.answer).toBe("1");
    expect(record.wakes).toEqual([]);
    expect(record.texts).toEqual([]);
  });
});

test("换过会话之后（/new、/reset），换会话前提出的关闭行不再接受迟到提交", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    // 关掉的旧行本来接受迟交（`ended`），但本聊天此后换过会话：它属于上一段对话。
    store.cancelQuestion(rowId, "ended");
    const binding = store.getBinding(BOT_UID, TARGET);
    if (binding === null) throw new Error("binding missing");
    store.ensureBinding({ ...binding, sessionSwitchedAt: Date.now() });
    const { desk, record } = resumeDesk(store);
    desk.cancelForTask(task.id, "ended");
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    expect(store.getQuestion(rowId)?.answer).toBeNull();
    expect(record.wakes).toEqual([]);
    expect(record.texts.map(({ text }) => text)).toEqual(["该问题已失效，本次点击未作为答案。"]);
  });
});

test("整组卡片关闭后的提交：每行按自己的规则记录，一次投递带全部答案", async () => {
  const interrupted = await interruptAsk(SET);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const { desk, transport, record } = resumeDesk(store);
    desk.cancelForTask(task.id, "ended");
    await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    const submit = click(interrupted.cardMessageId, "ask_submit", {
      ask_choices_1: "2",
      ask_text_2: "tomorrow",
    });
    expect(await desk.answerFromCard(submit)).toBe("handled");
    const rows = store.listTaskQuestions(task.id);
    expect(rows.map(({ state }) => state)).toEqual(["answered", "answered"]);
    expect(rows.map(({ answer }) => answer)).toEqual(["2", "tomorrow"]);
    expect(record.wakes).toHaveLength(1);
    expect(record.wakes[0]?.text).toContain("Which deployment target?");
    expect(record.wakes[0]?.text).toContain("When do we ship?");
    expect(record.texts).toEqual([]);
    // 同一提交重投：两行都已落定，静默且不重复投递。
    expect(await desk.answerFromCard(submit)).toBe("handled");
    expect(record.wakes).toHaveLength(1);
  });
});

test("关闭行上的空提交与越界选择只回失效说明，未知 action 不回应", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store);
    desk.cancelForTask(task.id, "ended");
    // 空提交、越界编号：解不出答案，也不凭猜测补一个。
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_submit", {}))).toBe("handled");
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_9"))).toBe("handled");
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    expect(store.getQuestion(rowId)?.answer).toBeNull();
    expect(record.wakes).toEqual([]);
    expect(record.texts.map(({ text }) => text)).toEqual([
      "该问题已失效，本次点击未作为答案。",
      "该问题已失效，本次点击未作为答案。",
    ]);
    // 不是本卡发放的形状：完全静默，连说明也不回。
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "cfg:mode:not-a-session"))).toBe("handled");
    expect(record.texts).toHaveLength(2);
  });
});

test("迁移前的旧行（没有 closed_reason）按 ended 读，提交照样接受", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const rowId = interrupted.questionIds[0]!;
    // 旧版本落下的关闭行：只有 state/answered_at，没有关闭原因。
    const raw = new Database(join(interrupted.stateDir, "channel.sqlite"));
    try {
      raw
        .query("UPDATE questions SET state = 'cancelled', closed_reason = NULL, answered_at = ? WHERE id = ?")
        .run(Date.now(), rowId);
    } finally {
      raw.close();
    }
    const { desk, record } = resumeDesk(store);
    expect(store.getQuestion(rowId)?.closedReason).toBeNull();
    expect(await desk.answerFromCard(click(interrupted.cardMessageId, "ask_opt_2"))).toBe("handled");
    expect(store.getQuestion(rowId)?.state).toBe("answered");
    expect(store.getQuestion(rowId)?.answer).toBe("2");
    expect(record.wakes).toHaveLength(1);
    expect(record.wakes[0]?.text).toContain("原等待已结束");
  });
});

test("Store 已按终态取消的提问，卡片仍要被收尾关闭", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    // 桌面在行还待答时建过快照，任务落终态的那段进程把行取消掉，随后被杀：卡片还挂在用户那里。
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    store.cancelQuestion(rowId, "ended");
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    desk.cancelForTask(task.id, "ended");
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    const edit = await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    expect(JSON.stringify(edit.frame.card)).toContain("任务已结束");
    // 已取消的行不因任务收尾复活：文字回复不会把自己当成它的答案（卡片提交按迟答复分流）。
    const answered = await consumeCurrentText(
      desk,
      inbound({ messageId: "store-cancelled", ...TARGET, text: "2" }),
      "2",
    );
    expect(answered).toBe(false);
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
  });
});

test("恢复后没有重发 ask 就收束的任务不留幽灵接收者", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, transport } = resumeDesk(store);
    desk.beginRecovery(task.id);
    // 续跑回合没有重新发起那次 ask 就结束：遗留的等待随任务收束关闭。
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(store.getQuestion(rowId)?.state).toBe("cancelled");
    const edit = await transport.waitForCardEdit(({ messageId }) => messageId === interrupted.cardMessageId);
    expect(JSON.stringify(edit.frame.card)).toContain("任务已结束");
    // 下一条用户文本因此不会被当成旧问题的答案。
    const answered = await consumeCurrentText(
      desk,
      inbound({ messageId: "restart-ghost", ...TARGET, text: "换一个任务" }),
      "换一个任务",
    );
    expect(answered).toBe(false);
  });
});

test("认领后超时的等待保持待答，迟到答复仍唤醒回合", async () => {
  const interrupted = await interruptAsk(SINGLE);
  await withStore(interrupted, async (store) => {
    const task = latestTask(store);
    const rowId = interrupted.questionIds[0]!;
    const { desk, record } = resumeDesk(store, { timeoutMs: 20 });
    desk.beginRecovery(task.id);
    await expect(desk.askQuestions(task, TARGET, args(SINGLE), new AbortController().signal)).rejects.toThrow();
    expect(record.stops).toEqual([task.id]);
    expect(store.getQuestion(rowId)?.state).toBe("pending");
    // 超时停住回合后任务收束，但认领过的等待不被关闭：owner 之后的答复唤醒新回合。
    desk.rejectForTask(task.id, new Error("task finished"));
    expect(store.getQuestion(rowId)?.state).toBe("pending");
    await consumeCurrentText(desk, inbound({ messageId: "restart-late", ...TARGET, text: "2" }), "2");
    expect(record.wakes).toHaveLength(1);
  });
});

test("停机中的中止保留问题行，非停机中止照常取消", async () => {
  for (const scenario of [
    { stopping: true, expected: "pending" as const },
    { stopping: false, expected: "cancelled" as const },
  ]) {
    const interrupted = await interruptAsk(SINGLE);
    await withStore(interrupted, async (store) => {
      const task = latestTask(store);
      const { desk } = resumeDesk(store, { stopping: scenario.stopping });
      const controller = new AbortController();
      const call = desk.askQuestions(task, TARGET, args(SINGLE), controller.signal);
      const started = store.listTaskQuestions(task.id).at(-1);
      controller.abort();
      await expect(call).rejects.toThrow();
      expect(started?.id).not.toBe(interrupted.questionIds[0]);
      expect(store.getQuestion(started!.id)?.state).toBe(scenario.expected);
    });
  }
});
