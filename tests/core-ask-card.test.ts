import { expect, test, vi } from "bun:test";
import { join } from "node:path";
import { WorkerSteerRejectedError, type ChannelStatus, type ChatTarget } from "../src/contracts";
import { openChannelStore } from "../src/store/index.ts";
import { cardStats } from "../src/octo/cards";
import {
  FakeTransport,
  cardActionEvent,
  closeCoreHarness,
  createCoreHarness,
  inbound,
  readText,
  submitAndWaitForIngressHandoff,
  waitForStatus,
} from "./fixtures/core-fakes";
import type { CoreHarness } from "./fixtures/core-fakes";

function onlyPendingQuestionId(status: ChannelStatus): string {
  const questionId = status.pendingQuestionIds[0];
  if (questionId === undefined) {
    throw new Error("pending question ID missing");
  }
  return questionId;
}

async function readAnswers(harness: { root: string }): Promise<unknown> {
  return JSON.parse(await readText(join(harness.root, "tmp", "answer.log")));
}

function sentToChat(transport: FakeTransport, target: ChatTarget) {
  return transport.sent.filter(({ target: sentTarget }) =>
    sentTarget.channelId === target.channelId && sentTarget.channelType === target.channelType,
  );
}

async function waitForLatestTask(
  harness: CoreHarness,
  target: ChatTarget,
  state: "queued" | "running" | "completed" | "cancelled" | "interrupted" | "failed",
  predicate: (task: { messageId: string }) => boolean = () => true,
) {
  const store = await openChannelStore(harness.stateDir);
  try {
    const deadline = performance.now() + 3_000;
    while (performance.now() < deadline) {
      const task = store.getLatestTask(harness.bot.uid, target);
      if (task?.state === state && predicate(task)) return task;
      const next = Promise.withResolvers<void>();
      setImmediate(next.resolve);
      await next.promise;
    }
    throw new Error(`latest task did not reach ${state}`);
  } finally {
    store.close();
  }
}
async function waitForTaskMessageState(
  harness: CoreHarness,
  target: ChatTarget,
  messageId: string,
  state: "queued" | "running" | "completed" | "cancelled" | "interrupted" | "failed",
): Promise<void> {
  const store = await openChannelStore(harness.stateDir);
  try {
    const deadline = performance.now() + 3_000;
    while (performance.now() < deadline) {
      if (store.getTaskByMessageId(harness.bot.uid, target, messageId)?.state === state) return;
      const next = Promise.withResolvers<void>();
      setImmediate(next.resolve);
      await next.promise;
    }
    throw new Error(`task ${messageId} did not reach ${state}`);
  } finally {
    store.close();
  }
}
async function waitForQuestionTextDelivery(harness: CoreHarness, target: ChatTarget): Promise<void> {
  const store = await openChannelStore(harness.stateDir);
  try {
    const deadline = performance.now() + 3_000;
    while (performance.now() < deadline) {
      const pending = store.listPendingQuestions(harness.bot.uid, target);
      const ids = pending.flatMap((question) => {
        const payload = JSON.parse(question.payload) as { textOutboxIds?: unknown };
        return Array.isArray(payload.textOutboxIds) ? payload.textOutboxIds : [];
      });
      if (
        ids.length > 0
        && ids.every((id) => typeof id === "string" && store.getOutbox(id)?.state === "sent")
      ) return;
      const next = Promise.withResolvers<void>();
      setImmediate(next.resolve);
      await next.promise;
    }
    throw new Error("question text outbox receipt was not committed");
  } finally {
    store.close();
  }
}

async function waitForSteerFailureConsumption(harness: CoreHarness): Promise<void> {
  const deadline = performance.now() + 3_000;
  while (performance.now() < deadline) {
    if (harness.workers.steerFailure === undefined) return;
    const next = Promise.withResolvers<void>();
    setImmediate(next.resolve);
    await next.promise;
  }
  throw new Error("configured steer failure was not exercised");
}


function cardActions(edit: { frame: { card: Record<string, unknown> } }): string[] {
  const actions = edit.frame.card.actions;
  if (!Array.isArray(actions)) return [];
  return actions.map((action) => String((action as Record<string, unknown>).id));
}

function cardBody(card: Record<string, unknown>): Record<string, unknown>[] {
  const children = card.body ?? card.items ?? card.columns;
  if (!Array.isArray(children)) return [];
  return children.flatMap((child: Record<string, unknown>) => [child, ...cardBody(child)]);
}

/** Action ids of the card's body `ActionSet` rows in body order; one entry per row. */
function bodyActionRows(card: { frame: { card: Record<string, unknown> } }): string[][] {
  return cardBody(card.frame.card)
    .filter((element) => element.type === "ActionSet")
    .map((element) => (Array.isArray(element.actions) ? element.actions : [])
      .map((item) => String((item as Record<string, unknown>).id)));
}

/**
 * The card's answered rows, in body order: the sentence the row renders plus the run that carries
 * the answerer's name (`null` for a row that predates attribution and stays one text line).
 */
function answeredRows(
  card: Record<string, unknown>,
): Array<{ text: string; name: Record<string, unknown> | null }> {
  const rows: Array<{ text: string; name: Record<string, unknown> | null }> = [];
  for (const element of cardBody(card)) {
    if (element.type === "RichTextBlock") {
      const inlines = Array.isArray(element.inlines)
        ? (element.inlines as Record<string, unknown>[])
        : [];
      rows.push({
        text: inlines.map((run) => String(run.text ?? "")).join(""),
        name: inlines[1] ?? null,
      });
      continue;
    }
    const text = element.text;
    if (typeof text === "string" && text.startsWith("已回复：")) rows.push({ text, name: null });
  }
  return rows;
}

/** The rendered sentence of every answered row, in body order. */
function answeredTexts(card: Record<string, unknown>): string[] {
  return answeredRows(card).map((row) => row.text);
}

/** Ids of the inputs one frame renders, in body order. */
function inputIds(card: { frame: { card: Record<string, unknown> } }): string[] {
  return cardBody(card.frame.card)
    .map((element) => element.id)
    .filter((id): id is string => typeof id === "string");
}

function startAskHarness(
  question: Record<string, unknown> | Array<Record<string, unknown>>,
  options: { cards?: boolean; setup?: (transport: FakeTransport) => void } = {},
) {
  const transport = new FakeTransport();
  transport.cardSupported = options.cards ?? true;
  options.setup?.(transport);
  const questions = Array.isArray(question) ? question : [question];
  return createCoreHarness({
    transport,
    prompt: async ({ append, promptContext }) => {
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      const result = await ask.execute({ questions }, new AbortController().signal);
      await append("answer.log", result);
    },
  });
}

/**
 * One `ask` whose wait times out: the deployment timeout is 40 ms, the first prompt runs the
 * tool exactly like OMP does and ends when the stop aborts the run, and any later prompt is a
 * woke turn whose text is recorded.
 */
function startAskTimeoutHarness(question: Record<string, unknown> | Array<Record<string, unknown>>) {
  const transport = new FakeTransport();
  transport.cardSupported = true;
  const questions = Array.isArray(question) ? question : [question];
  return createCoreHarness({
    transport,
    ask: { timeoutMs: 40 },
    prompt: async ({ append, promptContext, text, waitForAbort }) => {
      if (text.startsWith("[ask 答复]")) {
        await append("wake.log", text);
        return;
      }
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      try {
        await append("answer.log", await ask.execute({ questions }, new AbortController().signal));
      } catch {
        // The stop cancels the tool call; OMP ends the run without delivering it an answer.
        await waitForAbort();
      }
    },
  });
}

test("a card click answers the pending question and rewrites the card", async () => {
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging", description: "shared" }, { label: "production" }],
  });
  try {
    const target: ChatTarget = { channelId: "dm-card-click", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-click-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);

    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }
    // The card carries the question; the text path stays silent unless the card cannot be sent.
    expect(sentToChat(harness.transport, target)).toHaveLength(0);
    expect(card.frame.profile).toBe("octo/v2");

    harness.transport.pushBotEvent(cardActionEvent(7, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_opt_2",
      operatorUid: "owner-1",
      inputs: {},
    }));

    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(await readAnswers(harness)).toEqual({
      answers: [{ id: "deployment-target", questionId, answeredBy: "owner-1", answer: "2" }],
    });
    await harness.transport.waitForAck(7);

    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(edit.cardSeq).toBe(2);
    expect(cardActions(edit)).toHaveLength(0);
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：2. production");
  } finally {
    await closeCoreHarness(harness);
  }
});

for (const size of [1, 2]) {
  test(`a ${size}-question card click waits for its send receipt before acknowledgement`, async () => {
    const published = Promise.withResolvers<void>();
    const receiptGate = Promise.withResolvers<void>();
    const questions = Array.from({ length: size }, (_, index) => ({
      id: `question-${index + 1}`, question: "Choose target",
      options: [{ label: "staging" }, { label: "production" }],
    }));
    const harness = await startAskHarness(questions, {
      setup(transport) {
        const send = transport.sendCard.bind(transport);
        transport.sendCard = async (...args) => {
          const receipt = await send(...args);
          published.resolve();
          await receiptGate.promise;
          return receipt;
        };
      },
    });
    try {
      const target: ChatTarget = { channelType: 1, channelId: `receipt-race-${size}` };
      await harness.service.submitInbound(inbound({ ...target, text: "ask" }));
      await published.promise;
      const card = harness.transport.sentCards[0]!;
      const event = cardActionEvent(91, {
        ...target, messageId: card.messageId, operatorUid: "owner-1",
        actionId: size === 1 ? "ask_opt_2" : "ask_submit",
        inputs: size === 1 ? {} : { ask_choices_1: "2", ask_choices_2: "2" },
      });
      vi.useFakeTimers();
      harness.transport.pushBotEvent(event);
      for (let i = 0; i < 30; i++) await Promise.resolve();
      expect(harness.transport.ackedEvents).toEqual([]);
      receiptGate.resolve();
      for (let i = 0; i < 30; i++) await Promise.resolve();
      // The fixture removes fetched events; explicitly simulate the server's unacked redelivery.
      harness.transport.pushBotEvent(event);
      vi.advanceTimersByTime(5_000);
      await waitForStatus(harness.service, target, (status) => status.state === "completed");
      expect(await readAnswers(harness)).toEqual({
        answers: questions.map(({ id }) => expect.objectContaining({ id, answer: "2", answeredBy: "owner-1" })),
      });
      expect(harness.transport.ackedEvents).toEqual([91]);
    } finally {
      receiptGate.resolve();
      vi.useRealTimers();
      await closeCoreHarness(harness);
    }
  });
}

test("an answered card spells the answerer's name and keeps the uid as identity", async () => {
  const harness = await startAskHarness(
    {
      id: "deployment-target",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    },
    { setup: (transport) => transport.setUserName("owner-1", "董振兴") },
  );
  try {
    const target: ChatTarget = { channelId: "dm-card-name", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-name-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(9, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_opt_2",
      operatorUid: "owner-1",
      inputs: {},
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    // The uid stays the recorded identity; the name only changes how the line is spelled.
    expect(await readAnswers(harness)).toEqual({
      answers: [{ id: "deployment-target", questionId, answeredBy: "owner-1", answer: "2" }],
    });
    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    // 真机实测：署名是自带 weight 的 TextRun（加粗由样式而非 Markdown 文本承担）。
    expect(answeredRows(edit.frame.card)).toEqual([
      {
        text: "已由 董振兴 回复：2. production",
        name: expect.objectContaining({ type: "TextRun", text: "董振兴", weight: "Bolder" }),
      },
    ]);
    // 文本回退（封套 plain）走消息正文：那里认 Markdown 加粗，同一个名字。
    expect(edit.frame.plain).toContain("已由 **董振兴** 回复：2. production");
    expect(harness.transport.userInfoCalls).toEqual(["owner-1"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a failed name lookup still rewrites the card with the uid", async () => {
  const harness = await startAskHarness(
    {
      id: "deployment-target",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    },
    { setup: (transport) => { transport.userInfoFailure = new Error("user info unavailable"); } },
  );
  try {
    const target: ChatTarget = { channelId: "dm-card-name-failure", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-name-failure-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(10, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_opt_2",
      operatorUid: "owner-1",
      inputs: {},
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [{ id: "deployment-target", questionId, answeredBy: "owner-1", answer: "2" }],
    });
    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：2. production");
    expect(harness.transport.userInfoCalls).toEqual(["owner-1"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a set card resolves each answerer's name once, falling back per uid", async () => {
  const harness = await startAskHarness(
    [
      { id: "target", question: "Which deployment target?", options: [{ label: "staging" }] },
      { id: "window", question: "When do we ship?" },
    ],
    { setup: (transport) => transport.setUserName("owner-1", "董振兴") },
  );
  try {
    const target: ChatTarget = { channelId: "group-allowed", channelType: 2 };
    await harness.service.submitInbound(
      inbound({
        messageId: "set-name-start",
        ...target,
        text: "needs answers",
        mentionedUserIds: [harness.bot.uid],
      }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(21, {
      messageId: card.messageId,
      channelType: 2,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices_1: "1" },
    }));
    // 同一个名字只解析一次：第二次改写复用缓存，不再查询。
    const first = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(first.cardSeq).toBe(2);
    expect(answeredTexts(first.frame.card)).toContain("已由 董振兴 回复：1. staging");

    harness.transport.pushBotEvent(cardActionEvent(22, {
      messageId: card.messageId,
      channelType: 2,
      channelId: target.channelId,
      actionId: "ask_submit#2",
      operatorUid: "member-9",
      inputs: { ask_text_2: "tonight" },
    }));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    await harness.transport.waitForAck(22);
    const closed = await harness.transport.waitForCardEdit(
      (edit) => edit.messageId === card.messageId && edit.cardSeq === 3,
    );
    expect(answeredTexts(closed.frame.card)).toContain("已由 董振兴 回复：1. staging");
    // 查不到名字的成员仍以 uid 署名，身份不隐藏；查询失败不影响这一帧的改写。
    expect(answeredTexts(closed.frame.card)).toContain("已由 member-9 回复：tonight");
    expect(harness.transport.userInfoCalls).toEqual(["owner-1", "member-9"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a single-choice selection is recorded only through the card submit", async () => {
  const longLabel =
    "确认，直接按现有设计调整：先测量现有字号与布局，提出统一调整方案，再由赵奕在桌面端与窄屏各确认一次视觉方案后实施，实施前同步更新文档。";
  const longAscii = "deploy to the staging cluster with the canary flag and wait for owner approval";
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [
      { label: "staging", description: "shared" },
      { label: longLabel },
      { label: longAscii },
      { label: "production" },
    ],
  });
  try {
    const target: ChatTarget = { channelId: "dm-card-stack", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-stack-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    const selection = cardBody(card.frame.card).find((element) => element.type === "Input.ChoiceSet");
    expect(selection).toBeDefined();
    expect(selection?.isMultiSelect).toBe(false);
    expect(bodyActionRows(card)).toEqual([]);
    expect(cardActions(card)).toEqual(["ask_submit"]);
    expect(JSON.stringify(selection)).toContain(longLabel);
    const stats = cardStats({
      type: 17,
      profile: card.frame.profile,
      card_version: "1.5",
      card: card.frame.card,
      plain: card.frame.plain,
    });
    expect(stats.nodes).toBeLessThanOrEqual(200);
    expect(stats.maxDepth).toBeLessThanOrEqual(16);

    harness.transport.pushBotEvent(cardActionEvent(61, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices: "2" },
    }));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "deployment-target", questionId: expect.any(String), answeredBy: "owner-1", answer: "2" },
      ],
    });
    const answered = await harness.transport.waitForCardEdit(
      ({ messageId }) => messageId === card.messageId,
    );
    expect(bodyActionRows(answered)).toEqual([]);
    expect(answeredTexts(answered.frame.card)).toEqual([`已由 owner-1 回复：2. ${longLabel}`]);
  } finally {
    await closeCoreHarness(harness);
  }
});
test("a select without a free-text option rejects write-ins and stays pending", async () => {
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
    allowFreeText: false,
  }, { cards: false });
  try {
    const target: ChatTarget = { channelId: "dm-select-no-other-text", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "select-no-other-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    await waitForQuestionTextDelivery(harness, target);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "select-no-other-write-in", ...target, text: "write-in" }),
    );
    const rejected = await harness.transport.waitForAttempt(({ text }) => text.includes("答案无效"));
    expect(rejected.text).toContain("答案无效：此题只接受有效选项编号");

    await harness.service.submitInbound(
      inbound({ messageId: "select-no-other-answer", ...target, text: "2" }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "deployment-target", answer: "2" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a select without a free-text option hides the card editor and accepts its choice", async () => {
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
    allowFreeText: false,
  });
  try {
    const target: ChatTarget = { channelId: "dm-select-no-other-card", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "select-no-other-card-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("ask card was not sent");

    expect(cardBody(card.frame.card).map(({ type }) => type)).toContain("Input.ChoiceSet");
    expect(cardBody(card.frame.card).map(({ type }) => type)).not.toContain("Input.Text");
    expect(cardActions(card)).toEqual(["ask_submit"]);

    harness.transport.pushBotEvent(cardActionEvent(62, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices: "2" },
    }));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "deployment-target", answer: "2" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a plain reply answers the card question and rewrites the same card", async () => {
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  });
  try {
    const target: ChatTarget = { channelId: "dm-card-text", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-text-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    await harness.service.submitInbound(
      inbound({ messageId: "card-text-reply", ...target, text: "1" }),
    );

    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "deployment-target", answer: "1" }],
    });

    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(edit)).toHaveLength(0);
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：1. staging");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a free-form submission answers a question that has no options", async () => {
  const harness = await startAskHarness({ id: "release-window", question: "When do we ship?" });
  try {
    const target: ChatTarget = { channelId: "dm-card-free", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-free-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }
    expect(JSON.stringify(card.frame.card)).toContain("Input.Text");

    harness.transport.pushBotEvent(cardActionEvent(11, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "ship it tonight" },
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "release-window", answer: "ship it tonight" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an empty submission keeps the question open behind fresh action ids", async () => {
  const harness = await startAskHarness({ id: "release-window", question: "When do we ship?" });
  try {
    const target: ChatTarget = { channelId: "dm-card-empty", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-empty-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(21, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "   " },
    }));

    const rerendered = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(rerendered)).toEqual(["ask_submit#2"]);
    expect(sentToChat(harness.transport, target).map(({ text }) => text)).toContain(
      "未收到内容：请填写后重新提交，或直接回复本消息作答。",
    );
    await expect(harness.service.status(target)).resolves.toMatchObject({
      pendingQuestionIds: [expect.any(String)],
    });

    // The server accepts one click per (message, action, operator): the re-rendered id is the
    // only way this operator can answer the same question from the card.
    harness.transport.pushBotEvent(cardActionEvent(22, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit#2",
      operatorUid: "owner-1",
      inputs: { ask_text: "ship it tonight" },
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "release-window", answer: "ship it tonight" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a multi-select submission answers with the selected indexes", async () => {
  const harness = await startAskHarness({
    id: "capabilities",
    question: "Which capabilities?",
    multi: true,
    options: [{ label: "read" }, { label: "write" }, { label: "admin" }],
  });
  try {
    const target: ChatTarget = { channelId: "dm-card-multi", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-multi-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }
    expect(JSON.stringify(card.frame.card)).toContain("isMultiSelect");

    harness.transport.pushBotEvent(cardActionEvent(31, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices: "1,3" },
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "capabilities", answer: "1,3" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a click from anyone but the owner in a DM leaves the question pending", async () => {
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }],
  });
  try {
    const target: ChatTarget = { channelId: "dm-card-foreign", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-foreign-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(41, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_opt_1",
      operatorUid: "someone-else",
      inputs: {},
    }));

    await harness.transport.waitForAck(41);
    expect(harness.transport.cardEdits).toHaveLength(0);
    expect(harness.workers.prompts).toHaveLength(1);
    const status = await harness.service.status(target);
    expect(status.pendingQuestionIds).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a member's click in an enabled group answers the card and records the submitter", async () => {
  const harness = await startAskHarness({
    id: "deploy-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  });
  try {
    const target: ChatTarget = { channelId: "group-allowed", channelType: 2 };
    await harness.service.submitInbound(
      inbound({
        messageId: "group-card-start",
        ...target,
        text: "needs an answer",
        mentionedUserIds: [harness.bot.uid],
      }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(7, {
      messageId: card.messageId,
      channelType: 2,
      channelId: target.channelId,
      actionId: "ask_opt_2",
      operatorUid: "member-9",
      inputs: {},
    }));

    await harness.transport.waitForAck(7);
    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(await readAnswers(harness)).toEqual({
      answers: [{ id: "deploy-target", questionId: expect.any(String), answeredBy: "member-9", answer: "2" }],
    });
    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(edit)).toHaveLength(0);
    expect(answeredTexts(edit.frame.card)).toContain("已由 member-9 回复：2. production");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a member's click works in a thread of an enabled group", async () => {
  const harness = await startAskHarness({
    id: "thread-answer",
    question: "Proceed in this thread?",
  });
  try {
    const target: ChatTarget = { channelId: "group-allowed____thread-1", channelType: 5 };
    await harness.service.submitInbound(
      inbound({
        messageId: "thread-card-start",
        ...target,
        text: "needs an answer",
        mentionedUserIds: [harness.bot.uid],
      }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(8, {
      messageId: card.messageId,
      channelType: 5,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "member-9",
      inputs: { ask_text: "yes, go ahead" },
    }));

    await harness.transport.waitForAck(8);
    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(await readAnswers(harness)).toEqual({
      answers: [{ id: "thread-answer", questionId: expect.any(String), answeredBy: "member-9", answer: "yes, go ahead" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a member's click addressed to another chat cannot answer a question that lives elsewhere", async () => {
  const harness = await startAskHarness({
    id: "deploy-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  });
  try {
    const target: ChatTarget = { channelId: "group-allowed", channelType: 2 };
    await harness.service.submitInbound(
      inbound({
        messageId: "elsewhere-start",
        ...target,
        text: "needs an answer",
        mentionedUserIds: [harness.bot.uid],
      }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    // An unlisted chat is refused outright; an allowed but different chat finds no question row.
    for (const [eventId, channelId] of [[9, "group-denied"], [10, "group-a"]] as const) {
      harness.transport.pushBotEvent(cardActionEvent(eventId, {
        messageId: card.messageId,
        channelType: 2,
        channelId,
        actionId: "ask_opt_2",
        operatorUid: "member-9",
        inputs: {},
      }));
      await harness.transport.waitForAck(eventId);
    }

    expect(harness.transport.cardEdits).toHaveLength(0);
    expect(harness.workers.prompts).toHaveLength(1);
    expect((await harness.service.status(target)).pendingQuestionIds).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a member's text reply in an enabled group answers the pending question with attribution", async () => {
  const harness = await startAskHarness({
    id: "release-window",
    question: "When do we ship?",
  });
  try {
    const target: ChatTarget = { channelId: "group-allowed", channelType: 2 };
    await harness.service.submitInbound(
      inbound({
        messageId: "group-text-start",
        ...target,
        text: "needs an answer",
        mentionedUserIds: [harness.bot.uid],
      }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);

    await harness.service.submitInbound(
      inbound({
        messageId: "group-text-reply",
        ...target,
        senderId: "member-9",
        text: "ship it tonight",
        mentionedUserIds: [harness.bot.uid],
      }),
    );

    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(await readAnswers(harness)).toEqual({
      answers: [{ id: "release-window", questionId: expect.any(String), answeredBy: "member-9", answer: "ship it tonight" }],
    });
    // The reply was the answer, not a task of its own.
    expect(harness.workers.prompts).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a click replay after the reply was recorded stays silent and updates nothing", async () => {
  const harness = await startAskHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  });
  try {
    const target: ChatTarget = { channelId: "dm-card-replay", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "card-replay-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    await harness.service.submitInbound(
      inbound({ messageId: "card-replay-reply", ...target, text: "2" }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    const textsAfterAnswer = sentToChat(harness.transport, target).length;

    // At-least-once delivery: the click that answered the question is delivered again.
    harness.transport.pushBotEvent(cardActionEvent(51, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_opt_2",
      operatorUid: "owner-1",
      inputs: {},
    }));

    await harness.transport.waitForAck(51);
    expect(sentToChat(harness.transport, target)).toHaveLength(textsAfterAnswer);
    expect(harness.transport.cardEdits).toHaveLength(1);
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "deployment-target", answer: "2" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a failed card send falls back to the text question", async () => {
  const harness = await startAskHarness(
    {
      id: "deployment-target",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    },
    { cards: true },
  );
  try {
    const target: ChatTarget = { channelId: "dm-card-fallback", channelType: 1 };
    harness.transport.cardSendFailure = new Error("card send failed");

    await harness.service.submitInbound(
      inbound({ messageId: "card-fallback-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);

    expect(harness.transport.sentCards).toHaveLength(0);
    const question = sentToChat(harness.transport, target).map(({ text }) => text).join("\n");
    expect(question).toContain("问题：Which deployment target?");
    expect(question).toContain("直接回复选项编号作为答案");
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "card-fallback-reply", ...target, text: "1" }),
    );

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "deployment-target", answer: "1" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("one submit answers every question of a multi-question card", async () => {
  const harness = await startAskHarness([
    {
      id: "target",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    },
    { id: "window", question: "When do we ship?" },
    {
      id: "caps",
      question: "Which capabilities?",
      multi: true,
      options: [{ label: "read" }, { label: "write" }, { label: "admin" }],
    },
    { id: "note", question: "Anything else?", options: [{ label: "none" }] },
  ]);
  try {
    const target: ChatTarget = { channelId: "dm-set-submit", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "set-submit-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 4,
    );
    expect(pending.pendingQuestionIds).toHaveLength(4);

    // One card carries all four questions: per-question inputs and a single submit.
    expect(sentToChat(harness.transport, target)).toHaveLength(0);
    expect(harness.transport.sentCards).toHaveLength(1);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }
    expect(cardActions(card)).toEqual(["ask_submit"]);
    expect(inputIds(card)).toEqual([
      "ask_choices_1",
      "ask_text_1",
      "ask_text_2",
      "ask_choices_3",
      "ask_text_3",
      "ask_choices_4",
      "ask_text_4",
    ]);
    expect(card.frame.plain).toContain("问题 1/4：Which deployment target?");
    expect(card.frame.plain).toContain("问题 4/4：Anything else?");
    expect(card.frame.plain).toContain("直接回复本消息即作为整组答案");

    harness.transport.pushBotEvent(cardActionEvent(101, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: {
        ask_choices_1: "2",
        ask_text_2: "tonight",
        ask_choices_3: "1,3",
        ask_choices_4: "1",
        // A filled free-form field answers as typed, whatever the selection says.
        ask_text_4: "actually, use canary",
      },
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    await harness.transport.waitForAck(101);
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "target", questionId: expect.any(String), answeredBy: "owner-1", answer: "2" },
        { id: "window", questionId: expect.any(String), answeredBy: "owner-1", answer: "tonight" },
        { id: "caps", questionId: expect.any(String), answeredBy: "owner-1", answer: "1,3" },
        { id: "note", questionId: expect.any(String), answeredBy: "owner-1", answer: "actually, use canary" },
      ],
    });

    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(edit)).toHaveLength(0);
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：2. production");
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：tonight");
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：1. read；3. admin");
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：actually, use canary");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a partial set submission answers what it filled and leaves the rest open", async () => {
  const harness = await startAskHarness([
    { id: "target", question: "Which deployment target?", options: [{ label: "staging" }] },
    { id: "window", question: "When do we ship?" },
  ]);
  try {
    const target: ChatTarget = { channelId: "dm-set-partial", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "set-partial-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    harness.transport.pushBotEvent(cardActionEvent(111, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices_1: "1" },
    }));

    // The answered question is kept, the open one stays behind a fresh submit id.
    const rerendered = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(rerendered.cardSeq).toBe(2);
    expect(cardActions(rerendered)).toEqual(["ask_submit#2"]);
    expect(answeredTexts(rerendered.frame.card)).toContain("已由 owner-1 回复：1. staging");
    await expect(harness.service.status(target)).resolves.toMatchObject({
      pendingQuestionIds: [expect.any(String)],
    });

    harness.transport.pushBotEvent(cardActionEvent(112, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit#2",
      operatorUid: "owner-1",
      inputs: { ask_text_2: "ship it tonight" },
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "target", questionId: expect.any(String), answeredBy: "owner-1", answer: "1" },
        { id: "window", questionId: expect.any(String), answeredBy: "owner-1", answer: "ship it tonight" },
      ],
    });
    const closed = await harness.transport.waitForCardEdit(
      ({ messageId, cardSeq }) => messageId === card.messageId && cardSeq === 3,
    );
    expect(cardActions(closed)).toHaveLength(0);
    expect(JSON.stringify(closed.frame.card)).not.toContain("Input.Text");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a plain reply answers the whole set at once", async () => {
  const harness = await startAskHarness([
    {
      id: "target",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    },
    { id: "window", question: "When do we ship?" },
  ]);
  try {
    const target: ChatTarget = { channelId: "dm-set-text", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "set-text-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    await harness.service.submitInbound(
      inbound({ messageId: "set-text-reply", ...target, text: "1" }),
    );

    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    // The one reply answers every open question: an option index here, the raw text there.
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "target", questionId: expect.any(String), answeredBy: "owner-1", answer: "1" },
        { id: "window", questionId: expect.any(String), answeredBy: "owner-1", answer: "1" },
      ],
    });

    const closed = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(closed)).toHaveLength(0);
    expect(answeredTexts(closed.frame.card)).toContain("已由 owner-1 回复：1. staging");
    expect(JSON.stringify(closed.frame.card)).not.toContain("Input.Text");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a replayed set submission answers nothing twice", async () => {
  const harness = await startAskHarness([
    { id: "target", question: "Which deployment target?", options: [{ label: "staging" }] },
    { id: "window", question: "When do we ship?" },
  ]);
  try {
    const target: ChatTarget = { channelId: "dm-set-replay", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "set-replay-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    const click = {
      messageId: card.messageId,
      channelType: 1 as const,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices_1: "1", ask_text_2: "tonight" },
    };
    harness.transport.pushBotEvent(cardActionEvent(121, click));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    await harness.transport.waitForAck(121);
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "target", answer: "1" }, { id: "window", answer: "tonight" }],
    });
    const editsAfterAnswer = harness.transport.cardEdits.length;
    const textsAfterAnswer = sentToChat(harness.transport, target).length;

    // At-least-once delivery: the submission that answered the card is delivered again.
    harness.transport.pushBotEvent(cardActionEvent(122, click));
    await harness.transport.waitForAck(122);
    expect(harness.transport.cardEdits).toHaveLength(editsAfterAnswer);
    expect(sentToChat(harness.transport, target)).toHaveLength(textsAfterAnswer);
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "target", answer: "1" }, { id: "window", answer: "tonight" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a set frame the deployment refuses falls back to one card per question", async () => {
  const harness = await startAskHarness(
    [
      {
        id: "target",
        question: "Which deployment target?",
        options: [{ label: "staging" }, { label: "production" }],
      },
      { id: "window", question: "When do we ship?" },
    ],
    {
      setup: (transport) => {
        // The deployment can carry single-question cards but not the set frame.
        transport.cardSendRefusal = ({ card }) =>
          cardBody(card).filter(({ type }) => type === "Input.Text").length > 1;
      },
    },
  );
  try {
    const target: ChatTarget = { channelId: "dm-set-fallback", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "set-fallback-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);

    const first = await harness.transport.waitForCardSend(({ messageId }) => messageId === "card-1");
    expect(inputIds(first)).toEqual(["ask_choices", "ask_text"]);
    expect(bodyActionRows(first)).toEqual([]);
    expect(cardActions(first)).toEqual(["ask_submit"]);
    expect(first.frame.plain).toContain("问题 1/2：Which deployment target?");

    harness.transport.pushBotEvent(cardActionEvent(131, {
      messageId: first.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_choices: "2" },
    }));
    const second = await harness.transport.waitForCardSend(({ messageId }) => messageId !== first.messageId);
    expect(inputIds(second)).toEqual(["ask_text"]);
    expect(second.frame.plain).toContain("问题 2/2：When do we ship?");
    await expect(harness.service.status(target)).resolves.toMatchObject({
      pendingQuestionIds: [expect.any(String)],
    });

    harness.transport.pushBotEvent(cardActionEvent(132, {
      messageId: second.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "tonight" },
    }));

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "target", questionId: expect.any(String), answeredBy: "owner-1", answer: "2" },
        { id: "window", questionId: expect.any(String), answeredBy: "owner-1", answer: "tonight" },
      ],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a set without card support asks in text and one reply answers the rest", async () => {
  const harness = await startAskHarness(
    [
      { id: "target", question: "Which deployment target?", options: [{ label: "staging" }] },
      { id: "window", question: "When do we ship?" },
    ],
    { cards: false },
  );
  try {
    const target: ChatTarget = { channelId: "dm-set-plain", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "set-plain-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);

    // Only the first question had to be shown: one reply settles the whole set.
    const question = await harness.transport.waitForRemoteText(({ text, target: sentTarget }) =>
      sentTarget.channelId === target.channelId
      && sentTarget.channelType === target.channelType
      && text.includes("问题 1/2：Which deployment target?"));
    expect(question.text).toContain("直接回复本消息即作为整组答案");
    expect(sentToChat(harness.transport, target)).toHaveLength(1);
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "set-plain-reply", ...target, text: "production, tonight" }),
    );

    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(sentToChat(harness.transport, target)).toHaveLength(1);
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "target", questionId: expect.any(String), answeredBy: "owner-1", answer: "production, tonight" },
        { id: "window", questionId: expect.any(String), answeredBy: "owner-1", answer: "production, tonight" },
      ],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a timed-out question stops the turn and stays pending until the reply wakes the agent", async () => {
  const harness = await startAskTimeoutHarness({
    id: "deployment-target",
    question: "Which deployment target?",
    options: [{ label: "staging" }, { label: "production" }],
  });
  try {
    const target: ChatTarget = { channelId: "dm-ask-timeout", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "ask-timeout-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);

    const stopped = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "interrupted" && status.pendingQuestionIds.length === 1,
    );
    expect(stopped.pendingQuestionIds).toHaveLength(1);
    // 静默停住：一次 abort、没有提示消息、卡片没有被改写（按钮保持可提交）。
    expect(harness.workers.workers[0]?.abortCalls).toBe(1);
    expect(harness.transport.cardEdits).toHaveLength(0);
    expect(sentToChat(harness.transport, target)).toHaveLength(0);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    await harness.service.submitInbound(
      inbound({ messageId: "ask-timeout-reply", ...target, text: "1" }),
    );
    await harness.workers.waitForPromptCount(2);

    // 唤醒：同一 session 的新回合，正文带题面、调用方 id 与还原后的答案。
    const wake = harness.workers.prompts[1];
    expect(wake?.sessionId).toBe(harness.workers.prompts[0]?.sessionId);
    expect(wake?.text).toContain("[ask 答复]");
    expect(wake?.text).toContain("（id=deployment-target）");
    expect(wake?.text).toContain("Which deployment target?");
    expect(wake?.text).toContain("答案（由 owner-1 回复）：1. staging");
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readText(join(harness.root, "tmp", "wake.log"))).toContain("答案（由 owner-1 回复）：1. staging");
    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(edit)).toHaveLength(0);
    expect(answeredTexts(edit.frame.card)).toContain("已由 owner-1 回复：1. staging");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a card submission after the timeout answers once and wakes the agent", async () => {
  const harness = await startAskTimeoutHarness({
    id: "release-window",
    question: "When do we ship?",
  });
  try {
    const target: ChatTarget = { channelId: "dm-ask-timeout-card", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "ask-timeout-card-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "interrupted" && status.pendingQuestionIds.length === 1,
    );
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }
    // 卡片从未被改写，原始 action id 因此仍可提交。
    expect(harness.transport.cardEdits).toHaveLength(0);

    const click = {
      messageId: card.messageId,
      channelType: 1 as const,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "ship it tonight" },
    };
    harness.transport.pushBotEvent(cardActionEvent(41, click));
    await harness.workers.waitForPromptCount(2);
    await harness.transport.waitForAck(41);
    expect(harness.workers.prompts[1]?.text).toContain("答案（由 owner-1 回复）：ship it tonight");
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );

    // 至少一次投递的重复点击不再作答、不再改写卡片、也不再唤醒。
    const editsAfterAnswer = harness.transport.cardEdits.length;
    const promptsAfterAnswer = harness.workers.prompts.length;
    harness.transport.pushBotEvent(cardActionEvent(42, click));
    await harness.transport.waitForAck(42);
    expect(harness.transport.cardEdits).toHaveLength(editsAfterAnswer);
    expect(harness.workers.prompts).toHaveLength(promptsAfterAnswer);
    expect(sentToChat(harness.transport, target).map(({ text }) => text)).not.toContain(
      "该问题已失效，本次点击未作为答案。",
    );
  } finally {
    await closeCoreHarness(harness);
  }
});

/**
 * 任务失败留下的关闭问题（生命周期收尾）：卡片上的提交不再是「已失效」，而是该聊天的一条新输入
 * ——空闲聊天里它成为一个新任务，正文带着原问题与答案；重复提交不再执行第二次。
 */
test("a submission on a card the task failure closed becomes the chat's new input", async () => {
  const transport = new FakeTransport();
  transport.cardSupported = true;
  const harness = await createCoreHarness({
    transport,
    prompt: async ({ append, promptContext, text }) => {
      if (text.startsWith("[ask 答复]")) {
        await append("wake.log", text);
        return;
      }
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      const published = transport.waitForCardSend(() => true);
      // 这次回合在提问期间失败：问题行随任务终态关闭（`ended`），卡片仍留在用户手里。
      void ask
        .execute(
          { questions: [{ id: "release-window", question: "When do we ship?" }] },
          new AbortController().signal,
        )
        .catch(() => {});
      await published;
      throw new Error("worker exploded");
    },
  });
  try {
    const target: ChatTarget = { channelId: "dm-ask-closed", channelType: 1 };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-closed-start", ...target, text: "needs an answer" }),
    );
    await waitForTaskMessageState(harness, target, "ask-closed-start", "failed");
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask card was not sent");
    }

    const click = {
      messageId: card.messageId,
      channelType: 1 as const,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "ship it tonight" },
    };
    harness.transport.pushBotEvent(cardActionEvent(51, click));
    await harness.workers.waitForPromptCount(2);
    await harness.transport.waitForAck(51);
    const wake = harness.workers.prompts[1]?.text ?? "";
    expect(wake).toContain("原等待已结束");
    expect(wake).toContain("When do we ship?");
    expect(wake).toContain("答案（由 owner-1 回复）：ship it tonight");
    expect(sentToChat(harness.transport, target).map(({ text }) => text)).not.toContain(
      "该问题已失效，本次点击未作为答案。",
    );
    const edit = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(JSON.stringify(edit.frame.card)).toContain("ship it tonight");

    // 同一提交重投：不回答第二次，也不再来一个任务。
    const promptsAfter = harness.workers.prompts.length;
    harness.transport.pushBotEvent(cardActionEvent(52, click));
    await harness.transport.waitForAck(52);
    expect(harness.workers.prompts).toHaveLength(promptsAfter);
  } finally {
    await closeCoreHarness(harness);
  }
});

/**
 * 忙碌聊天里的迟到提交遵循既有 append mode：steer 模式下并入正在跑的回合，不另起任务。
 */
test("a late submission joins the running turn in steer mode", async () => {
  const transport = new FakeTransport();
  transport.cardSupported = true;
  const running = Promise.withResolvers<void>();
  const releaseHold = Promise.withResolvers<void>();
  const harness = await createCoreHarness({
    transport,
    prompt: async ({ append, promptContext, text, waitForAppend }) => {
      if (text.startsWith("[ask 答复]")) {
        await append("wake.log", text);
        return;
      }
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      if (text === "close a question") {
        const published = transport.waitForCardSend(() => true);
        void ask
          .execute(
            { questions: [{ id: "release-window", question: "When do we ship?" }] },
            new AbortController().signal,
          )
          .catch(() => {});
        await published;
        throw new Error("worker exploded");
      }
      await append("steer.log", `start:${text}\n`);
      running.resolve();
      const received = await Promise.race([
        waitForAppend().then((message) => ({ kind: "append" as const, message })),
        releaseHold.promise.then(() => ({ kind: "release" as const })),
      ]);
      if (received.kind === "append") {
        await append("steer.log", `steered:${received.message.text}\n`);
      }
      await append("steer.log", `end:${text}\n`);
    },
  });
  try {
    const target: ChatTarget = { channelId: "dm-ask-closed-steer", channelType: 1 };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-closed-steer-first", ...target, text: "close a question" }),
    );
    await waitForTaskMessageState(harness, target, "ask-closed-steer-first", "failed");
    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("ask card was not sent");
    const holdingMessage = inbound({ messageId: "ask-closed-steer-second", ...target, text: "long task" });
    const holding = harness.service.submitInbound(holdingMessage);
    await running.promise;
    await waitForTaskMessageState(harness, target, holdingMessage.messageId, "running");
    harness.transport.pushBotEvent(cardActionEvent(61, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "ship it tonight" },
    }));
    await harness.transport.waitForAck(61);
    await waitForTaskMessageState(harness, target, holdingMessage.messageId, "completed");
    await holding;
    await waitForStatus(harness.service, target, (status) => status.state === "completed");

    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["close a question", "long task"]);
    const log = await readText(join(harness.root, "tmp", "steer.log"));
    expect(log).toContain("steered:[ask 答复]");
    expect(log).toContain("When do we ship?");
    expect(log).toContain("答案（由 owner-1 回复）：ship it tonight");
    expect(log).toContain("end:long task");
  } finally {
    releaseHold.resolve();
    await closeCoreHarness(harness);
  }
});

test("an unknown late-answer steer outcome is persisted without replay or fallback", async () => {
  const transport = new FakeTransport();
  transport.cardSupported = true;
  const running = Promise.withResolvers<void>();
  const releaseHold = Promise.withResolvers<void>();
  const harness = await createCoreHarness({
    transport,
    prompt: async ({ append, promptContext, text, waitForAppend }) => {
      if (text.startsWith("[ask 答复]")) return;
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      if (text === "close a question") {
        const published = transport.waitForCardSend(() => true);
        void ask.execute(
          { questions: [{ id: "unknown-steer", question: "Proceed with rollout?" }] },
          new AbortController().signal,
        ).catch(() => {});
        await published;
        throw new Error("worker exploded");
      }
      running.resolve();
      const received = await Promise.race([
        waitForAppend().then((message) => ({ kind: "append" as const, message })),
        releaseHold.promise.then(() => ({ kind: "release" as const })),
      ]);
      if (received.kind === "append") await append("steer.log", received.message.text);
    },
  });
  try {
    const target: ChatTarget = { channelId: "dm-ask-unknown-steer", channelType: 1 };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-unknown-first", ...target, text: "close a question" }),
    );
    await waitForTaskMessageState(harness, target, "ask-unknown-first", "failed");
    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("ask card was not sent");
    const holdingMessage = inbound({ messageId: "ask-unknown-second", ...target, text: "long task" });
    const holding = harness.service.submitInbound(holdingMessage);
    await running.promise;
    await waitForTaskMessageState(harness, target, holdingMessage.messageId, "running");
    harness.workers.steerFailure = new Error("RPC response lost after dispatch");
    harness.transport.pushBotEvent(cardActionEvent(62, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "approved" },
    }));
    await harness.transport.waitForAck(62);
    const wake = await waitForLatestTask(
      harness,
      target,
      "interrupted",
      (task) => task.messageId.startsWith("answer:"),
    );
    expect(wake.text).toContain("答案（由 owner-1 回复）：approved");

    releaseHold.resolve();
    await holding;
    await waitForTaskMessageState(harness, target, "ask-unknown-second", "completed");
    const store = await openChannelStore(harness.stateDir);
    try {
      expect(store.getLatestTask(harness.bot.uid, target)?.id).toBe(wake.id);
    } finally {
      store.close();
    }
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["close a question", "long task"]);
  } finally {
    releaseHold.resolve();
    await closeCoreHarness(harness);
  }
});

test("a late-answer task is queued only after an explicit steer refusal", async () => {
  const transport = new FakeTransport();
  transport.cardSupported = true;
  const running = Promise.withResolvers<void>();
  const releaseHold = Promise.withResolvers<void>();
  const harness = await createCoreHarness({
    transport,
    prompt: async ({ append, promptContext, text, waitForAppend }) => {
      if (text.startsWith("[ask 答复]")) {
        await append("fallback.log", text);
        return;
      }
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      if (text === "close a question") {
        const published = transport.waitForCardSend(() => true);
        void ask.execute(
          { questions: [{ id: "rejected-steer", question: "Approve migration?" }] },
          new AbortController().signal,
        ).catch(() => {});
        await published;
        throw new Error("worker exploded");
      }
      running.resolve();
      await Promise.race([
        waitForAppend(),
        releaseHold.promise,
      ]);
    },
  });
  try {
    const target: ChatTarget = { channelId: "dm-ask-rejected-steer", channelType: 1 };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-rejected-first", ...target, text: "close a question" }),
    );
    await waitForTaskMessageState(harness, target, "ask-rejected-first", "failed");
    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("ask card was not sent");
    const holdingMessage = inbound({ messageId: "ask-rejected-second", ...target, text: "long task" });
    const holding = harness.service.submitInbound(holdingMessage);
    await running.promise;
    await waitForTaskMessageState(harness, target, holdingMessage.messageId, "running");
    harness.workers.steerFailure = new WorkerSteerRejectedError("OMP worker is not streaming a turn");
    harness.transport.pushBotEvent(cardActionEvent(63, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "approved" },
    }));
    await harness.transport.waitForAck(63);
    await waitForSteerFailureConsumption(harness);
    releaseHold.resolve();
    await holding;
    await waitForTaskMessageState(harness, target, holdingMessage.messageId, "completed");

    const fallback = await waitForLatestTask(
      harness,
      target,
      "completed",
      (task) => task.messageId.startsWith("answer-fallback:"),
    );
    expect(fallback.text).toContain("答案（由 owner-1 回复）：approved");
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "close a question",
      "long task",
      expect.stringContaining("[ask 答复]"),
    ]);
  } finally {
    releaseHold.resolve();
    await closeCoreHarness(harness);
  }
});

test("a timed-out question set stops the turn once and keeps every row answerable", async () => {
  const harness = await startAskTimeoutHarness([
    {
      id: "target",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    },
    { id: "window", question: "When do we ship?" },
  ]);
  try {
    const target: ChatTarget = { channelId: "dm-ask-timeout-set", channelType: 1 };
    await harness.service.submitInbound(
      inbound({ messageId: "ask-timeout-set-start", ...target, text: "needs answers" }),
    );
    await harness.workers.waitForPromptCount(1);
    const stopped = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "interrupted" && status.pendingQuestionIds.length === 2,
    );
    expect(stopped.pendingQuestionIds).toHaveLength(2);
    // 整组共用一次停回合与一张卡片：卡片保持原样，两题都还可以作答。
    expect(harness.workers.workers[0]?.abortCalls).toBe(1);
    expect(harness.transport.cardEdits).toHaveLength(0);
    const card = harness.transport.sentCards[0];
    if (!card) {
      throw new Error("ask set card was not sent");
    }

    // 部分提交按既有规则作答已填问题，其余保持待答；答案唤醒一个新回合。
    harness.transport.pushBotEvent(cardActionEvent(51, {
      messageId: card.messageId,
      channelType: 1,
      channelId: target.channelId,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text_2: "ship it tonight" },
    }));
    await harness.workers.waitForPromptCount(2);
    expect(harness.workers.prompts[1]?.text).toContain("答案（由 owner-1 回复）：ship it tonight");
    expect(harness.workers.prompts[1]?.text).not.toContain("Which deployment target?");
    const reopened = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(reopened)).toEqual(["ask_submit#2"]);
    // 唤醒回合本身结束（其提示同一题不会重复作答）后，再交付第二题的回答。
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 1,
    );

    // 第二题之后用文本作答：同样记录并唤醒，两题都不重复作答。
    await harness.service.submitInbound(
      inbound({ messageId: "ask-timeout-set-reply", ...target, text: "2" }),
    );
    await harness.workers.waitForPromptCount(3);
    expect(harness.workers.prompts[2]?.text).toContain("Which deployment target?");
    expect(harness.workers.prompts[2]?.text).toContain("答案（由 owner-1 回复）：2. production");
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    const closed = await harness.transport.waitForCardEdit(
      ({ messageId, cardSeq }) => messageId === card.messageId && cardSeq === 3,
    );
    expect(cardActions(closed)).toHaveLength(0);
  } finally {
    await closeCoreHarness(harness);
  }
});

test.each(["single", "set"] as const)("text answers before the %s card receipt are rendered when it binds", async (kind) => {
  const published = Promise.withResolvers<void>();
  const receiptGate = Promise.withResolvers<void>();
  const questions = kind === "single"
    ? [{ id: "first", question: "First question?" }]
    : [{ id: "first", question: "First question?" }, { id: "second", question: "Second question?" }];
  const harness = await startAskHarness(questions, {
    setup: (transport) => {
      const send = transport.sendCard.bind(transport);
      transport.sendCard = async (...args) => {
        const receipt = await send(...args);
        published.resolve();
        await receiptGate.promise;
        return receipt;
      };
    },
  });
  try {
    const target: ChatTarget = { channelType: 1, channelId: `late-text-${kind}` };
    await submitAndWaitForIngressHandoff(harness, inbound({ ...target, text: "ask" }));
    await published.promise;
    await submitAndWaitForIngressHandoff(harness, inbound({ ...target, text: "receipt-answer" }));
    receiptGate.resolve();
    await waitForStatus(harness.service, target, (status) => status.state === "completed");
    const edit = harness.transport.cardEdits.at(-1);
    expect(edit).toBeDefined();
    const replies = answeredTexts(edit!.frame.card);
    expect(replies).toHaveLength(questions.length);
    for (const reply of replies) expect(reply).toContain("receipt-answer");
    expect(cardActions(edit!)).toEqual([]);
  } finally {
    receiptGate.resolve();
    await closeCoreHarness(harness);
  }
});

test.each(["text", "cancel"] as const)("a partial set keeps earlier answers when the remainder ends via %s", async (finish) => {
  const questions = [
    { id: "first", question: "First question?" },
    { id: "second", question: "Second question?" },
    ...(finish === "cancel" ? [{ id: "third", question: "Third question?" }] : []),
  ];
  const harness = await startAskHarness(questions);
  try {
    const target: ChatTarget = { channelType: 1, channelId: `partial-set-${finish}` };
    await harness.service.submitInbound(inbound({ ...target, text: "ask" }));
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === questions.length);
    const card = harness.transport.sentCards[0]!;
    harness.transport.pushBotEvent(cardActionEvent(1, {
      messageId: card.messageId,
      ...target,
      operatorUid: "owner-1",
      actionId: cardActions(card)[0]!,
      inputs: { ask_text_1: "first-answer" },
    }));
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === questions.length - 1);
    await harness.service.submitInbound(inbound({ ...target, text: finish === "cancel" ? "/cancel" : "second-answer" }));
    await waitForStatus(harness.service, target,
      (status) => status.state === (finish === "cancel" ? "cancelled" : "completed"));
    const edit = harness.transport.cardEdits.at(-1)!;
    expect(answeredTexts(edit.frame.card).some((text) => text.includes("first-answer"))).toBe(true);
    if (finish === "text") {
      expect(answeredTexts(edit.frame.card).some((text) => text.includes("second-answer"))).toBe(true);
    }
    expect(cardActions(edit)).toEqual([]);
    expect(inputIds(edit)).toEqual([]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an editor card pre-fills its current value and accepts an edited value", async () => {
  const harness = await startAskHarness({
    id: "editor-value",
    question: "Edit the configuration value",
    defaultValue: "old configuration",
    allowEmpty: true,
  });
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-prefill" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-prefill-start", ...target, text: "edit this value" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);

    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("editor card was not sent");
    const input = cardBody(card.frame.card).find((element) => element.id === "ask_text");
    expect(input).toMatchObject({ type: "Input.Text", value: "old configuration" });
    expect(inputIds(card)).toContain("ask_empty");

    harness.transport.pushBotEvent(cardActionEvent(201, {
      messageId: card.messageId,
      ...target,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_text: "new configuration" },
    }));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [{
        id: "editor-value",
        questionId: expect.any(String),
        answeredBy: "owner-1",
        answer: "new configuration",
      }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an editor card keeps a missing submission invalid but accepts its explicit empty choice", async () => {
  const harness = await startAskHarness({
    id: "editor-empty",
    question: "Edit the optional value",
    defaultValue: "",
    allowEmpty: true,
  });
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-empty" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-empty-start", ...target, text: "edit this value" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("editor card was not sent");
    const input = cardBody(card.frame.card).find((element) => element.id === "ask_text");
    expect(input).toMatchObject({ type: "Input.Text", value: "" });

    harness.transport.pushBotEvent(cardActionEvent(202, {
      messageId: card.messageId,
      ...target,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: {},
    }));
    const retry = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(retry)).toEqual(["ask_submit#2"]);
    await expect(harness.service.status(target)).resolves.toMatchObject({
      pendingQuestionIds: [expect.any(String)],
    });

    harness.transport.pushBotEvent(cardActionEvent(203, {
      messageId: card.messageId,
      ...target,
      actionId: "ask_submit#2",
      operatorUid: "owner-1",
      inputs: { ask_empty: "empty" },
    }));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    const answered = await harness.transport.waitForCardEdit(
      ({ messageId, cardSeq }) => messageId === card.messageId && cardSeq === 3,
    );
    expect(answeredTexts(answered.frame.card)).toContain('已由 owner-1 回复：""');
    expect(await readAnswers(harness)).toEqual({
      answers: [{
        id: "editor-empty",
        questionId: expect.any(String),
        answeredBy: "owner-1",
        answer: "",
      }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a text fallback shows the editor value and lets the user confirm it", async () => {
  const harness = await startAskHarness(
    {
      id: "editor-text",
      question: "Edit the deployment target",
      defaultValue: "staging-west",
      allowEmpty: true,
    },
    { cards: false },
  );
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-text" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-text-start", ...target, text: "edit this value" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const prompt = sentToChat(harness.transport, target).map(({ text }) => text).join("\n");
    expect(prompt).toContain('当前值："staging-west"');
    expect(prompt).toContain("回复原值可确认");
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "editor-text-confirm", ...target, text: "staging-west" }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "editor-text", answer: "staging-west" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});
test("text fallback in an editor set shows and confirms each question's own default", async () => {
  const harness = await startAskHarness([
    { id: "editor-first-text", question: "First value", defaultValue: "first old" },
    { id: "editor-second-text", question: "Second value", defaultValue: "second old" },
  ], { cards: false });
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-set-text" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-set-text-start", ...target, text: "edit both values" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);
    const prompts = sentToChat(harness.transport, target);
    expect(prompts).toHaveLength(1);
    expect(prompts[0]?.text).toContain('当前值："first old"');
    expect(prompts[0]?.text).toContain('当前值："second old"');
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "editor-set-text-confirm", ...target, text: "保持原值" }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "editor-first-text", questionId: expect.any(String), answeredBy: "owner-1", answer: "first old" },
        { id: "editor-second-text", questionId: expect.any(String), answeredBy: "owner-1", answer: "second old" },
      ],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});


test("a text fallback accepts the explicit empty-string answer", async () => {
  const harness = await startAskHarness(
    {
      id: "editor-text-empty",
      question: "Edit the optional value",
      defaultValue: "existing value",
      allowEmpty: true,
    },
    { cards: false },
  );
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-text-empty" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-text-empty-start", ...target, text: "edit this value" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const prompt = sentToChat(harness.transport, target).map(({ text }) => text).join("\n");
    expect(prompt).toContain('回复 "" 可提交空字符串');
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "editor-text-empty-reply", ...target, text: '""' }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "editor-text-empty", answer: "" }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test.each([
  { name: "the current-value token", reply: "\\保持原值", answer: "保持原值" },
  { name: "the empty token", reply: "\\\"\"", answer: '""' },
  { name: "a literal backslash before the current-value token", reply: "\\\\保持原值", answer: "\\保持原值" },
])("text fallback treats escaped $name as literal content", async ({ reply, answer }) => {
  const harness = await startAskHarness(
    {
      id: "editor-escaped-literal",
      question: "Edit the value",
      defaultValue: "existing",
      allowEmpty: true,
    },
    { cards: false },
  );
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-escaped-literal" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-escaped-literal-start", ...target, text: "edit this value" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    const prompt = sentToChat(harness.transport, target).map(({ text }) => text).join("\n");
    expect(prompt).toContain("字面答案用反斜线前缀");
    expect(prompt).toContain("保持原值 → \\保持原值");
    expect(prompt).toContain('"" → \\""');
    expect(prompt).toContain("额外加一条转义反斜线");
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "editor-escaped-literal-reply", ...target, text: reply }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "editor-escaped-literal", answer }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test.each(['""', "保持原值"] as const)("ordinary text asks keep %s as literal answers", async (answer) => {
  const harness = await startAskHarness(
    { id: "plain-text-answer", question: "What should the value be?" },
    { cards: false },
  );
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-plain-reserved-text" };
    await harness.service.submitInbound(
      inbound({ messageId: "plain-reserved-start", ...target, text: "ask" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 1);
    await waitForQuestionTextDelivery(harness, target);

    await harness.service.submitInbound(
      inbound({ messageId: "plain-reserved-reply", ...target, text: answer }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "plain-text-answer", answer }],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a partial editor set keeps defaults and records an explicitly empty answer", async () => {
  const harness = await startAskHarness([
    {
      id: "editor-first",
      question: "First optional value",
      defaultValue: "first old",
      allowEmpty: true,
    },
    {
      id: "editor-second",
      question: "Second value",
      defaultValue: "second old",
    },
  ]);
  try {
    const target: ChatTarget = { channelType: 1, channelId: "dm-editor-set" };
    await harness.service.submitInbound(
      inbound({ messageId: "editor-set-start", ...target, text: "edit both values" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, (status) => status.pendingQuestionIds.length === 2);
    const card = harness.transport.sentCards[0];
    if (!card) throw new Error("editor set card was not sent");
    const initial = cardBody(card.frame.card);
    expect(initial.find((element) => element.id === "ask_text_1")).toMatchObject({ value: "first old" });
    expect(initial.find((element) => element.id === "ask_text_2")).toMatchObject({ value: "second old" });
    expect(inputIds(card)).toContain("ask_empty_1");
    expect(inputIds(card)).not.toContain("ask_empty_2");

    harness.transport.pushBotEvent(cardActionEvent(204, {
      messageId: card.messageId,
      ...target,
      actionId: "ask_submit",
      operatorUid: "owner-1",
      inputs: { ask_empty_1: "empty" },
    }));
    const partial = await harness.transport.waitForCardEdit(({ messageId }) => messageId === card.messageId);
    expect(cardActions(partial)).toEqual(["ask_submit#2"]);
    expect(cardBody(partial.frame.card).find((element) => element.id === "ask_text_2"))
      .toMatchObject({ value: "second old" });
    await expect(harness.service.status(target)).resolves.toMatchObject({
      pendingQuestionIds: [expect.any(String)],
    });

    harness.transport.pushBotEvent(cardActionEvent(205, {
      messageId: card.messageId,
      ...target,
      actionId: "ask_submit#2",
      operatorUid: "owner-1",
      inputs: { ask_text_2: "second new" },
    }));
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readAnswers(harness)).toEqual({
      answers: [
        { id: "editor-first", questionId: expect.any(String), answeredBy: "owner-1", answer: "" },
        { id: "editor-second", questionId: expect.any(String), answeredBy: "owner-1", answer: "second new" },
      ],
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

 
test("a text answer to a published card is not re-asked while its receipt binds", async () => {
  const sending = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const harness = await startAskHarness({ id: "fallback", question: "Pending fallback question?" }, {
    setup: (transport) => {
      const send = transport.sendCard.bind(transport);
      transport.sendCard = async (...args) => {
        const receipt = await send(...args);
        sending.resolve();
        await release.promise;
        return receipt;
      };
    },
  });
  try {
    const target: ChatTarget = { channelType: 1, channelId: "late-declined-card" };
    await submitAndWaitForIngressHandoff(harness, inbound({ ...target, text: "ask" }));
    await sending.promise;
    expect(harness.transport.sentCards).toHaveLength(1);
    await submitAndWaitForIngressHandoff(harness, inbound({ ...target, text: "recorded-answer" }));
    release.resolve();
    await waitForStatus(harness.service, target, (status) => status.state === "completed");
    expect(sentToChat(harness.transport, target)).toHaveLength(0);
    expect(await readAnswers(harness)).toMatchObject({
      answers: [{ id: "fallback", answer: "recorded-answer", answeredBy: "owner-1" }],
    });
  } finally {
    release.resolve();
    await closeCoreHarness(harness);
  }
});
