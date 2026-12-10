import { createHash } from "node:crypto";
import { Database } from "bun:sqlite";
import { expect, test, vi } from "bun:test";
import { join } from "node:path";
import type { ChannelStatus } from "../src/contracts";
import { openChannelStore, type ChannelStore } from "../src/store/index";
import {
  closeCoreHarness,
  createCoreHarness,
  FakeTransport,
  inbound,
  readText,
  submitAndWaitForIngressHandoff,
  waitForStatus,
} from "./fixtures/core-fakes";

function onlyPendingQuestionId(status: ChannelStatus): string {
  const questionId = status.pendingQuestionIds[0];
  if (questionId === undefined) {
    throw new Error("pending question ID missing");
  }
  return questionId;
}
async function waitForQuestionTextSent(stateDir: string, questionId: string): Promise<void> {
  const store = await openChannelStore(stateDir);
  try {
    const deadline = process.hrtime.bigint() + 10_000_000_000n;
    while (process.hrtime.bigint() < deadline) {
      const question = store.getQuestion(questionId);
      const payload = question === null ? null : JSON.parse(question.payload) as Record<string, unknown>;
      const ids = payload?.textOutboxIds;
      if (
        Array.isArray(ids)
        && ids.length > 0
        && ids.every((id) => typeof id === "string" && store.getOutbox(id)?.state === "sent")
      ) return;
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
    throw new Error("ask text outbox never reached sent");
  } finally {
    store.close();
  }
}

test("a plain reply answers the pending question with its option index", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      if (!text.includes("needs an answer")) {
        throw new Error("unexpected prompt text");
      }
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      const result = await ask.execute(
        {
          questions: [
            {
              id: "deployment-target",
              question: "Which deployment target?",
              options: [
                { label: "staging", description: "shared staging" },
                { label: "production", description: "customer traffic" },
              ],
            },
          ],
        },
        new AbortController().signal,
      );
      await append("answer.log", result);
    },
  });
  try {
    const target = { channelId: "dm-ask", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-start", ...target, text: "needs an answer" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    await waitForQuestionTextSent(harness.stateDir, questionId);

    const question = harness.transport.sent
      .filter(({ target: sentTarget }) => sentTarget.channelId === target.channelId)
      .map(({ text }) => text)
      .join("\n");
    expect(question).toContain("问题：Which deployment target?");
    expect(question).toContain("2. production — customer traffic");
    expect(question).toContain("直接回复选项编号作为答案");

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "answer-plain-reply", ...target, text: "2" }),
    );
    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(JSON.parse(await readText(join(harness.root, "tmp", "answer.log")))).toEqual({
      answers: [{ id: "deployment-target", questionId, answeredBy: "owner-1", answer: "2" }],
    });
    expect(harness.workers.prompts).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});
test("a pure-text question set is not routable until every stable segment is delivered", async () => {
  const transport = new FakeTransport();
  transport.cardSupported = false;
  const secondSegmentStarted = Promise.withResolvers<void>();
  const releaseSecondSegment = Promise.withResolvers<void>();
  const sendText = transport.sendText.bind(transport);
  transport.sendText = async (target, text, clientMsgNo, signal) => {
    if (/^ask-text:[^:]+:1$/.test(clientMsgNo)) {
      secondSegmentStarted.resolve();
      await releaseSecondSegment.promise;
    }
    return await sendText(target, text, clientMsgNo, signal);
  };
  const harness = await createCoreHarness({
    transport,
    prompt: async ({ append, promptContext, text }) => {
      if (text !== "ask the full set") return;
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      const result = await ask.execute({
        questions: [
          {
            id: "large",
            question: "L".repeat(3_500),
            options: [{ label: "yes" }, { label: "no" }],
          },
          { id: "second", question: "What is the follow-up?" },
        ],
      }, new AbortController().signal);
      await append("answer.log", result);
    },
  });
  const target = { channelId: "dm-ask-set-segments", channelType: 1 as const };
  try {
    const setupStore = await openChannelStore(harness.stateDir);
    try {
      setupStore.setChatMode(harness.bot.uid, target, "queue");
    } finally {
      setupStore.close();
    }
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-set-segments-start", ...target, text: "ask the full set" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 2,
    );
    await secondSegmentStarted.promise;
    const questionIds = [...pending.pendingQuestionIds];
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-set-segments-too-early", ...target, text: "2" }),
    );
    const queued = await waitForStatus(
      harness.service,
      target,
      (status) => status.queued === 1 && status.pendingQuestionIds.length === 2,
    );
    expect(queued.queued).toBe(1);

    releaseSecondSegment.resolve();
    await waitForQuestionTextSent(harness.stateDir, questionIds[0]!);
    const store = await openChannelStore(harness.stateDir);
    try {
      const first = store.getQuestion(questionIds[0]!);
      const second = store.getQuestion(questionIds[1]!);
      if (first === null || second === null) throw new Error("question set row disappeared");
      const firstPayload = JSON.parse(first.payload) as { textOutboxIds?: unknown };
      const secondPayload = JSON.parse(second.payload) as { textOutboxIds?: unknown };
      const ids = Array.isArray(firstPayload.textOutboxIds) ? firstPayload.textOutboxIds : [];
      expect(ids.length).toBeGreaterThan(1);
      expect(secondPayload.textOutboxIds).toEqual(ids);
      const sentIds = ids.filter((id): id is string => typeof id === "string");
      expect(sentIds).toHaveLength(ids.length);
      expect(sentIds.every(id => store.getOutbox(id)?.state === "sent")).toBe(true);
      expect(harness.transport.visibleText(target)).toContain("问题 2/2：What is the follow-up?");
    } finally {
      store.close();
    }

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-set-segments-answer", ...target, text: "ship tonight" }),
    );
    await harness.workers.waitForPromptCount(2);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0 && status.queued === 0,
    );
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["ask the full set", "2"]);
    expect(JSON.parse(await readText(join(harness.root, "tmp", "answer.log")))).toMatchObject({
      answers: [
        { id: "large", answer: "ship tonight" },
        { id: "second", answer: "ship tonight" },
      ],
    });
  } finally {
    releaseSecondSegment.resolve();
    await closeCoreHarness(harness);
  }
});
test("an ask reply arriving before text delivery is confirmed stays ordinary input", async () => {
  const sendStarted = Promise.withResolvers<void>();
  const releaseSend = Promise.withResolvers<void>();
  const sentQuestion = Promise.withResolvers<void>();
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      if (text === "need a release decision") {
        const ask = promptContext?.tools?.find(({ name }) => name === "ask");
        if (!ask) throw new Error("ask host tool missing");
        const result = await ask.execute(
          {
            questions: [{
              question: "Which release option?",
              options: [{ label: "hold" }, { label: "ship" }],
            }],
          },
          new AbortController().signal,
        );
        await append("answer.log", result);
        return;
      }
      await append("ordinary.log", text);
    },
  });
  const sendText = harness.transport.sendText.bind(harness.transport);
  harness.transport.sendText = async (target, text, clientMsgNo, signal) => {
    if (text.includes("问题：Which release option?")) {
      sendStarted.resolve();
      await releaseSend.promise;
    }
    const receipt = await sendText(target, text, clientMsgNo, signal);
    if (text.includes("问题：Which release option?")) sentQuestion.resolve();
    return receipt;
  };
  try {
    const target = { channelId: "dm-ask-inflight", channelType: 1 as const };
    const store = await openChannelStore(harness.stateDir);
    try {
      store.setChatMode(harness.bot.uid, target, "queue");
    } finally {
      store.close();
    }
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-inflight-start", ...target, text: "need a release decision" }),
    );
    await harness.workers.waitForPromptCount(1);
    await sendStarted.promise;
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-inflight-ordinary", ...target, text: "2" }),
    );
    const queued = await waitForStatus(
      harness.service,
      target,
      (status) => status.queued === 1 && status.pendingQuestionIds.includes(questionId),
    );
    expect(queued.queued).toBe(1);
    expect(harness.workers.prompts).toHaveLength(1);

    releaseSend.resolve();
    await sentQuestion.promise;
    await waitForQuestionTextSent(harness.stateDir, questionId);
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-inflight-confirmed-answer", ...target, text: "1" }),
    );
    await harness.workers.waitForPromptCount(2);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "need a release decision",
      "2",
    ]);
    expect(JSON.parse(await readText(join(harness.root, "tmp", "answer.log")))).toMatchObject({
      answers: [{ questionId, answer: "1" }],
    });
  } finally {
    releaseSend.resolve();
    await closeCoreHarness(harness);
  }
});
test("an ambiguous ask send is not an answer until its stable outbox retry is confirmed", async () => {
  const retryStarted = Promise.withResolvers<void>();
  const releaseRetry = Promise.withResolvers<void>();
  const retryReturned = Promise.withResolvers<void>();
  let questionAttempts = 0;
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      if (text === "ask through an uncertain send") {
        const ask = promptContext?.tools?.find(({ name }) => name === "ask");
        if (!ask) throw new Error("ask host tool missing");
        const result = await ask.execute(
          { questions: [{ question: "Which uncertain release?" }] },
          new AbortController().signal,
        );
        await append("answer.log", result);
        return;
      }
      await append("ordinary.log", text);
    },
  });
  vi.useFakeTimers();
  const sendText = harness.transport.sendText.bind(harness.transport);
  harness.transport.sendText = async (target, text, clientMsgNo, signal) => {
    if (text.includes("问题：Which uncertain release?")) {
      questionAttempts += 1;
      if (questionAttempts === 1) {
        await sendText(target, text, clientMsgNo, signal);
        throw new Error("fixture lost acknowledgment after remote delivery");
      }
      retryStarted.resolve();
      await releaseRetry.promise;
      const receipt = await sendText(target, text, clientMsgNo, signal);
      retryReturned.resolve();
      return receipt;
    }
    return sendText(target, text, clientMsgNo, signal);
  };
  try {
    const target = { channelId: "dm-ask-unknown", channelType: 1 as const };
    const store = await openChannelStore(harness.stateDir);
    try {
      store.setChatMode(harness.bot.uid, target, "queue");
    } finally {
      store.close();
    }
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-unknown-start", ...target, text: "ask through an uncertain send" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    for (let elapsed = 0; elapsed < 5_000 && questionAttempts < 2; elapsed += 100) {
      vi.advanceTimersByTime(100);
      for (let turn = 0; turn < 8; turn += 1) await Promise.resolve();
    }
    expect(questionAttempts).toBe(2);
    await retryStarted.promise;

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-unknown-ordinary", ...target, text: "2" }),
    );
    const queued = await waitForStatus(
      harness.service,
      target,
      (status) => status.queued === 1 && status.pendingQuestionIds.includes(questionId),
    );
    expect(queued.queued).toBe(1);
    expect(harness.workers.prompts).toHaveLength(1);

    releaseRetry.resolve();
    await retryReturned.promise;
    await waitForQuestionTextSent(harness.stateDir, questionId);
    const questionSends = harness.transport.sent.filter(({ text }) =>
      text.includes("问题：Which uncertain release?"),
    );
    expect(questionSends).toHaveLength(2);
    expect(new Set(questionSends.map(({ clientMsgNo }) => clientMsgNo)).size).toBe(1);
    expect([...harness.transport.remoteTextMessages.values()].filter(({ text }) =>
      text.includes("问题：Which uncertain release?"),
    )).toHaveLength(1);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-unknown-confirmed-answer", ...target, text: "go ahead" }),
    );
    await harness.workers.waitForPromptCount(2);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "ask through an uncertain send",
      "2",
    ]);
  } finally {
    releaseRetry.resolve();
    vi.useRealTimers();
    await closeCoreHarness(harness);
  }
});


test("a permanently failed ask text delivery closes the question and preserves later input", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      if (text === "need a question that fails to send") {
        const ask = promptContext?.tools?.find(({ name }) => name === "ask");
        if (!ask) throw new Error("ask host tool missing");
        try {
          await ask.execute(
            { questions: [{ question: "Question with failed delivery?" }] },
            new AbortController().signal,
          );
          throw new Error("ask unexpectedly succeeded");
        } catch (error) {
          if (error instanceof Error && error.message === "ask unexpectedly succeeded") throw error;
          await append("ask-error.log", error instanceof Error ? error.message : String(error));
        }
        return;
      }
      await append("ordinary.log", text);
    },
  });
  const sendText = harness.transport.sendText.bind(harness.transport);
  harness.transport.sendText = async (target, text, clientMsgNo, signal) => {
    if (text.includes("问题：Question with failed delivery?")) {
      const error = new Error("fixture permanent send rejection") as Error & { permanent?: boolean };
      error.permanent = true;
      throw error;
    }
    return sendText(target, text, clientMsgNo, signal);
  };
  try {
    const target = { channelId: "dm-ask-dead", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-dead-start", ...target, text: "need a question that fails to send" }),
    );
    await harness.workers.waitForPromptCount(1);
    const closed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(closed.pendingQuestionIds).toHaveLength(0);
    expect(await readText(join(harness.root, "tmp", "ask-error.log"))).toContain("could not be confirmed");
    expect(harness.transport.sent.some(({ text }) => text.includes("可能已送达"))).toBe(true);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-dead-later", ...target, text: "2" }),
    );
    await harness.workers.waitForPromptCount(2);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "need a question that fails to send",
      "2",
    ]);
  } finally {
    await closeCoreHarness(harness);
  }
});


test("a free-form reply is returned as the free-form answer instead of starting a task", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      const result = await ask.execute(
        {
          questions: [
            {
              id: "release-window",
              question: text,
              options: [{ label: "now" }, { label: "later" }],
            },
          ],
        },
        new AbortController().signal,
      );
      await append("answer.log", result);
    },
  });
  try {
    const target = { channelId: "dm-ask-free", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-free-start", ...target, text: "when do we ship?" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    await waitForQuestionTextSent(harness.stateDir, questionId);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-free-reply", ...target, text: "先不发布，等周四" }),
    );
    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(JSON.parse(await readText(join(harness.root, "tmp", "answer.log")))).toEqual({
      answers: [{ id: "release-window", questionId, answeredBy: "owner-1", answer: "先不发布，等周四" }],
    });
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["when do we ship?"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an out-of-range option reply leaves the question pending and starts no task", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ promptContext, text }) => {
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      await ask.execute(
        { questions: [{ id: "approval", question: text, options: [{ label: "yes" }, { label: "no" }] }] },
        new AbortController().signal,
      );
    },
  });
  try {
    const target = { channelId: "dm-ask-invalid", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-invalid-start", ...target, text: "approve?" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    await waitForQuestionTextSent(harness.stateDir, questionId);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-invalid-reply", ...target, text: "9" }),
    );
    const rejected = await harness.transport.waitForAttempt(({ text }) => text.includes("答案无效"));
    expect(rejected.text).toContain("直接输入答案");
    const after = await harness.service.status(target);
    expect(after.pendingQuestionIds).toEqual([questionId]);
    expect(after.queued).toBe(0);
    expect(after.state).toBe("running");
    expect(harness.workers.prompts).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a reply in another chat does not answer the pending question", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ promptContext, text }) => {
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      await ask.execute(
        { questions: [{ id: "scope", question: text }] },
        new AbortController().signal,
      );
    },
  });
  try {
    const target = { channelId: "dm-ask-scope", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-scope-start", ...target, text: "which scope?" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);

    const other = { channelId: "dm-ask-other", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-scope-other-reply", ...other, text: "backend only" }),
    );

    expect((await harness.service.status(target)).pendingQuestionIds).toEqual([questionId]);
    const otherStatus = await harness.service.status(other);
    expect(otherStatus.state).toBe("queued");
    expect(otherStatus.queued).toBe(1);
    expect(harness.workers.prompts).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("/cancel invalidates a pending ask and a later reply is ordinary task input", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) {
        throw new Error("ask host tool missing");
      }
      await ask.execute(
        { questions: [{ id: "approval", question: text }] },
        new AbortController().signal,
      );
      await append("answer.log", "answered\n");
    },
  });
  try {
    const target = { channelId: "dm-ask-cancel", channelType: 1 as const };
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-cancel-start", ...target, text: "pending approval" }),
    );
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-cancel-command", ...target, text: "/cancel" }),
    );
    const cancelled = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "cancelled" && status.pendingQuestionIds.length === 0,
    );
    expect(cancelled.pendingQuestionIds).toHaveLength(0);

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "ask-late-reply", ...target, text: "1" }),
    );
    await harness.workers.waitForPromptCount(2);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["pending approval", "1"]);
    expect(await readText(join(harness.root, "tmp", "answer.log"))).toBe("");
    expect(
      harness.transport.sent.some(({ target: sentTarget, text }) =>
        sentTarget.channelId === target.channelId && /取消|cancel/i.test(text),
      ),
    ).toBe(true);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an orphaned legacy text ask is closed with an unknown-status notice instead of consuming input", async () => {
  const harness = await createCoreHarness({
    ask: { timeoutMs: 40 },
    prompt: async ({ append, promptContext, text, waitForAbort }) => {
      if (text.includes("start legacy text ask")) {
        const ask = promptContext?.tools?.find(({ name }) => name === "ask");
        if (!ask) throw new Error("ask host tool missing");
        try {
          await ask.execute({
            questions: [{ id: "legacy-ask", question: "Which choice?", options: [{ label: "yes" }, { label: "no" }] }],
          }, new AbortController().signal);
        } catch {
          await waitForAbort();
          return;
        }
        throw new Error("timed out ask unexpectedly returned an answer");
      }
      await append("ordinary-after-legacy.log", text);
    },
  });
  const target = { channelId: "dm-legacy-text-ask", channelType: 1 as const };
  try {
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "legacy-ask-start", ...target, text: "start legacy text ask" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    await waitForQuestionTextSent(harness.stateDir, questionId);
    const store = await openChannelStore(harness.stateDir);
    try {
      const question = store.getQuestion(questionId);
      if (question === null) throw new Error("legacy question disappeared");
      const payload = JSON.parse(question.payload) as Record<string, unknown>;
      delete payload.textOutboxIds;
      delete payload.textOutboxHash;
      expect(store.updateQuestionPayloads([{ id: questionId, payload: JSON.stringify(payload) }])).toBe(1);
    } finally {
      store.close();
    }
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "interrupted" && status.pendingQuestionIds.includes(questionId),
    );

    const notice = harness.transport.waitForRemoteText((message) =>
      message.target.channelType === target.channelType
      && message.target.channelId === target.channelId
      && message.text.includes("此前问题的文字投递状态无法确认"));
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "legacy-ask-late-reply", ...target, text: "2" }),
    );
    await notice;
    await harness.workers.waitForPromptCount(2);
    const completed = await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(completed.pendingQuestionIds).toHaveLength(0);
    expect(await readText(join(harness.root, "tmp", "ordinary-after-legacy.log"))).toBe("2");
    expect(harness.transport.visibleText(target)).toContain("此前问题的文字投递状态无法确认");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("closing a failed text ask and persisting its stable notice are atomic", async () => {
  const harness = await createCoreHarness({
    prompt: async ({ append, promptContext, text }) => {
      if (!text.includes("hold for notice atomic test")) return;
      const ask = promptContext?.tools?.find(({ name }) => name === "ask");
      if (!ask) throw new Error("ask host tool missing");
      const result = await ask.execute({
        questions: [{ id: "atomic-ask", question: "Continue?", options: [{ label: "yes" }] }],
      }, new AbortController().signal);
      await append("atomic-ask.json", result);
    },
  });
  const target = { channelId: "dm-ask-notice-atomic", channelType: 1 as const };
  let store: ChannelStore | null = null;
  let sabotage: Database | null = null;
  try {
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "atomic-ask-start", ...target, text: "hold for notice atomic test" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    await waitForQuestionTextSent(harness.stateDir, questionId);
    store = await openChannelStore(harness.stateDir);
    const question = store.getQuestion(questionId);
    if (question === null) throw new Error("question disappeared before atomicity test");
    const payload = JSON.parse(question.payload) as { textOutboxIds?: unknown };
    if (!Array.isArray(payload.textOutboxIds) || typeof payload.textOutboxIds[0] !== "string") {
      throw new Error("stable ask outbox identity missing");
    }
    const noticeId = `ask-text-status:${createHash("sha256")
      .update(JSON.stringify([payload.textOutboxIds[0]]))
      .digest("hex")}`;
    sabotage = new Database(join(harness.stateDir, "channel.sqlite"));
    sabotage.exec(
      `CREATE TRIGGER fail_ask_status_notice BEFORE INSERT ON outbox
       WHEN NEW.id = '${noticeId}'
       BEGIN SELECT RAISE(ABORT, 'fixture blocks notice insert'); END`,
    );
    expect(() => store!.failQuestionTextDelivery(harness.bot.uid, target, question.taskId, [questionId], {
      id: noticeId,
      botUid: harness.bot.uid,
      ...target,
      taskId: null,
      kind: "text",
      text: "delivery status",
      path: null,
      fileKind: null,
      clientMsgNo: noticeId,
    })).toThrow();
    expect(store.getQuestion(questionId)?.state).toBe("pending");
    expect(store.getOutbox(noticeId)).toBeNull();
    sabotage.exec("DROP TRIGGER fail_ask_status_notice");
    sabotage.close();
    sabotage = null;

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "atomic-ask-answer", ...target, text: "1" }),
    );
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(JSON.parse(await readText(join(harness.root, "tmp", "atomic-ask.json"))).answers[0].answer).toBe("1");
  } finally {
    sabotage?.close();
    store?.close();
    await closeCoreHarness(harness);
  }
});

test("a terminal ask with persisted text identities but missing outbox rows is reported, not routed", async () => {
  const harness = await createCoreHarness({
    ask: { timeoutMs: 40 },
    prompt: async ({ append, promptContext, text, waitForAbort }) => {
      if (text.includes("start crashed text ask")) {
        const ask = promptContext?.tools?.find(({ name }) => name === "ask");
        if (!ask) throw new Error("ask host tool missing");
        try {
          await ask.execute({
            questions: [{ id: "crashed-ask", question: "Proceed?", options: [{ label: "yes" }, { label: "no" }] }],
          }, new AbortController().signal);
        } catch {
          await waitForAbort();
          return;
        }
        throw new Error("timed out ask unexpectedly returned an answer");
      }
      await append("ordinary-after-crashed-ask.log", text);
    },
  });
  const target = { channelId: "dm-crashed-text-ask", channelType: 1 as const };
  let store: ChannelStore | null = null;
  let sabotage: Database | null = null;
  try {
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "crashed-ask-start", ...target, text: "start crashed text ask" }),
    );
    await harness.workers.waitForPromptCount(1);
    const pending = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );
    const questionId = onlyPendingQuestionId(pending);
    await waitForQuestionTextSent(harness.stateDir, questionId);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "interrupted" && status.pendingQuestionIds.includes(questionId),
    );
    store = await openChannelStore(harness.stateDir);
    const question = store.getQuestion(questionId);
    if (question === null) throw new Error("crashed question disappeared");
    const payload = JSON.parse(question.payload) as { textOutboxIds?: unknown };
    if (!Array.isArray(payload.textOutboxIds) || !payload.textOutboxIds.every((id) => typeof id === "string")) {
      throw new Error("persisted question outbox identity missing");
    }
    sabotage = new Database(join(harness.stateDir, "channel.sqlite"));
    for (const id of payload.textOutboxIds) {
      sabotage.query("DELETE FROM outbox WHERE id = ?").run(id);
    }
    sabotage.close();
    sabotage = null;
    store.close();
    store = null;

    const notice = harness.transport.waitForRemoteText((message) =>
      message.target.channelType === target.channelType
      && message.target.channelId === target.channelId
      && message.text.includes("此前问题的文字投递状态无法确认"));
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "crashed-ask-reply", ...target, text: "2" }),
    );
    await notice;
    await harness.workers.waitForPromptCount(2);
    await waitForStatus(
      harness.service,
      target,
      (status) => status.state === "completed" && status.pendingQuestionIds.length === 0,
    );
    expect(await readText(join(harness.root, "tmp", "ordinary-after-crashed-ask.log"))).toBe("2");
    store = await openChannelStore(harness.stateDir);
    expect(store.getQuestion(questionId)).toMatchObject({
      state: "cancelled",
      closedReason: "cancelled",
      answer: null,
    });
  } finally {
    sabotage?.close();
    store?.close();
    await closeCoreHarness(harness);
  }
});
