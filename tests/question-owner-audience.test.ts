import { expect, test } from "bun:test";
import type { BotCardAction } from "../src/contracts.ts";
import type { TextQuestionRouteSnapshot } from "../src/questions.ts";
import { FakeTransport, inbound } from "./fixtures/core-fakes.ts";
import {
  BOT_UID,
  GROUP_TARGET,
  OWNER_UID,
  TARGET,
  durableQuestionDesk,
  persistQuestionAnswer,
  questionDesk,
  seedQuestion,
  seedTask,
  withStore,
} from "./fixtures/question-desk.ts";
test("text routing and durable CAS reserve explicit owner-audience questions to the persisted owner", async () => {
  await withStore("oco-question-owner-audience", async (store) => {
    const task = seedTask(store, "task-owner-audience");
    seedQuestion(store, "approval-source", task, ["approve", "reject"], {
      audience: "owner",
      allowFreeText: false,
    });
    const { desk } = questionDesk(store);
    const member = inbound({
      ...TARGET,
      messageId: "member-approval-text",
      senderId: "member-2",
      text: "1",
    });
    expect(desk.captureTextRoute(member)).toEqual({ kind: "none" });

    const owner = inbound({
      ...TARGET,
      messageId: "owner-approval-admission",
      senderId: OWNER_UID,
      text: "1",
    });
    const frozenForOwner = desk.captureTextRoute(owner);
    expect(frozenForOwner).toEqual({ kind: "questions", questionIds: ["approval-source"] });
    const raced = desk.prepareTextSnapshot(member, "1", frozenForOwner as Extract<
      TextQuestionRouteSnapshot,
      { kind: "questions" }
    >);
    expect(raced.persist()).toBe(true);
    expect(raced.publishAfterCommit()).toBe("closed");
    expect(store.getQuestion("approval-source")).toMatchObject({ state: "pending", answer: null });

    const ordinary = "workspace-operation-abandon:looks-like-approval";
    seedQuestion(store, ordinary, task, ["approve", "reject"], { allowFreeText: false });
    const memberRoute = desk.captureTextRoute(member);
    expect(memberRoute).toEqual({ kind: "questions", questionIds: [ordinary] });
    expect(persistQuestionAnswer(desk, member, "1", memberRoute as Extract<
      TextQuestionRouteSnapshot,
      { kind: "questions" }
    >)).toBe("answered");
    expect(store.getQuestion(ordinary)).toMatchObject({ state: "answered", answeredBy: "member-2", answer: "1" });
    expect(store.getQuestion("approval-source")).toMatchObject({ state: "pending", answer: null });

    const ownerRoute = desk.captureTextRoute(owner);
    expect(ownerRoute).toEqual({ kind: "questions", questionIds: ["approval-source"] });
    expect(persistQuestionAnswer(desk, owner, "2", ownerRoute as Extract<
      TextQuestionRouteSnapshot,
      { kind: "questions" }
    >)).toBe("answered");
    expect(store.getQuestion("approval-source")).toMatchObject({
      state: "answered",
      answeredBy: OWNER_UID,
      answer: "2",
    });
  });
});

test("members cannot consume owner-only pending or late cards; owner answers and event replays once", async () => {
  await withStore("oco-question-owner-card", async (store, root) => {
    store.ensureBinding({
      botUid: BOT_UID,
      ...GROUP_TARGET,
      sessionId: "group-session",
      sessionFile: null,
      cwd: root,
    });
    const task = seedTask(store, "task-owner-card", GROUP_TARGET);
    seedQuestion(store, "owner-card-source", task, ["approve", "reject"], {
      audience: "owner",
      allowFreeText: false,
    }, GROUP_TARGET);
    seedQuestion(store, "owner-card-late-source", task, ["approve", "reject"], {
      audience: "owner",
      allowFreeText: false,
    }, GROUP_TARGET);
    store.setQuestionCard("owner-card-source", "owner-card-message");
    store.setQuestionCard("owner-card-late-source", "owner-card-late-message");
    const { desk, wakeTaskIds } = durableQuestionDesk(
      store,
      new FakeTransport({ bot: { uid: BOT_UID, name: "Fixture" } }),
      true,
    );
    const click = (eventId: number, operatorUid: string, messageId = "owner-card-message") => ({
      messageId,
      ...GROUP_TARGET,
      actionId: "ask_opt_1",
      operatorUid,
      inputs: {},
      eventId,
    }) as BotCardAction;

    expect(await desk.answerFromCard(click(301, "member-2"))).toBe("ignored");
    expect(store.getQuestion("owner-card-source")).toMatchObject({ state: "pending", answer: null });
    const ownerClick = click(302, OWNER_UID);
    expect(await desk.answerFromCard(ownerClick)).toBe("handled");
    expect(store.getQuestion("owner-card-source")).toMatchObject({
      state: "answered",
      answeredBy: OWNER_UID,
      answer: "1",
    });
    expect(wakeTaskIds).toHaveLength(1);

    expect(await desk.answerFromCard(click(303, "member-2", "owner-card-late-message"))).toBe("ignored");
    expect(store.getQuestion("owner-card-late-source")).toMatchObject({ state: "pending", answer: null });
    expect(store.cancelQuestion("owner-card-late-source", "ended")).toBe(true);
    expect(await desk.answerFromCard(click(304, "member-2", "owner-card-late-message"))).toBe("ignored");
    expect(store.getQuestion("owner-card-late-source")).toMatchObject({
      state: "cancelled",
      closedReason: "ended",
      answer: null,
    });
    const ownerLateClick = click(305, OWNER_UID, "owner-card-late-message");
    expect(await desk.answerFromCard(ownerLateClick)).toBe("handled");
    expect(store.getQuestion("owner-card-late-source")).toMatchObject({
      state: "answered",
      closedReason: "ended",
      answeredBy: OWNER_UID,
      answer: "1",
    });
    expect(wakeTaskIds).toHaveLength(2);
    expect(await desk.answerFromCard(ownerLateClick)).toBe("handled");
    expect(wakeTaskIds).toHaveLength(2);
  });
});

test("a member can answer an ordinary ask whose id and choice shape resemble owner approval", async () => {
  await withStore("oco-question-approval-shaped", async (store, root) => {
    store.ensureBinding({
      botUid: BOT_UID,
      ...GROUP_TARGET,
      sessionId: "group-session",
      sessionFile: null,
      cwd: root,
    });
    const task = seedTask(store, "task-approval-shaped", GROUP_TARGET);
    const id = "workspace-operation-abandon:looks-like-owner-approval";
    seedQuestion(store, id, task, ["approve", "reject"], { allowFreeText: false }, GROUP_TARGET);
    store.setQuestionCard(id, "approval-shaped-card");
    const { desk } = durableQuestionDesk(
      store,
      new FakeTransport({ bot: { uid: BOT_UID, name: "Fixture" } }),
      true,
    );
    expect(await desk.answerFromCard({
      messageId: "approval-shaped-card",
      ...GROUP_TARGET,
      actionId: "ask_opt_1",
      operatorUid: "member-2",
      inputs: {},
    })).toBe("handled");
    expect(store.getQuestion(id)).toMatchObject({ state: "answered", answeredBy: "member-2", answer: "1" });
  });
});
test("a prior text receipt does not make an undisplayed recovery sibling routable", async () => {
  await withStore("oco-question-recovery-visible-sibling", async (store) => {
    const task = seedTask(store, "task-visible-sibling");
    seedQuestion(store, "shown-before-restart", task);
    seedQuestion(store, "not-shown-before-restart", task);
    const first = store.getQuestion("shown-before-restart");
    const second = store.getQuestion("not-shown-before-restart");
    if (first === null || second === null) throw new Error("recovery question row missing");
    const firstPayload = JSON.parse(first.payload) as Record<string, unknown>;
    const secondPayload = JSON.parse(second.payload) as Record<string, unknown>;
    firstPayload.askGroup = "legacy-recovered-set";
    secondPayload.askGroup = "legacy-recovered-set";
    delete secondPayload.textOutboxIds;
    delete secondPayload.textOutboxHash;
    expect(store.updateQuestionPayloads([
      { id: first.id, payload: JSON.stringify(firstPayload) },
      { id: second.id, payload: JSON.stringify(secondPayload) },
    ])).toBe(2);
    const { desk } = questionDesk(store);
    expect(desk.captureTextRoute(inbound({
      ...TARGET,
      messageId: "owner-answers-visible-sibling",
      senderId: OWNER_UID,
      text: "answer",
    }))).toEqual({ kind: "questions", questionIds: ["shown-before-restart"] });
  });
});
