import { expect, test, vi } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import {
  closeCoreHarness,
  createCoreHarness,
  FakeLoopReadPort,
  inbound,
  waitForStatus,
} from "./fixtures/core-fakes.ts";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { LoopController } from "../src/loop/controller.ts";
import type { InboundMessage } from "../src/contracts.ts";
import { openChannelStore } from "../src/store/index.ts";
import type { ChannelStore } from "../src/store/index.ts";
import type { LoopBinding, LoopInput, LoopTask, LoopWorkspace } from "../src/loop/types.ts";

const GROUP_ID = "group-allowed";
const WORKSPACE: LoopWorkspace = {
  workspaceId: "loop-workspace-1",
  name: "Product Tasks",
  slug: "product-tasks",
};

function task(taskId: string, title: string, updatedAt = "2026-11-04T00:00:00Z"): LoopTask {
  return {
    taskId,
    title,
    description: "fixture task description",
    status: "open",
    priority: "normal",
    assigneeType: "member",
    assigneeId: "fleet-owner-1",
    assigneeOctoUid: "owner-1",
    projectId: null,
    parentTaskId: null,
    startDate: null,
    dueDate: null,
    createdAt: "2026-11-03T00:00:00Z",
    updatedAt,
  };
}

function groupMessage(botUid: string, messageId: string, text: string): InboundMessage {
  return inbound({
    channelType: 2,
    channelId: GROUP_ID,
    messageId,
    text,
    mentionedUserIds: [botUid],
  });
}

function bindMessage(botUid: string, messageId: string, selector = WORKSPACE.workspaceId): InboundMessage {
  return groupMessage(botUid, messageId, `/bind loop ${selector}`);
}

function loopFixture(tasks: LoopTask[] = []): FakeLoopReadPort {
  const loop = new FakeLoopReadPort();
  loop.workspaces.set(WORKSPACE.workspaceId, WORKSPACE);
  loop.tasks.set(WORKSPACE.workspaceId, tasks);
  return loop;
}
function persistedLoopInput(
  database: Database,
  store: ChannelStore,
  botUid: string,
  taskId: string,
): LoopInput | undefined {
  const row = database.query(
    `SELECT id FROM loop_inputs
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?
     ORDER BY sequence DESC LIMIT 1`,
  ).get(botUid, GROUP_ID, WORKSPACE.workspaceId, taskId) as { id: string } | null;
  return row === null ? undefined : store.getLoopInput(row.id) ?? undefined;
}

async function waitUntil(predicate: () => boolean, description: string, timeoutMs = 3_000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    if (predicate()) return;
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
  throw new Error(`timed out waiting for ${description}`);
}

async function waitForSignal<T>(
  signal: Promise<T>,
  description: string,
  timeoutMs = 3_000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const timedOut = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`timed out waiting for ${description}`)), timeoutMs);
    });
    return await Promise.race([signal, timedOut]);
  } finally {
    clearTimeout(timer);
  }
}

test("Loop route fault notifications carry the binding that authorized the input", async () => {
  const root = await mkdtemp(join(tmpdir(), "loop-route-fault-binding-"));
  const botUid = "loop-route-fault-bot";
  const groupId = "loop-route-fault-group";
  const loop = loopFixture([]);
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  const notices: LoopBinding[] = [];
  const notice = Promise.withResolvers<LoopBinding>();
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid,
      validateTarget: async () => { throw new Error("linked thread unavailable"); },
      deliver: async () => "accepted",
      isStopping: () => false,
      notifyFault: async binding => {
        notices.push(binding);
        notice.resolve(binding);
      },
      notifyScanFault: async () => {},
    });
    await controller.recover();
    await controller.bind(groupId, WORKSPACE.workspaceId);
    loop.tasks.set(WORKSPACE.workspaceId, [task("route-fault-task", "Snapshot B")]);
    const { binding } = await controller.bind(groupId, WORKSPACE.workspaceId);
    await waitForSignal(notice.promise, "Loop route fault notice");

    expect(notices).toEqual([binding]);
    expect(notices[0]).toMatchObject({
      botUid,
      groupId,
      workspaceId: WORKSPACE.workspaceId,
      version: binding.version,
    });
  } finally {
    await controller?.stop();
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("an old periodic poll cannot overwrite a newer same-workspace bind snapshot", async () => {
  const root = await mkdtemp(join(tmpdir(), "loop-poll-bind-race-"));
  const loop = loopFixture([task("loop-race-task", "Snapshot A")]);
  const pollEntered = Promise.withResolvers<void>();
  const releasePoll = Promise.withResolvers<void>();
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  let raw: Database | undefined;
  try {
    store = await openChannelStore(root);
    store.setOwnerId("loop-race-bot", "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid: "loop-race-bot",
      validateTarget: async () => {},
      deliver: async (_input, _binding, _target, _text, guard, _beforeSteer, beforeAccept) =>
        guard() && beforeAccept() ? "accepted" : "not-accepted",
      isStopping: () => false,
      notifyFault: async () => {},
      notifyScanFault: async () => {},
    });
    await controller.recover();
    await controller.bind(GROUP_ID, WORKSPACE.workspaceId);

    let holdPoll = true;
    loop.afterListTasksSnapshot = async (workspaceId, snapshot) => {
      if (!holdPoll || workspaceId !== WORKSPACE.workspaceId) return;
      holdPoll = false;
      expect(snapshot[0]?.title).toBe("Snapshot A");
      pollEntered.resolve();
      await releasePoll.promise;
    };
    controller.start();
    await waitForSignal(pollEntered.promise, "periodic Loop snapshot poll");

    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-race-task", "Snapshot B")]);
    const sameWorkspaceBind = controller.bind(GROUP_ID, WORKSPACE.workspaceId);
    await new Promise<void>((resolve) => setImmediate(resolve));
    releasePoll.resolve();
    await sameWorkspaceBind;
    await new Promise<void>((resolve) => setImmediate(resolve));
    await controller.stop();

    raw = new Database(store!.path, { readonly: true });
    const updates = raw.query(
      "SELECT tasks_json, previous_json FROM loop_inputs WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND kind = 'updated'",
    ).all("loop-race-bot", GROUP_ID, WORKSPACE.workspaceId) as Array<{
      tasks_json: string;
      previous_json: string;
    }>;
    expect(updates).toHaveLength(1);
    expect(JSON.parse(updates[0]!.tasks_json)[0].title).toBe("Snapshot B");
    expect(JSON.parse(updates[0]!.previous_json).title).toBe("Snapshot A");

    const snapshot = raw.query(
      "SELECT task_json FROM loop_task_snapshots WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?",
    ).get("loop-race-bot", GROUP_ID, WORKSPACE.workspaceId, "loop-race-task") as { task_json: string } | null;
    expect(JSON.parse(snapshot!.task_json).title).toBe("Snapshot B");
  } finally {
    releasePoll.resolve();
    await controller?.stop();
    raw?.close();
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});


test("Loop summaries bound long descriptions without losing task IDs or full stored snapshots", async () => {
  const longDescription = "Full Loop task detail. ".repeat(2_000);
  const detailed = {
    ...task("loop-task-long", "Long-description task"),
    description: longDescription,
    status: "in-progress",
    priority: "high",
    assigneeType: "member",
    assigneeId: "owner-42",
    projectId: "project-7",
    parentTaskId: "parent-3",
    startDate: "2026-11-01",
    dueDate: "2026-11-30",
  };
  const inputTasks = [detailed, task("loop-task-two", "Second task"), task("loop-task-three", "Third task")];
  const loop = loopFixture(inputTasks);
  const harness = await createCoreHarness({ loop });
  let raw: Database | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "summary-boundary-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "Loop summary baseline prompt");
    await waitForStatus(
      harness.service,
      { channelType: 2, channelId: GROUP_ID },
      (status) => status.state === "completed" && status.queued === 0,
    );

    const text = harness.workers.prompts[0]?.text ?? "";
    const jsonStart = text.indexOf("```json\n") + "```json\n".length;
    const jsonEnd = text.lastIndexOf("\n```");
    const rendered = JSON.parse(text.slice(jsonStart, jsonEnd)) as {
      tasks: Array<{
        task_id: string;
        current: {
          title_preview: string;
          description_preview: string;
          title_truncated: boolean;
          description_truncated: boolean;
          detail_lookup: string | null;
          status: string;
          priority: string;
          assignee_type: string | null;
          assignee_id: string | null;
          project_id: string | null;
          parent_task_id: string | null;
          start_date: string | null;
          due_date: string | null;
          created_at: string;
          updated_at: string;
        };
      }>;
      baseline_batch: { task_ids: string[]; task_count: number; coverage: string };
    };
    const summary = rendered.tasks.find((entry) => entry.task_id === detailed.taskId)?.current;
    expect(rendered.tasks.map((entry) => entry.task_id)).toEqual(inputTasks.map((entry) => entry.taskId));
    expect(rendered.baseline_batch.task_ids).toEqual(inputTasks.map((entry) => entry.taskId));
    expect(rendered.baseline_batch.task_count).toBe(inputTasks.length);
    expect(summary?.description_truncated).toBe(true);
    expect(summary).toMatchObject({
      status: detailed.status,
      priority: detailed.priority,
      assignee_type: detailed.assigneeType,
      assignee_id: detailed.assigneeId,
      project_id: detailed.projectId,
      parent_task_id: detailed.parentTaskId,
      start_date: detailed.startDate,
      due_date: detailed.dueDate,
      created_at: detailed.createdAt,
      updated_at: detailed.updatedAt,
    });
    expect(text).not.toContain(longDescription);

    raw = new Database(join(harness.stateDir, "channel.sqlite"), { readonly: true });
    const row = raw.query(
      "SELECT task_json FROM loop_task_snapshots WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?",
    ).get(harness.bot.uid, GROUP_ID, WORKSPACE.workspaceId, detailed.taskId) as { task_json: string } | null;
    expect(row).not.toBeNull();
    expect(JSON.parse(row!.task_json)).toEqual(detailed);
    raw?.close();
    raw = undefined;
    const updated = { ...detailed, description: "Compact changed detail", updatedAt: "2026-11-05T00:00:00Z" };
    loop.tasks.set(WORKSPACE.workspaceId, [updated, ...inputTasks.slice(1)]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "summary-boundary-update"));
    await waitUntil(() => harness.workers.prompts.length >= 2, "Loop summary update prompt");

    const updateText = harness.workers.prompts[1]?.text ?? "";
    const updateStart = updateText.indexOf("```json\n") + "```json\n".length;
    const updateEnd = updateText.lastIndexOf("\n```");
    const update = JSON.parse(updateText.slice(updateStart, updateEnd)) as {
      tasks: Array<{
        current: { description_preview: string; description_truncated: boolean };
        previous: { description_preview: string; description_truncated: boolean } | null;
      }>;
    };
    expect(update.tasks).toHaveLength(1);
    expect(update.tasks[0]?.current).toMatchObject({
      description_preview: "Compact changed detail",
      description_truncated: false,
    });
    expect(update.tasks[0]?.previous?.description_preview.length).toBeLessThanOrEqual(601);
    expect(update.tasks[0]?.previous?.description_truncated).toBe(true);
    expect(updateText).not.toContain(longDescription);

    raw = new Database(join(harness.stateDir, "channel.sqlite"), { readonly: true });
    const previousRow = raw.query(
      "SELECT previous_json FROM loop_inputs WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND kind = 'updated' AND task_id = ?",
    ).get(harness.bot.uid, GROUP_ID, WORKSPACE.workspaceId, detailed.taskId) as { previous_json: string } | null;
    expect(previousRow).not.toBeNull();
    expect(JSON.parse(previousRow!.previous_json).description).toBe(longDescription);
  } finally {
    raw?.close();
    await closeCoreHarness(harness);
  }
});

test("new unassociated tasks reach the main group while linked updates go only to their child", async () => {
  const loop = loopFixture([task("loop-task-1", "Initial task")]);
  const harness = await createCoreHarness({ loop });
  let store: ChannelStore | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "route-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "initial child-route prompt");
    const thread = await harness.transport.createThread(GROUP_ID, "Task one");
    store = await openChannelStore(harness.stateDir);
    const key = {
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      workspaceId: WORKSPACE.workspaceId,
      taskId: "loop-task-1",
    };
    store.bindLoopTask(key, thread.channelId);

    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-1", "Updated task")]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "route-update"));
    await waitUntil(() => harness.workers.prompts.length >= 2, "child-route update prompt");
    const child = await waitForStatus(
      harness.service,
      { channelType: 5, channelId: thread.channelId },
      (status) => status.state === "completed",
    );

    expect(child.sessionId).not.toBeNull();
    expect(harness.workers.prompts[1]?.text).toContain("Updated task");
    expect(harness.workers.prompts).toHaveLength(2);

    loop.tasks.set(WORKSPACE.workspaceId, [
      task("loop-task-1", "Updated task"),
      task("loop-task-2", "New unassociated task"),
    ]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "route-new-task"));
    await waitUntil(() => harness.workers.prompts.length >= 3, "new unassociated task prompt");
    expect(harness.workers.prompts[2]?.text).toContain("New unassociated task");
    expect((await harness.service.status({ channelType: 2, channelId: GROUP_ID })).sessionId)
      .not.toBe(child.sessionId);
    expect(harness.workers.prompts).toHaveLength(3);
  } finally {
    store?.close();
    await closeCoreHarness(harness);
  }
});

test("a busy Loop destination queues its stable system input instead of steering the active task", async () => {
  const loop = loopFixture([task("loop-task-busy-baseline", "Initial busy work")]);
  const promptStarted = Promise.withResolvers<void>();
  const harness = await createCoreHarness({
    loop,
    prompt: async (context) => {
      promptStarted.resolve();
      await context.waitForAbort();
    },
  });
  let store: ChannelStore | undefined;
  let inputDatabase: Database | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "busy-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "busy Loop worker prompt");
    await waitForSignal(promptStarted.promise, "busy Loop worker started");

    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-busy", "Queued behind active work")]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "busy-new-task"));
    store = await openChannelStore(harness.stateDir);
    inputDatabase = new Database(store.path, { readonly: true });
    let input: LoopInput | undefined;
    await waitUntil(() => {
      input = persistedLoopInput(inputDatabase!, store!, harness.bot.uid, "loop-task-busy");
      return input?.state === "delivered"
        && store!.getTaskByMessageId(
          harness.bot.uid,
          { channelType: 2, channelId: GROUP_ID },
          `loop:${input.id}`,
        ) !== null;
    }, "Loop input to be durably queued behind active work");

    const status = await harness.service.status({ channelType: 2, channelId: GROUP_ID });
    expect(status.queued).toBe(1);
    expect(store.getTaskByMessageId(
      harness.bot.uid,
      { channelType: 2, channelId: GROUP_ID },
      `loop:${input!.id}`,
    )?.state).toBe("queued");
    expect(harness.workers.prompts).toHaveLength(1);
  } finally {
    inputDatabase?.close();
    store?.close();
    await closeCoreHarness(harness);
  }
});

test("Loop input queues independently while a human steering delivery is in flight", async () => {
  vi.useFakeTimers();
  const loop = loopFixture([task("loop-task-cancel-baseline", "Initial cancel work")]);
  const promptStarted = Promise.withResolvers<void>();
  const steerEntered = Promise.withResolvers<void>();
  const releaseSteer = Promise.withResolvers<void>();
  const loopSteerAttempts: string[] = [];
  const harness = await createCoreHarness({
    loop,
    prompt: async (context) => {
      promptStarted.resolve();
      await context.waitForAbort();
    },
  });
  let store: ChannelStore | undefined;
  let inputDatabase: Database | undefined;
  let ordinarySteer: Promise<void> | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "cancel-loop-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "active Loop worker prompt");
    await waitForSignal(promptStarted.promise, "active Loop worker started");
    harness.workers.beforeSteer = async (text) => {
      if (text === "Ordinary steer before Loop update") {
        steerEntered.resolve();
        await releaseSteer.promise;
      } else {
        loopSteerAttempts.push(text);
      }
    };
    ordinarySteer = harness.service.submitInbound(
      groupMessage(harness.bot.uid, "cancel-blocking-steer", "Ordinary steer before Loop update"),
    );
    await waitForSignal(steerEntered.promise, "ordinary steering delivery entered");

    store = await openChannelStore(harness.stateDir);
    inputDatabase = new Database(store.path, { readonly: true });
    const taskListCallsBeforePoll = loop.taskListCalls.length;
    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-cancelled", "Queued Loop update")]);
    vi.advanceTimersByTime(60_000);

    let loopInput: LoopInput | undefined;
    await waitUntil(() => {
      loopInput = persistedLoopInput(inputDatabase!, store!, harness.bot.uid, "loop-task-cancelled");
      return loop.taskListCalls.length > taskListCallsBeforePoll
        && loopInput?.state === "delivered"
        && store!.getTaskByMessageId(
          harness.bot.uid,
          { channelType: 2, channelId: GROUP_ID },
          `loop:${loopInput.id}`,
        ) !== null;
    }, "Loop input acceptance without waiting for the human steer");
    expect(store.getTaskByMessageId(
      harness.bot.uid,
      { channelType: 2, channelId: GROUP_ID },
      `loop:${loopInput!.id}`,
    )?.state).toBe("queued");
    expect(loopSteerAttempts).toEqual([]);
  } finally {
    releaseSteer.resolve();
    await Promise.allSettled(ordinarySteer === undefined ? [] : [ordinarySteer]);
    vi.useRealTimers();
    inputDatabase?.close();
    store?.close();
    await closeCoreHarness(harness);
  }
});


test("task-aware child dispatch never falls back to a second task after an uncertain steer", async () => {
  const loop = loopFixture([task("loop-task-dispatch", "Dispatch source")]);
  const childStarted = Promise.withResolvers<void>();
  const childEffect = Promise.withResolvers<string>();
  const steerEntered = Promise.withResolvers<void>();
  const releaseSteer = Promise.withResolvers<void>();
  const dispatchResult = Promise.withResolvers<{ ok: boolean; response?: string }>();
  let dispatchShortId = "";
  const harness = await createCoreHarness({
    loop,
    prompt: async (context) => {
      if (context.text === "child hold") {
        childStarted.resolve();
        const appended = await context.waitForAppend();
        childEffect.resolve(appended.text);
        return;
      }
      if (context.text !== "dispatch-control") return;
      try {
        const management = context.promptContext?.tools?.find((tool) => tool.name === "octo_management");
        if (!management) throw new Error("management tool missing");
        const response = await management.execute({
          action: "thread-dispatch",
          short_id: dispatchShortId,
          task_id: "loop-task-dispatch",
          text: "dispatch body with an uncertain acknowledgement",
        }, new AbortController().signal);
        dispatchResult.resolve({ ok: true, response });
      } catch {
        dispatchResult.resolve({ ok: false });
      }
    },
  });
  let store: ChannelStore | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "dispatch-source-bind"));
    await waitForStatus(
      harness.service,
      { channelType: 2, channelId: GROUP_ID },
      (status) => status.state === "completed" && status.queued === 0,
    );
    const thread = await harness.transport.createThread(GROUP_ID, "Task dispatch child");
    dispatchShortId = thread.shortId;
    harness.transport.setThreads(GROUP_ID, [thread]);
    store = await openChannelStore(harness.stateDir);
    store.bindLoopTask({
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      workspaceId: WORKSPACE.workspaceId,
      taskId: "loop-task-dispatch",
    }, thread.channelId);

    await harness.service.submitInbound(inbound({
      channelType: 5,
      channelId: thread.channelId,
      messageId: "dispatch-child-session",
      text: `/new ${harness.root}`,
      mentionedUserIds: [harness.bot.uid],
    }));
    await harness.service.submitInbound(inbound({
      channelType: 5,
      channelId: thread.channelId,
      messageId: "dispatch-child-hold",
      text: "child hold",
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitUntil(() => harness.workers.prompts.length >= 2, "child-session prompts");
    await waitForSignal(childStarted.promise, "child task start");
    harness.workers.beforeSteer = async (text) => {
      if (!text.includes("dispatch body with an uncertain acknowledgement")) return;
      steerEntered.resolve();
      await releaseSteer.promise;
      throw new Error("simulated lost steer acknowledgement");
    };

    await harness.service.submitInbound(groupMessage(harness.bot.uid, "dispatch-control-task", "dispatch-control"));
    await waitUntil(() => harness.workers.prompts.length >= 3, "dispatch-control worker prompt");
    await waitForSignal(steerEntered.promise, "uncertain Loop steer gate entered");
    expect(await waitForSignal(childEffect.promise, "child dispatch append")).toContain(
      "dispatch body with an uncertain acknowledgement",
    );
    releaseSteer.resolve();
    const result = await waitForSignal(dispatchResult.promise, "dispatch-control result");
    await waitForStatus(
      harness.service,
      { channelType: 5, channelId: thread.channelId },
      (status) => status.state === "completed" && status.queued === 0,
    );

    expect(result.ok).toBe(false);
    expect(harness.workers.prompts).toHaveLength(3);
  } finally {
    releaseSteer.resolve();
    await closeCoreHarness(harness);
    store?.close();
  }
});

test("automatic Loop thread dispatch queues behind child work instead of steering a human turn", async () => {
  const loop = loopFixture([task("loop-task-auto-dispatch", "Loop dispatch source task")]);
  const childStarted = Promise.withResolvers<void>();
  const sourceStarted = Promise.withResolvers<void>();
  const allowDispatch = Promise.withResolvers<void>();
  const dispatchResult = Promise.withResolvers<{ ok: boolean; response?: string }>();
  const steeringTexts: string[] = [];
  let shortId = "";
  const harness = await createCoreHarness({
    loop,
    prompt: async (context) => {
      if (context.text === "child hold for automatic dispatch") {
        childStarted.resolve();
        await context.waitForAbort();
        return;
      }
      if (!context.text.includes("Loop dispatch source task")) return;
      sourceStarted.resolve();
      await allowDispatch.promise;
      try {
        const management = context.promptContext?.tools?.find((tool) => tool.name === "octo_management");
        if (!management) throw new Error("management tool missing");
        const response = await management.execute({
          action: "thread-dispatch",
          short_id: shortId,
          task_id: "loop-task-auto-dispatch",
          text: "Loop-origin dispatch must queue",
        }, new AbortController().signal);
        dispatchResult.resolve({ ok: true, response });
      } catch {
        dispatchResult.resolve({ ok: false });
      }
    },
  });
  let store: ChannelStore | undefined;
  try {
    const thread = await harness.transport.createThread(GROUP_ID, "Automatic dispatch destination");
    shortId = thread.shortId;
    harness.transport.setThreads(GROUP_ID, [thread]);
    await harness.service.submitInbound(inbound({
      channelType: 5,
      channelId: thread.channelId,
      messageId: "auto-dispatch-child-session",
      text: `/new ${harness.root}`,
      mentionedUserIds: [harness.bot.uid],
    }));
    await harness.service.submitInbound(inbound({
      channelType: 5,
      channelId: thread.channelId,
      messageId: "auto-dispatch-child-hold",
      text: "child hold for automatic dispatch",
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitUntil(() => harness.workers.prompts.length >= 1, "automatic dispatch child prompt");
    await waitForSignal(childStarted.promise, "automatic dispatch child worker start");

    harness.workers.beforeSteer = async (text) => { steeringTexts.push(text); };
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "auto-dispatch-loop-bind"));
    await waitUntil(() => harness.workers.prompts.some((prompt) =>
      prompt.text.includes("Loop dispatch source task")), "Loop dispatch source prompt");
    await waitForSignal(sourceStarted.promise, "Loop dispatch source worker start");
    store = await openChannelStore(harness.stateDir);
    store.bindLoopTask({
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      workspaceId: WORKSPACE.workspaceId,
      taskId: "loop-task-auto-dispatch",
    }, thread.channelId);
    allowDispatch.resolve();

    const result = await waitForSignal(dispatchResult.promise, "automatic Loop thread dispatch result");
    const childStatus = await waitForStatus(
      harness.service,
      { channelType: 5, channelId: thread.channelId },
      (status) => status.queued === 1,
    );
    expect(result.ok).toBe(true);
    expect(JSON.parse(result.response ?? "{}").delivery).toBe("queued");
    expect(childStatus.queued).toBe(1);
    expect(steeringTexts).toEqual([]);
    expect(harness.workers.prompts).toHaveLength(2);
  } finally {
    allowDispatch.resolve();
    await closeCoreHarness(harness);
    store?.close();
  }
});

test("Loop input queues behind a pending ask without answering or steering it", async () => {
  const loop = loopFixture([task("loop-task-ask", "Baseline task")]);
  const askStarted = Promise.withResolvers<void>();
  let promptCount = 0;
  const harness = await createCoreHarness({
    loop,
    prompt: async (context) => {
      promptCount += 1;
      if (promptCount !== 1) return;
      const ask = context.promptContext?.tools?.find((tool) => tool.name === "ask");
      if (!ask) throw new Error("ask tool unavailable in fixture prompt");
      askStarted.resolve();
      await ask.execute({ questions: [{ id: "pending-loop-question", question: "Which option?" }] }, new AbortController().signal);
    },
  });
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "ask-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "Loop ask worker prompt");
    await waitForSignal(askStarted.promise, "Loop ask tool start");
    const waiting = await waitForStatus(
      harness.service,
      { channelType: 2, channelId: GROUP_ID },
      (status) => status.pendingQuestionIds.length === 1,
    );

    loop.tasks.set(WORKSPACE.workspaceId, [
      task("loop-task-ask", "Baseline task"),
      task("loop-task-new-during-ask", "Independent queued Loop input"),
    ]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "ask-new-loop-task"));
    const after = await waitForStatus(
      harness.service,
      { channelType: 2, channelId: GROUP_ID },
      (status) => status.queued === 1 && status.pendingQuestionIds.length === 1,
    );

    expect(waiting.pendingQuestionIds).toHaveLength(1);
    expect(after.pendingQuestionIds).toEqual(waiting.pendingQuestionIds);
    expect(after.queued).toBe(1);
    expect(harness.workers.prompts).toHaveLength(1);

    await harness.service.submitInbound(groupMessage(harness.bot.uid, "ask-answer", "Owner's answer"));
    await waitUntil(() => harness.workers.prompts.length >= 2, "Loop task after answer");
    await waitForStatus(
      harness.service,
      { channelType: 2, channelId: GROUP_ID },
      (status) => status.state === "completed" && status.queued === 0,
    );
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a binding replaced during selector reads rejects the stale read result", async () => {
  const loop = loopFixture([task("loop-task-replace-baseline", "Original workspace work")]);
  const second: LoopWorkspace = {
    workspaceId: "loop-workspace-2",
    name: "Replacement Tasks",
    slug: "replacement-tasks",
  };
  loop.workspaces.set(second.workspaceId, second);
  loop.tasks.set(second.workspaceId, []);
  const harness = await createCoreHarness({ loop });
  let store: ChannelStore | undefined;
  const releaseRead = Promise.withResolvers<void>();
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "replace-bind-first"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "initial replacement-binding prompt");

    const readEntered = Promise.withResolvers<void>();
    loop.beforeListTasks = async (workspaceId) => {
      if (workspaceId === WORKSPACE.workspaceId) {
        readEntered.resolve();
        await releaseRead.promise;
      }
    };
    const staleBind = harness.service.submitInbound(bindMessage(harness.bot.uid, "replace-stale", WORKSPACE.workspaceId));
    await waitForSignal(readEntered.promise, "stale selector read");
    loop.beforeListTasks = undefined;
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "replace-current", second.workspaceId));
    releaseRead.resolve();
    await staleBind;
    store = await openChannelStore(harness.stateDir);

    expect(store.getLoopBinding(harness.bot.uid, GROUP_ID)?.workspaceId).toBe(second.workspaceId);
  } finally {
    releaseRead.resolve();
    await closeCoreHarness(harness);
    store?.close();
  }
});

test("restart preserves delivered Loop provenance without replay and observes later business changes", async () => {
  const loop = loopFixture([task("loop-task-restart", "Before restart")]);
  const first = await createCoreHarness({ loop });
  await first.service.submitInbound(bindMessage(first.bot.uid, "restart-bind"));
  await waitForStatus(
    first.service,
    { channelType: 2, channelId: GROUP_ID },
    (status) => status.state === "completed" && status.queued === 0,
  );
  loop.tasks.set(WORKSPACE.workspaceId, [
    task("loop-task-restart", "Before restart"),
    task("loop-task-created-before-restart", "New Loop task before restart"),
  ]);
  await first.service.submitInbound(bindMessage(first.bot.uid, "restart-new-loop-task"));
  await waitUntil(() => first.workers.prompts.length >= 2, "new Loop task before restart");
  await waitForStatus(
    first.service,
    { channelType: 2, channelId: GROUP_ID },
    (status) => status.state === "completed" && status.queued === 0,
  );
  const root = first.root;
  const botUid = first.bot.uid;
  await closeCoreHarness(first, { remove: false });

  const second = await createCoreHarness({ root, loop });
  let store: ChannelStore | undefined;
  let inputDatabase: Database | undefined;
  try {
    expect(second.workers.prompts).toEqual([]);
    loop.tasks.set(WORKSPACE.workspaceId, [
      task("loop-task-restart", "Before restart", "2026-11-05T00:00:00Z"),
      task("loop-task-created-before-restart", "New Loop task before restart", "2026-11-05T00:00:00Z"),
    ]);
    await second.service.submitInbound(bindMessage(botUid, "restart-timestamp-only"));
    store = await openChannelStore(second.stateDir);
    inputDatabase = new Database(store.path, { readonly: true });
    expect(second.workers.prompts).toEqual([]);
    const deliveredInput = persistedLoopInput(inputDatabase, store, botUid, "loop-task-created-before-restart");
    expect(deliveredInput?.state).toBe("delivered");
    expect(store.getTaskByMessageId(
      botUid,
      { channelType: 2, channelId: GROUP_ID },
      `loop:${deliveredInput!.id}`,
    )).toMatchObject({
      messageId: `loop:${deliveredInput!.id}`,
      state: "completed",
    });

    loop.tasks.set(WORKSPACE.workspaceId, [
      task("loop-task-restart", "After restart"),
      task("loop-task-created-before-restart", "New Loop task before restart"),
    ]);
    await second.service.submitInbound(bindMessage(botUid, "restart-business-change"));
    await waitUntil(() => second.workers.prompts.length >= 1, "post-restart business-change prompt");
    expect(second.workers.prompts[0]?.text).toContain("After restart");
  } finally {
    inputDatabase?.close();
    store?.close();
    await closeCoreHarness(second);
  }
});

test("stop aborts a Loop selector read before the shared store is closed", async () => {
  const loop = loopFixture();
  const harness = await createCoreHarness({ loop });
  try {
    const entered = Promise.withResolvers<void>();
    loop.beforeListTasks = async (_workspaceId, signal) => {
      entered.resolve();
      const aborted = Promise.withResolvers<void>();
      if (signal?.aborted) aborted.resolve();
      else signal?.addEventListener("abort", () => aborted.resolve(), { once: true });
      await aborted.promise;
    };
    const inboundOperation = harness.service.submitInbound(bindMessage(harness.bot.uid, "stop-loop-read"));
    await entered.promise;
    await harness.service.stop();
    await inboundOperation.catch(() => {});
    expect(loop.taskListCalls).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("service shutdown stops the active worker while a Loop task is independently queued", async () => {
  vi.useFakeTimers();
  const loop = loopFixture([task("loop-task-stop-baseline", "Baseline before shutdown")]);
  const promptStarted = Promise.withResolvers<void>();
  const steerEntered = Promise.withResolvers<void>();
  const releaseSteer = Promise.withResolvers<void>();
  const workerStopStarted = Promise.withResolvers<void>();
  const harness = await createCoreHarness({
    loop,
    prompt: async (context) => {
      promptStarted.resolve();
      await context.waitForAppend();
      await context.waitForAbort();
    },
  });
  let store: ChannelStore | undefined;
  let inputDatabase: Database | undefined;
  let ordinarySteer: Promise<void> | undefined;
  let shutdown: Promise<void> | undefined;
  try {
    harness.workers.stopHandler = () => workerStopStarted.resolve();
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "stop-steer-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "shutdown-test worker prompt");
    await waitForSignal(promptStarted.promise, "shutdown-test worker start");

    harness.workers.beforeSteer = async (text) => {
      if (text !== "Ordinary steer holds the serial lane") return;
      steerEntered.resolve();
      await releaseSteer.promise;
    };
    ordinarySteer = harness.service.submitInbound(
      groupMessage(harness.bot.uid, "stop-steer-blocker", "Ordinary steer holds the serial lane"),
    );
    await waitForSignal(steerEntered.promise, "shutdown-test steer gate entered");

    store = await openChannelStore(harness.stateDir);
    inputDatabase = new Database(store.path, { readonly: true });
    const taskListCallsBeforePoll = loop.taskListCalls.length;
    loop.tasks.set(WORKSPACE.workspaceId, [
      task("loop-task-stop-baseline", "Baseline before shutdown"),
      task("loop-task-stop-update", "Loop update queued behind steer"),
    ]);
    vi.advanceTimersByTime(60_000);

    let input: LoopInput | undefined;
    await waitUntil(() => {
      input = persistedLoopInput(inputDatabase!, store!, harness.bot.uid, "loop-task-stop-update");
      return loop.taskListCalls.length > taskListCallsBeforePoll
        && input?.state === "delivered"
        && store!.getTaskByMessageId(
          harness.bot.uid,
          { channelType: 2, channelId: GROUP_ID },
          `loop:${input.id}`,
        ) !== null;
    }, "Loop task acceptance before shutdown");
    expect(store.getTaskByMessageId(
      harness.bot.uid,
      { channelType: 2, channelId: GROUP_ID },
      `loop:${input!.id}`,
    )?.state).toBe("queued");
    shutdown = harness.service.stop();
    const workerCloseResult = Promise.withResolvers<boolean>();
    const timeout = setTimeout(() => workerCloseResult.resolve(false), 500);
    void workerStopStarted.promise.then(() => workerCloseResult.resolve(true));
    const workerCloseReached = await workerCloseResult.promise;
    clearTimeout(timeout);
    expect(workerCloseReached).toBe(true);
    releaseSteer.resolve();
    await waitForSignal(shutdown, "service shutdown completion");
    await waitForSignal(ordinarySteer, "ordinary steer completion after shutdown");
  } finally {
    releaseSteer.resolve();
    vi.useRealTimers();
    await Promise.allSettled([
      ...(ordinarySteer === undefined ? [] : [ordinarySteer]),
      ...(shutdown === undefined ? [] : [shutdown]),
    ]);
    inputDatabase?.close();
    store?.close();
    await closeCoreHarness(harness);
  }
});

test("one unavailable child fault notifies the main group once across pending task changes", async () => {
  const loop = loopFixture([task("loop-task-fault", "Before fault")]);
  const harness = await createCoreHarness({ loop });
  let store: ChannelStore | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "fault-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "initial child-fault prompt");
    const thread = await harness.transport.createThread(GROUP_ID, "Faulted child");
    store = await openChannelStore(harness.stateDir);
    await waitUntil(
      () => store!.listLoopInputs(harness.bot.uid)
        .filter(input => input.workspaceId === WORKSPACE.workspaceId).length === 0,
      "initial Loop baseline durable handoff",
    );
    const key = {
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      workspaceId: WORKSPACE.workspaceId,
      taskId: "loop-task-fault",
    };
    store.bindLoopTask(key, thread.channelId);
    harness.transport.failManagementWith(new Error("fixture access denied"));

    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-fault", "First unavailable update")]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "fault-update-1"));
    await waitUntil(() => {
      const notices = harness.transport.sent.filter(({ target, text }) =>
        target.channelType === 2
        && target.channelId === GROUP_ID
        && text.includes("Loop 关联子区暂不可用"));
      const firstFault = store!.listLoopInputs(harness.bot.uid).some((input) =>
        input.taskId === "loop-task-fault"
        && input.faultNotified
        && input.tasks.some(({ title }) => title === "First unavailable update"));
      return notices.length === 1 && firstFault;
    }, "first Loop update fault and its single notice to persist");
    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-fault", "Second unavailable update")]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "fault-update-2"));

    await waitUntil(() => {
      const notices = harness.transport.sent.filter(({ target, text }) =>
        target.channelType === 2
        && target.channelId === GROUP_ID
        && text.includes("Loop 关联子区暂不可用"));
      const inputs = store!.listLoopInputs(harness.bot.uid).filter((input) =>
        input.workspaceId === WORKSPACE.workspaceId
        && input.taskId === "loop-task-fault");
      return notices.length === 1 && inputs.length === 2 && inputs.every((input) => input.faultNotified);
    }, "both Loop faults and their single notice to persist");

    const faultNotices = harness.transport.sent.filter(({ target, text }) =>
      target.channelType === 2
      && target.channelId === GROUP_ID
      && text.includes("Loop 关联子区暂不可用"));
    const pending = store.listLoopInputs(harness.bot.uid).filter((input) =>
      input.workspaceId === WORKSPACE.workspaceId
      && input.taskId === "loop-task-fault");
    expect(faultNotices).toHaveLength(1);
    expect(pending).toHaveLength(2);
    expect(pending.every((input) => input.faultNotified)).toBe(true);
    expect(harness.workers.prompts).toHaveLength(1);

    harness.transport.failManagementWith(undefined);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "fault-retry"));
    await waitUntil(() => harness.workers.prompts.length >= 3, "child-fault retry prompt");
    await waitForStatus(
      harness.service,
      { channelType: 5, channelId: thread.channelId },
      (status) => status.state === "completed" && status.queued === 0,
    );
    expect(harness.workers.prompts).toHaveLength(3);
  } finally {
    await closeCoreHarness(harness);
    store?.close();
  }
});

test("a route replacement during child validation prevents acceptance by the old child", async () => {
  const loop = loopFixture([task("loop-task-route-race", "Before route change")]);
  const harness = await createCoreHarness({ loop });
  const validationStarted = Promise.withResolvers<void>();
  const releaseValidation = Promise.withResolvers<void>();
  let store: ChannelStore | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "route-race-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "initial route-race prompt");
    const oldThread = await harness.transport.createThread(GROUP_ID, "Old route");
    const currentThread = await harness.transport.createThread(GROUP_ID, "Current route");
    store = await openChannelStore(harness.stateDir);
    const key = {
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      workspaceId: WORKSPACE.workspaceId,
      taskId: "loop-task-route-race",
    };
    store.bindLoopTask(key, oldThread.channelId);
    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-route-race", "Changed during route read")]);

    harness.transport.beforeGetThread = async (_groupId, shortId) => {
      if (shortId === oldThread.shortId) {
        validationStarted.resolve();
        await releaseValidation.promise;
      }
    };
    const oldRouteDelivery = harness.service.submitInbound(bindMessage(harness.bot.uid, "route-race-update"));
    await waitForSignal(validationStarted.promise, "old child route validation");
    store.bindLoopTask(key, currentThread.channelId);
    releaseValidation.resolve();
    await oldRouteDelivery;
    harness.transport.beforeGetThread = undefined;

    await harness.service.submitInbound(bindMessage(harness.bot.uid, "route-race-current"));
    await waitUntil(() => harness.workers.prompts.length >= 2, "current-route worker prompt");
    const staleStatus = await harness.service.status({ channelType: 5, channelId: oldThread.channelId });
    const currentStatus = await waitForStatus(
      harness.service,
      { channelType: 5, channelId: currentThread.channelId },
      (status) => status.state === "completed",
    );

    expect(staleStatus.sessionId).toBeNull();
    expect(currentStatus.sessionId).not.toBeNull();
    expect(harness.workers.prompts[1]?.text).toContain("Changed during route read");
    expect(harness.workers.prompts).toHaveLength(2);
  } finally {
    releaseValidation.resolve();
    await closeCoreHarness(harness);
    store?.close();
  }
});

test("direct Loop thread tasks use the thread's task-level completion policy", async () => {
  const loop = loopFixture([task("loop-task-listen", "Before child work")]);
  const harness = await createCoreHarness({ loop });
  let store: ChannelStore | undefined;
  try {
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "listen-bind"));
    await waitUntil(() => harness.workers.prompts.length >= 1, "initial thread-listen prompt");
    const thread = await harness.transport.createThread(GROUP_ID, "Listen child");
    store = await openChannelStore(harness.stateDir);
    store.bindLoopTask({
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      workspaceId: WORKSPACE.workspaceId,
      taskId: "loop-task-listen",
    }, thread.channelId);
    store.ensureThreadListen({
      botUid: harness.bot.uid,
      channelId: thread.channelId,
      creatorChannelType: 2,
      creatorChannelId: GROUP_ID,
      threadName: thread.name,
      listen: "task",
    });
    store.setThreadListen(harness.bot.uid, { channelType: 5, channelId: thread.channelId }, "task");

    loop.tasks.set(WORKSPACE.workspaceId, [task("loop-task-listen", "After child work")]);
    await harness.service.submitInbound(bindMessage(harness.bot.uid, "listen-change"));
    await waitUntil(() => harness.workers.prompts.length >= 3, "updated thread-listen prompt");
    await waitForStatus(
      harness.service,
      { channelType: 5, channelId: thread.channelId },
      (status) => status.state === "completed",
    );
    await waitForStatus(
      harness.service,
      { channelType: 2, channelId: GROUP_ID },
      (status) => status.state === "completed" && status.queued === 0,
    );

    expect(harness.workers.prompts[1]?.text).toContain("After child work");
    expect(harness.workers.prompts).toHaveLength(3);
  } finally {
    store?.close();
    await closeCoreHarness(harness);
  }
});

test("Loop input intent with unknown acceptance becomes non-replayable during restart", async () => {
  const loop = loopFixture([task("loop-task-unknown", "Unconfirmed acceptance")]);
  const first = await createCoreHarness({ loop });
  const store = await openChannelStore(first.stateDir);
  const { binding } = store.bindLoopWorkspace(first.bot.uid, GROUP_ID, WORKSPACE, [
    task("loop-task-unknown", "Unconfirmed steer"),
  ]);
  const input = store.listLoopInputs(first.bot.uid)[0]!;
  expect(store.claimLoopInputIntent(input.id, { channelType: 2, channelId: GROUP_ID })).toBe(true);
  store.close();
  const root = first.root;
  const botUid = first.bot.uid;
  await closeCoreHarness(first, { remove: false });

  const second = await createCoreHarness({ root, loop });
  const recovered = await openChannelStore(second.stateDir);
  try {
    expect(recovered.getLoopBinding(botUid, GROUP_ID)?.version).toBe(binding.version);
    expect(recovered.getLoopInput(input.id)?.state).toBe("unknown");
    expect(second.workers.prompts).toEqual([]);
  } finally {
    recovered.close();
    await closeCoreHarness(second);
  }
});
test("slow Loop scans do not block other workspace scans, timer cycles, or pending input delivery", async () => {
  vi.useFakeTimers();
  const root = await mkdtemp(join(tmpdir(), "loop-scan-isolation-"));
  const slowWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-slow",
    name: "Slow Tasks",
    slug: "slow-tasks",
  };
  const fastWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-fast",
    name: "Fast Tasks",
    slug: "fast-tasks",
  };
  const slowGroup = "loop-scan-slow-group";
  const fastGroup = "loop-scan-fast-group";
  const botUid = "loop-scan-isolation-bot";
  const loop = loopFixture();
  loop.workspaces.set(slowWorkspace.workspaceId, slowWorkspace);
  loop.workspaces.set(fastWorkspace.workspaceId, fastWorkspace);
  loop.tasks.set(slowWorkspace.workspaceId, [task("slow-task", "Slow workspace task")]);
  loop.tasks.set(fastWorkspace.workspaceId, [task("fast-task", "Fast workspace task")]);
  const slowPollStarted = Promise.withResolvers<void>();
  let slowPollCount = 0;
  let slowPollAborted = false;
  let acceptInputs = false;
  const deliveredWorkspaces = new Set<string>();
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid,
      validateTarget: async () => {},
      deliver: async (_input, binding, _target, _text, guard, _beforeWorkerSteer, beforeTaskAccept) => {
        if (!acceptInputs || !guard() || !beforeTaskAccept()) return "not-accepted";
        deliveredWorkspaces.add(binding.workspaceId);
        return "accepted";
      },
      isStopping: () => false,
      notifyFault: async () => {},
      notifyScanFault: async () => {},
    });
    await controller.recover();
    await controller.bind(slowGroup, slowWorkspace.workspaceId);
    await controller.bind(fastGroup, fastWorkspace.workspaceId);
    await waitUntil(
      () => store!.listLoopInputs(botUid).some((input) =>
        input.groupId === fastGroup && input.workspaceId === fastWorkspace.workspaceId && input.state === "pending"),
      "persisted fast-workspace baseline input",
    );
    const fastInputId = store.listLoopInputs(botUid).find((input) =>
      input.groupId === fastGroup && input.workspaceId === fastWorkspace.workspaceId && input.state === "pending")!.id;

    loop.beforeListTasks = async (workspaceId, signal) => {
      if (workspaceId !== slowWorkspace.workspaceId) return;
      slowPollCount += 1;
      if (slowPollCount !== 1) return;
      slowPollStarted.resolve();
      if (signal === undefined) throw new Error("Loop scan did not receive an abort signal");
      const aborted = Promise.withResolvers<void>();
      const onAbort = (): void => {
        slowPollAborted = true;
        aborted.resolve();
      };
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
      try {
        await aborted.promise;
      } finally {
        signal.removeEventListener("abort", onAbort);
      }
    };
    const fastPollsBeforeStart = loop.taskListCalls.filter((id) => id === fastWorkspace.workspaceId).length;
    acceptInputs = true;
    controller.start();
    await waitForSignal(slowPollStarted.promise, "slow workspace scan");
    await waitUntil(() =>
      loop.taskListCalls.filter((id) => id === fastWorkspace.workspaceId).length > fastPollsBeforeStart
      && deliveredWorkspaces.has(fastWorkspace.workspaceId)
      && store!.getLoopInput(fastInputId)?.state === "delivered",
    "fast workspace scan and persisted input delivery");
    const fastPollsBeforeNextCycle = loop.taskListCalls.filter((id) => id === fastWorkspace.workspaceId).length;
    await new Promise<void>((resolve) => setImmediate(resolve));
    vi.advanceTimersByTime(60_000);
    await waitUntil(
      () => loop.taskListCalls.filter((id) => id === fastWorkspace.workspaceId).length > fastPollsBeforeNextCycle,
      "next fast workspace timer cycle",
    );

    expect(slowPollCount).toBe(1);
    expect(deliveredWorkspaces.has(fastWorkspace.workspaceId)).toBe(true);
    expect(store.getLoopInput(fastInputId)).toMatchObject({
      groupId: fastGroup,
      workspaceId: fastWorkspace.workspaceId,
      state: "delivered",
    });

    const stopping = controller.stop();
    vi.useRealTimers();
    await waitForSignal(stopping, "Loop stop aborts a slow workspace scan");
    expect(slowPollAborted).toBe(true);
  } finally {
    const stopping = controller?.stop();
    vi.useRealTimers();
    if (stopping !== undefined) await waitForSignal(stopping, "Loop stop cleanup");
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});


test("Loop scan failures notify after three consecutive failures and reset after a complete scan", async () => {
  vi.useFakeTimers();
  const root = await mkdtemp(join(tmpdir(), "loop-scan-failure-"));
  const failedWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-failing",
    name: "Failing Tasks",
    slug: "failing-tasks",
  };
  const otherWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-healthy",
    name: "Healthy Tasks",
    slug: "healthy-tasks",
  };
  const failedGroup = "loop-scan-failing-group";
  const otherGroup = "loop-scan-healthy-group";
  const botUid = "loop-scan-failure-bot";
  const loop = loopFixture();
  loop.workspaces.set(failedWorkspace.workspaceId, failedWorkspace);
  loop.workspaces.set(otherWorkspace.workspaceId, otherWorkspace);
  const failingWorkspaces = new Set<string>();
  loop.beforeListTasks = async (workspaceId) => {
    if (failingWorkspaces.has(workspaceId)) throw new Error("isolated scan failure");
  };
  const notifications: Array<{ groupId: string; workspaceId: string }> = [];
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid,
      validateTarget: async () => {},
      deliver: async () => "accepted",
      isStopping: () => false,
      notifyFault: async () => {},
      notifyScanFault: async (binding) => {
        notifications.push({ groupId: binding.groupId, workspaceId: binding.workspaceId });
      },
    });
    await controller.recover();
    await controller.bind(failedGroup, failedWorkspace.workspaceId);
    await controller.bind(otherGroup, otherWorkspace.workspaceId);
    const polls = (workspaceId: string): number =>
      loop.taskListCalls.filter((id) => id === workspaceId).length;
    const pollAgain = async (): Promise<void> => {
      const failedBefore = polls(failedWorkspace.workspaceId);
      const otherBefore = polls(otherWorkspace.workspaceId);
      vi.advanceTimersByTime(60_000);
      await waitUntil(
        () => polls(failedWorkspace.workspaceId) > failedBefore
          && polls(otherWorkspace.workspaceId) > otherBefore,
        "independent workspace scan cycle",
      );
      await new Promise<void>((resolve) => setImmediate(resolve));
    };

    failingWorkspaces.add(failedWorkspace.workspaceId);
    controller.start();
    await waitUntil(() =>
      polls(failedWorkspace.workspaceId) > 1 && polls(otherWorkspace.workspaceId) > 1,
    "first failed and healthy workspace scans");
    await new Promise<void>((resolve) => setImmediate(resolve));
    expect(notifications).toEqual([]);

    failingWorkspaces.delete(failedWorkspace.workspaceId);
    await pollAgain();
    expect(notifications).toEqual([]);

    failingWorkspaces.add(failedWorkspace.workspaceId);
    await pollAgain();
    await pollAgain();
    expect(notifications).toEqual([]);
    await pollAgain();
    expect(notifications).toEqual([{ groupId: failedGroup, workspaceId: failedWorkspace.workspaceId }]);
    await pollAgain();
    expect(notifications).toHaveLength(1);

    failingWorkspaces.delete(failedWorkspace.workspaceId);
    await pollAgain();
    failingWorkspaces.add(failedWorkspace.workspaceId);
    await pollAgain();
    await pollAgain();
    expect(notifications).toHaveLength(1);
    await pollAgain();
    expect(notifications).toEqual([
      { groupId: failedGroup, workspaceId: failedWorkspace.workspaceId },
      { groupId: failedGroup, workspaceId: failedWorkspace.workspaceId },
    ]);
  } finally {
    await controller?.stop();
    vi.useRealTimers();
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a scan from a replaced workspace cannot overwrite its snapshot or notify for the new binding", async () => {
  const root = await mkdtemp(join(tmpdir(), "loop-scan-binding-replace-"));
  const oldWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-old-scan",
    name: "Old Scan",
    slug: "old-scan",
  };
  const newWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-new-scan",
    name: "New Scan",
    slug: "new-scan",
  };
  const botUid = "loop-scan-binding-bot";
  const groupId = "loop-scan-binding-group";
  const original = task("binding-scan-task", "Original persisted value");
  const loop = loopFixture();
  loop.workspaces.set(oldWorkspace.workspaceId, oldWorkspace);
  loop.workspaces.set(newWorkspace.workspaceId, newWorkspace);
  loop.tasks.set(oldWorkspace.workspaceId, [original]);
  loop.tasks.set(newWorkspace.workspaceId, [task("new-binding-task", "New workspace value")]);
  const scanStarted = Promise.withResolvers<void>();
  const releaseScan = Promise.withResolvers<void>();
  const scanObserved = Promise.withResolvers<void>();
  let holdScan = true;
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  let raw: Database | undefined;
  const notifications: LoopBinding[] = [];
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid,
      validateTarget: async () => {},
      deliver: async () => "accepted",
      isStopping: () => false,
      notifyFault: async () => {},
      notifyScanFault: async (binding) => { notifications.push(binding); },
    });
    await controller.recover();
    await controller.bind(groupId, oldWorkspace.workspaceId);
    loop.tasks.set(oldWorkspace.workspaceId, [task("binding-scan-task", "Stale candidate")]);
    loop.afterListTasksSnapshot = async (workspaceId, snapshot) => {
      if (workspaceId !== oldWorkspace.workspaceId || !holdScan) return;
      holdScan = false;
      expect(snapshot[0]?.title).toBe("Stale candidate");
      scanStarted.resolve();
      await releaseScan.promise;
      scanObserved.resolve();
    };
    controller.start();
    await waitForSignal(scanStarted.promise, "old workspace scan snapshot");

    const replacement = await controller.bind(groupId, newWorkspace.workspaceId);
    expect(replacement.changed).toBe(true);
    expect(store.getLoopBinding(botUid, groupId)?.workspaceId).toBe(newWorkspace.workspaceId);
    releaseScan.resolve();
    await waitForSignal(scanObserved.promise, "stale workspace scan release");
    await new Promise<void>((resolve) => setImmediate(resolve));

    raw = new Database(store.path, { readonly: true });
    const oldSnapshot = raw.query(
      "SELECT task_json FROM loop_task_snapshots WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?",
    ).get(botUid, groupId, oldWorkspace.workspaceId, "binding-scan-task") as { task_json: string } | null;
    expect(JSON.parse(oldSnapshot!.task_json).title).toBe(original.title);
    expect(notifications).toEqual([]);
  } finally {
    releaseScan.resolve();
    await controller?.stop();
    raw?.close();
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("failed Loop scan fault handoff retries on a later poll without spamming after acceptance", async () => {
  vi.useFakeTimers();
  const root = await mkdtemp(join(tmpdir(), "loop-scan-alert-retry-"));
  const workspace: LoopWorkspace = {
    workspaceId: "loop-workspace-alert-retry",
    name: "Alert Retry",
    slug: "alert-retry",
  };
  const groupId = "loop-scan-alert-retry-group";
  const botUid = "loop-scan-alert-retry-bot";
  const loop = loopFixture();
  loop.workspaces.set(workspace.workspaceId, workspace);
  let scanFails = false;
  loop.beforeListTasks = async (workspaceId) => {
    if (scanFails && workspaceId === workspace.workspaceId) throw new Error("isolated scan failure");
  };
  let notificationAttempts = 0;
  const notices: Array<{ groupId: string; workspaceId: string }> = [];
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid,
      validateTarget: async () => {},
      deliver: async () => "accepted",
      isStopping: () => false,
      notifyFault: async () => {},
      notifyScanFault: async (binding) => {
        notificationAttempts += 1;
        if (notificationAttempts === 1) throw new Error("isolated outbox persistence failure");
        notices.push({ groupId: binding.groupId, workspaceId: binding.workspaceId });
      },
    });
    await controller.recover();
    await controller.bind(groupId, workspace.workspaceId);
    scanFails = true;
    controller.start();
    const pollCount = (): number =>
      loop.taskListCalls.filter((id) => id === workspace.workspaceId).length;
    await waitUntil(() => pollCount() > 1, "first failed periodic scan");
    await new Promise<void>((resolve) => setImmediate(resolve));
    const pollAgain = async (): Promise<void> => {
      const before = pollCount();
      vi.advanceTimersByTime(60_000);
      await waitUntil(() => pollCount() > before, "next failed periodic scan");
      await new Promise<void>((resolve) => setImmediate(resolve));
    };

    await pollAgain();
    await pollAgain();
    await waitUntil(() => notificationAttempts === 1, "first failed alert handoff");
    expect(notices).toEqual([]);

    await pollAgain();
    await waitUntil(() => notificationAttempts === 2, "retry of failed alert handoff");
    expect(notices).toEqual([{ groupId, workspaceId: workspace.workspaceId }]);
    await pollAgain();
    expect(notificationAttempts).toBe(2);
  } finally {
    const stopping = controller?.stop();
    vi.useRealTimers();
    if (stopping !== undefined) await waitForSignal(stopping, "scan alert test cleanup");
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a rejected stale scan alert cannot reset a replacement binding's failure episode", async () => {
  vi.useFakeTimers();
  const root = await mkdtemp(join(tmpdir(), "loop-scan-stale-alert-"));
  const originalWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-stale-alert-a",
    name: "Original alert workspace",
    slug: "original-alert-workspace",
  };
  const replacementWorkspace: LoopWorkspace = {
    workspaceId: "loop-workspace-stale-alert-b",
    name: "Replacement alert workspace",
    slug: "replacement-alert-workspace",
  };
  const groupId = "loop-scan-stale-alert-group";
  const botUid = "loop-scan-stale-alert-bot";
  const loop = loopFixture();
  loop.workspaces.set(originalWorkspace.workspaceId, originalWorkspace);
  loop.workspaces.set(replacementWorkspace.workspaceId, replacementWorkspace);
  const failingWorkspaces = new Set<string>();
  loop.beforeListTasks = async (workspaceId) => {
    if (failingWorkspaces.has(workspaceId)) throw new Error("isolated scan failure");
  };
  const firstAlertStarted = Promise.withResolvers<void>();
  const releaseFirstAlert = Promise.withResolvers<void>();
  const firstAlertReturned = Promise.withResolvers<void>();
  let attempts = 0;
  const notices: Array<{ groupId: string; workspaceId: string }> = [];
  let store: ChannelStore | undefined;
  let controller: LoopController | undefined;
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, "owner-1");
    controller = new LoopController({
      store,
      read: loop,
      botUid,
      validateTarget: async () => {},
      deliver: async () => "accepted",
      isStopping: () => false,
      notifyFault: async () => {},
      notifyScanFault: async (binding) => {
        attempts += 1;
        if (attempts === 1) {
          firstAlertStarted.resolve();
          await releaseFirstAlert.promise;
          firstAlertReturned.resolve();
          throw new Error("old outbox write failed");
        }
        notices.push({ groupId: binding.groupId, workspaceId: binding.workspaceId });
      },
    });
    await controller.recover();
    await controller.bind(groupId, originalWorkspace.workspaceId);
    failingWorkspaces.add(originalWorkspace.workspaceId);
    controller.start();

    const polls = (workspaceId: string): number =>
      loop.taskListCalls.filter((id) => id === workspaceId).length;
    const pollAgain = async (workspaceIds: string[]): Promise<void> => {
      const before = new Map(workspaceIds.map((workspaceId) => [workspaceId, polls(workspaceId)]));
      vi.advanceTimersByTime(60_000);
      await waitUntil(
        () => workspaceIds.every((workspaceId) => polls(workspaceId) > before.get(workspaceId)!),
        "next independent scan cycle",
      );
      await new Promise<void>((resolve) => setImmediate(resolve));
    };
    await waitUntil(() => polls(originalWorkspace.workspaceId) > 1, "first original workspace scan");
    await new Promise<void>((resolve) => setImmediate(resolve));
    await pollAgain([originalWorkspace.workspaceId]);
    await pollAgain([originalWorkspace.workspaceId]);
    await waitForSignal(firstAlertStarted.promise, "first scan alert handoff");

    failingWorkspaces.delete(originalWorkspace.workspaceId);
    await controller.bind(groupId, replacementWorkspace.workspaceId);
    await controller.bind(groupId, originalWorkspace.workspaceId);
    failingWorkspaces.add(originalWorkspace.workspaceId);
    await pollAgain([originalWorkspace.workspaceId]);
    await pollAgain([originalWorkspace.workspaceId]);
    await pollAgain([originalWorkspace.workspaceId]);
    expect(attempts).toBe(2);
    expect(notices).toEqual([{ groupId, workspaceId: originalWorkspace.workspaceId }]);

    releaseFirstAlert.resolve();
    await waitForSignal(firstAlertReturned.promise, "stale scan alert rejection");
    await new Promise<void>((resolve) => setImmediate(resolve));
    await pollAgain([originalWorkspace.workspaceId]);
    expect(attempts).toBe(2);
  } finally {
    releaseFirstAlert.resolve();
    const stopping = controller?.stop();
    vi.useRealTimers();
    if (stopping !== undefined) await waitForSignal(stopping, "stale scan alert test cleanup");
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
});
