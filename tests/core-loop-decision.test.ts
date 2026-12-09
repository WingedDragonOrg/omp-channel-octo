import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatTarget } from "../src/contracts.ts";
import { LoopController, type LoopControllerOptions } from "../src/loop/controller.ts";
import type { LoopBinding, LoopInput, LoopReadPort, LoopTask, LoopWorkspace } from "../src/loop/types.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import type { DecisionFetch, EnabledDecisionsConfig } from "../src/references/types.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  FakeLoopReadPort,
  inbound,
  waitForStatus,
} from "./fixtures/core-fakes.ts";

const botUid = "loop-decision-bot";
const ownerUid = "loop-decision-owner";
const groupId = "loop-decision-group";
const workspace: LoopWorkspace = {
  workspaceId: "loop-decision-workspace",
  name: "Decision workspace",
  slug: "decision-workspace",
};
const mainTarget: ChatTarget = { channelType: 2, channelId: groupId };

function task(taskId: string, title: string, overrides: Partial<LoopTask> = {}): LoopTask {
  return {
    taskId,
    title,
    description: `Description for ${taskId}`,
    status: "open",
    priority: "normal",
    assigneeType: "member",
    assigneeId: `fleet-${taskId}`,
    assigneeOctoUid: ownerUid,
    projectId: null,
    parentTaskId: null,
    startDate: null,
    dueDate: null,
    createdAt: "2026-12-01T00:00:00Z",
    updatedAt: "2026-12-01T00:00:00Z",
    ...overrides,
  };
}

interface Rig {
  store: ChannelStore;
  controller: LoopController;
  binding: LoopBinding;
  read: LoopReadPort;
  setTasks(tasks: LoopTask[]): void;
  deliveries: ChatTarget[];
  close(): Promise<void>;
}

async function createRig(
  root: string,
  initialTasks: LoopTask[],
  judge?: LoopControllerOptions["judge"],
  validateTarget: LoopControllerOptions["validateTarget"] = async () => {},
): Promise<Rig> {
  const store = await openChannelStore(root);
  store.setOwnerId(botUid, ownerUid);
  const binding = store.bindLoopWorkspace(botUid, groupId, workspace, initialTasks).binding;
  let tasks = [...initialTasks];
  const read: LoopReadPort = {
    resolveWorkspace: async () => workspace,
    listTasks: async () => [...tasks],
    getTask: async (_workspaceId, taskId) => {
      const found = tasks.find((candidate) => candidate.taskId === taskId);
      if (found === undefined) throw new Error(`Unknown Loop task ${taskId}`);
      return found;
    },
  };
  const deliveries: ChatTarget[] = [];
  const controller = new LoopController({
    store,
    read,
    botUid,
    validateTarget,
    ...(judge === undefined ? {} : { judge }),
    deliver: async (_input, _binding, target, _text, guard, _beforeWorkerSteer, beforeTaskAccept) => {
      deliveries.push(target);
      if (!guard() || !beforeTaskAccept()) return "not-accepted";
      return "accepted";
    },
    isStopping: () => false,
    notifyFault: async () => {},
    notifyScanFault: async () => {},
  });
  return {
    store,
    controller,
    binding,
    read,
    setTasks: (next) => { tasks = [...next]; },
    deliveries,
    close: async () => {
      await controller.stop();
      store.close();
    },
  };
}

async function inTemporaryDirectory(run: (root: string) => Promise<void>): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "omp-channel-octo-loop-decision-"));
  try {
    await run(root);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}
const WAIT_TIMEOUT_MS = 3_000;

async function waitUntil(check: () => boolean, label: string | (() => string)): Promise<void> {
  const deadline = performance.now() + WAIT_TIMEOUT_MS;
  while (performance.now() < deadline) {
    if (check()) return;
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
  const description = typeof label === "string" ? label : label();
  throw new Error(`Timed out waiting for ${description} after ${WAIT_TIMEOUT_MS} ms`);
}

async function waitForInputState(store: ChannelStore, id: string, state: LoopInput["state"]): Promise<void> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (store.getLoopInput(id)?.state === state) return;
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
  throw new Error(`Loop input ${id} did not reach ${state}`);
}

interface PersistedLoopInput {
  id: string;
  kind: string;
  task_id: string | null;
  state: string;
  tasks_json: string;
  previous_json: string | null;
}

function persistedLoopInputs(database: Database): PersistedLoopInput[] {
  return database.query(
    `SELECT id, kind, task_id, state, tasks_json, previous_json
     FROM loop_inputs WHERE bot_uid = ? ORDER BY sequence ASC`,
  ).all(botUid) as PersistedLoopInput[];
}

async function waitForPersistedInput(
  database: Database,
  predicate: (input: PersistedLoopInput) => boolean,
): Promise<PersistedLoopInput> {
  let result: PersistedLoopInput | undefined;
  await waitUntil(() => {
    result = persistedLoopInputs(database).find(predicate);
    return result !== undefined;
  }, "persisted Loop input");
  return result!;
}

async function waitForPersistedState(database: Database, id: string, state: string): Promise<void> {
  let actual: string | undefined;
  await waitUntil(() => {
    actual = persistedLoopInputs(database).find((input) => input.id === id)?.state;
    return actual === state;
  }, () => `Loop input ${id} to reach ${state} (current: ${actual ?? "missing"})`);
}

function readLoopTaskSnapshot(database: Database, taskId: string): LoopTask | null {
  const row = database.query(
    `SELECT task_json FROM loop_task_snapshots
     WHERE bot_uid = ? AND group_id = ? AND workspace_id = ? AND task_id = ?`,
  ).get(botUid, groupId, workspace.workspaceId, taskId) as { task_json: string } | null;
  return row === null ? null : JSON.parse(row.task_json) as LoopTask;
}

function serviceMessage(messageId: string, text: string) {
  return inbound({
    channelType: 2,
    channelId: groupId,
    messageId,
    senderId: ownerUid,
    text,
    mentionedUserIds: [botUid],
  });
}

async function waitFor(predicate: () => boolean, description: string): Promise<void> {
  await waitUntil(predicate, description);
}

test("date-only updated Loop inputs are skipped durably after a delivered baseline", async () => {
  await inTemporaryDirectory(async (root) => {
    const baselineTask = task("date-only-task", "Prepare the release plan", {
      startDate: "2026-12-02",
      dueDate: "2026-12-08",
    });
    const judgedKinds: string[] = [];
    const rig = await createRig(root, [baselineTask], async (input) => {
      judgedKinds.push(input.kind);
      if (input.kind !== "updated" || input.previous === null || input.tasks.length !== 1) return "wake";
      const current = input.tasks[0]!;
      const withoutDates = (item: LoopTask): LoopTask => ({
        ...item,
        startDate: null,
        dueDate: null,
        updatedAt: "",
      });
      return JSON.stringify(withoutDates(input.previous)) === JSON.stringify(withoutDates(current))
        ? "skip"
        : "wake";
    });
    const baselineId = rig.store.listLoopInputs(botUid)[0]!.id;
    let storeClosed = false;
    try {
      await rig.controller.bind(groupId, workspace.workspaceId);
      await waitForInputState(rig.store, baselineId, "delivered");
      expect(rig.deliveries).toEqual([mainTarget]);

      const dateUpdated = task(baselineTask.taskId, baselineTask.title, {
        startDate: "2026-12-04",
        dueDate: "2026-12-12",
        updatedAt: "2026-12-03T00:00:00Z",
      });
      rig.setTasks([dateUpdated]);
      expect(rig.store.commitLoopScan(rig.binding, [dateUpdated])).toBe(true);
      const dateInput = rig.store.listLoopInputs(botUid).find((input) => input.kind === "updated")!;
      await rig.controller.bind(groupId, workspace.workspaceId);
      await waitForInputState(rig.store, dateInput.id, "superseded");
      expect(rig.store.getLoopInput(dateInput.id)).toMatchObject({
        kind: "updated",
        state: "superseded",
        previous: { startDate: baselineTask.startDate, dueDate: baselineTask.dueDate },
        tasks: [{ startDate: dateUpdated.startDate, dueDate: dateUpdated.dueDate }],
      });
      expect(rig.deliveries).toEqual([mainTarget]);

      const database = new Database(join(root, "channel.sqlite"));
      try {
        expect(readLoopTaskSnapshot(database, baselineTask.taskId)).toMatchObject({
          startDate: dateUpdated.startDate,
          dueDate: dateUpdated.dueDate,
        });
      } finally {
        database.close();
      }
      expect(rig.store.commitLoopScan(rig.binding, [dateUpdated])).toBe(true);
      expect(rig.store.listLoopInputs(botUid)).toEqual([]);

      const importantTask = task(baselineTask.taskId, "Critical production incident requires action", {
        description: "The release is blocked by a production outage.",
        priority: "urgent",
        startDate: dateUpdated.startDate,
        dueDate: dateUpdated.dueDate,
        updatedAt: "2026-12-04T00:00:00Z",
      });
      rig.setTasks([importantTask]);
      expect(rig.store.commitLoopScan(rig.binding, [importantTask])).toBe(true);
      const importantInput = rig.store.listLoopInputs(botUid).find((input) => input.kind === "updated")!;
      await rig.controller.bind(groupId, workspace.workspaceId);
      await waitForInputState(rig.store, importantInput.id, "delivered");
      expect(rig.deliveries).toEqual([mainTarget, mainTarget]);

      const newTask = task("new-task", "New task requiring owner attention");
      rig.setTasks([importantTask, newTask]);
      expect(rig.store.commitLoopScan(rig.binding, [importantTask, newTask])).toBe(true);
      const created = rig.store.listLoopInputs(botUid).find((input) => input.kind === "created")!;
      await rig.controller.bind(groupId, workspace.workspaceId);
      await waitForInputState(rig.store, created.id, "delivered");
      expect(rig.deliveries).toEqual([mainTarget, mainTarget, mainTarget]);
      expect(judgedKinds).toEqual(["baseline", "updated", "updated", "created"]);

      await rig.controller.stop();
      rig.store.close();
      storeClosed = true;
      const reopened = await openChannelStore(root);
      let replayJudgeCalls = 0;
      const replayController = new LoopController({
        store: reopened,
        read: rig.read,
        botUid,
        validateTarget: async () => {},
        judge: async () => {
          replayJudgeCalls += 1;
          return "wake";
        },
        deliver: async () => {
          rig.deliveries.push(mainTarget);
          return "accepted";
        },
        isStopping: () => false,
        notifyFault: async () => {},
        notifyScanFault: async () => {},
      });
      try {
        await replayController.recover();
        await replayController.bind(groupId, workspace.workspaceId);
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(reopened.getLoopInput(dateInput.id)?.state).toBe("superseded");
        expect(reopened.listLoopInputs(botUid)).toEqual([]);
        expect(replayJudgeCalls).toBe(0);
        expect(rig.deliveries).toEqual([mainTarget, mainTarget, mainTarget]);
      } finally {
        await replayController.stop();
        reopened.close();
      }
    } finally {
      if (!storeClosed) await rig.close();
    }
  });
});

test("missing, unknown, or failed Loop decisions retain the original wake behavior", async () => {
  await inTemporaryDirectory(async (root) => {
    const cases: Array<{ name: string; judge?: LoopControllerOptions["judge"] }> = [
      { name: "no judge" },
      { name: "unknown", judge: async () => "unknown" },
      { name: "failed", judge: async () => { throw new Error("decision unavailable"); } },
    ];
    for (const [index, scenario] of cases.entries()) {
      const scenarioRoot = await mkdtemp(join(root, "fallback-"));
      const rig = await createRig(scenarioRoot, [task(`fallback-${index}`, scenario.name)], scenario.judge);
      try {
        const inputId = rig.store.listLoopInputs(botUid)[0]!.id;
        await rig.controller.bind(groupId, workspace.workspaceId);
        await waitForInputState(rig.store, inputId, "delivered");
        expect(rig.deliveries).toEqual([mainTarget]);
      } finally {
        await rig.close();
      }
    }
  });
});

test("a target change during judgment re-prepares the input instead of applying a stale skip", async () => {
  await inTemporaryDirectory(async (root) => {
    const routedTask = task("route-race", "A task that gains a child route");
    const firstJudgment = Promise.withResolvers<void>();
    const releaseFirstJudgment = Promise.withResolvers<void>();
    const targetsValidated: ChatTarget[] = [];
    let judgeCalls = 0;
    const rig = await createRig(root, [routedTask], async () => {
      judgeCalls += 1;
      if (judgeCalls === 1) {
        firstJudgment.resolve();
        await releaseFirstJudgment.promise;
        return "skip";
      }
      return "wake";
    }, async (_binding, target) => { targetsValidated.push(target); });
    const inputId = rig.store.listLoopInputs(botUid)[0]!.id;
    try {
      const bind = rig.controller.bind(groupId, workspace.workspaceId);
      await firstJudgment.promise;
      const childChannelId = `${groupId}____decision-child`;
      rig.store.bindLoopTask({
        botUid,
        groupId,
        workspaceId: workspace.workspaceId,
        taskId: routedTask.taskId,
      }, childChannelId);
      releaseFirstJudgment.resolve();
      await bind;
      await waitForInputState(rig.store, inputId, "delivered");
      expect(judgeCalls).toBe(2);
      expect(targetsValidated).toEqual([mainTarget, { channelType: 5, channelId: childChannelId }]);
      expect(rig.store.getLoopInput(inputId)).toMatchObject({
        state: "delivered",
        taskId: routedTask.taskId,
        target: { channelType: 5, channelId: childChannelId },
      });
      expect(rig.deliveries).toEqual([{ channelType: 5, channelId: childChannelId }]);
    } finally {
      releaseFirstJudgment.resolve();
      await rig.close();
    }
  });
});

test("an eligibility change during judgment re-trims the pending baseline before waking", async () => {
  await inTemporaryDirectory(async (root) => {
    const transferred = task("transferred", "Owner task before reassignment");
    const retained = task("retained", "Still assigned to owner");
    const firstJudgment = Promise.withResolvers<void>();
    const releaseFirstJudgment = Promise.withResolvers<void>();
    let judgeCalls = 0;
    const rig = await createRig(root, [transferred, retained], async (input) => {
      judgeCalls += 1;
      if (judgeCalls === 1) {
        firstJudgment.resolve();
        await releaseFirstJudgment.promise;
      } else {
        expect(input.tasks).toEqual([retained]);
      }
      return "wake";
    });
    const inputId = rig.store.listLoopInputs(botUid)[0]!.id;
    try {
      const bind = rig.controller.bind(groupId, workspace.workspaceId);
      await firstJudgment.promise;
      const reassigned = task(transferred.taskId, "Transferred to another owner", {
        assigneeId: "fleet-other-owner",
        assigneeOctoUid: "other-owner",
      });
      rig.setTasks([reassigned, retained]);
      expect(rig.store.commitLoopScan(rig.binding, [reassigned, retained])).toBe(true);
      releaseFirstJudgment.resolve();
      await bind;
      await waitForInputState(rig.store, inputId, "delivered");
      expect(judgeCalls).toBe(2);
      expect(rig.store.getLoopInput(inputId)).toMatchObject({ state: "delivered", tasks: [retained] });
      expect(rig.deliveries).toEqual([mainTarget]);
    } finally {
      releaseFirstJudgment.resolve();
      await rig.close();
    }
  });
});

test("stopping aborts an in-flight decision without turning its result into a wake", async () => {
  await inTemporaryDirectory(async (root) => {
    const inputTask = task("stop-race", "Must not wake after shutdown starts");
    const judging = Promise.withResolvers<void>();
    const rig = await createRig(root, [inputTask], async (_input, signal) => {
      judging.resolve();
      if (!signal.aborted) {
        const aborted = Promise.withResolvers<void>();
        signal.addEventListener("abort", () => aborted.resolve(), { once: true });
        await aborted.promise;
      }
      return "unknown";
    });
    const inputId = rig.store.listLoopInputs(botUid)[0]!.id;
    try {
      await rig.controller.bind(groupId, workspace.workspaceId);
      await judging.promise;
      await rig.controller.stop();
      expect(rig.store.getLoopInput(inputId)?.state).toBe("pending");
      expect(rig.deliveries).toEqual([]);
    } finally {
      await rig.close();
    }
  });
});

test("a pending baseline rewritten during judgment is rejudged before a stale skip can suppress it", async () => {
  await inTemporaryDirectory(async (root) => {
    const baseline = task("baseline-race", "Routine task before the scan update");
    const firstJudgment = Promise.withResolvers<void>();
    const releaseFirstJudgment = Promise.withResolvers<void>();
    const judgedTitles: string[] = [];
    const rig = await createRig(root, [baseline], async (input) => {
      const title = input.tasks[0]?.title ?? "";
      judgedTitles.push(title);
      if (judgedTitles.length === 1) {
        firstJudgment.resolve();
        await releaseFirstJudgment.promise;
        return "skip";
      }
      return "wake";
    });
    const baselineId = rig.store.listLoopInputs(botUid)[0]!.id;
    try {
      const bind = rig.controller.bind(groupId, workspace.workspaceId);
      await firstJudgment.promise;
      const updated = task(baseline.taskId, "Important incident discovered during judgment", {
        description: "Requires immediate owner attention.",
        updatedAt: "2026-12-02T00:00:00Z",
      });
      rig.setTasks([updated]);
      expect(rig.store.commitLoopScan(rig.binding, [updated])).toBe(true);
      const update = rig.store.listLoopInputs(botUid).find((input) => input.kind === "updated")!;
      releaseFirstJudgment.resolve();
      await bind;
      await waitForInputState(rig.store, baselineId, "delivered");
      expect(judgedTitles.slice(0, 2)).toEqual([
        "Routine task before the scan update",
        "Important incident discovered during judgment",
      ]);
      expect(rig.store.getLoopInput(baselineId)).toMatchObject({ state: "delivered", tasks: [updated] });

      await rig.controller.bind(groupId, workspace.workspaceId);
      await waitForInputState(rig.store, update.id, "delivered");
      expect(rig.deliveries).toEqual([mainTarget, mainTarget]);
    } finally {
      releaseFirstJudgment.resolve();
      await rig.close();
    }
  });
});

test("CoreService uses its configured Decisions fetch to skip date-only updates and wake on important changes", async () => {
  const initialTask = task("service-loop-task", "Prepare monthly operations schedule", {
    startDate: "2026-12-02",
    dueDate: "2026-12-08",
  });
  const loop = new FakeLoopReadPort();
  loop.workspaces.set(workspace.workspaceId, workspace);
  loop.tasks.set(workspace.workspaceId, [initialTask]);
  const decisions: EnabledDecisionsConfig = {
    enabled: true,
    protocol: "openai-decisions",
    baseUrl: "https://loop-decisions.invalid",
    model: "loop-fixture-model",
    apiKeyEnv: "LOOP_DECISION_FIXTURE_KEY",
    apiKey: "fixture-only-key",
  };
  interface RequestEvidence {
    kind: string;
    tasks: Array<{
      current: Record<string, string>;
      changes: Record<string, unknown>;
    }>;
  }
  const decisionsSeen: RequestEvidence[] = [];
  const decisionsFetch: DecisionFetch = async (_input, init) => {
    const request = JSON.parse(String(init?.body ?? "{}")) as { input: string };
    const payload = JSON.parse(request.input) as { evidence: RequestEvidence };
    const evidence = payload.evidence;
    decisionsSeen.push(evidence);
    const changes = evidence.tasks[0]?.changes ?? {};
    const changedFields = Object.keys(changes);
    const dateOnly = evidence.kind === "updated"
      && evidence.tasks.length === 1
      && changedFields.length > 0
      && changedFields.every((field) => field === "startDate" || field === "dueDate");
    const choice = dateOnly ? "skip" : "wake";
    const probability = (value: string): number => value === choice ? 0.99 : 0.01;
    return Response.json({
      answers: [{
        name: "loop_task_attention",
        type: "choice",
        choice,
        probabilities: [
          { value: "wake", probability: probability("wake") },
          { value: "skip", probability: probability("skip") },
        ],
      }],
    });
  };
  const promptTexts: string[] = [];
  const harness = await createCoreHarness({
    bot: { uid: botUid, name: "Loop Decisions Bot" },
    ownerId: ownerUid,
    allowedGroupIds: [groupId],
    loop,
    decisions,
    decisionsFetch,
    watch: { enabled: false },
    prompt: async (context) => { promptTexts.push(context.text); },
  });
  const database = new Database(join(harness.stateDir, "channel.sqlite"));
  const bind = (messageId: string) =>
    serviceMessage(messageId, `/bind loop ${workspace.workspaceId}`);
  try {
    await harness.service.submitInbound(bind("service-loop-bind"));
    const baseline = await waitForPersistedInput(database, (input) => input.kind === "baseline");
    await waitForPersistedState(database, baseline.id, "delivered");
    await waitForStatus(
      harness.service,
      mainTarget,
      (status) => status.state === "completed" && status.queued === 0,
    );
    const baselinePromptCount = promptTexts.length;
    const messagesBeforeDateChange = harness.transport.sent.length;

    const dateUpdated = task(initialTask.taskId, initialTask.title, {
      startDate: "2026-12-04",
      dueDate: "2026-12-12",
      updatedAt: "2026-12-03T00:00:00Z",
    });
    loop.tasks.set(workspace.workspaceId, [dateUpdated]);
    await harness.service.submitInbound(bind("service-loop-date-change"));
    const dateInput = await waitForPersistedInput(
      database,
      (input) => input.kind === "updated"
        && input.task_id === initialTask.taskId
        && (JSON.parse(input.tasks_json) as LoopTask[])[0]?.dueDate === dateUpdated.dueDate,
    );
    await waitForPersistedState(database, dateInput.id, "superseded");
    expect(promptTexts).toHaveLength(baselinePromptCount);
    expect(harness.transport.sent.slice(messagesBeforeDateChange).some((message) =>
      message.text.includes(initialTask.title)
      || message.text.includes(dateUpdated.startDate!)
      || message.text.includes(dateUpdated.dueDate!))).toBe(false);
    expect(readLoopTaskSnapshot(database, initialTask.taskId)).toMatchObject({
      startDate: dateUpdated.startDate,
      dueDate: dateUpdated.dueDate,
    });
    expect(decisionsSeen[1]?.tasks[0]?.changes).toEqual({
      startDate: { before: initialTask.startDate, after: dateUpdated.startDate },
      dueDate: { before: initialTask.dueDate, after: dateUpdated.dueDate },
    });

    await harness.service.submitInbound(bind("service-loop-date-repeat"));
    await new Promise<void>((resolve) => setImmediate(resolve));
    expect(decisionsSeen).toHaveLength(2);
    expect(promptTexts).toHaveLength(baselinePromptCount);
    expect(persistedLoopInputs(database).find((input) => input.id === dateInput.id)?.state).toBe("superseded");

    const importantTask = task(initialTask.taskId, "Critical production incident needs immediate action", {
      description: "A customer-facing outage is blocking all releases.",
      priority: "urgent",
      startDate: dateUpdated.startDate,
      dueDate: dateUpdated.dueDate,
      updatedAt: "2026-12-04T00:00:00Z",
    });
    loop.tasks.set(workspace.workspaceId, [importantTask]);
    await harness.service.submitInbound(bind("service-loop-important-change"));
    const importantInput = await waitForPersistedInput(
      database,
      (input) => input.kind === "updated"
        && input.task_id === initialTask.taskId
        && (JSON.parse(input.tasks_json) as LoopTask[])[0]?.title === importantTask.title,
    );
    await waitForPersistedState(database, importantInput.id, "delivered");
    await waitFor(() => promptTexts.some((text) => text.includes(importantTask.title)), "important Loop wake");
    expect(promptTexts.length).toBeGreaterThan(baselinePromptCount);
    expect(decisionsSeen).toHaveLength(3);
    expect(decisionsSeen[0]?.kind).toBe("baseline");
    expect(Object.keys(decisionsSeen[2]!.tasks[0]!.changes)).toContain("title");
  } finally {
    database.close();
    await closeCoreHarness(harness);
  }
});
