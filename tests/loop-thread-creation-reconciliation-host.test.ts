import { expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { HostTool, ThreadSummary } from "../src/contracts.ts";
import { createHostTools, type HostToolHost } from "../src/host-tools.ts";
import { LoopThreadBindings } from "../src/loop/thread-bindings.ts";
import type { LoopReadPort, LoopTask, LoopTaskKey, LoopWorkspace } from "../src/loop/types.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import type { TaskRecord, ThreadWorkspaceRecord } from "../src/store/store-records.ts";
import { threadChannelId } from "../src/threads/thread-target.ts";

const botUid = "loop-reconcile-host-bot";
const ownerUid = "loop-reconcile-host-owner";
const groupId = "loop-reconcile-host-group";
const taskId = "loop-reconcile-host-task";
const operationId = "allocated-create-operation";
const workspace: LoopWorkspace = { workspaceId: "loop-reconcile-host-workspace", name: "Workspace", slug: "workspace" };
const key: LoopTaskKey = { botUid, groupId, workspaceId: workspace.workspaceId, taskId };
const channelId = threadChannelId(groupId, "allocated-thread");
const approvalTaskId = "channel-approval-task";

type ScenarioOptions = {
  lockAvailable?: boolean;
  deleteBehavior?: "succeed" | "wait" | "ambiguous-failure";
  legacyProcessRecord?: boolean;
};

interface Scenario {
  readonly root: string;
  readonly entryPath: string;
  readonly workspaceRoot: string;
  readonly store: ChannelStore;
  readonly tool: HostTool;
  readonly deleteCount: () => number;
  readonly remoteThreadExists: () => boolean;
  readonly deleteStarted: Promise<void>;
  readonly releaseDelete: () => void;
  readonly lockCount: () => number;
  readonly questionCount: () => number;
  readonly close: () => Promise<void>;
}

function loopTask(): LoopTask {
  return {
    taskId,
    title: "Task with an incomplete thread creation",
    description: null,
    status: "todo",
    priority: "normal",
    assigneeType: null,
    assigneeId: null,
    assigneeOctoUid: null,
    projectId: null,
    parentTaskId: null,
    startDate: null,
    dueDate: null,
    createdAt: "2026-11-01T00:00:00.000Z",
    updatedAt: "2026-11-01T00:00:00.000Z",
  };
}

async function createScenario(options: ScenarioOptions = {}): Promise<Scenario> {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-loop-reconcile-host-")));
  const store = await openChannelStore(root);
  const task: TaskRecord = {
    id: approvalTaskId,
    botUid,
    channelId: groupId,
    channelType: 2,
    messageId: "owner-request",
    senderId: ownerUid,
    text: "Reconcile the incomplete Loop thread creation",
    sessionId: "reconcile-session",
    cwd: root,
    state: "running",
    resultText: null,
    errorText: null,
    messageSeq: 1,
    historyEligible: true,
    relaySuppressed: false,
  };
  const taskValue = loopTask();
  const read: LoopReadPort = {
    async resolveWorkspace(selector) {
      if (selector !== workspace.workspaceId && selector !== workspace.name && selector !== workspace.slug) {
        throw new Error(`unknown workspace ${selector}`);
      }
      return workspace;
    },
    async listTasks(workspaceId) {
      if (workspaceId !== workspace.workspaceId) throw new Error(`unknown workspace ${workspaceId}`);
      return [taskValue];
    },
    async getTask(workspaceId, requestedTaskId) {
      if (workspaceId !== workspace.workspaceId || requestedTaskId !== taskId) throw new Error("unknown task");
      return taskValue;
    },
  };
  store.setBotUid(botUid);
  store.setOwnerId(botUid, ownerUid);
  store.bindLoopWorkspace(botUid, groupId, workspace, []);
  store.reserveLoopThreadCreation(key, operationId);
  store.recordLoopThreadAllocated(key, operationId, channelId);

  const ownedRoot = join(root, "owned-task-workspace");
  const entryPath = join(ownedRoot, "entry");
  await mkdir(entryPath, { recursive: true });
  const project = {
    name: "app",
    repo: root,
    path: null,
    branch: null,
    created: false,
    ...(options.legacyProcessRecord ? {} : {
      createProcess: { state: "not-spawned" as const, cwd: root, identity: null },
    }),
  };
  const ownership: ThreadWorkspaceRecord = {
    botUid,
    channelType: 5,
    channelId,
    layout: "shared",
    workspaceRoot: ownedRoot,
    status: "failed",
    entryPath,
    projects: [project],
    error: "thread allocation did not finish",
  };
  store.saveThreadWorkspace(ownership);
  store.saveThreadWorkspaceIntent({
    id: "reconcile-thread-intent",
    botUid,
    groupId,
    kind: "workspace",
    creatorChannelType: null,
    creatorChannelId: null,
    status: "preparing",
    channelIds: [],
  });
  store.addThreadWorkspaceIntentChannel(botUid, "reconcile-thread-intent", channelId);
  store.failThreadWorkspaceIntent(botUid, "reconcile-thread-intent", "workspace creation failed after remote allocation");

  const remote: ThreadSummary = {
    shortId: "allocated-thread",
    groupId,
    channelId,
    name: "Allocated thread",
    creatorUid: ownerUid,
    status: 1,
    memberCount: 1,
    messageCount: 0,
    createdAt: "2026-11-01T00:00:00.000Z",
    updatedAt: "2026-11-01T00:00:00.000Z",
  };
  let remoteThread: ThreadSummary | null = { ...remote };
  let deleteCount = 0;
  let lockCount = 0;
  let questionCount = 0;
  let resolveDeleteStarted!: () => void;
  let releaseDelete!: () => void;
  const deleteStarted = new Promise<void>((resolve) => { resolveDeleteStarted = resolve; });
  const deleteGate = new Promise<void>((resolve) => { releaseDelete = resolve; });
  const transport = {
    async getThread(requestedGroupId: string, shortId: string): Promise<ThreadSummary> {
      if (requestedGroupId !== groupId || shortId !== remote.shortId || remoteThread === null) {
        throw new Error("exact remote thread is unavailable");
      }
      return { ...remoteThread };
    },
    async deleteThread(requestedGroupId: string, shortId: string): Promise<void> {
      deleteCount += 1;
      if (requestedGroupId !== groupId || shortId !== remote.shortId) throw new Error("wrong remote target");
      if (options.deleteBehavior === "wait") {
        resolveDeleteStarted();
        await deleteGate;
      }
      if (options.deleteBehavior === "ambiguous-failure") {
        throw new Error("connection closed after delete request");
      }
      remoteThread = null;
    },
  } as unknown as HostToolHost["transport"];
  const bindings = new LoopThreadBindings(store, read, botUid);
  const host = {
    stateDir: root,
    transport,
    worktrees: undefined,
    store,
    botUid,
    loop: bindings,
    tryAcquireDestructiveResources: async () => {
      lockCount += 1;
      if (options.lockAvailable === false) return undefined;
      return { ready: Promise.resolve(), complete() {} };
    },
    askQuestions: async (
      currentTask: TaskRecord,
      target: { channelType: 2; channelId: string },
      args: Record<string, unknown>,
      _signal: AbortSignal,
      _toolCallId?: string,
      audience?: "owner",
    ) => {
      questionCount += 1;
      const requested = args.questions as Array<{
        id: string;
        question: string;
        options: Array<{ id: string; label: string }>;
        multi: boolean;
        allowFreeText: boolean;
      }>;
      const question = requested[0]!;
      const questionId = `owner-answer-${questionCount}`;
      store.createQuestion({
        id: questionId,
        taskId: currentTask.id,
        botUid,
        channelType: target.channelType,
        channelId: target.channelId,
        payload: JSON.stringify({
          sourceId: question.id,
          question: question.question,
          options: question.options,
          multi: question.multi,
          allowFreeText: question.allowFreeText,
          ...(audience === "owner" ? { audience } : {}),
        }),
      });
      if (!store.answerQuestion(questionId, botUid, target, "1", ownerUid)) {
        throw new Error("persisted owner answer did not land");
      }
      return "owner response persisted";
    },
  } as unknown as HostToolHost;
  const tool = createHostTools(host, task).find((candidate) => candidate.name === "octo_management");
  if (tool === undefined) throw new Error("management host tool was not constructed");

  return {
    root,
    entryPath,
    workspaceRoot: ownedRoot,
    store,
    tool,
    deleteCount: () => deleteCount,
    remoteThreadExists: () => remoteThread !== null,
    deleteStarted,
    releaseDelete: () => releaseDelete(),
    lockCount: () => lockCount,
    questionCount: () => questionCount,
    async close() {
      store.close();
      await rm(root, { recursive: true, force: true });
    },
  };
}

async function management(scenario: Scenario, args: Record<string, unknown>, toolCallId: string): Promise<Record<string, unknown>> {
  const result = await scenario.tool.execute(args, new AbortController().signal, toolCallId);
  return JSON.parse(result) as Record<string, unknown>;
}

async function prepareOwnerApprovedPlan(scenario: Scenario, callId: string): Promise<string> {
  const verification = await management(scenario, {
    action: "thread-create-reconcile",
    mode: "verify",
    task_id: taskId,
    operation_id: operationId,
  }, `${callId}-verify`);
  expect((verification.evidence as Record<string, unknown>).remoteProof).toMatchObject({ kind: "exact-thread-read", channelId });
  expect(scenario.deleteCount()).toBe(0);

  const preview = await management(scenario, {
    action: "thread-create-reconcile",
    mode: "preview",
    task_id: taskId,
    operation_id: operationId,
  }, `${callId}-preview`);
  expect(preview.authorization).toBe("owner approved");
  expect(scenario.questionCount()).toBe(1);
  const [approval] = scenario.store.listTaskQuestions(approvalTaskId);
  if (approval === undefined) throw new Error("Loop owner approval question was not persisted");
  expect(JSON.parse(approval.payload)).toMatchObject({ audience: "owner" });
  return preview.plan_id as string;
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await stat(path);
    return true;
  } catch (error) {
    if (error instanceof Error && "code" in error && (error as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw error;
  }
}

test("host reconciliation verifies, owner-approves the exact preview, cleans only owned paths, retires history, and allows retry", async () => {
  const scenario = await createScenario();
  try {
    const planId = await prepareOwnerApprovedPlan(scenario, "happy-path");
    const execution = await management(scenario, {
      action: "thread-create-reconcile",
      mode: "execute",
      plan_id: planId,
    }, "happy-path-execute");

    expect(execution).toMatchObject({
      state: "settled",
      remote_delete: "confirmed",
      local_cleanup: "complete",
      operation_retired: true,
    });
    expect(scenario.deleteCount()).toBe(1);
    expect(scenario.remoteThreadExists()).toBe(false);
    expect(await pathExists(scenario.entryPath)).toBe(false);
    expect(await pathExists(scenario.workspaceRoot)).toBe(false);
    expect(scenario.store.getLoopThreadCreation(key)).toBeNull();
    expect(scenario.store.listLoopThreadCreationAttempts(key)).toMatchObject([
      { operationId, state: "superseded", threadChannelId: channelId },
    ]);

    expect(scenario.store.reserveLoopThreadCreation(key, "retry-after-reconciliation")).toMatchObject({
      operationId: "retry-after-reconciliation",
      state: "reserved",
    });
  } finally {
    await scenario.close();
  }
});

test("host reconciliation blocks before remote deletion when owned workspace paths cannot be leased", async () => {
  const scenario = await createScenario({ lockAvailable: false });
  try {
    const planId = await prepareOwnerApprovedPlan(scenario, "blocked-lock");
    const execution = await management(scenario, {
      action: "thread-create-reconcile",
      mode: "execute",
      plan_id: planId,
    }, "blocked-lock-execute");

    expect(execution).toMatchObject({ state: "blocked" });
    expect(scenario.lockCount()).toBe(1);
    expect(scenario.deleteCount()).toBe(0);
    expect(scenario.remoteThreadExists()).toBe(true);
    expect(await pathExists(scenario.entryPath)).toBe(true);
    expect(scenario.store.getLoopThreadCreation(key)).toMatchObject({ operationId, state: "allocated", threadChannelId: channelId });
  } finally {
    await scenario.close();
  }
});

test("concurrent host execute requests share one durable deletion attempt", async () => {
  const scenario = await createScenario({ deleteBehavior: "wait" });
  try {
    const planId = await prepareOwnerApprovedPlan(scenario, "concurrent");
    const firstExecution = management(scenario, {
      action: "thread-create-reconcile",
      mode: "execute",
      plan_id: planId,
    }, "concurrent-execute-first");
    await scenario.deleteStarted;

    const duplicate = await management(scenario, {
      action: "thread-create-reconcile",
      mode: "execute",
      plan_id: planId,
    }, "concurrent-execute-second");
    expect(duplicate.state).toBe("unknown");
    expect(scenario.deleteCount()).toBe(1);

    scenario.releaseDelete();
    expect(await firstExecution).toMatchObject({ state: "settled", operation_retired: true });
    expect(scenario.deleteCount()).toBe(1);
    expect(scenario.remoteThreadExists()).toBe(false);
  } finally {
    scenario.releaseDelete();
    await scenario.close();
  }
});

test("ambiguous remote-delete failure stays unknown and a repeated host call never replays it", async () => {
  const scenario = await createScenario({ deleteBehavior: "ambiguous-failure" });
  try {
    const planId = await prepareOwnerApprovedPlan(scenario, "ambiguous-delete");
    const execution = await management(scenario, {
      action: "thread-create-reconcile",
      mode: "execute",
      plan_id: planId,
    }, "ambiguous-delete-execute-first");
    expect(execution).toMatchObject({ state: "unknown" });
    expect(scenario.deleteCount()).toBe(1);
    expect(scenario.store.getLoopThreadCreation(key)).toMatchObject({ operationId, state: "allocated", threadChannelId: channelId });

    const repeated = await management(scenario, {
      action: "thread-create-reconcile",
      mode: "execute",
      plan_id: planId,
    }, "ambiguous-delete-execute-second");
    expect(repeated.state).toBe("unknown");
    expect(scenario.deleteCount()).toBe(1);
    expect(scenario.remoteThreadExists()).toBe(true);
    expect(await pathExists(scenario.entryPath)).toBe(true);
  } finally {
    await scenario.close();
  }
});

test("legacy ownership without a persisted process identity is not considered safe to reconcile", async () => {
  const scenario = await createScenario({ legacyProcessRecord: true });
  try {
    const verification = await management(scenario, {
      action: "thread-create-reconcile",
      mode: "verify",
      task_id: taskId,
      operation_id: operationId,
    }, "legacy-process-evidence");
    expect(verification.evidence).toMatchObject({ eligible: false });
    expect(scenario.questionCount()).toBe(0);
    expect(scenario.deleteCount()).toBe(0);
    expect(scenario.store.getLoopThreadCreation(key)).toMatchObject({ operationId, state: "allocated", threadChannelId: channelId });
  } finally {
    await scenario.close();
  }
});
