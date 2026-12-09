import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { access, mkdir } from "node:fs/promises";
import { join } from "node:path";
import type { ThreadSummary, WorktreeRemovalOutcome, WorktreeRemovalRequest } from "../src/contracts.ts";
import { ChannelStore } from "../src/store/index.ts";
import type { ThreadWorkspaceRecord } from "../src/store/store-records.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  FakeTransport,
  FakeWorktrees,
  inbound,
  type CoreHarness,
  type FakePrompt,
  waitForStatus,
} from "./fixtures/core-fakes.ts";

const GROUP_ID = "group-tools";
const OTHER_GROUP_ID = "group-delete-recovery-independent";
const SHORT_ID = "delete-recovery-topic";
const GROUP_TARGET = { channelType: 2 as const, channelId: GROUP_ID };
const OTHER_GROUP_TARGET = { channelType: 2 as const, channelId: OTHER_GROUP_ID };

interface ToolOutcome {
  readonly value?: string;
  readonly error?: string;
}

interface ScheduledToolCall {
  readonly args: Record<string, unknown>;
  readonly controller: AbortController;
  readonly promise: Promise<ToolOutcome>;
}
interface ManagementDriver {
  readonly prompt: FakePrompt;
  readonly prompted: string[];
  schedule(args: Record<string, unknown>, messageId: string): ScheduledToolCall;
}

function createManagementDriver(): ManagementDriver {
  const queued = new Map<string, {
    args: Record<string, unknown>;
    controller: AbortController;
    resolve: (outcome: ToolOutcome) => void;
  }>();
  const prompted: string[] = [];
  const prompt: FakePrompt = async ({ promptContext, text }) => {
    prompted.push(text);
    const pending = queued.get(text);
    if (pending === undefined) return;
    const management = (promptContext?.tools ?? []).find(({ name }) => name === "octo_management");
    if (management === undefined) {
      pending.resolve({ error: "management tool missing" });
      return;
    }
    try {
      pending.resolve({ value: await management.execute(pending.args, pending.controller.signal) });
    } catch (error) {
      pending.resolve({ error: error instanceof Error ? error.message : String(error) });
    }
  };
  return {
    prompt,
    prompted,
    schedule(args, messageId) {
      const text = `recovery-tool:${messageId}`;
      const controller = new AbortController();
      const completion = Promise.withResolvers<ToolOutcome>();
      queued.set(text, { args, controller, resolve: completion.resolve });
      return { args, controller, promise: completion.promise };
    },
  };
}

async function runManagement(
  harness: CoreHarness,
  driver: ManagementDriver,
  args: Record<string, unknown>,
  messageId: string,
): Promise<ToolOutcome> {
  const scheduled = driver.schedule(args, messageId);
  const text = `recovery-tool:${messageId}`;
  await harness.service.submitInbound(inbound({
    ...GROUP_TARGET,
    messageId,
    senderId: "owner-1",
    text,
    mentionedUserIds: [harness.bot.uid],
  }));
  const outcome = await scheduled.promise;
  await waitForStatus(harness.service, GROUP_TARGET, status => status.state === "completed");
  return outcome;
}

async function withStore<T>(harness: CoreHarness, work: (store: ChannelStore) => T | Promise<T>): Promise<T> {
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    return await work(store);
  } finally {
    store.close();
  }
}

async function seedOwnedThread(
  harness: CoreHarness,
  shortId: string,
  bindingCwd = join(harness.root, `${shortId}-binding`),
): Promise<{ readonly channelId: string; readonly worktreePath: string; readonly bindingCwd: string }> {
  const channelId = `${GROUP_ID}____${shortId}`;
  const repo = join(harness.root, `${shortId}-repo`);
  const worktreePath = join(harness.root, `${shortId}-worktree`);
  await mkdir(repo, { recursive: true });
  await mkdir(worktreePath, { recursive: true });
  await mkdir(bindingCwd, { recursive: true });
  const record: ThreadWorkspaceRecord = {
    botUid: harness.bot.uid,
    channelType: 5,
    channelId,
    layout: "single",
    status: "ready",
    entryPath: null,
    workspaceRoot: null,
    projects: [{
      name: shortId,
      repo,
      path: worktreePath,
      branch: `thread-${shortId}`,
      created: true,
    }],
    error: null,
  };
  await withStore(harness, store => {
    store.ensureBinding({
      botUid: harness.bot.uid,
      channelType: 5,
      channelId,
      cwd: bindingCwd,
      sessionId: `session-${shortId}`,
      sessionFile: null,
      cwdPinned: true,
    });
    store.saveThreadWorkspace(record);
  });
  return { channelId, worktreePath, bindingCwd };
}
async function rebindThread(harness: CoreHarness, channelId: string, cwd: string): Promise<void> {
  await mkdir(cwd, { recursive: true });
  await withStore(harness, store => store.ensureBinding({
    botUid: harness.bot.uid,
    channelType: 5,
    channelId,
    cwd,
    sessionId: `rebound-${channelId}`,
    sessionFile: null,
    cwdPinned: true,
  }));
}

async function seedGroupBinding(harness: CoreHarness, channelId: string, cwd: string): Promise<void> {
  await mkdir(cwd, { recursive: true });
  await withStore(harness, store => store.ensureBinding({
    botUid: harness.bot.uid,
    channelType: 2,
    channelId,
    cwd,
    sessionId: `session-${channelId}`,
    sessionFile: null,
    cwdPinned: true,
  }));
}

function threadSummary(shortId: string): ThreadSummary {
  return {
    shortId,
    groupId: GROUP_ID,
    channelId: `${GROUP_ID}____${shortId}`,
    name: `Topic ${shortId}`,
    creatorUid: "owner-1",
    status: 1,
    memberCount: 1,
    messageCount: 0,
    createdAt: "2026-12-01T00:00:00.000Z",
    updatedAt: "2026-12-01T00:00:00.000Z",
  };
}
function insertLoopDeleteEvidence(
  path: string,
  evidence: {
    readonly id: string;
    readonly botUid: string;
    readonly groupId: string;
    readonly channelId: string;
    readonly cleanupId: string;
  },
): void {
  const db = new Database(path);
  try {
    const now = Date.now();
    db.query(`
      INSERT INTO loop_thread_reconciliations(
        id, bot_uid, group_id, workspace_id, task_id, approval_task_id, operation_id,
        thread_channel_id, creation_binding_version, creation_route_version, binding_version,
        route_version, route_thread_channel_id, plan_json, plan_hash, approval_source_id,
        approval_question, state, authorized_by, cleanup_id, remote_delete_state,
        cleanup_state, version, created_at, updated_at
      ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, 1, 0, 1, 0, NULL, '{}', ?, ?, 'approval',
        'settled', 'owner', ?, 'confirmed', 'complete', 1, ?, ?)
    `).run(
      evidence.id,
      evidence.botUid,
      evidence.groupId,
      `workspace-${evidence.id}`,
      `task-${evidence.id}`,
      `approval-task-${evidence.id}`,
      `operation-${evidence.id}`,
      evidence.channelId,
      `plan-${evidence.id}`,
      `approval-source-${evidence.id}`,
      evidence.cleanupId,
      now,
      now,
    );
  } finally {
    db.close();
  }
}

function outcomeFields(output: string): {
  readonly remoteOutcome: unknown;
  readonly localOutcome: unknown;
  readonly localResult: unknown;
} {
  const parsed = JSON.parse(output) as { records?: unknown };
  if (!Array.isArray(parsed.records)) throw new Error("inspect response is missing records");
  expect(parsed.records).toHaveLength(1);
  const record = parsed.records[0] as Record<string, unknown>;
  expect(record).toHaveProperty("remoteOutcome");
  expect(record).toHaveProperty("localOutcome");
  expect(record).toHaveProperty("localResult");
  return {
    remoteOutcome: record.remoteOutcome,
    localOutcome: record.localOutcome,
    localResult: record.localResult,
  };
}

function expectOutcomes(output: string, remote: string, local: string): void {
  const fields = outcomeFields(output);
  expect(fields.remoteOutcome).toBe(remote);
  expect(fields.localOutcome).toBe(local);
  expect(fields.localResult === null || typeof fields.localResult === "string").toBe(true);
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

class RecoveryTransport extends FakeTransport {
  loseNextDeleteAcknowledgement = false;
  afterDelete: (() => void | Promise<void>) | undefined;
  readFailure: Error | undefined;
  readonly remoteReads: Array<{ action: "thread-info" | "list-threads"; groupId: string; shortId: string | null }> = [];

  override async deleteThread(
    groupId: string,
    shortId: string,
    signal?: AbortSignal,
    options?: { freshConnection?: boolean },
  ): Promise<void> {
    await super.deleteThread(groupId, shortId, signal, options);
    await this.afterDelete?.();
    if (this.loseNextDeleteAcknowledgement) {
      this.loseNextDeleteAcknowledgement = false;
      throw new Error("connection reset after remote delete committed");
    }
  }

  override async getThread(groupId: string, shortId: string, signal?: AbortSignal): Promise<ThreadSummary> {
    this.remoteReads.push({ action: "thread-info", groupId, shortId });
    if (this.readFailure !== undefined) throw this.readFailure;
    return super.getThread(groupId, shortId, signal);
  }

  override async listThreads(groupId: string, signal?: AbortSignal): Promise<ThreadSummary[]> {
    this.remoteReads.push({ action: "list-threads", groupId, shortId: null });
    if (this.readFailure !== undefined) throw this.readFailure;
    return super.listThreads(groupId, signal);
  }
}

class InterruptedRemovalWorktrees extends FakeWorktrees {
  readonly removalStarted = Promise.withResolvers<void>();

  override async remove(
    request: WorktreeRemovalRequest,
    signal?: AbortSignal,
  ): Promise<WorktreeRemovalOutcome> {
    this.removals.push({ ...request });
    this.removalStarted.resolve();
    if (signal === undefined) throw new Error("fixture removal requires an abort signal");
    const interrupted = Promise.withResolvers<void>();
    if (signal.aborted) interrupted.reject(new Error("fixture removal interrupted"));
    else signal.addEventListener("abort", () => interrupted.reject(new Error("fixture removal interrupted")), { once: true });
    await interrupted.promise;
    throw new Error("fixture removal unexpectedly resumed");
  }
}

test("lost DELETE acknowledgement remains unknown after restart; inspect survives 404/offline and same-cwd work remains runnable", async () => {
  const transport = new RecoveryTransport();
  transport.loseNextDeleteAcknowledgement = true;
  transport.setThreads(GROUP_ID, [threadSummary(SHORT_ID)]);
  const firstDriver = createManagementDriver();
  let harness: CoreHarness | undefined;
  try {
    harness = await createCoreHarness({
      transport,
      prompt: firstDriver.prompt,
      allowedGroupIds: [GROUP_ID, OTHER_GROUP_ID],
    });
    const sharedCwd = join(harness.root, "rebound-user-cwd");
    const seeded = await seedOwnedThread(harness, SHORT_ID);
    await rebindThread(harness, seeded.channelId, sharedCwd);
    await seedGroupBinding(harness, OTHER_GROUP_ID, sharedCwd);

    const failedDelete = await runManagement(harness, firstDriver, {
      action: "thread-delete",
      short_id: SHORT_ID,
    }, "delete-lost-ack");
    expect(failedDelete.error).toContain("connection reset after remote delete committed");
    expect(transport.managementCalls.filter(call => call.action === "thread-delete")).toEqual([
      { action: "thread-delete", groupId: GROUP_ID, shortId: SHORT_ID },
    ]);
    expect(await pathExists(seeded.worktreePath)).toBe(true);

    const root = harness.root;
    await closeCoreHarness(harness, { remove: false });
    const restartedDriver = createManagementDriver();
    harness = await createCoreHarness({
      root,
      transport,
      prompt: restartedDriver.prompt,
      allowedGroupIds: [GROUP_ID, OTHER_GROUP_ID],
    });

    transport.readFailure = Object.assign(new Error("remote thread lookup returned 404"), {
      status: 404,
      code: "err.client.not_found",
    });
    await runManagement(harness, restartedDriver, {
      action: "thread-delete-reconcile",
      mode: "verify",
      short_id: SHORT_ID,
    }, "verify-missing-after-delete");
    const after404 = await runManagement(harness, restartedDriver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: SHORT_ID,
    }, "inspect-after-404");
    expect(after404.value).toBeDefined();
    expectOutcomes(after404.value!, "unknown", "pending");

    transport.readFailure = new Error("remote thread lookup is offline");
    const readsBeforeInspect = transport.remoteReads.length;
    const offlineInspect = await runManagement(harness, restartedDriver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: SHORT_ID,
    }, "inspect-offline");
    expect(offlineInspect.value).toBeDefined();
    expectOutcomes(offlineInspect.value!, "unknown", "pending");
    expect(transport.remoteReads).toHaveLength(readsBeforeInspect);

    await harness.service.submitInbound(inbound({
      ...OTHER_GROUP_TARGET,
      messageId: "same-cwd-independent-task",
      senderId: "owner-1",
      text: "same-cwd-independent-task",
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForStatus(harness.service, OTHER_GROUP_TARGET, status => status.state === "completed");
    expect(restartedDriver.prompted).toContain("same-cwd-independent-task");
    expect(transport.managementCalls.filter(call => call.action === "thread-delete")).toHaveLength(1);
  } finally {
    if (harness !== undefined) await closeCoreHarness(harness);
  }
});

test("a successful remote delete stays deleted when local cleanup is interrupted", async () => {
  const transport = new RecoveryTransport();
  transport.setThreads(GROUP_ID, [threadSummary(SHORT_ID)]);
  const worktrees = new InterruptedRemovalWorktrees("/unused");
  const driver = createManagementDriver();
  let harness: CoreHarness | undefined;
  try {
    harness = await createCoreHarness({
      transport,
      prompt: driver.prompt,
      worktrees,
      allowedGroupIds: [GROUP_ID],
    });
    const seeded = await seedOwnedThread(harness, SHORT_ID);
    const scheduled = driver.schedule({ action: "thread-delete", short_id: SHORT_ID }, "delete-interrupted-local");
    await harness.service.submitInbound(inbound({
      ...GROUP_TARGET,
      messageId: "delete-interrupted-local",
      senderId: "owner-1",
      text: "recovery-tool:delete-interrupted-local",
      mentionedUserIds: [harness.bot.uid],
    }));
    await worktrees.removalStarted.promise;
    scheduled.controller.abort(new Error("fixture interrupts local cleanup"));
    await scheduled.promise;
    await waitForStatus(harness.service, GROUP_TARGET, status => status.state === "completed");
    expect(transport.managementCalls.filter(call => call.action === "thread-delete")).toHaveLength(1);
    expect(await pathExists(seeded.worktreePath)).toBe(true);

    const root = harness.root;
    await closeCoreHarness(harness, { remove: false });
    const restartedDriver = createManagementDriver();
    harness = await createCoreHarness({
      root,
      transport,
      prompt: restartedDriver.prompt,
      allowedGroupIds: [GROUP_ID],
    });
    const inspected = await runManagement(harness, restartedDriver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: SHORT_ID,
    }, "inspect-interrupted-local");
    expect(inspected.value).toBeDefined();
    expectOutcomes(inspected.value!, "deleted", "unknown");
    expect(outcomeFields(inspected.value!).localResult).toEqual(
      expect.stringContaining("fixture removal interrupted"),
    );
    expect(transport.managementCalls.filter(call => call.action === "thread-delete")).toHaveLength(1);
  } finally {
    if (harness !== undefined) await closeCoreHarness(harness);
  }
});

test("a direct DELETE success is recorded even when the local ownership snapshot conflicts", async () => {
  const transport = new RecoveryTransport();
  transport.setThreads(GROUP_ID, [threadSummary(SHORT_ID)]);
  const worktrees = new FakeWorktrees("/unused");
  const driver = createManagementDriver();
  let harness: CoreHarness | undefined;
  try {
    harness = await createCoreHarness({ transport, prompt: driver.prompt, worktrees, allowedGroupIds: [GROUP_ID] });
    const seeded = await seedOwnedThread(harness, SHORT_ID);
    const replacementCwd = join(harness.root, "replacement-user-cwd");
    await mkdir(replacementCwd, { recursive: true });
    transport.afterDelete = () => withStore(harness!, store => store.ensureBinding({
      botUid: harness!.bot.uid,
      channelType: 5,
      channelId: seeded.channelId,
      cwd: replacementCwd,
      sessionId: "replacement-session",
      sessionFile: null,
      cwdPinned: true,
    }));

    await runManagement(harness, driver, { action: "thread-delete", short_id: SHORT_ID }, "delete-snapshot-conflict");
    const inspected = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: SHORT_ID,
    }, "inspect-snapshot-conflict");
    expect(inspected.value).toBeDefined();
    expectOutcomes(inspected.value!, "deleted", "unknown");
    expect(worktrees.removals).toHaveLength(0);
    expect(await pathExists(seeded.worktreePath)).toBe(true);
  } finally {
    if (harness !== undefined) await closeCoreHarness(harness);
  }
});

test("pre-outcome legacy unknown remains unknown when GET finds the thread; normal and force deletion remain distinct", async () => {
  const transport = new RecoveryTransport();
  transport.setThreads(GROUP_ID, [threadSummary(SHORT_ID), threadSummary("normal-topic"), threadSummary("force-topic")]);
  const driver = createManagementDriver();
  let harness: CoreHarness | undefined;
  try {
    harness = await createCoreHarness({ transport, prompt: driver.prompt, allowedGroupIds: [GROUP_ID] });
    const legacy = await seedOwnedThread(harness, SHORT_ID);
    const normalThread = await seedOwnedThread(harness, "normal-topic");
    await seedOwnedThread(harness, "force-topic");
    await withStore(harness, store => {
      store.reserveThreadWorkspaceCleanup({
        id: "legacy-thread-delete-unknown",
        botUid: harness!.bot.uid,
        target: { channelType: 5, channelId: legacy.channelId },
      });
      store.markThreadWorkspaceCleanupUnknown(harness!.bot.uid, "legacy-thread-delete-unknown");
    });

    await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "verify",
      short_id: SHORT_ID,
    }, "verify-present-legacy-unknown");
    const stillUnknown = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: SHORT_ID,
    }, "inspect-present-legacy-unknown");
    expect(stillUnknown.value).toBeDefined();
    expect(outcomeFields(stillUnknown.value!).remoteOutcome).toBe("unknown");

    const normal = await runManagement(harness, driver, {
      action: "thread-delete",
      short_id: "normal-topic",
    }, "delete-normal-mode");
    expect(normal.error).toBeUndefined();
    expect(normal.value).toContain("已删除线程 normal-topic");
    const forced = await runManagement(harness, driver, {
      action: "thread-delete",
      short_id: "force-topic",
      force: true,
    }, "delete-force-mode");
    expect(forced.error).toBeUndefined();
    expect(forced.value).toContain("已删除线程 force-topic");
    const normalInspection = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: "normal-topic",
    }, "inspect-normal-mode");
    const forceInspection = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: "force-topic",
    }, "inspect-force-mode");
    expect(normalInspection.value).toBeDefined();
    expectOutcomes(normalInspection.value!, "deleted", "settled");
    expect(forceInspection.value).toBeDefined();
    expectOutcomes(forceInspection.value!, "deleted", "settled");
    const requests = harness.worktrees?.removals ?? [];
    expect(requests.map(request => ({ path: request.path, force: request.force }))).toEqual([
      { path: normalThread.worktreePath, force: false },
      { path: join(harness.root, "force-topic-worktree"), force: true },
    ]);
    expect(transport.managementCalls.filter(call => call.action === "thread-delete").map(call => call.shortId)).toEqual([
      "normal-topic",
      "force-topic",
    ]);
  } finally {
    if (harness !== undefined) await closeCoreHarness(harness);
  }
});
test("verify rejects exact persisted DELETE evidence while the same thread still exists, then recognizes it when GET is unavailable", async () => {
  const transport = new RecoveryTransport();
  transport.setThreads(GROUP_ID, [threadSummary(SHORT_ID), threadSummary("evidence-confirmed-topic")]);
  const driver = createManagementDriver();
  let harness: CoreHarness | undefined;
  try {
    harness = await createCoreHarness({ transport, prompt: driver.prompt, allowedGroupIds: [GROUP_ID] });
    const presentThread = await seedOwnedThread(harness, SHORT_ID);
    const unavailableThread = await seedOwnedThread(harness, "evidence-confirmed-topic");
    const presentCleanupId = "thread-delete:confirmed-but-conflicting-get";
    const unavailableCleanupId = "thread-delete:confirmed-and-get-failed";
    await withStore(harness, store => {
      const records = [
        { id: presentCleanupId, channelId: presentThread.channelId },
        { id: unavailableCleanupId, channelId: unavailableThread.channelId },
      ];
      for (const { id, channelId } of records) {
        store.reserveThreadWorkspaceCleanup({
          id,
          botUid: harness!.bot.uid,
          target: { channelType: 5, channelId },
        });
        store.markThreadWorkspaceCleanupUnknown(harness!.bot.uid, id);
      }
    });
    const databasePath = join(harness.stateDir, "channel.sqlite");
    insertLoopDeleteEvidence(databasePath, {
      id: "loop-evidence-present-thread",
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      channelId: presentThread.channelId,
      cleanupId: presentCleanupId,
    });
    insertLoopDeleteEvidence(databasePath, {
      id: "loop-evidence-get-unavailable",
      botUid: harness.bot.uid,
      groupId: GROUP_ID,
      channelId: unavailableThread.channelId,
      cleanupId: unavailableCleanupId,
    });

    const conflictingVerify = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "verify",
      short_id: SHORT_ID,
    }, "verify-exact-evidence-with-present-thread");
    expect(conflictingVerify.error).toBeUndefined();
    expect(conflictingVerify.value).toBeDefined();
    const conflict = JSON.parse(conflictingVerify.value!) as {
      remote_get: { state: string; identity: { group_id: string; short_id: string; channel_id: string } };
      reconciliation: { applied: boolean };
    };
    expect(conflict.remote_get).toEqual({
      state: "present",
      identity: { group_id: GROUP_ID, short_id: SHORT_ID, channel_id: presentThread.channelId },
    });
    expect(conflict.reconciliation.applied).toBe(false);
    expectOutcomes(conflictingVerify.value!, "unknown", "pending");

    transport.readFailure = new Error("remote thread GET unavailable");
    const readsBeforeInspect = transport.remoteReads.length;
    const offlineInspect = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: "evidence-confirmed-topic",
    }, "inspect-authoritative-evidence-offline");
    expect(offlineInspect.error).toBeUndefined();
    expect(offlineInspect.value).toBeDefined();
    expectOutcomes(offlineInspect.value!, "unknown", "pending");
    expect(transport.remoteReads).toHaveLength(readsBeforeInspect);

    const evidenceVerify = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "verify",
      short_id: "evidence-confirmed-topic",
    }, "verify-authoritative-evidence-offline");
    expect(evidenceVerify.error).toBeUndefined();
    expect(evidenceVerify.value).toBeDefined();
    const accepted = JSON.parse(evidenceVerify.value!) as {
      remote_get: { state: string };
      reconciliation: { applied: boolean };
      records: Array<{ id: string; channelId: string; remoteOutcome: string; localOutcome: string }>;
    };
    expect(accepted.remote_get.state).toBe("failed");
    expect(accepted.reconciliation.applied).toBe(true);
    expect(accepted.records).toEqual([expect.objectContaining({
      id: unavailableCleanupId,
      channelId: unavailableThread.channelId,
      remoteOutcome: "deleted",
      localOutcome: "pending",
    })]);
    const afterReconciliation = await runManagement(harness, driver, {
      action: "thread-delete-reconcile",
      mode: "inspect",
      short_id: "evidence-confirmed-topic",
    }, "inspect-reconciled-evidence-offline");
    expect(afterReconciliation.value).toBeDefined();
    expectOutcomes(afterReconciliation.value!, "deleted", "pending");
    expect(transport.managementCalls.filter(call => call.action === "thread-delete")).toHaveLength(0);
  } finally {
    if (harness !== undefined) await closeCoreHarness(harness);
  }
});
