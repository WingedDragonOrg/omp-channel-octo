import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatTarget } from "../src/contracts.ts";
import { threadChannelId } from "../src/threads/thread-target.ts";
import type { LoopThreadReconciliationRecord } from "../src/store/store-loop.ts";
import {
  LOOP_THREAD_RECONCILIATION_APPROVE_LABEL,
  LOOP_THREAD_RECONCILIATION_REJECT_LABEL,
} from "../src/store/store-loop.ts";
import type { ThreadWorkspaceRecord } from "../src/store/store-records.ts";
import type { LoopTaskKey, LoopWorkspace } from "../src/loop/types.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
const botUid = "loop-reconcile-test-bot";
const ownerUid = "loop-reconcile-test-owner";
const groupId = "loop-reconcile-test-group";
const workspace: LoopWorkspace = { workspaceId: "reconcile-workspace", name: "Reconcile", slug: "reconcile" };
const mainTarget: ChatTarget = { channelType: 2, channelId: groupId };
const key: LoopTaskKey = {
  botUid,
  groupId,
  workspaceId: workspace.workspaceId,
  taskId: "loop-task-reconcile",
};
const operationId = "create-operation-1";
const channelId = threadChannelId(groupId, "failed-create");
const approvalTaskId = "approval-host-task";

async function withStore(run: (store: ChannelStore) => Promise<void>): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "omp-loop-reconciliation-"));
  let store: ChannelStore | undefined;
  try {
    store = await openChannelStore(root);
    store.setOwnerId(botUid, ownerUid);
    store.bindLoopWorkspace(botUid, groupId, workspace, []);
    store.reserveLoopThreadCreation(key, operationId);
    store.recordLoopThreadAllocated(key, operationId, channelId);
    await run(store);
  } finally {
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
}

function planInput(store: ChannelStore, id: string) {
  const binding = store.getLoopBinding(botUid, groupId)!;
  const route = store.getLoopTaskRoute(key);
  return store.createLoopThreadReconciliation({
    id,
    key,
    operationId,
    threadChannelId: channelId,
    approvalTaskId: `${approvalTaskId}:${id}`,
    bindingVersion: binding.version,
    routeVersion: route?.version ?? 0,
    routeThreadChannelId: route?.threadChannelId ?? null,
    planJson: JSON.stringify({ channelId, resources: [], version: 1 }),
    planHash: `hash:${id}`,
    approvalSourceId: `source:${id}`,
    approvalQuestion: `Exact cleanup plan ${id}`,
    remoteDeleteState: "pending",
  });
}

function answerApproval(
  store: ChannelStore,
  plan: LoopThreadReconciliationRecord,
  questionId: string,
  answeredBy: string,
  payloadOverrides: Record<string, unknown> = {},
): void {
  const payload = {
    sourceId: plan.approvalSourceId,
    question: plan.approvalQuestion,
    options: [
      { id: "1", label: LOOP_THREAD_RECONCILIATION_APPROVE_LABEL },
      { id: "2", label: LOOP_THREAD_RECONCILIATION_REJECT_LABEL },
    ],
    multi: false,
    allowFreeText: false,
    ...payloadOverrides,
  };
  store.createQuestion({
    id: questionId,
    taskId: plan.approvalTaskId,
    botUid,
    channelType: 2,
    channelId: groupId,
    payload: JSON.stringify(payload),
  });
  expect(store.answerQuestion(questionId, botUid, mainTarget, "1", answeredBy)).toBe(true);
  expect(store.attachLoopThreadReconciliationQuestion(botUid, plan.id, questionId)).toBe(true);
}

function emptyWorkspaceOwnership(): ThreadWorkspaceRecord {
  return {
    botUid,
    channelType: 5,
    channelId,
    layout: "single",
    workspaceRoot: null,
    status: "ready",
    entryPath: null,
    projects: [],
    error: null,
  };
}

test("reconciliation approval requires a persisted owner answer to the exact non-free-text plan", async () => {
  await withStore(async (store) => {
    const nonOwnerPlan = planInput(store, "non-owner-plan");
    answerApproval(store, nonOwnerPlan, "question-non-owner", "not-the-owner");
    expect(store.authorizeLoopThreadReconciliation(botUid, nonOwnerPlan.id, "question-non-owner")).toBeNull();
    expect(store.getLoopThreadReconciliation(botUid, nonOwnerPlan.id)?.state).toBe("previewed");

    const mismatchedPlan = planInput(store, "mismatched-plan");
    answerApproval(store, mismatchedPlan, "question-mismatched", ownerUid, {
      sourceId: "a-different-plan",
    });
    expect(store.authorizeLoopThreadReconciliation(botUid, mismatchedPlan.id, "question-mismatched")).toBeNull();
    expect(store.getLoopThreadReconciliation(botUid, mismatchedPlan.id)?.state).toBe("previewed");

    const approvedPlan = planInput(store, "approved-plan");
    answerApproval(store, approvedPlan, "question-approved", ownerUid);
    expect(store.authorizeLoopThreadReconciliation(botUid, approvedPlan.id, "question-approved")).toMatchObject({
      state: "authorized",
      authorizedBy: ownerUid,
      questionId: "question-approved",
    });
  });
});

test("execution claim loses a route-version race and leaves the allocated operation untouched", async () => {
  await withStore(async (store) => {
    const plan = planInput(store, "route-race-plan");
    answerApproval(store, plan, "question-route-race", ownerUid);
    expect(store.authorizeLoopThreadReconciliation(botUid, plan.id, "question-route-race")?.state).toBe("authorized");

    store.bindLoopTask(key, `${groupId}____different-thread`);
    expect(store.claimLoopThreadReconciliation(botUid, plan.id, "question-route-race")).toBeNull();
    expect(store.getLoopThreadReconciliation(botUid, plan.id)?.state).toBe("stale");
    expect(store.getLoopThreadCreation(key)).toMatchObject({ operationId, state: "allocated", threadChannelId: channelId });
    expect(store.isLoopThreadReconciliationActive(key)).toBe(false);
  });
});

test("one execution claim owns cleanup, settles its tombstone once, and archives the retired attempt", async () => {
  await withStore(async (store) => {
    store.saveThreadWorkspace(emptyWorkspaceOwnership());
    const plan = planInput(store, "single-flight-plan");
    answerApproval(store, plan, "question-single-flight", ownerUid);
    expect(store.authorizeLoopThreadReconciliation(botUid, plan.id, "question-single-flight")?.state).toBe("authorized");

    expect(store.claimLoopThreadReconciliation(botUid, plan.id, "question-single-flight")?.state).toBe("executing");
    expect(store.claimLoopThreadReconciliation(botUid, plan.id, "question-single-flight")).toBeNull();
    expect(() => store.bindLoopTask(key, `${groupId}____another-thread`)).toThrow();
    expect(() => store.reserveLoopThreadCreation(key, "retry-too-early")).toThrow();

    const cleanupId = "reconcile-cleanup-single-flight";
    expect(store.recordLoopThreadReconciliationCleanupId(botUid, plan.id, cleanupId)).toBe(true);
    expect(store.markLoopThreadReconciliationRemoteDeleteIntent(botUid, plan.id)).toBe(true);
    const reservation = store.reserveThreadWorkspaceCleanup({
      id: cleanupId,
      botUid,
      target: { channelType: 5, channelId },
    });
    expect(reservation.phase).toBe("reserved");
    expect(store.markThreadWorkspaceCleanupDeleted(botUid, cleanupId).phase).toBe("cleaning");
    expect(store.confirmLoopThreadReconciliationRemoteDeleted(botUid, plan.id, cleanupId)).toBe(true);
    expect(store.recordLoopThreadReconciliationCleanupState(botUid, plan.id, "running")).toBe(true);
    store.finishThreadWorkspaceCleanup(botUid, cleanupId);
    expect(store.recordLoopThreadReconciliationCleanupState(botUid, plan.id, "complete")).toBe(true);

    expect(store.settleLoopThreadReconciliation(botUid, plan.id)).toBe(true);
    expect(store.settleLoopThreadReconciliation(botUid, plan.id)).toBe(true);
    expect(store.claimLoopThreadReconciliation(botUid, plan.id, "question-single-flight")).toBeNull();
    expect(store.getLoopThreadCreation(key)).toBeNull();
    expect(store.listLoopThreadCreationAttempts(key)).toMatchObject([
      { operationId, state: "superseded", threadChannelId: channelId },
    ]);
    expect(store.reserveLoopThreadCreation(key, "retry-after-settlement")).toMatchObject({
      operationId: "retry-after-settlement",
      state: "reserved",
    });
  });
});
test("execution claim detects a different Loop task binding the allocated thread during approval", async () => {
  await withStore(async (store) => {
    const plan = planInput(store, "shared-route-race-plan");
    answerApproval(store, plan, "question-shared-route-race", ownerUid);
    expect(store.authorizeLoopThreadReconciliation(botUid, plan.id, "question-shared-route-race")?.state).toBe("authorized");

    store.bindLoopTask({ ...key, taskId: "other-loop-task" }, channelId);
    expect(store.claimLoopThreadReconciliation(botUid, plan.id, "question-shared-route-race")).toBeNull();
    expect(store.getLoopThreadReconciliation(botUid, plan.id)?.state).toBe("stale");
    expect(store.getLoopThreadCreation(key)?.state).toBe("allocated");
  });
});
