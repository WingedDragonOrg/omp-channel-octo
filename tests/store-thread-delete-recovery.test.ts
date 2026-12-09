import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChannelStore, openChannelStore } from "../src/store/index.ts";
import type { ChatTarget } from "../src/contracts.ts";

const botUid = "thread-delete-recovery-bot";
const thread = (channelId: string): ChatTarget => ({ channelType: 5, channelId });

async function withStore<T>(work: (store: ChannelStore, stateDir: string) => T | Promise<T>): Promise<T> {
  const stateDir = await mkdtemp(join(tmpdir(), "oco-thread-delete-ledger-"));
  const store = await openChannelStore(stateDir);
  try {
    return await work(store, stateDir);
  } finally {
    store.close();
    await rm(stateDir, { recursive: true, force: true });
  }
}

test("cleanup recovery keeps unknown remote and confirmed remote/local unknown distinct", () =>
  withStore((store) => {
    const reserved = store.reserveThreadWorkspaceCleanup({
      id: "reserved-delete",
      botUid,
      target: thread("group____reserved"),
    });
    expect(reserved).toMatchObject({ remoteOutcome: "pending", localOutcome: "pending", phase: "reserved" });
    store.markThreadWorkspaceCleanupUnknown(botUid, reserved.id);
    expect(store.getThreadWorkspaceCleanup(botUid, reserved.id)).toMatchObject({
      remoteOutcome: "unknown",
      localOutcome: "pending",
      phase: "unknown",
    });

    const cleaning = store.reserveThreadWorkspaceCleanup({
      id: "interrupted-cleanup",
      botUid,
      target: thread("group____cleaning"),
    });
    store.markThreadWorkspaceCleanupDeleted(botUid, cleaning.id);
    expect(store.getThreadWorkspaceCleanup(botUid, cleaning.id)).toMatchObject({
      remoteOutcome: "deleted",
      localOutcome: "pending",
      phase: "cleaning",
    });

    const recovered = new Map(store.recoverThreadWorkspaceCleanups(botUid).map((record) => [record.id, record]));
    expect(recovered.get(reserved.id)).toMatchObject({
      remoteOutcome: "unknown",
      localOutcome: "pending",
      phase: "unknown",
    });
    expect(recovered.get(cleaning.id)).toMatchObject({
      remoteOutcome: "deleted",
      localOutcome: "unknown",
      phase: "unknown",
    });
  }));

test("remote delete receipt survives ownership snapshot conflict without claiming local cleanup", () =>
  withStore((store) => {
    const target = thread("group____snapshot-conflict");
    const cleanup = store.reserveThreadWorkspaceCleanup({ id: "snapshot-conflict", botUid, target });
    store.saveThreadWorkspace({
      botUid,
      channelType: 5,
      channelId: target.channelId,
      layout: "single",
      status: "ready",
      entryPath: "/tmp/replaced-entry",
      workspaceRoot: null,
      projects: [],
      error: null,
    });

    expect(store.markThreadWorkspaceCleanupDeleted(botUid, cleanup.id)).toMatchObject({
      phase: "unknown",
      remoteOutcome: "deleted",
      localOutcome: "unknown",
      localResult: null,
    });
  }));

test("settlement durably stores the actual local cleanup result", () =>
  withStore((store) => {
    const cleanup = store.reserveThreadWorkspaceCleanup({
      id: "settled-delete",
      botUid,
      target: thread("group____settled"),
    });
    store.markThreadWorkspaceCleanupDeleted(botUid, cleanup.id);
    store.finishThreadWorkspaceCleanup(botUid, cleanup.id, "worktree removed; empty entry removed");

    expect(store.getThreadWorkspaceCleanup(botUid, cleanup.id)).toMatchObject({
      phase: "settled",
      remoteOutcome: "deleted",
      localOutcome: "settled",
      localResult: "worktree removed; empty entry removed",
    });
  }));
test("unknown local cleanup retains its known partial result", () =>
  withStore((store) => {
    const cleanup = store.reserveThreadWorkspaceCleanup({
      id: "partial-cleanup",
      botUid,
      target: thread("group____partial"),
    });
    store.markThreadWorkspaceCleanupDeleted(botUid, cleanup.id);
    store.markThreadWorkspaceCleanupUnknown(botUid, cleanup.id, "worktree removed; branch cleanup failed");

    expect(store.getThreadWorkspaceCleanup(botUid, cleanup.id)).toMatchObject({
      phase: "unknown",
      remoteOutcome: "deleted",
      localOutcome: "unknown",
      localResult: "worktree removed; branch cleanup failed",
    });
  }));


test("legacy cleanup phases migrate without guessing unknown outcomes", async () => {
  const stateDir = await mkdtemp(join(tmpdir(), "oco-thread-delete-migration-"));
  const db = new Database(join(stateDir, "channel.sqlite"));
  db.exec(`
    CREATE TABLE thread_workspace_cleanups (
      id TEXT PRIMARY KEY NOT NULL,
      bot_uid TEXT NOT NULL,
      channel_type INTEGER NOT NULL CHECK(channel_type = 5),
      channel_id TEXT NOT NULL,
      phase TEXT NOT NULL CHECK(phase IN ('reserved', 'cleaning', 'unknown', 'settled')),
      ownership_json TEXT,
      binding_json TEXT,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    );
  `);
  const insert = db.query(`
    INSERT INTO thread_workspace_cleanups(id, bot_uid, channel_type, channel_id, phase, created_at, updated_at)
    VALUES(?, ?, 5, ?, ?, 1, 1)
  `);
  for (const phase of ["reserved", "cleaning", "unknown", "settled"] as const) {
    insert.run(`legacy-${phase}`, botUid, `group____legacy-${phase}`, phase);
  }
  db.close();

  const store = await openChannelStore(stateDir);
  try {
    expect(store.getThreadWorkspaceCleanup(botUid, "legacy-reserved")).toMatchObject({
      phase: "reserved",
      remoteOutcome: "pending",
      localOutcome: "pending",
      localResult: null,
    });
    expect(store.getThreadWorkspaceCleanup(botUid, "legacy-cleaning")).toMatchObject({
      phase: "cleaning",
      remoteOutcome: "deleted",
      localOutcome: "pending",
      localResult: null,
    });
    expect(store.getThreadWorkspaceCleanup(botUid, "legacy-unknown")).toMatchObject({
      phase: "unknown",
      remoteOutcome: "unknown",
      localOutcome: "unknown",
      localResult: null,
    });
    expect(store.getThreadWorkspaceCleanup(botUid, "legacy-settled")).toMatchObject({
      phase: "settled",
      remoteOutcome: "deleted",
      localOutcome: "settled",
      localResult: null,
    });
  } finally {
    store.close();
    await rm(stateDir, { recursive: true, force: true });
  }
});

function insertLoopDeletionEvidence(
  path: string,
  evidence: {
    id: string;
    botUid: string;
    groupId: string;
    channelId: string;
    cleanupId: string;
    remoteDeleteState: "confirmed" | "unknown";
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
        'settled', 'owner', ?, ?, 'complete', 1, ?, ?)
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
      evidence.remoteDeleteState,
      now,
      now,
    );
  } finally {
    db.close();
  }
}

test("Loop deletion evidence must match the exact bot, channel, cleanup id, and have no conflicts", () =>
  withStore((store, stateDir) => {
    const wrongTarget = thread("group____wrong-target");
    const wrongTargetCleanup = store.reserveThreadWorkspaceCleanup({
      id: "wrong-target-cleanup",
      botUid,
      target: wrongTarget,
    });
    insertLoopDeletionEvidence(join(stateDir, "channel.sqlite"), {
      id: "evidence-other-cleanup",
      botUid,
      groupId: "group",
      channelId: wrongTarget.channelId,
      cleanupId: "different-cleanup",
      remoteDeleteState: "confirmed",
    });
    expect(() => store.reconcileThreadWorkspaceCleanupDeleted(botUid, wrongTargetCleanup.id)).toThrow(
      "no exact confirmed Loop deletion evidence",
    );
    expect(store.getThreadWorkspaceCleanup(botUid, wrongTargetCleanup.id)?.remoteOutcome).toBe("pending");

    const wrongBot = thread("group____wrong-bot");
    const wrongBotCleanup = store.reserveThreadWorkspaceCleanup({
      id: "wrong-bot-cleanup",
      botUid,
      target: wrongBot,
    });
    insertLoopDeletionEvidence(join(stateDir, "channel.sqlite"), {
      id: "evidence-other-bot",
      botUid: "other-bot",
      groupId: "group",
      channelId: wrongBot.channelId,
      cleanupId: wrongBotCleanup.id,
      remoteDeleteState: "confirmed",
    });
    expect(() => store.reconcileThreadWorkspaceCleanupDeleted(botUid, wrongBotCleanup.id)).toThrow(
      "no exact confirmed Loop deletion evidence",
    );

    const conflicting = thread("group____conflicting");
    const conflictingCleanup = store.reserveThreadWorkspaceCleanup({
      id: "conflicting-cleanup",
      botUid,
      target: conflicting,
    });
    insertLoopDeletionEvidence(join(stateDir, "channel.sqlite"), {
      id: "evidence-conflicting-exact",
      botUid,
      groupId: "group",
      channelId: conflicting.channelId,
      cleanupId: conflictingCleanup.id,
      remoteDeleteState: "confirmed",
    });
    insertLoopDeletionEvidence(join(stateDir, "channel.sqlite"), {
      id: "evidence-conflicting-other",
      botUid,
      groupId: "group",
      channelId: conflicting.channelId,
      cleanupId: "another-cleanup",
      remoteDeleteState: "unknown",
    });
    expect(() => store.reconcileThreadWorkspaceCleanupDeleted(botUid, conflictingCleanup.id)).toThrow(
      "conflicting Loop deletion evidence",
    );
    expect(store.getThreadWorkspaceCleanup(botUid, conflictingCleanup.id)?.remoteOutcome).toBe("pending");

    const valid = thread("group____valid-evidence");
    const validCleanup = store.reserveThreadWorkspaceCleanup({
      id: "valid-cleanup",
      botUid,
      target: valid,
    });
    insertLoopDeletionEvidence(join(stateDir, "channel.sqlite"), {
      id: "evidence-valid",
      botUid,
      groupId: "group",
      channelId: valid.channelId,
      cleanupId: validCleanup.id,
      remoteDeleteState: "confirmed",
    });
    expect(store.reconcileThreadWorkspaceCleanupDeleted(botUid, validCleanup.id)).toMatchObject({
      phase: "cleaning",
      remoteOutcome: "deleted",
      localOutcome: "pending",
    });
  }));
