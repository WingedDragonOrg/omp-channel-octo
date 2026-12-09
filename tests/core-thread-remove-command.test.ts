import { createHash } from "node:crypto";
import { expect, test } from "bun:test";
import { access, chmod, lstat, mkdir, rm, symlink, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import type {
  ThreadWorkspace,
  ThreadWorkspaceRequest,
  WorktreeMergePlan,
  WorktreeMergeRequest,
  WorktreeMergeSummary,
  WorktreePort,
  WorktreeRemovalOutcome,
  WorktreeRemovalRequest,
  WorktreeRemovalStep as RemovalStep,
  WorktrunkProbe,
} from "../src/contracts.ts";
import { ChannelStore } from "../src/store/index.ts";
import type { ThreadWorkspaceRecord } from "../src/store/store-records.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  inbound,
  type CoreHarness,
  type FakePrompt,
  FakeTransport,
  waitForStatus,
  submitAndWaitForIngressHandoff,
} from "./fixtures/core-fakes.ts";
import { createExecutionTracker, encodeExecutionSnapshot } from "../src/cards/execution-tracker.ts";
import { ThreadArchiveScheduler } from "../src/threads/thread-archive.ts";
import { splitUtf8 } from "../src/outbox.ts";

type ThreadTarget = { channelType: 5; channelId: string };
type RecordedRemovalRequest = Omit<WorktreeRemovalRequest, "lifecycle">;
type ProcessResult = "confirmed" | "not-spawned" | "not-started" | "unknown";
type RunRemovalProcess = (step: RemovalStep, result?: ProcessResult) => void;
type RemovalBehavior = (
  request: RecordedRemovalRequest,
  runProcess: RunRemovalProcess,
) => Promise<WorktreeRemovalOutcome>;

const REMOVE_GROUP = "group-tools";
const REMOVE_RECOVERY_BODY = "恢复中的正文待投递。";
const REMOVE_RECOVERY_RECEIPT = "确认本地清理回执；".repeat(400);
const REMOVE_RECOVERY_RECEIPT_ID = "remove-recovery-receipt";
const INCOMPLETE_WORKSPACE_NOTICE = "当前子区工作区未就绪或资源已缺失，未接收任务。";

function ownerMessage(
  harness: CoreHarness,
  target: ThreadTarget,
  messageId: string,
  text: string,
  senderId = "owner-1",
) {
  return inbound({
    ...target,
    messageId,
    senderId,
    text,
    mentionedUserIds: [harness.bot.uid],
  });
}

function removalCommand(
  harness: CoreHarness,
  target: ThreadTarget,
  messageId: string,
  argument = "",
) {
  return ownerMessage(
    harness,
    target,
    messageId,
    `/thread remove${argument.length === 0 ? "" : ` ${argument}`}`,
  );
}

function pathTag(target: ThreadTarget): string {
  return target.channelId.replaceAll(/[^a-zA-Z0-9-]/gu, "-");
}

async function seedOwnedWorkspace(
  harness: CoreHarness,
  target: ThreadTarget,
  options: {
    readonly names?: readonly string[];
    readonly layout?: ThreadWorkspaceRecord["layout"];
    readonly entryPath?: string | null;
    readonly bindingCwd?: string;
    readonly missingPaths?: readonly string[];
    readonly workspaceRoot?: string;
  } = {},
): Promise<{
  readonly record: ThreadWorkspaceRecord;
  readonly entryPath: string | null;
  readonly bindingCwd: string;
}> {
  const tag = pathTag(target);
  const names = options.names ?? ["api"];
  const layout = options.layout ?? "single";
  const entryPath = options.entryPath === undefined
    ? layout === "shared" ? join(harness.root, `${tag}-entry`) : null
    : options.entryPath;
  const workspaceRoot = options.workspaceRoot ?? null;
  if (workspaceRoot !== null) await mkdir(workspaceRoot, { recursive: true });
  if (entryPath !== null) await mkdir(entryPath, { recursive: true });

  const missingPaths = new Set(options.missingPaths ?? []);
  const projects = names.map((name) => {
    const repo = join(harness.root, `${tag}-repo-${name}`);
    const path = layout === "shared"
      ? join(entryPath!, name)
      : workspaceRoot !== null ? join(workspaceRoot, basename(repo)) : join(harness.root, `${tag}-worktree-${name}`);
    return { name, repo, path, branch: `thread-${tag}-${name}`, created: true };
  });
  for (const project of projects) {
    await mkdir(project.repo, { recursive: true });
    if (!missingPaths.has(project.name)) await mkdir(project.path, { recursive: true });
  }

  const bindingCwd = options.bindingCwd
    ?? projects.find(({ name }) => !missingPaths.has(name))?.path
    ?? join(harness.root, `${tag}-binding`);
  await mkdir(bindingCwd, { recursive: true });
  const record: ThreadWorkspaceRecord = {
    botUid: harness.bot.uid,
    channelType: 5,
    channelId: target.channelId,
    layout,
    status: "ready",
    entryPath,
    workspaceRoot,
    projects,
    error: null,
  };
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    store.ensureBinding({
      botUid: harness.bot.uid,
      ...target,
      cwd: bindingCwd,
      sessionId: `session-${tag}`,
      sessionFile: null,
      cwdPinned: true,
    });
    store.saveThreadWorkspace(record);
  } finally {
    store.close();
  }
  return { record, entryPath, bindingCwd };
}

async function withStore<T>(harness: CoreHarness, work: (store: ChannelStore) => T | Promise<T>): Promise<T> {
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    return await work(store);
  } finally {
    store.close();
  }
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

async function waitForAction(
  harness: CoreHarness,
  action: string,
  timeoutMs = 1_000,
): Promise<boolean> {
  const timeout = Promise.withResolvers<boolean>();
  const timer = setTimeout(() => timeout.resolve(false), timeoutMs);
  try {
    return await Promise.race([
      harness.transport.waitForManagementCalls((call) => call.action === action).then(() => true),
      timeout.promise,
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function waitForNextTargetText(harness: CoreHarness, target: ThreadTarget) {
  const existingMessageIds = new Set(
    harness.transport.listRemoteText(target).map(message => message.messageId),
  );
  return harness.transport.waitForRemoteText(message =>
    message.target.channelType === target.channelType
    && message.target.channelId === target.channelId
    && !existingMessageIds.has(message.messageId));
}


/** The wall-clock bound catches command handling that waits for a pending task to settle. */
async function settlesWithin(promise: Promise<void>, timeoutMs = 250): Promise<boolean> {
  const timeout = Promise.withResolvers<boolean>();
  const timer = setTimeout(() => timeout.resolve(false), timeoutMs);
  try {
    return await Promise.race([promise.then(() => true), timeout.promise]);
  } finally {
    clearTimeout(timer);
  }
}

class RecordingWorktrees implements WorktreePort {
  readonly requests: RecordedRemovalRequest[] = [];
  readonly timeline: string[] = [];
  readonly processSteps: Array<{ step: RemovalStep; cwd: string }> = [];
  removeBehavior: RemovalBehavior = async (request, runProcess) => {
    runProcess("worktree");
    await rm(request.path, { recursive: true, force: true });
    if (request.deleteBranch === true) runProcess("branch");
    this.timeline.push("worktree-removed");
    return {
      kind: "removed",
      via: "git",
      branchOutcome: request.deleteBranch === true ? "deleted" : null,
    };
  };

  private nextPid = 48_000;

  async create(_request: ThreadWorkspaceRequest): Promise<ThreadWorkspace> {
    throw new Error("thread remove tests do not create worktrees");
  }

  async planMerge(_request: WorktreeMergeRequest): Promise<WorktreeMergePlan> {
    throw new Error("thread remove must not plan worktree merges");
  }

  async merge(_request: WorktreeMergeRequest): Promise<WorktreeMergeSummary> {
    throw new Error("thread remove must not merge worktrees");
  }

  async remove(request: WorktreeRemovalRequest, signal?: AbortSignal): Promise<WorktreeRemovalOutcome> {
    if (signal?.aborted === true) throw new Error("fixture removal aborted");
    const { lifecycle: _lifecycle, ...recorded } = request;
    this.requests.push({ ...recorded });
    this.timeline.push("remove-started");
    return this.removeBehavior(recorded, (step, result = "confirmed") => {
      const lifecycle = request.lifecycle?.(step);
      if (!lifecycle) return;
      if (result === "not-spawned") {
        lifecycle.onNotSpawned();
        return;
      }
      const cwd = step === "branch" ? request.repo ?? request.path : request.path;
      lifecycle.beforeSpawn(cwd);
      this.processSteps.push({ step, cwd });
      const pid = this.nextPid++;
      lifecycle.onSpawn({
        pid,
        pgid: pid,
        identity: `pid=${pid};start=fixture-${pid}`,
        cwd,
      });
      if (result === "not-started") {
        lifecycle.onNotSpawned();
        return;
      }
      if (result === "unknown") lifecycle.onUnknown();
      else lifecycle.onConfirmedExit();
    });
  }

  async worktrunk(): Promise<WorktrunkProbe> {
    return { available: true, command: "wt" };
  }
}

class RecoveryBlockedTransport extends FakeTransport {
  readonly recoveryEditStarted = Promise.withResolvers<void>();
  readonly releaseRecoveryEdit = Promise.withResolvers<void>();
  readonly removalTimeline: string[] = [];
  readonly recoveryBodyStarted = Promise.withResolvers<void>();
  readonly recoveryBodySent = Promise.withResolvers<void>();
  readonly releaseRecoveryBody = Promise.withResolvers<void>();
  readonly recoveryReceiptSent = Promise.withResolvers<void>();
  readonly recoveryReceiptPartIds: string[] = [];
  readonly recoveryFirstPartStarted = Promise.withResolvers<void>();
  readonly releaseRecoveryFirstPart = Promise.withResolvers<void>();

  override async sendText(
    ...args: Parameters<FakeTransport["sendText"]>
  ): ReturnType<FakeTransport["sendText"]> {
    const [, text, clientMsgNo] = args;
    if (text === REMOVE_RECOVERY_BODY) {
      this.recoveryBodyStarted.resolve();
      await this.releaseRecoveryBody.promise;
    }
    const receiptPart = clientMsgNo.startsWith(REMOVE_RECOVERY_RECEIPT_ID);
    if (receiptPart && clientMsgNo !== REMOVE_RECOVERY_RECEIPT_ID) {
      this.recoveryFirstPartStarted.resolve();
      await this.releaseRecoveryFirstPart.promise;
    }
    const receipt = await super.sendText(...args);
    if (text === REMOVE_RECOVERY_BODY) {
      this.removalTimeline.push("body-sent");
      this.recoveryBodySent.resolve();
    } else if (receiptPart) {
      this.recoveryReceiptPartIds.push(clientMsgNo);
      if (clientMsgNo === REMOVE_RECOVERY_RECEIPT_ID) {
        this.removalTimeline.push("receipt-sent");
        this.recoveryReceiptSent.resolve();
      }
    }
    return receipt;
  }
  override async editProgressCard(
    ...args: Parameters<FakeTransport["editProgressCard"]>
  ): Promise<void> {
    this.recoveryEditStarted.resolve();
    await this.releaseRecoveryEdit.promise;
    await super.editProgressCard(...args);
  }

  override async archiveThread(
    groupId: string,
    shortId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const channelId = `${groupId}____${shortId}`;
    this.removalTimeline.push(
      this.sent.filter(({ target, clientMsgNo }) =>
        target.channelType === 5 && target.channelId === channelId && clientMsgNo.startsWith(REMOVE_RECOVERY_RECEIPT_ID),
      ).length === splitUtf8(REMOVE_RECOVERY_RECEIPT).length
      && this.sent.some(({ target, clientMsgNo }) =>
        target.channelType === 5 && target.channelId === channelId && clientMsgNo === REMOVE_RECOVERY_RECEIPT_ID,
      )
        ? "archive-after-receipt"
        : "archive-before-receipt",
    );
    await super.archiveThread(groupId, shortId, signal);
  }
}

function observeReceiptBeforeArchive(
  harness: CoreHarness,
  worktrees: RecordingWorktrees,
  target: ThreadTarget,
): void {
  const sendText = harness.transport.sendText.bind(harness.transport);
  harness.transport.sendText = async (messageTarget, text, clientMsgNo, signal) => {
    const result = await sendText(messageTarget, text, clientMsgNo, signal);
    if (worktrees.requests.length > 0 && messageTarget.channelType === target.channelType
      && messageTarget.channelId === target.channelId) {
      worktrees.timeline.push("receipt-sent");
    }
    return result;
  };
  const archiveThread = harness.transport.archiveThread.bind(harness.transport);
  harness.transport.archiveThread = async (groupId, shortId, signal) => {
    worktrees.timeline.push("archive");
    await archiveThread(groupId, shortId, signal);
  };
}


test("/thread remove cleans persisted ownership once and archives only after its receipt is sent", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-success` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target);
    observeReceiptBeforeArchive(harness, worktrees, target);
    const command = removalCommand(harness, target, "remove-success-command");

    await harness.service.submitInbound(command);
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(1);
    await harness.service.submitInbound(command);

    const request = worktrees.requests[0]! as RecordedRemovalRequest & { deleteBranch?: boolean };
    expect(request.path).toBe(workspace.record.projects[0]!.path!);
    expect(request.repo).toBe(workspace.record.projects[0]!.repo);
    expect(request.branch).toBe(workspace.record.projects[0]!.branch!);
    expect(request.force ?? false).toBe(false);
    expect(request.deleteBranch).toBe(true);
    expect(worktrees.processSteps).toEqual([
      { step: "worktree", cwd: workspace.record.projects[0]!.path! },
      { step: "branch", cwd: workspace.record.projects[0]!.repo },
    ]);
    expect(worktrees.timeline).toEqual([
      "remove-started",
      "worktree-removed",
      "receipt-sent",
      "archive",
    ]);
    expect(harness.transport.sent.filter(({ target: sentTarget }) =>
      sentTarget.channelType === target.channelType && sentTarget.channelId === target.channelId,
    )).toHaveLength(1);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toHaveLength(1);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-delete")).toEqual([]);
    expect(harness.workers.prompts).toEqual([]);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    await withStore(harness, (store) => {
      const persisted = store.getThreadWorkspace(harness.bot.uid, target);
      expect(persisted?.projects[0]).toMatchObject({ created: false, path: null, branch: null });
      expect(store.getLatestTask(harness.bot.uid, target)).toBeNull();
      expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
      expect(store.listHostRemovalLeases(harness.bot.uid)).toEqual([]);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});
test("/thread remove removes a single-project task directory after releasing its worktree", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-single-root` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  const taskRoot = join(harness.stateDir, "thread-workspaces", "remove-single-root");
  try {
    const workspace = await seedOwnedWorkspace(harness, target, { workspaceRoot: taskRoot });
    expect(workspace.record.workspaceRoot).toBe(taskRoot);
    expect(workspace.record.projects[0]?.path).toBe(join(taskRoot, basename(workspace.record.projects[0]!.repo)));

    await harness.service.submitInbound(removalCommand(harness, target, "remove-single-root-command"));
    expect(await waitForAction(harness, "thread-archive")).toBe(true);

    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    expect(await pathExists(taskRoot)).toBe(false);
    await withStore(harness, (store) => {
      const persisted = store.getThreadWorkspace(harness.bot.uid, target);
      expect(persisted?.workspaceRoot).toBeNull();
      expect(persisted?.projects[0]).toMatchObject({ created: false, path: null, branch: null });
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("/thread remove --force forwards force without changing its owner-only command boundary", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-force` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target);
    const command = removalCommand(harness, target, "remove-force-command", "--force");
    await harness.service.submitInbound(command);
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(1);
    const request = worktrees.requests[0]! as RecordedRemovalRequest & { deleteBranch?: boolean };
    expect(request.path).toBe(workspace.record.projects[0]!.path!);
    expect(request.repo).toBe(workspace.record.projects[0]!.repo);
    expect(request.branch).toBe(workspace.record.projects[0]!.branch!);
    expect(request.force).toBe(true);
    expect(request.deleteBranch).toBe(true);
    expect(harness.workers.prompts).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getLatestTask(harness.bot.uid, target)).toBeNull();
      expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("/thread remove is owner-only and does not create a task for a group member", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-owner` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    await seedOwnedWorkspace(harness, target);
    const command = ownerMessage(harness, target, "remove-not-owner", "/thread remove", "member-2");
    const refusal = harness.transport.waitForRemoteText(message =>
      message.target.channelType === target.channelType
      && message.target.channelId === target.channelId
      && message.text.includes("命令仅 owner 可用"));
    await harness.service.submitInbound(command);
    await refusal;

    expect(worktrees.requests).toEqual([]);
    expect(harness.transport.sent.some(({ text }) => text.includes("命令仅 owner 可用"))).toBe(true);
    expect(harness.workers.prompts).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getLatestTask(harness.bot.uid, target)).toBeNull();
      expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a shared entry deletion failure retains ownership and does not archive", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-shared` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  let blocked = "";
  try {
    const workspace = await seedOwnedWorkspace(harness, target, { layout: "shared" });
    blocked = join(workspace.entryPath!, "blocked");
    await mkdir(blocked);
    await writeFile(join(blocked, "note.txt"), "keep this file\n");
    await chmod(blocked, 0o000);
    const command = removalCommand(harness, target, "remove-shared-command");
    const reply = waitForNextTargetText(harness, target);
    await harness.service.submitInbound(command);
    expect((await reply).text).toContain("本地工作区清理未完整完成");

    expect(worktrees.requests).toHaveLength(1);
    expect(await pathExists(blocked)).toBe(true);
    expect(await pathExists(workspace.entryPath!)).toBe(true);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    expect(harness.workers.prompts).toEqual([]);
    await withStore(harness, (store) => {
      const persisted = store.getThreadWorkspace(harness.bot.uid, target);
      expect(persisted?.entryPath).toBe(workspace.entryPath);
      expect(persisted?.projects[0]).toMatchObject({ created: false, path: null, branch: null });
      expect(store.getLatestTask(harness.bot.uid, target)).toBeNull();
    });
  } finally {
    if (blocked) await chmod(blocked, 0o700);
    await closeCoreHarness(harness);
  }
});

test("a replaced shared entry symlink and its target stay untouched", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-shared-link` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target, { layout: "shared" });
    const sentinel = join(harness.root, "outside-shared-entry");
    await mkdir(sentinel);
    await rm(workspace.entryPath!, { recursive: true, force: true });
    await symlink(sentinel, workspace.entryPath!);

    const command = removalCommand(harness, target, "remove-shared-link-command");
    const refusal = waitForNextTargetText(harness, target);
    await harness.service.submitInbound(command);
    await refusal;

    expect((await lstat(workspace.entryPath!)).isSymbolicLink()).toBe(true);
    expect(await pathExists(sentinel)).toBe(true);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.entryPath).toBe(workspace.entryPath);
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects).toEqual(workspace.record.projects);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a rebound thread removes the original owned project, not its current binding", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-rebound` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const reboundCwd = join(harness.root, "rebound-thread-cwd");
    const workspace = await seedOwnedWorkspace(harness, target, { bindingCwd: reboundCwd });
    await harness.service.submitInbound(removalCommand(harness, target, "remove-rebound-command"));
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.requests[0]!.path).toBe(workspace.record.projects[0]!.path!);
    expect(worktrees.requests[0]!.path).not.toBe(workspace.bindingCwd);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    expect(await pathExists(workspace.bindingCwd)).toBe(true);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects[0]).toMatchObject({
        created: false,
        path: null,
        branch: null,
      });
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a missing owned worktree still reaches branch cleanup instead of the incomplete-workspace gate", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-missing` };
  const worktrees = new RecordingWorktrees();
  worktrees.removeBehavior = async (_request, runProcess) => {
    runProcess("branch");
    return { kind: "removed", via: "git", branchOutcome: "deleted" };
  };
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target, {
      missingPaths: ["api"],
      bindingCwd: join(harness.root, "remove-missing-binding"),
    });
    const missingPath = workspace.record.projects[0]!.path!;
    expect(await pathExists(missingPath)).toBe(false);

    await harness.service.submitInbound(removalCommand(harness, target, "remove-missing-command"));
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.requests[0]!.path).toBe(missingPath);
    expect(worktrees.requests[0]!.branch).toBe(workspace.record.projects[0]!.branch!);
    expect((worktrees.requests[0] as RecordedRemovalRequest & { deleteBranch?: boolean }).deleteBranch).toBe(true);
    expect(harness.transport.sent.some(({ text }) => text === INCOMPLETE_WORKSPACE_NOTICE)).toBe(false);
    expect(harness.workers.prompts).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects[0]).toMatchObject({
        created: false,
        path: null,
        branch: null,
      });
      expect(store.getLatestTask(harness.bot.uid, target)).toBeNull();
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a missing outcome without confirmed branch state retains ownership and cannot archive", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-missing-branch` };
  const worktrees = new RecordingWorktrees();
  worktrees.removeBehavior = async (_request, runProcess) => {
    runProcess("worktree", "not-spawned");
    return { kind: "missing" };
  };
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target, { missingPaths: ["api"] });
    const command = removalCommand(harness, target, "remove-missing-branch-command");
    const refusal = waitForNextTargetText(harness, target);
    await harness.service.submitInbound(command);
    await refusal;

    expect(worktrees.requests).toHaveLength(1);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects[0]).toEqual(
        workspace.record.projects[0],
      );
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a branch-only partial cleanup retries only its remaining project before archiving", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-branch-only` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target, { names: ["api", "web"] });
    const api = workspace.record.projects[0]!;
    const apiPath = api.path!;
    const apiBranch = api.branch!;
    const webPath = workspace.record.projects[1]!.path!;
    worktrees.removeBehavior = async (request, runProcess) => {
      const exists = await pathExists(request.path);
      if (exists) {
        runProcess("worktree");
        await rm(request.path, { recursive: true, force: true });
      }
      runProcess("branch");
      if (request.path === apiPath && exists) {
        return { kind: "removed", via: "git", branchOutcome: "kept" };
      }
      return exists
        ? { kind: "removed", via: "git", branchOutcome: "deleted" }
        : { kind: "missing", branchOutcome: "deleted" };
    };
    const firstCommand = removalCommand(harness, target, "remove-branch-partial", "--force");
    const firstReply = waitForNextTargetText(harness, target);
    await harness.service.submitInbound(firstCommand);
    await firstReply;

    expect(worktrees.requests).toHaveLength(2);
    expect(worktrees.requests.map(({ path }) => path)).toEqual([apiPath, webPath]);
    expect(await pathExists(apiPath)).toBe(false);
    expect(await pathExists(webPath)).toBe(false);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects).toMatchObject([
        { name: "api", created: true, path: apiPath, branch: apiBranch },
        { name: "web", created: false, path: null, branch: null },
      ]);
    });

    const retryCommand = removalCommand(harness, target, "remove-branch-retry", "--force");
    await harness.service.submitInbound(retryCommand);
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(3);
    expect(worktrees.requests[2]).toMatchObject({
      path: apiPath,
      repo: api.repo,
      branch: apiBranch,
      force: true,
      deleteBranch: true,
    });
    expect(worktrees.processSteps.map(({ step }) => step)).toEqual([
      "worktree",
      "branch",
      "worktree",
      "branch",
      "branch",
    ]);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects).toMatchObject([
        { created: false, path: null, branch: null },
        { created: false, path: null, branch: null },
      ]);
      expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an unknown branch-removal result after worktree deletion is not archived or replayed", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-unknown` };
  const worktrees = new RecordingWorktrees();
  const normalRemove = worktrees.removeBehavior;
  worktrees.removeBehavior = async (request, runProcess) => {
    runProcess("worktree");
    await rm(request.path, { recursive: true, force: true });
    runProcess("branch", "unknown");
    throw new Error("branch removal process exit is unknown");
  };
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target, { names: ["api", "web"] });
    const command = removalCommand(harness, target, "remove-unknown-command", "--force");
    const refusal = waitForNextTargetText(harness, target);
    await harness.service.submitInbound(command);
    await refusal;

    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.requests[0]).toMatchObject({
      path: workspace.record.projects[0]!.path,
      force: true,
      deleteBranch: true,
    });
    expect(worktrees.processSteps.map(({ step }) => step)).toEqual(["worktree", "branch"]);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    expect(await pathExists(workspace.record.projects[1]!.path!)).toBe(true);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    expect(harness.workers.prompts).toEqual([]);
    await withStore(harness, (store) => {
      expect(store.getThreadWorkspace(harness.bot.uid, target)?.projects).toEqual(workspace.record.projects);
      expect(store.getLatestTask(harness.bot.uid, target)).toBeNull();
      expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
      const leases = store.listHostRemovalLeases(harness.bot.uid);
      expect(leases).toHaveLength(1);
      expect(leases[0]).toMatchObject({
        channelId: target.channelId,
        sourceId: "remove-unknown-command",
        phase: "unknown",
        step: "branch",
        cwd: workspace.record.projects[0]!.repo,
        resourcePaths: expect.arrayContaining([
          workspace.record.projects[0]!.path!,
          workspace.record.projects[0]!.repo,
          workspace.record.projects[1]!.path!,
          workspace.record.projects[1]!.repo,
        ]),
      });
      expect(leases[0]?.processIdentity).not.toBeNull();
      expect(store.listHostMergeLeases(harness.bot.uid)).toEqual([]);
    });

    worktrees.removeBehavior = async (request, runProcess) => {
      if (await pathExists(request.path)) return normalRemove(request, runProcess);
      runProcess("branch");
      return { kind: "missing", branchOutcome: "deleted" };
    };
    await harness.service.submitInbound(removalCommand(harness, target, "remove-unknown-retry", "--force"));
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(3);
    expect(worktrees.processSteps.map(({ step }) => step)).toEqual([
      "worktree",
      "branch",
      "branch",
      "worktree",
      "branch",
    ]);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    expect(await pathExists(workspace.record.projects[1]!.path!)).toBe(false);
    await withStore(harness, store => {
      expect(store.listHostRemovalLeases(harness.bot.uid)).toEqual([
        expect.objectContaining({
          sourceId: "remove-unknown-command",
          phase: "unknown",
          outcome: null,
        }),
      ]);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});


test("a pending same-thread ask refuses removal immediately even after the binding moved elsewhere", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-busy-ask` };
  const worktrees = new RecordingWorktrees();
  const askStarted = Promise.withResolvers<void>();
  const prompt: FakePrompt = async ({ promptContext, text }) => {
    const ask = promptContext?.tools?.find(({ name }) => name === "ask");
    if (!ask) throw new Error("ask host tool missing");
    askStarted.resolve();
    await ask.execute(
      { questions: [{ id: "remove-busy", question: text }] },
      new AbortController().signal,
    );
  };
  const harness = await createCoreHarness({ worktreePort: worktrees, prompt });
  try {
    const reboundCwd = join(harness.root, "remove-busy-rebound-cwd");
    const workspace = await seedOwnedWorkspace(harness, target, { bindingCwd: reboundCwd });
    const task = ownerMessage(harness, target, "remove-busy-ask-task", "hold on an ask");
    await harness.service.submitInbound(task);
    await askStarted.promise;
    const waiting = await waitForStatus(
      harness.service,
      target,
      (status) => status.pendingQuestionIds.length === 1,
    );

    const removeMessage = removalCommand(harness, target, "remove-busy-ask-command");
    const refusal = waitForNextTargetText(harness, target);
    const remove = harness.service.submitInbound(removeMessage);
    expect(await settlesWithin(remove)).toBe(true);
    await refusal;
    const stillWaiting = await harness.service.status(target);
    expect(stillWaiting.pendingQuestionIds).toEqual(waiting.pendingQuestionIds);
    expect(stillWaiting.queued).toBe(0);
    expect(worktrees.requests).toEqual([]);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(true);
    expect(harness.workers.prompts).toHaveLength(1);

    await harness.service.submitInbound(ownerMessage(harness, target, "remove-busy-ask-answer", "done"));
    await waitForStatus(harness.service, target, (status) => status.state === "completed");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an active task in another chat's subdirectory does not block workspace removal", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-subdir` };
  const otherTarget = { channelType: 2 as const, channelId: "group-b" };
  const worktrees = new RecordingWorktrees();
  const started = Promise.withResolvers<void>();
  const stopped = Promise.withResolvers<void>();
  let taskStopped = false;
  const prompt: FakePrompt = async ({ onStop }) => {
    onStop(() => {
      taskStopped = true;
      stopped.resolve();
    });
    started.resolve();
    await stopped.promise;
  };
  const harness = await createCoreHarness({ worktreePort: worktrees, prompt });
  try {
    const workspace = await seedOwnedWorkspace(harness, target);
    const nestedCwd = join(workspace.record.projects[0]!.path!, "nested");
    await mkdir(nestedCwd, { recursive: true });
    const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    try {
      store.ensureBinding({
        botUid: harness.bot.uid,
        ...otherTarget,
        cwd: nestedCwd,
        sessionId: "subdirectory-task-session",
        sessionFile: null,
        cwdPinned: true,
      });
    } finally {
      store.close();
    }

    await harness.service.submitInbound(inbound({
      ...otherTarget,
      messageId: "remove-subdir-task",
      senderId: "owner-1",
      text: "write inside the nested directory",
      mentionedUserIds: [harness.bot.uid],
    }));
    await started.promise;
    expect(harness.workers.prompts).toHaveLength(1);

    const remove = harness.service.submitInbound(removalCommand(harness, target, "remove-subdir-command"));
    expect(await settlesWithin(remove)).toBe(true);
    expect(await waitForAction(harness, "thread-archive")).toBe(true);

    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.requests[0]?.path).toBe(workspace.record.projects[0]!.path!);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    expect(taskStopped).toBe(false);
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toHaveLength(1);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("an unknown merge lease from another thread does not block removal or lose its resources", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-foreign-merge` };
  const mergeTarget: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____merge-owner` };
  const mergeSourceId = "foreign-unknown-merge-command";
  const worktrees = new RecordingWorktrees();
  const original = await createCoreHarness({ worktreePort: worktrees });
  const workspace = await seedOwnedWorkspace(original, target);
  const project = workspace.record.projects[0]!;
  await closeCoreHarness(original, { remove: false });
  let restarted: CoreHarness | undefined;
  try {
    await withStore(original, store => {
      store.reserveHostMergeLease({
        id: "foreign-unknown-merge-lease",
        botUid: original.bot.uid,
        target: mergeTarget,
        sourceId: mergeSourceId,
        cwd: project.repo,
        resourceCwds: [project.repo],
        commandText: "/thread merge",
        operatorNote: "",
        senderId: "owner-1",
        messageSeq: 0,
        receiptOutboxId: "foreign-unknown-merge-receipt",
      });
      store.markHostMergeLeaseUnknown("foreign-unknown-merge-lease");
    });

    restarted = await createCoreHarness({
      root: original.root,
      bot: original.bot,
      worktreePort: worktrees,
    });
    const expectedLease = {
      id: "foreign-unknown-merge-lease",
      channelId: mergeTarget.channelId,
      sourceId: mergeSourceId,
      phase: "unknown",
      cwd: project.repo,
      resourceCwds: [project.repo],
      outcome: null,
    } as const;
    await withStore(restarted, store => {
      expect(store.getHostMergeLeaseBySourceId(original.bot.uid, mergeTarget, mergeSourceId))
        .toMatchObject(expectedLease);
    });

    const remove = restarted.service.submitInbound(removalCommand(restarted, target, "remove-foreign-merge"));
    expect(await settlesWithin(remove)).toBe(true);
    expect(await waitForAction(restarted, "thread-archive")).toBe(true);

    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.requests[0]?.path).toBe(project.path!);
    expect(await pathExists(project.path!)).toBe(false);
    expect(await pathExists(project.repo)).toBe(true);
    expect(restarted.workers.prompts).toEqual([]);
    await withStore(restarted, store => {
      expect(store.getHostMergeLeaseBySourceId(original.bot.uid, mergeTarget, mergeSourceId))
        .toMatchObject(expectedLease);
      expect(store.getThreadWorkspace(original.bot.uid, target)?.projects[0]).toMatchObject({
        created: false,
        path: null,
        branch: null,
      });
      expect(store.listHostRemovalLeases(original.bot.uid)).toEqual([]);
    });
  } finally {
    if (restarted) await closeCoreHarness(restarted);
    else await rm(original.root, { recursive: true, force: true });
  }
});

test("a recovered removal receipt stays behind terminal-card drain and never retries cleanup", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-recovery` };
  const worktrees = new RecordingWorktrees();
  const original = await createCoreHarness({ worktreePort: worktrees });
  let originalStopped = false;
  let startup: Promise<CoreHarness> | undefined;
  let restarted: CoreHarness | undefined;
  let transport: RecoveryBlockedTransport | undefined;
  try {
    const workspace = await seedOwnedWorkspace(original, target);
    const project = workspace.record.projects[0]!;
    const command = removalCommand(original, target, "remove-recovery-command");
    const receiptOutboxId = REMOVE_RECOVERY_RECEIPT_ID;
    const receiptParts = splitUtf8(REMOVE_RECOVERY_RECEIPT).map((text, index, parts) => ({
      id: index === parts.length - 1
        ? receiptOutboxId
        : `${receiptOutboxId.slice(0, 24)}${createHash("sha256").update(`${receiptOutboxId}:${index}`).digest("hex").slice(0, 12)}`,
      text,
    }));
    await rm(project.path!, { recursive: true, force: true });
    await closeCoreHarness(original, { remove: false });
    originalStopped = true;

    await withStore(original, (store) => {
      store.saveThreadWorkspace({
        ...workspace.record,
        status: "failed",
        error: "cleanup completed before restart",
        projects: [{ ...project, created: false, path: null, branch: null }],
      });
      expect(store.claimCommand({
        botUid: original.bot.uid,
        target: command,
        messageId: command.messageId,
        senderId: command.senderId,
        text: command.text,
        supported: command.supported,
        kind: "command",
      })).toBe(true);
      const archiveGeneration = store.advanceThreadArchiveGeneration(original.bot.uid, target);
      store.enqueueOutbox({
        id: "remove-recovery-body",
        botUid: original.bot.uid,
        ...target,
        taskId: null,
        kind: "text",
        text: REMOVE_RECOVERY_BODY,
        path: null,
        fileKind: null,
        clientMsgNo: "remove-recovery-body",
      });
      const firstReceiptPart = receiptParts[0]!;
      store.enqueueOutbox({
        id: firstReceiptPart.id,
        botUid: original.bot.uid,
        ...target,
        taskId: null,
        kind: "text",
        text: firstReceiptPart.text,
        path: null,
        fileKind: null,
        clientMsgNo: firstReceiptPart.id,
      });
      store.reserveHostRemovalLease({
        id: "remove-recovery-lease",
        botUid: original.bot.uid,
        target,
        sourceId: command.messageId,
        cwd: project.path!,
        resourcePaths: [project.path!, project.repo],
        commandText: command.text,
        senderId: command.senderId,
        messageSeq: command.messageSeq,
        receiptOutboxId,
        archiveGeneration,
      });
      store.persistHostRemovalOutcome("remove-recovery-lease", {
        kind: "complete",
        receiptText: REMOVE_RECOVERY_RECEIPT,
      });
      const tracker = createExecutionTracker({
        runId: "remove-recovery-terminal-task",
        initialAtMs: 1_000,
      });
      tracker.apply({ type: "turn_start", turnId: 1, atMs: 1_000 });
      store.saveProgressCard({
        botUid: original.bot.uid,
        taskId: "remove-recovery-terminal-task",
        ...target,
        messageId: "remove-recovery-terminal-card",
        lastSeq: 4,
        snapshot: encodeExecutionSnapshot(tracker.snapshot(2_000)),
      });
    });

    transport = new RecoveryBlockedTransport({ bot: original.bot });
    startup = createCoreHarness({
      root: original.root,
      bot: original.bot,
      transport,
      worktreePort: worktrees,
    });
    expect(await settlesWithin(transport.recoveryEditStarted.promise, 1_000)).toBe(true);
    expect(transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    transport.releaseRecoveryEdit.resolve();
    restarted = await startup;
    expect(await settlesWithin(transport.recoveryBodyStarted.promise, 1_000)).toBe(true);
    expect(transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    transport.releaseRecoveryBody.resolve();
    expect(await settlesWithin(transport.recoveryBodySent.promise, 1_000)).toBe(true);
    expect(await settlesWithin(transport.recoveryFirstPartStarted.promise, 1_000)).toBe(true);
    expect(transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    transport.releaseRecoveryFirstPart.resolve();
    expect(await settlesWithin(transport.recoveryReceiptSent.promise, 1_000)).toBe(true);
    expect(await waitForAction(restarted, "thread-archive")).toBe(true);
    expect(worktrees.requests).toEqual([]);
    expect(transport.removalTimeline).toEqual(["body-sent", "receipt-sent", "archive-after-receipt"]);
    expect(transport.recoveryReceiptPartIds).toEqual(receiptParts.map(part => part.id));
    expect(new Set(transport.recoveryReceiptPartIds).size).toBe(receiptParts.length);
    await withStore(restarted, (store) => {
      expect(store.listHostRemovalLeases(restarted!.bot.uid)).toEqual([]);
      expect(store.getCommandClaimState(restarted!.bot.uid, target, command.messageId)).toBe("completed");
      expect(store.listThreadMergeEvents(restarted!.bot.uid)).toEqual([]);
    });
  } finally {
    transport?.releaseRecoveryBody.resolve();
    transport?.releaseRecoveryFirstPart.resolve();
    transport?.releaseRecoveryEdit.resolve();
    if (restarted) {
      await closeCoreHarness(restarted);
    } else if (startup) {
      const lateHarness = await startup.catch(() => undefined);
      if (lateHarness) await closeCoreHarness(lateHarness);
      else await rm(original.root, { recursive: true, force: true });
    } else if (originalStopped) {
      await rm(original.root, { recursive: true, force: true });
    } else {
      await closeCoreHarness(original);
    }
  }
});

for (const cancelled of [false, true]) {
  test(`removal archive ${cancelled ? "stays cancelled after new input" : "survives another restart while its receipt waits"}`, async () => {
    const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-restart-${cancelled}` };
    const worktrees = new RecordingWorktrees();
    const original = await createCoreHarness({ worktreePort: worktrees });
    let first: CoreHarness | undefined;
    let originalStopped = false;
    let restarted: CoreHarness | undefined;
    try {
      const workspace = await seedOwnedWorkspace(original, target);
      const project = workspace.record.projects[0]!;
      const command = removalCommand(original, target, `remove-restart-command-${cancelled}`);
      const receiptId = `remove-restart-receipt-${cancelled}`;
      await rm(project.path!, { recursive: true, force: true });
      await closeCoreHarness(original, { remove: false });
      originalStopped = true;
      let generation = 0;
      await withStore(original, store => {
        store.saveThreadWorkspace({
          ...workspace.record,
          status: "failed",
          error: "cleanup completed before restart",
          projects: [{ ...project, created: false, path: null, branch: null }],
        });
        expect(store.claimCommand({
          botUid: original.bot.uid,
          target: command,
          messageId: command.messageId,
          senderId: command.senderId,
          text: command.text,
          supported: command.supported,
          kind: "command",
        })).toBe(true);
        generation = store.advanceThreadArchiveGeneration(original.bot.uid, target);
        store.reserveHostRemovalLease({
          id: `remove-restart-lease-${cancelled}`,
          botUid: original.bot.uid,
          target,
          sourceId: command.messageId,
          cwd: project.path!,
          resourcePaths: [project.path!, project.repo],
          commandText: command.text,
          senderId: command.senderId,
          messageSeq: command.messageSeq,
          receiptOutboxId: receiptId,
          archiveGeneration: generation,
        });
        store.persistHostRemovalOutcome(`remove-restart-lease-${cancelled}`, {
          kind: "complete",
          receiptText: "本地清理已完成。",
        });
      });
      const failing = new FakeTransport({ bot: original.bot });
      failing.failOnceWhen(message => message.clientMsgNo === receiptId);
      first = await createCoreHarness({
        root: original.root,
        bot: original.bot,
        transport: failing,
        worktreePort: worktrees,
      });
      expect(await settlesWithin(
        failing.waitForAttempt(attempt => attempt.clientMsgNo === receiptId && !!attempt.error).then(() => {}),
        3_000,
      )).toBe(true);
      await withStore(first, store => {
        expect(store.getHostRemovalLeaseBySourceId(original.bot.uid, target, command.messageId))
          .toMatchObject({ archiveGeneration: generation, outcome: { kind: "complete" } });
      });
      if (cancelled) {
        await submitAndWaitForIngressHandoff(first, ownerMessage(first, target, `remove-new-input-${cancelled}`, "/status"));
      }
      await closeCoreHarness(first, { remove: false });
      first = undefined;
      const transport = new FakeTransport({ bot: original.bot });
      restarted = await createCoreHarness({
        root: original.root,
        bot: original.bot,
        transport,
        worktreePort: worktrees,
      });
      expect(await settlesWithin(
        transport.waitForAttempt(attempt => attempt.clientMsgNo === receiptId && !attempt.error).then(() => {}),
        5_000,
      )).toBe(true);
      if (cancelled) {
        expect(transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
      } else {
        expect(await waitForAction(restarted, "thread-archive", 5_000)).toBe(true);
      }
      expect(worktrees.requests).toEqual([]);
    } finally {
      if (restarted) await closeCoreHarness(restarted);
      else if (first) await closeCoreHarness(first);
      else if (!originalStopped) await closeCoreHarness(original);
      else await rm(original.root, { recursive: true, force: true });
    }
  });
}

test("a later message generation cancels a recovered removal archive without repeating cleanup", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-stale-generation` };
  const worktrees = new RecordingWorktrees();
  const original = await createCoreHarness({ worktreePort: worktrees });
  const workspace = await seedOwnedWorkspace(original, target);
  const project = workspace.record.projects[0]!;
  await rm(project.path!, { recursive: true, force: true });
  await closeCoreHarness(original, { remove: false });
  let restarted: CoreHarness | undefined;
  try {
    const command = removalCommand(original, target, "remove-stale-generation-command");
    const receiptOutboxId = "remove-stale-generation-receipt";
    await withStore(original, store => {
      store.saveThreadWorkspace({
        ...workspace.record,
        status: "failed",
        error: "cleanup completed before restart",
        projects: [{ ...project, created: false, path: null, branch: null }],
      });
      expect(store.claimCommand({
        botUid: original.bot.uid,
        target: command,
        messageId: command.messageId,
        senderId: command.senderId,
        text: command.text,
        supported: command.supported,
        kind: "command",
      })).toBe(true);
      const archiveGeneration = store.advanceThreadArchiveGeneration(original.bot.uid, target);
      store.reserveHostRemovalLease({
        id: "remove-stale-generation-lease",
        botUid: original.bot.uid,
        target,
        sourceId: command.messageId,
        cwd: project.path!,
        resourcePaths: [project.path!, project.repo],
        commandText: command.text,
        senderId: command.senderId,
        messageSeq: command.messageSeq,
        receiptOutboxId,
        archiveGeneration,
      });
      store.persistHostRemovalOutcome("remove-stale-generation-lease", {
        kind: "complete",
        receiptText: "旧操作已完成。",
      });
      store.advanceThreadArchiveGeneration(original.bot.uid, target);
    });
    const transport = new FakeTransport({ bot: original.bot });
    restarted = await createCoreHarness({
      root: original.root,
      bot: original.bot,
      transport,
      worktreePort: worktrees,
    });
    await transport.waitForAttempt(attempt => attempt.clientMsgNo === receiptOutboxId && !attempt.error);
    expect(transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    expect(worktrees.requests).toEqual([]);
    await withStore(restarted, store => {
      expect(store.listHostRemovalLeases(original.bot.uid)).toEqual([]);
      expect(store.getCommandClaimState(original.bot.uid, target, command.messageId)).toBe("completed");
    });
  } finally {
    if (restarted) await closeCoreHarness(restarted);
    else await rm(original.root, { recursive: true, force: true });
  }
});

test("a verified parked process stopped before execution does not block the next removal", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-not-started` };
  const worktrees = new RecordingWorktrees();
  const normal = worktrees.removeBehavior;
  worktrees.removeBehavior = async (_request, runProcess) => {
    runProcess("worktree", "not-started");
    throw new Error("guarded command did not start");
  };
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const workspace = await seedOwnedWorkspace(harness, target);
    const firstCommand = removalCommand(harness, target, "remove-not-started-first");
    const firstRefusal = waitForNextTargetText(harness, target);
    await harness.service.submitInbound(firstCommand);
    await firstRefusal;
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(true);
    await withStore(harness, store => expect(store.listHostRemovalLeases(harness.bot.uid)).toEqual([]));
    worktrees.removeBehavior = normal;
    await harness.service.submitInbound(removalCommand(harness, target, "remove-not-started-retry"));
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("restart delivers an exited removal's partial result without blocking a new command", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-exited-unknown` };
  const worktrees = new RecordingWorktrees();
  const original = await createCoreHarness({ worktreePort: worktrees });
  const workspace = await seedOwnedWorkspace(original, target);
  await closeCoreHarness(original, { remove: false });
  let firstRestart: CoreHarness | undefined;
  let restarted: CoreHarness | undefined;
  try {
    const interruptedCommand = removalCommand(original, target, "interrupted-remove", "--force");
    // The interrupted command may lack its completion claim even after its result is durable.
    await withStore(original, store => {
      const path = workspace.record.projects[0]!.path!;
      store.reserveHostRemovalLease({
        id: "exited-removal", botUid: original.bot.uid, target, sourceId: interruptedCommand.messageId,
        cwd: path, resourcePaths: [path, workspace.record.projects[0]!.repo],
        commandText: interruptedCommand.text, senderId: interruptedCommand.senderId, messageSeq: 0,
        receiptOutboxId: "exited-receipt",
        archiveGeneration: 0,
      });
      store.beginHostRemovalStep("exited-removal", "worktree", path);
      store.recordHostRemovalProcess("exited-removal", { pid: 48001, pgid: 48001, identity: "fixture", cwd: path });
      store.markHostRemovalProcessExited("exited-removal");
    });
    const failedTransport = new FakeTransport({ bot: original.bot, online: false, startOnline: false });
    firstRestart = await createCoreHarness({
      root: original.root,
      bot: original.bot,
      transport: failedTransport,
      worktreePort: worktrees,
    });
    const failedReceipt = await failedTransport.waitForAttempt(attempt =>
      attempt.clientMsgNo === "exited-receipt" && Boolean(attempt.error));
    expect(failedReceipt.text).toContain("不归档");
    await withStore(firstRestart, store => expect(store.listHostRemovalLeases(original.bot.uid)).toMatchObject([{
      id: "exited-removal", phase: "exited", outcome: { kind: "partial" },
    }]));
    expect(worktrees.requests).toEqual([]);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(true);
    expect(firstRestart.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    await closeCoreHarness(firstRestart, { remove: false });
    firstRestart = undefined;

    await withStore(original, store => {
      expect(store.claimCommand({
        botUid: original.bot.uid,
        target: interruptedCommand,
        messageId: interruptedCommand.messageId,
        senderId: interruptedCommand.senderId,
        text: interruptedCommand.text,
        supported: interruptedCommand.supported,
        kind: "command",
      })).toBe(true);
    });
    const recoveredTransport = new FakeTransport({ bot: original.bot });
    restarted = await createCoreHarness({
      root: original.root,
      bot: original.bot,
      transport: recoveredTransport,
      worktreePort: worktrees,
    });
    const recoveredReceipt = await recoveredTransport.waitForAttempt(attempt =>
      attempt.clientMsgNo === "exited-receipt" && !attempt.error);
    expect(recoveredReceipt.text).toContain("不归档");
    expect(worktrees.requests).toEqual([]);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(true);
    expect(recoveredTransport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
    await withStore(restarted, store => {
      expect(store.listHostRemovalLeases(original.bot.uid)).toEqual([]);
      expect(store.getCommandClaimState(original.bot.uid, target, interruptedCommand.messageId)).toBe("completed");
    });

    await restarted.service.submitInbound(removalCommand(restarted, target, "new-remove-after-exit", "--force"));
    expect(await waitForAction(restarted, "thread-archive")).toBe(true);
    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.requests[0]?.path).toBe(workspace.record.projects[0]!.path!);
    expect(await pathExists(workspace.record.projects[0]!.path!)).toBe(false);
    expect(restarted.transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(1);
  } finally {
    if (restarted) await closeCoreHarness(restarted, { remove: false });
    else if (firstRestart) await closeCoreHarness(firstRestart, { remove: false });
    await rm(original.root, { recursive: true, force: true });
  }
});

test("multi-project removal delivers every actual project result within the transport text limit", async () => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____remove-long-receipt` };
  const worktrees = new RecordingWorktrees();
  const harness = await createCoreHarness({ worktreePort: worktrees });
  try {
    const names = Array.from({ length: 12 }, (_, index) => `project-${index}-${"x".repeat(80)}`);
    await seedOwnedWorkspace(harness, target, { names, layout: "shared" });
    await harness.service.submitInbound(removalCommand(harness, target, "long-receipt-command"));
    expect(await waitForAction(harness, "thread-archive")).toBe(true);
    const receipt = harness.transport.sent.filter(message => message.target.channelId === target.channelId);
    const full = receipt.map(message => message.text).join("\n");
    for (const name of names) expect(full.includes(name)).toBe(true);
    expect(receipt.every(message => Buffer.byteLength(message.text) <= 3_000)).toBe(true);
    expect(worktrees.requests).toHaveLength(12);
  } finally {
    await closeCoreHarness(harness);
  }
});

test.each(["sent", "dead"] as const)("archive requires every receipt segment delivered (%s first segment)", async state => {
  const target: ThreadTarget = { channelType: 5, channelId: `${REMOVE_GROUP}____receipt-segments-${state}` };
  const harness = await createCoreHarness();
  try {
    await withStore(harness, async store => {
      for (const id of ["receipt-first", "receipt-last"]) {
        store.enqueueOutbox({ id, botUid: harness.bot.uid, ...target, taskId: null,
          kind: "text", text: id, path: null, fileKind: null, clientMsgNo: id });
        store.markOutboxSent(id);
      }
      if (state === "dead") store.markOutboxDead("receipt-first", "fixture permanent refusal");
      const archives = new ThreadArchiveScheduler({
        store, transport: harness.transport, botUid: () => harness.bot.uid, stopping: () => false,
        outbox: { flush: async () => {}, enqueueText: () => {} },
      });
      archives.schedule(target, REMOVE_GROUP, `receipt-segments-${state}`, 0, ["receipt-first", "receipt-last"]);
      await archives.run(target, Promise.resolve());
      expect(harness.transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(state === "sent" ? 1 : 0);
    });
  } finally {
    await closeCoreHarness(harness);
  }
});
