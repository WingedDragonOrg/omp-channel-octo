import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type {
  ChatTarget,
  HostTool,
  InboundMessage,
  ThreadSummary,
  ThreadWorkspace,
  WorktreeRemovalOutcome,
  WorktreeRemovalRequest,
  ThreadWorkspaceRequest,
} from "../src/contracts.ts";
import { ChannelStore } from "../src/store/index.ts";
import type { ThreadWorkspaceOperationRecord, ThreadWorkspaceRecord, TaskRecord } from "../src/store/store-records.ts";
import { createWorktreePort } from "../src/workspace/worktree.ts";
import {
  FakeTransport,
  closeCoreHarness,
  createCoreHarness,
  FakeWorktrees,
  inbound,
  submitAndWaitForIngressHandoff,
  waitForStatus,
  type CoreHarness,
} from "./fixtures/core-fakes.ts";

const BOT_NAME = "Workspace Expand Fixture Bot";
function fixtureBot() {
  return { uid: `bot-thread-workspace-expand-${randomUUID()}`, name: BOT_NAME };
}
const GROUP_ID = "group-tools";
const GROUP_TARGET = { channelId: GROUP_ID, channelType: 2 as const };
const SHORT_ID = "shared-expand";
const THREAD = { channelId: `${GROUP_ID}____${SHORT_ID}`, channelType: 5 as const };
const INITIAL_PROJECT_NAME = "api";
const INITIAL_PROJECT_BRANCH = "existing-api-branch";

async function submitTaskAndWaitForHandoff(
  harness: CoreHarness,
  message: InboundMessage,
): Promise<string> {
  const ingress = await submitAndWaitForIngressHandoff(harness, message);
  if (ingress.consumerKind !== "task" || ingress.consumerId === null) {
    throw new Error(`inbound ${message.messageId} was not handed to its exact task`);
  }
  return ingress.consumerId;
}

async function waitForTaskCompletion(harness: CoreHarness, taskId: string): Promise<TaskRecord> {
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline) {
      const task = store.getTask(taskId);
      if (task?.state === "completed") return task;
      if (task?.state === "failed" || task?.state === "cancelled") {
        throw new Error(`task ${taskId} settled ${task.state}: ${task.errorText ?? "no task error"}`);
      }
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    throw new Error(`task ${taskId} did not complete: ${JSON.stringify(store.getTask(taskId))}`);
  } finally {
    store.close();
  }
}

async function waitForTaskQuestionDelivery(harness: CoreHarness, taskId: string): Promise<string[]> {
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline) {
      const task = store.getTask(taskId);
      if (task === null) throw new Error(`task ${taskId} disappeared before question delivery`);
      if (task.state === "failed" || task.state === "cancelled") {
        throw new Error(`task ${taskId} settled ${task.state} before question delivery: ${task.errorText ?? "no task error"}`);
      }
      if (task.state === "completed") {
        throw new Error(`task ${taskId} completed without a delivered pending question`);
      }
      const questions = store.listTaskQuestions(taskId).filter(question => question.state === "pending");
      if (questions.length > 0 && questions.every(question => {
        if (question.cardMessageId !== null) return true;
        const payload = JSON.parse(question.payload) as { textOutboxIds?: unknown };
        const ids = payload.textOutboxIds;
        return Array.isArray(ids) && ids.length > 0 && ids.every(id => {
          if (typeof id !== "string") return false;
          const outbox = store.getOutbox(id);
          return outbox !== null
            && outbox.state === "sent"
            && outbox.botUid === question.botUid
            && outbox.channelType === question.channelType
            && outbox.channelId === question.channelId
            && outbox.taskId === question.taskId
            && outbox.kind === "text"
            && outbox.clientMsgNo === id;
        });
      })) return questions.map(question => question.id);
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    throw new Error(`task ${taskId} question was not bound to a sent card or text outbox`);
  } finally {
    store.close();
  }
}

async function submitTaskQuestionAnswerAndWait(
  harness: CoreHarness,
  taskId: string,
  questionIds: readonly string[],
  message: InboundMessage,
): Promise<void> {
  const ingress = await submitAndWaitForIngressHandoff(harness, message);
  if (ingress.consumerKind !== "ask") {
    throw new Error(`answer ${message.messageId} was not handed to the question consumer`);
  }

  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline) {
      const questions = questionIds.map(id => store.getQuestion(id));
      if (questions.some(question => question === null)) {
        throw new Error(`answer ${message.messageId} lost a question from task ${taskId}`);
      }
      if (questions.every(question =>
        question!.taskId === taskId
        && question!.channelType === message.channelType
        && question!.channelId === message.channelId
        && question!.state === "answered"
        && question!.answer === message.text.trim()
        && question!.answeredBy === message.senderId
      )) return;
      if (questions.some(question => question!.state !== "pending" && question!.state !== "answered")) {
        throw new Error(`answer ${message.messageId} closed a question without consuming it`);
      }
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    throw new Error(`answer ${message.messageId} was not consumed by task ${taskId}`);
  } finally {
    store.close();
  }
}

type PromptGate = {
  started: Promise<void>;
  actionFinished: Promise<void>;
  release(): void;
  run(action: () => Promise<void>): Promise<void>;
};

function createPromptGate(): PromptGate {
  const started = Promise.withResolvers<void>();
  const actionFinished = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  return {
    started: started.promise,
    actionFinished: actionFinished.promise,
    release: () => release.resolve(),
    async run(action): Promise<void> {
      started.resolve();
      try {
        await action();
      } finally {
        actionFinished.resolve();
        await release.promise;
      }
    },
  };
}

async function waitForPromptAction(
  harness: CoreHarness,
  target: ChatTarget,
  text: string,
  prompt: PromptGate,
): Promise<void> {
  await prompt.started;
  expect(harness.workers.prompts.filter((record) => record.text === text)).toHaveLength(1);
  await prompt.actionFinished;
  const running = await waitForStatus(harness.service, target, (status) => status.state === "running");
  expect(running.state).toBe("running");
}

async function finishPrompt(
  harness: CoreHarness,
  target: ChatTarget,
  prompt: PromptGate,
) {
  prompt.release();
  return await waitForStatus(
    harness.service,
    target,
    (status) => status.state === "completed" || status.state === "failed",
  );
}

function managementTool(promptContext: { tools?: HostTool[] } | undefined): HostTool {
  const management = promptContext?.tools?.find(({ name }) => name === "octo_management");
  if (!management) throw new Error("octo_management host tool missing from the real prompt context");
  return management;
}

async function runGit(directory: string, args: string[]): Promise<void> {
  const child = Bun.spawn(["git", "-C", directory, ...args], {
    stdin: "ignore",
    stdout: "ignore",
    stderr: "pipe",
  });
  const [stderr, exitCode] = await Promise.all([
    new Response(child.stderr as ReadableStream<Uint8Array>).text(),
    child.exited,
  ]);
  if (exitCode !== 0) {
    throw new Error(`git ${args.join(" ")} failed (${exitCode}): ${stderr.trim()}`);
  }
}

async function gitOutput(directory: string, args: string[]): Promise<string> {
  const child = Bun.spawn(["git", "-C", directory, ...args], {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (exitCode !== 0) {
    throw new Error(`git ${args.join(" ")} failed (${exitCode}): ${stderr.trim()}`);
  }
  return stdout.trim();
}

async function createGitRepo(repo: string, name: string): Promise<void> {
  await mkdir(repo, { recursive: true });
  await writeFile(join(repo, "origin.txt"), `${name}\n`, "utf8");
  await runGit(repo, ["init", "-q", "-b", "main"]);
  await runGit(repo, ["add", "."]);
  await runGit(repo, [
    "-c",
    "user.email=fixture@example.com",
    "-c",
    "user.name=Fixture",
    "commit",
    "-q",
    "-m",
    "initial fixture commit",
  ]);
}

class RealGitWorktrees extends FakeWorktrees {
  afterCreate?: (workspace: ThreadWorkspace) => Promise<void>;
  override async create(request: ThreadWorkspaceRequest): Promise<ThreadWorkspace> {
    const { onPlanned, ...recordedRequest } = request;
    this.requests.push({ ...recordedRequest });
    if (this.failure) throw this.failure;
    if (!request.path) throw new Error("the shared workspace must provide an owned project path");

    const repo = await realpath(request.baseDir);
    const cwd = request.path;
    const branch = request.label;
    onPlanned?.({ cwd, branch, repo });
    request.lifecycle?.beforeSpawn(repo);

    let child: Bun.Subprocess;
    try {
      child = Bun.spawn([
        "git",
        "-C",
        repo,
        "worktree",
        "add",
        "-q",
        "-b",
        branch,
        cwd,
        ...(request.base === undefined ? [] : [request.base]),
      ], {
        detached: true,
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
      });
    } catch (error) {
      request.lifecycle?.onNotSpawned();
      throw error;
    }
    request.lifecycle?.onSpawn({
      pid: child.pid,
      pgid: child.pid,
      identity: `fixture-git-worktree-${child.pid}`,
      cwd: repo,
    });
    const [stderr, exitCode] = await Promise.all([
      new Response(child.stderr as ReadableStream<Uint8Array>).text(),
      child.exited,
    ]);
    request.lifecycle?.onConfirmedExit();
    if (exitCode !== 0) {
      throw new Error(`git worktree add failed (${exitCode}): ${stderr.trim()}`);
    }
    const workspace = { cwd: await realpath(cwd), branch };
    await this.afterCreate?.(workspace);
    return workspace;
  }

  override async remove(request: WorktreeRemovalRequest): Promise<WorktreeRemovalOutcome> {
    this.removals.push({ ...request });
    if (this.removeFailure) throw this.removeFailure;
    if (!request.repo) throw new Error("real Git cleanup requires the recorded repository");
    const lifecycle = request.lifecycle?.("worktree");
    lifecycle?.beforeSpawn(request.repo);

    let child: Bun.Subprocess;
    try {
      child = Bun.spawn([
        "git",
        "-C",
        request.repo,
        "worktree",
        "remove",
        ...(request.force === true ? ["--force"] : []),
        request.path,
      ], {
        detached: true,
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
      });
    } catch (error) {
      lifecycle?.onNotSpawned();
      throw error;
    }
    lifecycle?.onSpawn({
      pid: child.pid,
      pgid: child.pid,
      identity: `fixture-git-remove-${child.pid}`,
      cwd: request.repo,
    });
    const [stderr, exitCode] = await Promise.all([
      new Response(child.stderr as ReadableStream<Uint8Array>).text(),
      child.exited,
    ]);
    lifecycle?.onConfirmedExit();
    if (exitCode !== 0) {
      throw new Error(`git worktree remove failed (${exitCode}): ${stderr.trim()}`);
    }
    return { kind: "removed", via: "git", branchOutcome: "kept" };
  }
}

class ExitedNoEffectWorktrees extends FakeWorktrees {
  override async create(request: ThreadWorkspaceRequest): Promise<ThreadWorkspace> {
    const { onPlanned, ...recordedRequest } = request;
    this.requests.push({ ...recordedRequest });
    if (!request.path) throw new Error("the fixture requires an exact planned path");
    const repo = await realpath(request.baseDir);
    const cwd = request.path;
    const branch = request.label;
    onPlanned?.({ cwd, branch, repo });
    request.lifecycle?.beforeSpawn(repo);
    const child = Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
      detached: true,
      stdin: "ignore",
      stdout: "ignore",
      stderr: "ignore",
    });
    request.lifecycle?.onSpawn({
      pid: child.pid,
      pgid: child.pid,
      identity: `fixture-no-effect-${child.pid}`,
      cwd: repo,
    });
    const exitCode = await child.exited;
    request.lifecycle?.onConfirmedExit();
    if (exitCode !== 0) throw new Error(`fixture no-op child exited ${exitCode}`);
    throw new Error("worktree result was lost after a no-op child exited");
  }
}

class ControlledCancellationWorktrees extends FakeWorktrees {
  readonly createStarted = Promise.withResolvers<string>();
  readonly releaseCreate = Promise.withResolvers<void>();
  abortObserved = false;

  override async create(
    request: ThreadWorkspaceRequest,
    signal?: AbortSignal,
  ): Promise<ThreadWorkspace> {
    const { onPlanned, ...recordedRequest } = request;
    this.requests.push({ ...recordedRequest });
    if (this.failure) throw this.failure;
    if (!request.path) throw new Error("the controlled workspace must have a planned project path");

    const cwd = request.path;
    const branch = request.label;
    const repo = await realpath(request.baseDir);
    onPlanned?.({ cwd, branch, repo });
    request.lifecycle?.beforeSpawn(repo);
    const aborted = Promise.withResolvers<void>();
    const onAbort = (): void => {
      this.abortObserved = true;
      request.lifecycle?.onUnknown();
      aborted.resolve();
    };
    if (signal?.aborted) onAbort();
    else signal?.addEventListener("abort", onAbort, { once: true });
    this.createStarted.resolve(cwd);
    try {
      const outcome = await Promise.race([
        aborted.promise.then(() => "aborted" as const),
        this.releaseCreate.promise.then(() => "released" as const),
      ]);
      if (outcome === "aborted") {
        throw signal?.reason ?? new Error("controlled worktree creation was cancelled");
      }
      return { cwd, branch };
    } finally {
      signal?.removeEventListener("abort", onAbort);
    }
  }
}

const EXPAND_TEXT = "add the web project to this shared workspace";
const INFO_TEXT = "inspect the current shared workspace";
const DELETE_DURING_EXPANSION_TEXT = "delete the thread while its expansion is pending";
const DELETE_AFTER_EXPANSION_TEXT = "delete the thread after its expansion completes";

async function waitForAddedProject(
  harness: CoreHarness,
  projectName: string,
): Promise<ThreadWorkspaceRecord> {
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    const deadline = performance.now() + 10_000;
    while (performance.now() < deadline) {
      const workspace = store.getThreadWorkspace(harness.bot.uid, THREAD);
      if (
        workspace?.status === "ready"
        && workspace.projects.some((project) =>
          project.name === projectName && project.created && project.path !== null)
      ) {
        return workspace;
      }
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    throw new Error(`shared workspace did not persist ready project ${projectName}: ${JSON.stringify({
      workspace: store.getThreadWorkspace(harness.bot.uid, THREAD),
      operation: store.getLatestThreadWorkspaceOperation(harness.bot.uid, THREAD),
    })}`);
  } finally {
    store.close();
  }
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await stat(path);
    return true;
  } catch (error) {
    if (
      typeof error === "object"
      && error !== null
      && "code" in error
      && error.code === "ENOENT"
    ) return false;
    throw error;
  }
}

type SharedWorkspaceFixture = {
  workspaceRoot: string;
  entryPath: string;
  existingProjectPath: string;
  initialProject: ThreadWorkspaceRecord["projects"][number];
};

async function seedExistingSharedWorkspace(
  harness: CoreHarness,
  workspaceName: string,
  existingRepo: string,
  newRepo: string,
): Promise<SharedWorkspaceFixture> {
  const workspaceRoot = join(harness.stateDir, "thread-workspaces", workspaceName);
  const entryPath = join(workspaceRoot, GROUP_ID);
  const existingProjectPath = join(entryPath, INITIAL_PROJECT_NAME);
  const initialProject: ThreadWorkspaceRecord["projects"][number] = {
    name: INITIAL_PROJECT_NAME,
    repo: existingRepo,
    path: existingProjectPath,
    branch: INITIAL_PROJECT_BRANCH,
    created: true,
  };
  await Promise.all([
    createGitRepo(existingRepo, "existing API project"),
    createGitRepo(newRepo, "new web project"),
  ]);
  await mkdir(entryPath, { recursive: true });
  await runGit(existingRepo, [
    "worktree",
    "add",
    "-q",
    "-b",
    INITIAL_PROJECT_BRANCH,
    existingProjectPath,
  ]);

  const thread: ThreadSummary = {
    shortId: SHORT_ID,
    groupId: GROUP_ID,
    channelId: THREAD.channelId,
    name: "Existing shared workspace",
    creatorUid: "owner-1",
    status: 1,
    memberCount: 1,
    messageCount: 0,
    createdAt: "2026-11-10T00:00:00.000Z",
    updatedAt: "2026-11-10T00:00:00.000Z",
  };
  harness.transport.setThreads(GROUP_ID, [thread]);

  const workspace: ThreadWorkspaceRecord = {
    botUid: harness.bot.uid,
    channelType: 5,
    channelId: THREAD.channelId,
    layout: "shared",
    status: "ready",
    entryPath,
    workspaceRoot,
    projects: [initialProject],
    error: null,
  };
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  try {
    store.ensureBinding({
      botUid: harness.bot.uid,
      channelId: THREAD.channelId,
      channelType: 5,
      sessionId: "existing-shared-session",
      cwd: entryPath,
      sessionFile: null,
      cwdPinned: true,
    });
    store.saveThreadWorkspace(workspace);
  } finally {
    store.close();
  }
  return { workspaceRoot, entryPath, existingProjectPath, initialProject };
}

async function createUnknownWorkspaceAdd(
  root: string,
  mutateAfterPreview?: (
    harness: CoreHarness,
    operationId: string,
    fixture: SharedWorkspaceFixture,
    repo: string,
  ) => Promise<void>,
  suppliedWorktrees: FakeWorktrees = new ExitedNoEffectWorktrees(root),
  prepareWorkspace?: (harness: CoreHarness, fixture: SharedWorkspaceFixture) => Promise<void>,
) {
  const bot = fixtureBot();
  const workspaceName = "operation-reconcile-fixture";
  const existingRepo = join(root, "repos", "api");
  const newRepo = join(root, "repos", "web");
  const addText = "create unknown workspace operation";
  const reconcileText = "owner-confirm workspace operation disposition";
  const worktrees = suppliedWorktrees;
  let harness!: CoreHarness;
  let operationId: string | undefined;
  let preview: { state?: string; plan_id?: string; resource_observations?: Array<Record<string, unknown>> } | undefined;
  let execution: {
    state?: string;
    blocker_released?: boolean;
    resources_deleted?: boolean;
    resource_observations?: Array<Record<string, unknown>>;
  } | undefined;
  harness = await createCoreHarness({
    root,
    bot,
    allowedGroupIds: [GROUP_ID],
    worktrees,
    prompt: async ({ promptContext, text }) => {
      if (text !== addText && text !== reconcileText) return;
      const management = managementTool(promptContext);
      const signal = new AbortController().signal;
      if (text === addText) {
        const result = JSON.parse(await management.execute({
          action: "thread-workspace-add",
          short_id: SHORT_ID,
          worktree_name: workspaceName,
          projects: [{ name: "web", repo: newRepo }],
        }, signal)) as { operation_id?: string };
        operationId = result.operation_id;
        return;
      }
      if (operationId === undefined) throw new Error("workspace operation identity missing");
      const base = {
        action: "thread-workspace-reconcile",
        short_id: SHORT_ID,
        operation_id: operationId,
      };
      const previewResult = JSON.parse(
        await management.execute({ ...base, mode: "preview" }, signal),
      ) as NonNullable<typeof preview>;
      preview = previewResult;
      if (typeof previewResult.plan_id !== "string") {
        throw new Error(`workspace reconciliation preview did not produce a plan: ${JSON.stringify(previewResult)}`);
      }
      await mutateAfterPreview?.(harness, operationId, fixture, newRepo);
      execution = JSON.parse(await management.execute({
        ...base,
        mode: "execute",
        plan_id: previewResult.plan_id,
      }, signal));
    },
  });
  const fixture = await seedExistingSharedWorkspace(harness, workspaceName, existingRepo, newRepo);
  await prepareWorkspace?.(harness, fixture);
  const addTaskId = await submitTaskAndWaitForHandoff(harness, inbound({
    ...GROUP_TARGET,
    messageId: `workspace-add-unknown-${randomUUID()}`,
    senderId: "owner-1",
    text: addText,
    mentionedUserIds: [harness.bot.uid],
  }));
  await waitForTaskCompletion(harness, addTaskId);
  if (operationId === undefined) throw new Error("workspace add did not return its exact operation identity");
  const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
  let operation: ThreadWorkspaceOperationRecord | null;
  try {
    const deadline = performance.now() + 15_000;
    do {
      operation = store.getThreadWorkspaceOperation(harness.bot.uid, operationId);
      if (operation === null || (operation.status !== "queued" && operation.status !== "running")) break;
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    } while (performance.now() < deadline);
  } finally {
    store.close();
  }
  if (operation === null || operation === undefined) throw new Error("workspace add operation was not persisted");
  if (operation.status !== "unknown") {
    throw new Error(`workspace add did not reach an unknown terminal outcome: ${JSON.stringify(operation)}`);
  }
  const project = operation.candidateWorkspace.projects.find(item => item.name === "web");
  if (!project?.path || !project.branch) throw new Error("workspace add did not persist its planned path and branch");
  return {
    harness,
    bot,
    fixture,
    operationId,
    operation,
    project,
    existingRepo,
    repo: newRepo,
    worktrees,
    preview: () => preview,
    execution: () => execution,
    startReconcile: () => submitTaskAndWaitForHandoff(harness, inbound({
      ...GROUP_TARGET,
      messageId: `workspace-reconcile-${randomUUID()}`,
      senderId: "owner-1",
      text: reconcileText,
      mentionedUserIds: [harness.bot.uid],
    })),
  };
}

test("thread-workspace-add appends a project to an owned shared workspace and thread-info reports the same ownership", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-expand-")));
  const bot = fixtureBot();
  let harness: CoreHarness | undefined;
  let addResult: string | undefined;
  let threadInfo: string | undefined;
  let toolError: string | undefined;
  const workspaceName = "expand-fixture";
  const existingRepo = join(root, "repos", "api");
  const newRepo = join(root, "repos", "web");
  let createStarted = false;
  const releaseCreate = Promise.withResolvers<void>();
  const expansionPrompt = createPromptGate();
  const infoPrompt = createPromptGate();

  try {
    const worktrees = new RealGitWorktrees(root);
    const createWorktree = worktrees.create.bind(worktrees);
    worktrees.create = async (request) => {
      createStarted = true;
      await releaseCreate.promise;
      return createWorktree(request);
    };
    harness = await createCoreHarness({
      root,
      bot,
      allowedGroupIds: [GROUP_ID],
      worktrees,
      prompt: async ({ promptContext, text }) => {
        if (text !== EXPAND_TEXT && text !== INFO_TEXT) return;
        const prompt = text === EXPAND_TEXT ? expansionPrompt : infoPrompt;
        await prompt.run(async () => {
          try {
            const management = managementTool(promptContext);
            const signal = new AbortController().signal;
            if (text === EXPAND_TEXT) {
              addResult = await management.execute({
                action: "thread-workspace-add",
                short_id: SHORT_ID,
                worktree_name: workspaceName,
                projects: [{ name: "web", repo: newRepo }],
              }, signal);
            } else {
              threadInfo = await management.execute({ action: "thread-info" }, signal);
            }
          } catch (error) {
            toolError = error instanceof Error ? error.message : String(error);
          }
        });
      },
    });

    const fixture = await seedExistingSharedWorkspace(
      harness,
      workspaceName,
      existingRepo,
      newRepo,
    );
    const { workspaceRoot, entryPath, existingProjectPath, initialProject } = fixture;

    await harness.service.submitInbound(inbound({
      ...THREAD,
      messageId: "expand-existing-shared-workspace",
      senderId: "owner-1",
      text: EXPAND_TEXT,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForPromptAction(harness, THREAD, EXPAND_TEXT, expansionPrompt);

    expect(toolError).toBeUndefined();
    if (addResult === undefined) throw new Error("shared workspace expansion was not accepted");
    const result = JSON.parse(addResult) as {
      accepted: boolean;
      status: "queued";
      queued: boolean;
    };
    expect(result).toMatchObject({ accepted: true, status: "queued", queued: true });
    expect(createStarted).toBe(false);
    const expansionStatus = await finishPrompt(harness, THREAD, expansionPrompt);
    expect(expansionStatus.state).toBe("completed");
    for (let attempt = 0; attempt < 10_000 && !createStarted; attempt += 1) {
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    expect(createStarted).toBe(true);
    releaseCreate.resolve();

    const persisted = await waitForAddedProject(harness, "web");
    expect(persisted).not.toBeNull();
    expect(persisted).toMatchObject({
      botUid: harness.bot.uid,
      channelId: THREAD.channelId,
      layout: "shared",
      status: "ready",
      entryPath,
      workspaceRoot,
      error: null,
    });
    expect(persisted?.projects).toHaveLength(2);
    expect(persisted?.projects[0]).toEqual(initialProject);
    const addedProject = persisted?.projects.find(({ name }) => name === "web");
    expect(addedProject).toMatchObject({
      name: "web",
      repo: newRepo,
      branch: workspaceName,
      created: true,
    });
    if (!addedProject?.path) throw new Error("persisted added project omitted its owned path");
    const addedProjectPath = addedProject.path;
    expect(addedProjectPath).not.toBe(existingProjectPath);
    expect(addedProjectPath.startsWith(`${entryPath}/`)).toBe(true);
    expect((await stat(addedProjectPath)).isDirectory()).toBe(true);
    expect(await gitOutput(addedProjectPath, ["rev-parse", "--show-toplevel"])).toBe(addedProjectPath);
    expect(await gitOutput(addedProjectPath, ["branch", "--show-current"])).toBe(workspaceName);
    expect(await readFile(join(addedProjectPath, "origin.txt"), "utf8")).toBe("new web project\n");

    await harness.service.submitInbound(inbound({
      ...THREAD,
      messageId: "inspect-expanded-shared-workspace",
      senderId: "owner-1",
      text: INFO_TEXT,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForPromptAction(harness, THREAD, INFO_TEXT, infoPrompt);
    const infoStatus = await finishPrompt(harness, THREAD, infoPrompt);
    expect(infoStatus.state).toBe("completed");
    expect(toolError).toBeUndefined();
    if (threadInfo === undefined) throw new Error("thread-info returned no workspace result");

    const info = JSON.parse(threadInfo) as {
      channel_id: string;
      workspace?: {
        layout: string;
        status: string;
        projects: Array<{ name: string; repo: string; path: string; branch: string; created: boolean }>;
      };
    };
    expect(info.channel_id).toBe(THREAD.channelId);
    expect(info.workspace).toBeDefined();
    expect(info.workspace).toMatchObject({
      layout: "shared",
      status: "ready",
      projects: persisted!.projects.map(({ name, repo, path, branch, created }) => ({
        name,
        repo,
        path,
        branch,
        created,
      })),
    });
    expect(worktrees.requests).toContainEqual(expect.objectContaining({
      threadId: SHORT_ID,
      label: workspaceName,
      baseDir: newRepo,
      path: join(entryPath, "web"),
    }));
  } finally {
    releaseCreate.resolve();
    expansionPrompt.release();
    infoPrompt.release();
    if (harness) await closeCoreHarness(harness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });
test("thread-delete preserves pending shared expansion ownership and later cleans its recorded Git worktrees", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-expand-delete-")));
  const bot = fixtureBot();
  let harness: CoreHarness | undefined;
  const workspaceName = "expand-delete-fixture";
  const existingRepo = join(root, "repos", "api");
  const newRepo = join(root, "repos", "web");
  let addResult: string | undefined;
  let deletionDuringResult: string | undefined;
  let deletionAfterResult: string | undefined;
  let expansionError: string | undefined;
  let deletionDuringError: string | undefined;
  let deletionAfterError: string | undefined;
  let createdWorktree: ThreadWorkspace | undefined;
  const expansionPrompt = createPromptGate();
  const deletionDuringPrompt = createPromptGate();
  const deletionAfterPrompt = createPromptGate();
  const releaseCreatedWorktree = Promise.withResolvers<void>();
  const worktrees = new RealGitWorktrees(root);
  worktrees.afterCreate = async (workspace) => {
    createdWorktree = workspace;
    await releaseCreatedWorktree.promise;
  };

  try {
    harness = await createCoreHarness({
      root,
      bot,
      worktrees,
      prompt: async ({ promptContext, text }) => {
        const prompt = text === EXPAND_TEXT
          ? expansionPrompt
          : text === DELETE_DURING_EXPANSION_TEXT
            ? deletionDuringPrompt
            : text === DELETE_AFTER_EXPANSION_TEXT ? deletionAfterPrompt : undefined;
        if (!prompt) return;
        await prompt.run(async () => {
          try {
            const management = managementTool(promptContext);
            const signal = new AbortController().signal;
            if (text === EXPAND_TEXT) {
              addResult = await management.execute({
                action: "thread-workspace-add",
                short_id: SHORT_ID,
                worktree_name: workspaceName,
                projects: [{ name: "web", repo: newRepo }],
              }, signal);
            } else {
              const result = await management.execute({
                action: "thread-delete",
                short_id: SHORT_ID,
              }, signal);
              if (text === DELETE_DURING_EXPANSION_TEXT) deletionDuringResult = result;
              else deletionAfterResult = result;
            }
          } catch (error) {
            const detail = error instanceof Error ? error.message : String(error);
            if (text === EXPAND_TEXT) expansionError = detail;
            else if (text === DELETE_DURING_EXPANSION_TEXT) deletionDuringError = detail;
            else deletionAfterError = detail;
          }
        });
      },
    });
    const fixture = await seedExistingSharedWorkspace(
      harness,
      workspaceName,
      existingRepo,
      newRepo,
    );
    const { workspaceRoot, entryPath, existingProjectPath, initialProject } = fixture;

    await harness.service.submitInbound(inbound({
      ...THREAD,
      messageId: "accept-expansion-before-concurrent-delete",
      senderId: "owner-1",
      text: EXPAND_TEXT,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForPromptAction(harness, THREAD, EXPAND_TEXT, expansionPrompt);
    expect(expansionError).toBeUndefined();
    if (addResult === undefined) throw new Error("shared workspace expansion was not accepted");
    expect(JSON.parse(addResult)).toMatchObject({ accepted: true, queued: true });
    expect(worktrees.requests).toHaveLength(0);
    expect((await finishPrompt(harness, THREAD, expansionPrompt)).state).toBe("completed");

    const creationDeadline = performance.now() + 10_000;
    while (createdWorktree === undefined && performance.now() < creationDeadline) {
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    if (!createdWorktree) throw new Error("expansion did not create the real Git worktree");
    const addedProjectPath = createdWorktree.cwd;
    expect(await gitOutput(addedProjectPath, ["rev-parse", "--show-toplevel"])).toBe(addedProjectPath);
    expect(await gitOutput(addedProjectPath, ["branch", "--show-current"])).toBe(workspaceName);

    await harness.service.submitInbound(inbound({
      ...GROUP_TARGET,
      messageId: "delete-thread-during-expansion",
      senderId: "owner-1",
      text: DELETE_DURING_EXPANSION_TEXT,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForPromptAction(
      harness,
      GROUP_TARGET,
      DELETE_DURING_EXPANSION_TEXT,
      deletionDuringPrompt,
    );
    expect(deletionDuringError).toContain("子区工作区追加尚未结算");
    expect(deletionDuringResult).toBeUndefined();
    expect((await finishPrompt(harness, GROUP_TARGET, deletionDuringPrompt)).state).toBe("completed");
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-delete")).toHaveLength(0);
    expect(worktrees.removals).toEqual([]);
    expect(await realpath(existingProjectPath)).toBe(existingProjectPath);
    expect(await realpath(addedProjectPath)).toBe(addedProjectPath);

    const pendingStore = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    try {
      const ownership = pendingStore.getThreadWorkspace(harness.bot.uid, THREAD);
      expect(ownership).toMatchObject({
        layout: "shared",
        status: "ready",
        entryPath,
        workspaceRoot,
      });
      expect(ownership?.projects).toEqual([initialProject]);
      const operation = pendingStore.getLatestThreadWorkspaceOperation(harness.bot.uid, THREAD);
      expect(operation?.status).toBe("running");
      expect(operation?.candidateWorkspace.projects.find(({ name }) => name === "web")).toMatchObject({
        name: "web",
        repo: newRepo,
        path: addedProjectPath,
        branch: workspaceName,
        created: false,
      });
    } finally {
      pendingStore.close();
    }

    releaseCreatedWorktree.resolve();
    const persisted = await waitForAddedProject(harness, "web");
    expect(persisted).toMatchObject({
      layout: "shared",
      status: "ready",
      entryPath,
      workspaceRoot,
    });
    expect(persisted.projects).toHaveLength(2);
    expect(persisted.projects.find(({ name }) => name === "web")).toMatchObject({
      repo: newRepo,
      path: addedProjectPath,
      branch: workspaceName,
      created: true,
    });

    await harness.service.submitInbound(inbound({
      ...GROUP_TARGET,
      messageId: "delete-thread-after-expansion-settles",
      senderId: "owner-1",
      text: DELETE_AFTER_EXPANSION_TEXT,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForPromptAction(
      harness,
      GROUP_TARGET,
      DELETE_AFTER_EXPANSION_TEXT,
      deletionAfterPrompt,
    );
    expect(deletionAfterError).toBeUndefined();
    expect(deletionAfterResult).toContain(`已删除线程 ${SHORT_ID}`);
    expect((await finishPrompt(harness, GROUP_TARGET, deletionAfterPrompt)).state).toBe("completed");
    expect(worktrees.removals).toHaveLength(2);
    expect(worktrees.removals).toContainEqual(expect.objectContaining({
      path: existingProjectPath,
      repo: existingRepo,
      branch: INITIAL_PROJECT_BRANCH,
      force: false,
    }));
    expect(worktrees.removals).toContainEqual(expect.objectContaining({
      path: addedProjectPath,
      repo: newRepo,
      branch: workspaceName,
      force: false,
    }));
    expect(await pathExists(existingProjectPath)).toBe(false);
    expect(await pathExists(addedProjectPath)).toBe(false);
  } finally {
    releaseCreatedWorktree.resolve();
    expansionPrompt.release();
    deletionDuringPrompt.release();
    deletionAfterPrompt.release();
    if (harness) await closeCoreHarness(harness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("thread-workspace-add is cancelled in the target chat without deleting confirmed or unknown resources", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-expand-cancel-")));
  const bot = fixtureBot();
  const worktrees = new ControlledCancellationWorktrees(root);
  const expansionPrompt = createPromptGate();
  let harness: CoreHarness | undefined;
  let addResult: string | undefined;
  let toolError: string | undefined;
  const workspaceName = "expand-cancel-fixture";
  const existingRepo = join(root, "repos", "api");
  const newRepo = join(root, "repos", "web");

  try {
    harness = await createCoreHarness({
      root,
      bot,
      allowedGroupIds: [GROUP_ID],
      worktrees,
      prompt: async ({ promptContext, text }) => {
        if (text !== "start workspace expansion for cancellation") return;
        await expansionPrompt.run(async () => {
          try {
            addResult = await managementTool(promptContext).execute({
              action: "thread-workspace-add",
              short_id: SHORT_ID,
              worktree_name: workspaceName,
              projects: [{ name: "web", repo: newRepo }],
            }, new AbortController().signal);
          } catch (error) {
            toolError = error instanceof Error ? error.message : String(error);
          }
        });
      },
    });
    const fixture = await seedExistingSharedWorkspace(
      harness,
      workspaceName,
      existingRepo,
      newRepo,
    );
    const { existingProjectPath, entryPath } = fixture;

    await harness.service.submitInbound(inbound({
      ...GROUP_TARGET,
      messageId: "start-workspace-expansion-for-cancel",
      senderId: "owner-1",
      text: "start workspace expansion for cancellation",
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForPromptAction(
      harness,
      GROUP_TARGET,
      "start workspace expansion for cancellation",
      expansionPrompt,
    );
    expect(toolError).toBeUndefined();
    if (addResult === undefined) throw new Error("workspace expansion was not accepted");
    expect(JSON.parse(addResult)).toMatchObject({ accepted: true, status: "queued", queued: true });
    const plannedProjectPath = await worktrees.createStarted.promise;
    expect(plannedProjectPath).toBe(join(entryPath, "web"));

    const cancelReply = harness.transport.waitForRemoteText(({ target, text }) =>
      target.channelType === THREAD.channelType
      && target.channelId === THREAD.channelId
      && (text.includes("取消") || text.includes("中止") || text.includes("无法确认")));
    await harness.service.submitInbound(inbound({
      ...THREAD,
      messageId: "cancel-running-workspace-expansion",
      senderId: "owner-1",
      text: "/cancel",
      mentionedUserIds: [harness.bot.uid],
    }));
    await cancelReply;
    expect(worktrees.abortObserved).toBe(true);

    const operationStore = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    let operation = operationStore.getLatestThreadWorkspaceOperation(harness.bot.uid, THREAD);
    try {
      for (let attempt = 0; attempt < 10_000 && operation?.status !== "unknown"; attempt += 1) {
        const turn = Promise.withResolvers<void>();
        setImmediate(turn.resolve);
        await turn.promise;
        operation = operationStore.getLatestThreadWorkspaceOperation(harness.bot.uid, THREAD);
      }
    } finally {
      operationStore.close();
    }
    expect(operation).toMatchObject({
      status: "unknown",
      candidateWorkspace: { layout: "shared", status: "preparing" },
    });
    expect(operation?.candidateWorkspace.projects.find(({ name }) => name === "web")).toMatchObject({
      repo: newRepo,
      path: plannedProjectPath,
      branch: workspaceName,
      created: false,
    });
    expect(worktrees.removals).toEqual([]);
    expect(await pathExists(plannedProjectPath)).toBe(false);
    expect(await realpath(existingProjectPath)).toBe(existingProjectPath);
    expect(await gitOutput(existingProjectPath, ["branch", "--show-current"]))
      .toBe(INITIAL_PROJECT_BRANCH);
    expect((await finishPrompt(harness, GROUP_TARGET, expansionPrompt)).state).toBe("completed");
  } finally {
    worktrees.releaseCreate.resolve();
    expansionPrompt.release();
    if (harness) await closeCoreHarness(harness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("a cancelled safe workspace expansion is not replayed after restart", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-expand-cancel-restart-")));
  const bot = fixtureBot();
  const workspaceName = "expand-cancel-restart-fixture";
  const existingRepo = join(root, "repos", "api");
  const newRepo = join(root, "repos", "web");
  const createAttemptsPath = join(root, "workspace-create-attempts");
  const createAbortedPath = join(root, "workspace-create-aborted");
  const sourceMessageId = "start-workspace-expansion-before-restart";
  const cancelMessageId = "cancel-workspace-expansion-before-restart";
  let setup: CoreHarness | undefined;
  let child: Bun.Subprocess | undefined;
  let childStderr: Promise<string> | undefined;
  let restarted: CoreHarness | undefined;

  try {
    setup = await createCoreHarness({
      root,
      bot,
      allowedGroupIds: [GROUP_ID],
      worktrees: new FakeWorktrees(root),
    });
    const fixture = await seedExistingSharedWorkspace(setup, workspaceName, existingRepo, newRepo);
    await closeCoreHarness(setup, { remove: false });
    setup = undefined;

    const fixtureUrl = new URL("./fixtures/core-fakes.ts", import.meta.url).href;
    const childSource = `
      import { appendFileSync, writeFileSync } from "node:fs";
      import { join } from "node:path";
      import { createCoreHarness, FakeTransport, FakeWorktrees, inbound } from ${JSON.stringify(fixtureUrl)};

      const root = process.env.WORKSPACE_CANCEL_ROOT;
      if (!root) throw new Error("WORKSPACE_CANCEL_ROOT is missing");
      const bot = ${JSON.stringify(bot)};
      const groupId = ${JSON.stringify(GROUP_ID)};
      const shortId = ${JSON.stringify(SHORT_ID)};
      const groupTarget = { channelId: groupId, channelType: 2 };
      const threadTarget = { channelId: groupId + "____" + shortId, channelType: 5 };
      const sourceText = "start workspace expansion before restart";
      const attemptsPath = join(root, "workspace-create-attempts");
      const abortedPath = join(root, "workspace-create-aborted");
      const thread = {
        shortId,
        groupId,
        channelId: threadTarget.channelId,
        name: "Workspace cancellation restart fixture",
        creatorUid: "owner-1",
        status: 1,
        memberCount: 1,
        messageCount: 0,
        createdAt: "2026-11-10T00:00:00.000Z",
        updatedAt: "2026-11-10T00:00:00.000Z",
      };
      const transport = new FakeTransport({ bot });
      transport.setThreads(groupId, [thread]);

      class HeldSafePhaseWorktrees extends FakeWorktrees {
        async create(request, signal) {
          const { onPlanned, ...recordedRequest } = request;
          this.requests.push({ ...recordedRequest });
          appendFileSync(attemptsPath, "create\\n", "utf8");
          if (!signal) throw new Error("workspace operation did not provide a cancellation signal");
          const aborted = Promise.withResolvers();
          const onAbort = () => {
            writeFileSync(abortedPath, "aborted", "utf8");
            aborted.resolve();
          };
          if (signal.aborted) onAbort();
          else signal.addEventListener("abort", onAbort, { once: true });
          await aborted.promise;
          const hold = Promise.withResolvers();
          process.stdin.once("data", hold.resolve);
          await hold.promise;
          signal.removeEventListener("abort", onAbort);
          return { cwd: request.path, branch: request.label };
        }
      }

      const waitForFile = async (path, label) => {
        const deadline = Date.now() + 10_000;
        while (Date.now() < deadline) {
          if (await Bun.file(path).exists()) return;
          await new Promise(resolve => setImmediate(resolve));
        }
        throw new Error("timed out waiting for " + label);
      };
      const service = await createCoreHarness({
        root,
        bot,
        transport,
        allowedGroupIds: [groupId],
        worktrees: new HeldSafePhaseWorktrees(root),
        prompt: async ({ promptContext, text }) => {
          if (text !== sourceText) return;
          const management = promptContext?.tools?.find(({ name }) => name === "octo_management");
          if (!management) throw new Error("octo_management host tool missing");
          await management.execute({
            action: "thread-workspace-add",
            short_id: shortId,
            worktree_name: ${JSON.stringify(workspaceName)},
            projects: [{ name: "web", repo: ${JSON.stringify(newRepo)} }],
          }, new AbortController().signal);
        },
      });

      const sourceReceipt = service.service.receive(inbound({
        ...groupTarget,
        messageId: ${JSON.stringify(sourceMessageId)},
        senderId: "owner-1",
        text: sourceText,
        mentionedUserIds: [bot.uid],
      }));
      await sourceReceipt.ackReady;
      await waitForFile(attemptsPath, "the safe-phase workspace create call");

      const cancelReceipt = service.service.receive(inbound({
        ...threadTarget,
        messageId: ${JSON.stringify(cancelMessageId)},
        senderId: "owner-1",
        text: "/cancel",
        mentionedUserIds: [bot.uid],
      }));
      await cancelReceipt.ackReady;
      await waitForFile(abortedPath, "the workspace operation's cancellation signal");

      const hold = Promise.withResolvers();
      process.stdin.once("data", hold.resolve);
      await hold.promise;
    `;
    child = Bun.spawn([process.execPath, "-e", childSource], {
      env: { ...process.env, WORKSPACE_CANCEL_ROOT: root },
      stdin: "pipe",
      stdout: "ignore",
      stderr: "pipe",
    });
    childStderr = new Response(child.stderr as ReadableStream<Uint8Array>).text();

    const waitForChildFile = async (path: string, label: string): Promise<void> => {
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline) {
        if (await pathExists(path)) return;
        if (child?.exitCode !== null) {
          throw new Error(`cancellation restart fixture exited before ${label}: ${await childStderr}`);
        }
        const turn = Promise.withResolvers<void>();
        setImmediate(turn.resolve);
        await turn.promise;
      }
      throw new Error(`timed out waiting for ${label}`);
    };
    await waitForChildFile(createAttemptsPath, "the workspace create call");
    await waitForChildFile(createAbortedPath, "the accepted workspace cancellation");
    expect(await readFile(createAttemptsPath, "utf8")).toBe("create\n");

    child.kill("SIGKILL");
    expect(await child.exited).not.toBe(0);
    await childStderr;
    child = undefined;

    const interruptedStore = await ChannelStore.open(join(root, "state", "channel.sqlite"));
    try {
      const interrupted = interruptedStore.getLatestThreadWorkspaceOperation(bot.uid, THREAD);
      expect(interrupted).toMatchObject({ status: "running", phase: "project-not-started" });
      expect(interrupted?.candidateWorkspace.projects.find(({ name }) => name === "web"))
        .toMatchObject({ created: false, branch: null });
    } finally {
      interruptedStore.close();
    }

    const restartTransport = new FakeTransport({ bot });
    restartTransport.setThreads(GROUP_ID, [{
      shortId: SHORT_ID,
      groupId: GROUP_ID,
      channelId: THREAD.channelId,
      name: "Workspace cancellation restart fixture",
      creatorUid: "owner-1",
      status: 1,
      memberCount: 1,
      messageCount: 0,
      createdAt: "2026-11-10T00:00:00.000Z",
      updatedAt: "2026-11-10T00:00:00.000Z",
    }]);
    const restartWorktrees = new FakeWorktrees(root);
    restarted = await createCoreHarness({
      root,
      bot,
      transport: restartTransport,
      allowedGroupIds: [GROUP_ID],
      worktrees: restartWorktrees,
    });

    const operationStore = await ChannelStore.open(join(restarted.stateDir, "channel.sqlite"));
    try {
      let operation = operationStore.getLatestThreadWorkspaceOperation(bot.uid, THREAD);
      for (
        let attempt = 0;
        attempt < 10_000 && (operation?.status === "queued" || operation?.status === "running");
        attempt += 1
      ) {
        const turn = Promise.withResolvers<void>();
        setImmediate(turn.resolve);
        await turn.promise;
        operation = operationStore.getLatestThreadWorkspaceOperation(bot.uid, THREAD);
      }
      expect(operation?.status).toBe("cancelled");
      expect(operation?.candidateWorkspace.projects.find(({ name }) => name === "web"))
        .toMatchObject({ created: false, branch: null });
      expect(restartWorktrees.requests).toHaveLength(0);
      expect(operationStore.getThreadWorkspace(bot.uid, THREAD)).toMatchObject({
        layout: "shared",
        status: "ready",
        entryPath: fixture.entryPath,
        projects: [fixture.initialProject],
      });
      expect(await pathExists(join(fixture.entryPath, "web"))).toBe(false);
    } finally {
      operationStore.close();
    }
  } finally {
    if (child && child.exitCode === null) {
      child.kill("SIGKILL");
      await child.exited;
    }
    if (childStderr) await childStderr.catch(() => "");
    if (restarted) await closeCoreHarness(restarted, { remove: false });
    if (setup) await closeCoreHarness(setup, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });
test("workspace-add verify does not claim a worktree from matching Git identity without its operation receipt", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-operation-reconcile-")));
  const bot = fixtureBot();
  const workspaceName = "expand-reconcile-fixture";
  const existingRepo = join(root, "repos", "api");
  const newRepo = join(root, "repos", "web");
  const addText = "add web with a lost workspace-add response";
  const verifyText = "verify the exact workspace-add operation";
  const worktrees = new RealGitWorktrees(root);
  worktrees.afterCreate = async () => {
    throw new Error("worktree exists but the operation-specific receipt was never returned");
  };
  let harness: CoreHarness | undefined;
  let operationId: string | undefined;
  let verification: string | undefined;

  try {
    harness = await createCoreHarness({
      root,
      bot,
      allowedGroupIds: [GROUP_ID],
      worktrees,
      prompt: async ({ promptContext, text }) => {
        if (text !== addText && text !== verifyText) return;
        const management = managementTool(promptContext);
        if (text === addText) {
          const result = JSON.parse(await management.execute({
            action: "thread-workspace-add",
            short_id: SHORT_ID,
            worktree_name: workspaceName,
            projects: [{ name: "web", repo: newRepo }],
          }, new AbortController().signal)) as { operation_id?: string };
          operationId = result.operation_id;
        } else {
          if (operationId === undefined) throw new Error("workspace operation identity missing");
          verification = await management.execute({
            action: "thread-workspace-reconcile",
            short_id: SHORT_ID,
            mode: "verify",
            operation_id: operationId,
          }, new AbortController().signal);
        }
      },
    });
    const fixture = await seedExistingSharedWorkspace(harness, workspaceName, existingRepo, newRepo);
    const addTaskId = await submitTaskAndWaitForHandoff(harness, inbound({
      ...GROUP_TARGET,
      messageId: "workspace-add-without-receipt",
      senderId: "owner-1",
      text: addText,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForTaskCompletion(harness, addTaskId);
    if (operationId === undefined) throw new Error("workspace-add did not return its operation identity");

    const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    let operation = store.getThreadWorkspaceOperation(harness.bot.uid, operationId);
    try {
      const deadline = performance.now() + 15_000;
      while (performance.now() < deadline && operation?.status !== "unknown") {
        const turn = Promise.withResolvers<void>();
        setImmediate(turn.resolve);
        await turn.promise;
        operation = store.getThreadWorkspaceOperation(harness.bot.uid, operationId);
      }
    } finally {
      store.close();
    }
    const project = operation?.candidateWorkspace.projects.find(item => item.name === "web");
    if (project?.path === null || project?.branch === null || project === undefined) {
      throw new Error("unknown workspace operation lost its exact planned path or branch");
    }
    expect(operation).toMatchObject({
      status: "unknown",
      phase: "project-process-exited",
      processIdentity: { cwd: newRepo },
    });
    expect(project).toMatchObject({ repo: newRepo, created: false });
    expect(project.path).toBe(join(fixture.entryPath, "web"));
    expect(await pathExists(project.path)).toBe(true);
    expect(await gitOutput(newRepo, ["show-ref", "--verify", "--quiet", `refs/heads/${project.branch}`]).then(() => true))
      .toBe(true);

    const verifyTaskId = await submitTaskAndWaitForHandoff(harness, inbound({
      ...GROUP_TARGET,
      messageId: "verify-workspace-add-without-receipt",
      senderId: "owner-1",
      text: verifyText,
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitForTaskCompletion(harness, verifyTaskId);
    expect(verification).toBeDefined();
    expect(JSON.parse(verification!)).toMatchObject({
      mode: "verify",
      operation_id: operationId,
      state: "unknown",
      changed: false,
    });
    expect(worktrees.requests).toHaveLength(1);
    expect(worktrees.removals).toEqual([]);
  } finally {
    if (harness) await closeCoreHarness(harness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("an unknown workspace add with a missing path does not block an unrelated repository commit", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-workspace-unrelated-commit-")));
  let harness: CoreHarness | undefined;
  try {
    const setup = await createUnknownWorkspaceAdd(root);
    harness = setup.harness;
    expect(setup.operation.status).toBe("unknown");
    expect(await pathExists(setup.project.path!)).toBe(false);
    const repo = join(root, "independent-repo");
    await createGitRepo(repo, "independent");
    const head = await gitOutput(repo, ["rev-parse", "HEAD"]);
    const target = { channelType: 1 as const, channelId: "owner-1" };
    const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    try {
      store.ensureBinding({
        botUid: harness.bot.uid,
        ...target,
        sessionId: "independent-commit-session",
        sessionFile: null,
        cwd: repo,
      });
    } finally {
      store.close();
    }
    let starts = 0;
    harness.workers.createCommit = async options => {
      starts += 1;
      options.onSpawn({ pid: 900_099, pgid: 900_099, identity: "independent-commit", cwd: options.cwd });
      return {
        run: async () => {
          options.onExecutionGateOpen?.();
          return { exitCode: 0, headBefore: head, headAfter: head };
        },
        stop: async () => true,
      };
    };
    await harness.service.submitInbound(inbound({
      ...target,
      messageId: "independent-commit-during-unknown-workspace-add",
      senderId: "owner-1",
      text: "/commit",
    }));
    const status = await waitForStatus(harness.service, target, state => state.state === "completed" || state.state === "failed");
    expect(status.state).toBe("completed");
    expect(starts).toBe(1);
    expect(setup.worktrees.requests).toHaveLength(1);
  } finally {
    if (harness) await closeCoreHarness(harness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("workspace-add owner disposition releases only the operation blocker and retains the verified workspace", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-safe-abandon-")));
  let fixtureHarness: CoreHarness | undefined;
  try {
    const setup = await createUnknownWorkspaceAdd(root);
    fixtureHarness = setup.harness;
    const taskId = await setup.startReconcile();
    const questionIds = await waitForTaskQuestionDelivery(setup.harness, taskId);
    await submitTaskQuestionAnswerAndWait(setup.harness, taskId, questionIds, inbound({
      ...GROUP_TARGET,
      messageId: "workspace-abandon-owner-approval",
      senderId: "owner-1",
      text: "1",
      mentionedUserIds: [setup.bot.uid],
    }));
    await waitForTaskCompletion(setup.harness, taskId);

    expect(setup.preview()).toMatchObject({ state: "owner-approved" });
    expect(setup.execution()).toMatchObject({
      state: "failed",
      blocker_released: true,
      resources_deleted: false,
    });
    expect(await pathExists(setup.project.path!)).toBe(false);
    expect(await gitOutput(setup.repo, ["branch", "--list", setup.project.branch!])).toBe("");
    expect(await pathExists(setup.fixture.existingProjectPath)).toBe(true);
    expect(await gitOutput(setup.fixture.existingProjectPath, ["branch", "--show-current"])).toBe(INITIAL_PROJECT_BRANCH);
    expect(setup.worktrees.requests).toHaveLength(1);
    expect(setup.worktrees.removals).toEqual([]);

    const store = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
    try {
      expect(store.getThreadWorkspaceOperation(setup.bot.uid, setup.operationId)).toMatchObject({
        status: "failed",
        phase: "project-process-exited",
        processIdentity: { identity: expect.stringContaining("fixture-no-effect-") },
      });
      expect(store.getThreadWorkspace(setup.bot.uid, THREAD)).toMatchObject({
        status: "ready",
        entryPath: setup.fixture.entryPath,
        projects: [setup.fixture.initialProject],
      });
      expect(store.isThreadWorkspaceOperationBlocked(setup.bot.uid, THREAD)).toBe(false);
    } finally {
      store.close();
    }
  } finally {
    if (fixtureHarness) await closeCoreHarness(fixtureHarness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("owner disposition shows and preserves an extant unreceipted path/ref through later shared cleanup", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-retained-residue-")));
  let fixtureHarness: CoreHarness | undefined;
  const worktrees = new class extends RealGitWorktrees {
    private readonly cleanup = createWorktreePort({ command: "/no/omp", worktrunkCandidates: [] });
    override async remove(request: WorktreeRemovalRequest): Promise<WorktreeRemovalOutcome> {
      this.removals.push({ ...request });
      return await this.cleanup.remove(request);
    }
  }(root);
  worktrees.afterCreate = async () => {
    throw new Error("worktree completed but no operation receipt was returned");
  };
  try {
    const setup = await createUnknownWorkspaceAdd(root, undefined, worktrees);
    fixtureHarness = setup.harness;
    const branchRef = `refs/heads/${setup.project.branch!}`;
    const branchOid = await gitOutput(setup.repo, ["show-ref", "--verify", "--hash", branchRef]);
    expect(await pathExists(setup.project.path!)).toBe(true);

    const taskId = await setup.startReconcile();
    const questionIds = await waitForTaskQuestionDelivery(setup.harness, taskId);
    await submitTaskQuestionAnswerAndWait(setup.harness, taskId, questionIds, inbound({
      ...GROUP_TARGET,
      messageId: "workspace-residue-owner-approval",
      senderId: "owner-1",
      text: "1",
      mentionedUserIds: [setup.bot.uid],
    }));
    await waitForTaskCompletion(setup.harness, taskId);

    expect(setup.preview()).toMatchObject({ state: "owner-approved" });
    const observed = setup.preview()?.resource_observations?.find(item =>
      item.kind === "unclaimed-project-candidate" && item.project === "web");
    expect(observed?.pathSnapshot).toMatchObject({
      path: setup.project.path,
      state: "present",
      kind: "directory",
    });
    expect(observed?.branchSnapshot).toMatchObject({
      repo: setup.repo,
      branch: setup.project.branch,
      state: "present",
      oid: branchOid,
    });
    expect(setup.execution()).toMatchObject({
      state: "failed",
      blocker_released: true,
      resources_deleted: false,
    });
    expect(await pathExists(setup.project.path!)).toBe(true);
    expect(await gitOutput(setup.repo, ["show-ref", "--verify", "--hash", branchRef])).toBe(branchOid);
    expect(setup.worktrees.requests).toHaveLength(1);
    expect(setup.worktrees.removals).toEqual([]);

    const removalReceipt = setup.harness.transport.waitForRemoteText(({ target, text }) =>
      target.channelType === THREAD.channelType
      && target.channelId === THREAD.channelId
      && text.startsWith("本地工作区清理未完整完成"),
    );
    await setup.harness.service.submitInbound(inbound({
      ...THREAD,
      messageId: "remove-thread-with-unclaimed-residue",
      senderId: "owner-1",
      text: "/thread remove",
      mentionedUserIds: [setup.bot.uid],
    }));
    const receipt = await removalReceipt;
    expect(receipt.text).toContain("共享入口仍含有未登记内容，已保留");
    expect(await pathExists(setup.project.path!)).toBe(true);
    expect(await gitOutput(setup.repo, ["show-ref", "--verify", "--hash", branchRef])).toBe(branchOid);
    expect(await pathExists(setup.fixture.existingProjectPath)).toBe(false);
    expect(setup.worktrees.requests).toHaveLength(1);
    expect(setup.worktrees.removals.map(item => item.path)).toEqual([setup.fixture.existingProjectPath]);
    expect(setup.harness.transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(0);

    const store = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
    try {
      expect(store.getThreadWorkspaceOperation(setup.bot.uid, setup.operationId)?.status).toBe("failed");
      expect(store.getThreadWorkspace(setup.bot.uid, THREAD)).toMatchObject({
        status: "failed",
        entryPath: setup.fixture.entryPath,
        projects: [{ name: INITIAL_PROJECT_NAME, created: false, path: null, branch: null }],
      });
      expect(store.getThreadWorkspace(setup.bot.uid, THREAD)?.projects.some(item => item.path === setup.project.path)).toBe(false);
      expect(store.isThreadWorkspaceOperationBlocked(setup.bot.uid, THREAD)).toBe(false);
    } finally {
      store.close();
    }
    expect((await setup.harness.transport.listThreads(GROUP_ID)).find(item => item.channelId === THREAD.channelId)?.status).toBe(1);
  } finally {
    if (fixtureHarness) await closeCoreHarness(fixtureHarness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

test("owner approval becomes stale when an extant unclaimed project path changes after preview", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-stale-residue-")));
  let fixtureHarness: CoreHarness | undefined;
  const worktrees = new RealGitWorktrees(root);
  worktrees.afterCreate = async () => {
    throw new Error("worktree completed but no operation receipt was returned");
  };
  try {
    const setup = await createUnknownWorkspaceAdd(
      root,
      async (_harness, _operationId, fixture) => {
        await writeFile(join(fixture.entryPath, "web", "owner-note.txt"), "changed after exact preview\n");
      },
      worktrees,
    );
    fixtureHarness = setup.harness;
    const taskId = await setup.startReconcile();
    const questionIds = await waitForTaskQuestionDelivery(setup.harness, taskId);
    await submitTaskQuestionAnswerAndWait(setup.harness, taskId, questionIds, inbound({
      ...GROUP_TARGET,
      messageId: "workspace-stale-residue-owner-approval",
      senderId: "owner-1",
      text: "1",
      mentionedUserIds: [setup.bot.uid],
    }));
    await waitForTaskCompletion(setup.harness, taskId);

    expect(setup.preview()).toMatchObject({ state: "owner-approved" });
    expect(setup.execution()).toMatchObject({ state: "stale" });
    expect(await pathExists(setup.project.path!)).toBe(true);
    expect(await gitOutput(setup.repo, ["show-ref", "--verify", "--quiet", `refs/heads/${setup.project.branch}`]).then(() => true))
      .toBe(true);
    expect(setup.worktrees.requests).toHaveLength(1);
    expect(setup.worktrees.removals).toEqual([]);
    const store = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
    try {
      expect(store.getThreadWorkspaceOperation(setup.bot.uid, setup.operationId)?.status).toBe("unknown");
      expect(store.isThreadWorkspaceOperationBlocked(setup.bot.uid, THREAD)).toBe(true);
    } finally {
      store.close();
    }
  } finally {
    if (fixtureHarness) await closeCoreHarness(fixtureHarness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

test("owner disposition preserves an unclaimed residue after a stopped single-to-shared conversion", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-single-abandon-")));
  let fixtureHarness: CoreHarness | undefined;
  const worktrees = new RealGitWorktrees(root);
  worktrees.afterCreate = async () => {
    throw new Error("worktree completed but no operation receipt was returned");
  };
  try {
    const setup = await createUnknownWorkspaceAdd(
      root,
      undefined,
      worktrees,
      async (harness, fixture) => {
        const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
        try {
          const workspace = store.getThreadWorkspace(harness.bot.uid, THREAD);
          if (workspace === null) throw new Error("single workspace fixture is missing");
          store.saveThreadWorkspace({ ...workspace, layout: "single", workspaceRoot: null, entryPath: null });
          store.ensureBinding({
            botUid: harness.bot.uid,
            channelId: THREAD.channelId,
            channelType: THREAD.channelType,
            sessionId: "existing-single-session",
            cwd: fixture.existingProjectPath,
            sessionFile: null,
            cwdPinned: true,
          });
        } finally {
          store.close();
        }
      },
    );
    fixtureHarness = setup.harness;
    expect(setup.operation.expectedWorkspace.layout).toBe("single");
    const project = setup.operation.candidateWorkspace.projects.find(item => item.name === "web");
    const original = setup.operation.candidateWorkspace.projects.find(item => item.name === INITIAL_PROJECT_NAME);
    if (!project?.path || !project.branch || !original?.accessPath) throw new Error("conversion candidate lacked its exact project/alias identity");
    const branchRef = `refs/heads/${project.branch}`;
    const branchOid = await gitOutput(setup.repo, ["show-ref", "--verify", "--hash", branchRef]);

    const taskId = await setup.startReconcile();
    const questionIds = await waitForTaskQuestionDelivery(setup.harness, taskId);
    await submitTaskQuestionAnswerAndWait(setup.harness, taskId, questionIds, inbound({
      ...GROUP_TARGET,
      messageId: "workspace-single-abandon-owner-approval",
      senderId: "owner-1",
      text: "1",
      mentionedUserIds: [setup.bot.uid],
    }));
    await waitForTaskCompletion(setup.harness, taskId);

    expect(setup.preview()).toMatchObject({ state: "owner-approved" });
    expect(setup.preview()?.resource_observations?.some(item =>
      item.kind === "candidate-alias" && item.project === INITIAL_PROJECT_NAME && item.path === original.accessPath))
      .toBe(true);
    expect(setup.execution()).toMatchObject({
      state: "failed",
      blocker_released: true,
      resources_deleted: false,
    });
    expect(await pathExists(project.path)).toBe(true);
    expect(await gitOutput(setup.repo, ["show-ref", "--verify", "--hash", branchRef])).toBe(branchOid);
    expect(await pathExists(original.accessPath)).toBe(true);
    expect(setup.worktrees.requests).toHaveLength(1);
    expect(setup.worktrees.removals).toEqual([]);
    const store = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
    try {
      expect(store.getThreadWorkspace(setup.bot.uid, THREAD)).toMatchObject({
        layout: "single",
        status: "ready",
        workspaceRoot: null,
        entryPath: null,
        projects: [setup.fixture.initialProject],
      });
      expect(store.getBinding(setup.bot.uid, THREAD)).toMatchObject({
        sessionId: "existing-single-session",
        cwd: setup.fixture.existingProjectPath,
      });
      expect(store.isThreadWorkspaceOperationBlocked(setup.bot.uid, THREAD)).toBe(false);
    } finally {
      store.close();
    }
  } finally {
    if (fixtureHarness) await closeCoreHarness(fixtureHarness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

test("workspace-add refuses owner disposition after process, binding, or resource evidence changes", async () => {
  for (const scenario of ["process", "binding", "path", "session"] as const) {
    const root = await realpath(await mkdtemp(join(tmpdir(), `omp-core-thread-workspace-stale-${scenario}-`)));
    let fixtureHarness: CoreHarness | undefined;
    try {
      const setup = await createUnknownWorkspaceAdd(root, async (harness, operationId, fixture) => {
        if (scenario === "path") {
          await mkdir(join(fixture.entryPath, "web"), { recursive: true });
          return;
        }
        if (scenario === "session") {
          await writeFile(join(root, "original-session.jsonl"), `${JSON.stringify({
            type: "session", id: "changed-session", cwd: fixture.entryPath,
          })}\n`);
          return;
        }
        const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
        try {
          const operation = store.getThreadWorkspaceOperation(harness.bot.uid, operationId);
          if (!operation) throw new Error("workspace operation vanished during owner preview");
          if (scenario === "process") {
            expect(store.updateThreadWorkspaceOperation({ ...operation, processIdentity: null })).not.toBeNull();
          } else {
            store.ensureBinding({
              botUid: harness.bot.uid,
              channelId: THREAD.channelId,
              channelType: 5,
              sessionId: "changed-session-after-preview",
              cwd: fixture.entryPath,
              sessionFile: null,
              cwdPinned: true,
            });
          }
        } finally {
          store.close();
        }
      }, undefined, async (harness, fixture) => {
        if (scenario !== "session") return;
        const sessionFile = join(root, "original-session.jsonl");
        await writeFile(sessionFile, `${JSON.stringify({
          type: "session", id: "existing-shared-session", cwd: fixture.entryPath,
        })}\n`);
        const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
        try {
          store.ensureBinding({
            botUid: harness.bot.uid,
            ...THREAD,
            sessionId: "existing-shared-session",
            cwd: fixture.entryPath,
            sessionFile,
            cwdPinned: true,
          });
        } finally {
          store.close();
        }
      });
      fixtureHarness = setup.harness;
      const taskId = await setup.startReconcile();
      const questionIds = await waitForTaskQuestionDelivery(setup.harness, taskId);
      await submitTaskQuestionAnswerAndWait(setup.harness, taskId, questionIds, inbound({
        ...GROUP_TARGET,
        messageId: `workspace-stale-owner-${scenario}`,
        senderId: "owner-1",
        text: "1",
        mentionedUserIds: [setup.bot.uid],
      }));
      await waitForTaskCompletion(setup.harness, taskId);

      expect(setup.preview()).toMatchObject({ state: "owner-approved" });
      expect(setup.execution()).toMatchObject({ state: "stale" });
      expect(await pathExists(setup.project.path!)).toBe(scenario === "path");
      expect(setup.worktrees.requests).toHaveLength(1);
      expect(setup.worktrees.removals).toEqual([]);
      const store = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
      try {
        expect(store.getThreadWorkspaceOperation(setup.bot.uid, setup.operationId)?.status).toBe("unknown");
        expect(store.isThreadWorkspaceOperationBlocked(setup.bot.uid, THREAD)).toBe(true);
        if (scenario === "binding") {
          expect(store.getBinding(setup.bot.uid, THREAD)?.sessionId).toBe("changed-session-after-preview");
        }
      } finally {
        store.close();
      }
    } finally {
      if (fixtureHarness) await closeCoreHarness(fixtureHarness, { remove: false });
      await rm(root, { recursive: true, force: true });
    }
  }
}, { timeout: 60_000 });

test("workspace-add owner disposition cannot be authorized by a group member", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-core-thread-workspace-non-owner-")));
  let fixtureHarness: CoreHarness | undefined;
  try {
    const setup = await createUnknownWorkspaceAdd(root);
    fixtureHarness = setup.harness;
    const taskId = await setup.startReconcile();
    const questionIds = await waitForTaskQuestionDelivery(setup.harness, taskId);
    const memberMessage = inbound({
      ...GROUP_TARGET,
      messageId: "workspace-abandon-member-answer",
      senderId: "member-2",
      text: "1",
      mentionedUserIds: [setup.bot.uid],
    });
    const memberHandoff = await submitAndWaitForIngressHandoff(setup.harness, memberMessage);
    expect(memberHandoff.consumerKind).not.toBe("ask");
    const questionStore = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
    try {
      expect(questionIds.map(id => questionStore.getQuestion(id))).toEqual(
        questionIds.map(() => expect.objectContaining({ state: "pending", answer: null })),
      );
      expect(questionIds.map(id => {
        const question = questionStore.getQuestion(id);
        return question === null ? null : JSON.parse(question.payload);
      })).toEqual(questionIds.map(() => expect.objectContaining({ audience: "owner" })));
    } finally {
      questionStore.close();
    }
    await submitTaskQuestionAnswerAndWait(setup.harness, taskId, questionIds, inbound({
      ...GROUP_TARGET,
      messageId: "workspace-abandon-owner-answer",
      senderId: "owner-1",
      text: "2",
      mentionedUserIds: [setup.bot.uid],
    }));
    await waitForTaskCompletion(setup.harness, taskId);

    expect(setup.preview()).toMatchObject({ state: "previewed" });
    expect(setup.execution()).toMatchObject({ state: "blocked" });
    expect(setup.worktrees.removals).toEqual([]);
    const store = await ChannelStore.open(join(setup.harness.stateDir, "channel.sqlite"));
    try {
      expect(questionIds.map(id => store.getQuestion(id))).toEqual(
        questionIds.map(() => expect.objectContaining({ state: "answered", answeredBy: "owner-1", answer: "2" })),
      );
      expect(store.getThreadWorkspaceOperation(setup.bot.uid, setup.operationId)?.status).toBe("unknown");
      expect(store.isThreadWorkspaceOperationBlocked(setup.bot.uid, THREAD)).toBe(true);
    } finally {
      store.close();
    }
  } finally {
    if (fixtureHarness) await closeCoreHarness(fixtureHarness, { remove: false });
    await rm(root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });
