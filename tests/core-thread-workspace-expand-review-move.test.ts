import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  realpath,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { tmpdir } from "node:os";
import type {
  ChatTarget,
  HostTool,
  InboundMessage,
  OmpWorker,
  ThreadSummary,
  ThreadWorkspace,
  ThreadWorkspaceRequest,
  WorkerOptions,
} from "../src/contracts.ts";
import type { ProjectSessionState } from "../src/session/project-session.ts";
import { ChannelStore } from "../src/store/index.ts";
import type {
  BindingRecord,
  TaskRecord,
  ThreadWorkspaceOperationRecord,
  ThreadWorkspaceRecord,
  WorkerLedgerRecord,
} from "../src/store/store-records.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  FakeTransport,
  FakeWorkerFactory,
  FakeWorktrees,
  inbound,
  submitAndWaitForIngressHandoff,
  type CoreHarness,
  type FakePrompt,
} from "./fixtures/core-fakes.ts";

const GROUP_ID = "group-thread-workspace-expand-review";
const GROUP_TARGET = { channelId: GROUP_ID, channelType: 2 as const };
const EXPAND_TEXT = "expand the existing thread workspace for review";
const PRIME_TEXT = "create the existing thread session for review";
const LEGACY_BRANCH = "review-existing-branch";
const LEGACY_DIRTY_CONTENT = "keep this pre-existing thread work\n";
const THREAD_WORKSPACE_NAME = "review-expansion";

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

type MoveFault = "refreshState" | "verification" | "worker-stop";

type ExpansionState = {
  shortId: string;
  repo: string;
  receipt?: unknown;
  error?: string;
  projects?: Array<{ name: string; repo: string }>;
  operationId?: string;
  reconcileText?: string;
  reconcileResult?: unknown;
};

class MoveFaultWorkerFactory extends FakeWorkerFactory {
  readonly moveDispatches: string[] = [];

  constructor(prompt: FakePrompt, private readonly fault: MoveFault) {
    super(prompt);
  }

  override async create(options: WorkerOptions): Promise<OmpWorker> {
    const worker = await super.create(options);
    let moveDispatched = false;
    return new Proxy(worker, {
      get: (target, property) => {
        if (property === "prompt") {
          return async (
            text: string,
            onEvent: Parameters<OmpWorker["prompt"]>[1],
            context?: Parameters<OmpWorker["prompt"]>[2],
          ): Promise<void> => {
            if (text.startsWith("/move ")) {
              moveDispatched = true;
              this.moveDispatches.push(text);
            }
            await target.prompt(text, onEvent, context);
          };
        }
        if (property === "refreshState") {
          return async (): Promise<ProjectSessionState> => {
            if (moveDispatched && this.fault === "refreshState") {
              throw new Error("fixture refreshState failed after native /move dispatch");
            }
            const state = await target.refreshState();
            if (moveDispatched && this.fault === "verification") {
              return { ...state, cwd: options.cwd };
            }
            return state;
          };
        }
        if (property === "stop") {
          return async (): Promise<boolean> => {
            if (moveDispatched && this.fault === "worker-stop") {
              await target.stop();
              throw new Error("fixture worker stop failed after native /move dispatch");
            }
            return target.stop();
          };
        }
        const value = Reflect.get(target, property, target) as unknown;
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as OmpWorker;
  }
}

class MoveConfirmedGateWorkerFactory extends FakeWorkerFactory {
  readonly confirmedMove = Promise.withResolvers<ProjectSessionState>();
  readonly stopStarted = Promise.withResolvers<void>();
  readonly releaseStop = Promise.withResolvers<void>();
  constructor(prompt: FakePrompt) {
    super(prompt);
  }

  override async create(options: WorkerOptions): Promise<OmpWorker> {
    const worker = await super.create(options);
    let moveDispatched = false;
    return new Proxy(worker, {
      get: (target, property) => {
        if (property === "prompt") {
          return async (
            text: string,
            onEvent: Parameters<OmpWorker["prompt"]>[1],
            context?: Parameters<OmpWorker["prompt"]>[2],
          ): Promise<void> => {
            if (text.startsWith("/move ")) moveDispatched = true;
            await target.prompt(text, onEvent, context);
          };
        }
        if (property === "refreshState") {
          return async (): Promise<ProjectSessionState> => {
            const state = await target.refreshState();
            if (moveDispatched) this.confirmedMove.resolve(state);
            return state;
          };
        }
        if (property === "stop") {
          return async (): Promise<boolean> => {
            if (moveDispatched) {
              this.stopStarted.resolve();
              await this.releaseStop.promise;
            }
            return target.stop();
          };
        }
        const value = Reflect.get(target, property, target) as unknown;
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as OmpWorker;
  }
}

class RealGitWorktrees extends FakeWorktrees {
  constructor(private readonly fixtureRoot: string) {
    super(fixtureRoot);
  }

  override async create(request: ThreadWorkspaceRequest): Promise<ThreadWorkspace> {
    const { onPlanned, ...recordedRequest } = request;
    this.requests.push({ ...recordedRequest });
    if (this.failure) throw this.failure;

    const repo = await realpath(request.baseDir);
    const cwd = request.path ?? join(this.fixtureRoot, "worktrees", request.threadId);
    const branch = request.label.toLowerCase()
      .replace(/[^a-z0-9]+/gu, "-")
      .replace(/^-+|-+$/gu, "");
    onPlanned?.({ cwd, branch, repo });
    await mkdir(dirname(cwd), { recursive: true });
    request.lifecycle?.beforeSpawn(repo);
    let child: Bun.Subprocess;
    try {
      child = Bun.spawn([
        "git", "-C", repo, "worktree", "add", "-q", "-b", branch, cwd, request.base ?? "HEAD",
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
    if (exitCode !== 0) throw new Error(`git worktree add failed (${exitCode}): ${stderr.trim()}`);
    return { cwd: await realpath(cwd), branch };
  }
}

class MultiProjectWorktrees extends FakeWorktrees {
  constructor(fixtureRoot: string) {
    super(fixtureRoot);
  }

  override async create(request: ThreadWorkspaceRequest): Promise<ThreadWorkspace> {
    const { onPlanned, ...recordedRequest } = request;
    this.requests.push({ ...recordedRequest });
    if (this.failure) throw this.failure;
    if (!request.path) throw new Error("multi-project fixture requires a planned worktree path");
    const repo = await realpath(request.baseDir);
    const cwd = request.path;
    const branch = `${request.label.toLowerCase().replace(/[^a-z0-9]+/gu, "-")}-${this.requests.length}`;
    onPlanned?.({ cwd, branch, repo });
    await mkdir(dirname(cwd), { recursive: true });
    request.lifecycle?.beforeSpawn(repo);
    let child: Bun.Subprocess;
    try {
      child = Bun.spawn([
        "git", "-C", repo, "worktree", "add", "-q", "-b", branch, cwd, request.base ?? "HEAD",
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
      identity: `fixture-multi-worktree-${child.pid}`,
      cwd: repo,
    });
    const [stderr, exitCode] = await Promise.all([
      new Response(child.stderr as ReadableStream<Uint8Array>).text(),
      child.exited,
    ]);
    request.lifecycle?.onConfirmedExit();
    if (exitCode !== 0) throw new Error(`git worktree add failed (${exitCode}): ${stderr.trim()}`);
    return { cwd: await realpath(cwd), branch };
  }
}

class GateSecondProjectWorktrees extends MultiProjectWorktrees {
  readonly secondProjectStarted = Promise.withResolvers<void>();
  readonly releaseSecondProject = Promise.withResolvers<void>();
  firstProjectIdentity: ThreadWorkspaceOperationRecord["processIdentity"] = null;

  constructor(root: string, private readonly secondRepo: string) {
    super(root);
  }

  override async create(request: ThreadWorkspaceRequest, signal?: AbortSignal): Promise<ThreadWorkspace> {
    if (request.baseDir === this.secondRepo) {
      this.secondProjectStarted.resolve();
      if (signal === undefined) throw new Error("the gated project create did not receive its operation signal");
      const gate = Promise.withResolvers<void>();
      let settled = false;
      const onAbort = (): void => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        gate.reject(signal.reason ?? new Error("gated project creation was cancelled"));
      };
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) onAbort();
      this.releaseSecondProject.promise.then(() => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        gate.resolve();
      });
      await gate.promise;
    } else if (request.lifecycle?.onSpawn !== undefined) {
      const lifecycle = request.lifecycle;
      request = {
        ...request,
        lifecycle: {
          ...lifecycle,
          onSpawn: process => {
            this.firstProjectIdentity = process;
            lifecycle.onSpawn?.(process);
          },
        },
      };
    }
    return await super.create(request);
  }
}

async function git(cwd: string, ...args: string[]): Promise<string> {
  const child = Bun.spawn(["git", "-C", cwd, ...args], {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (exitCode !== 0) throw new Error(`git ${args.join(" ")} failed (${exitCode}): ${stderr.trim()}`);
  return stdout.trim();
}

async function createGitRepo(root: string, name: string): Promise<string> {
  const repo = join(root, "repos", name);
  await mkdir(repo, { recursive: true });
  await writeFile(join(repo, "origin.txt"), `${name} origin\n`, "utf8");
  await git(repo, "init", "-q", "-b", "main");
  await git(repo, "add", ".");
  await git(
    repo,
    "-c",
    "user.email=fixture@example.com",
    "-c",
    "user.name=Fixture",
    "commit",
    "-q",
    "-m",
    "initial fixture commit",
  );
  return realpath(repo);
}

function managementTool(promptContext: { tools?: HostTool[] } | undefined): HostTool {
  const management = promptContext?.tools?.find(({ name }) => name === "octo_management");
  if (!management) throw new Error("octo_management host tool missing from the real prompt context");
  return management;
}

type FixtureOptions = {
  moveFault?: MoveFault;
  worktrees?: (root: string) => FakeWorktrees;
  workerFactory?: (prompt: FakePrompt) => FakeWorkerFactory;
  primeSession?: boolean;
};

type ReviewFixture = {
  root: string;
  harness: CoreHarness;
  bot: CoreHarness["bot"];
  thread: ThreadSummary;
  target: { channelId: string; channelType: 5 };
  shortId: string;
  sourceRepo: string;
  legacyPath: string;
  additionalRepo: string;
  originalBinding: BindingRecord;
  expansion: ExpansionState;
  worktrees: FakeWorktrees;
};

async function createReviewFixture(options: FixtureOptions = {}): Promise<ReviewFixture> {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-thread-expand-review-move-")));
  const bot = { uid: `bot-thread-expand-review-${randomUUID()}`, name: "Thread Expansion Review Fixture" };
  const sourceRepo = await createGitRepo(root, "legacy-source");
  const additionalRepo = await createGitRepo(root, "additional-source");
  const legacyPath = join(root, "legacy-project-worktree");
  await git(sourceRepo, "worktree", "add", "-q", "-b", LEGACY_BRANCH, legacyPath);
  const canonicalLegacyPath = await realpath(legacyPath);
  await writeFile(join(canonicalLegacyPath, "dirty.txt"), LEGACY_DIRTY_CONTENT, "utf8");

  const expansion: ExpansionState = { shortId: "", repo: additionalRepo };
  const prompt: FakePrompt = async ({ text, promptContext }) => {
    if (text === EXPAND_TEXT) {
      try {
        const result = await managementTool(promptContext).execute({
          action: "thread-workspace-add",
          short_id: expansion.shortId,
          worktree_name: THREAD_WORKSPACE_NAME,
          projects: expansion.projects ?? [{ name: "added-project", repo: expansion.repo }],
        }, new AbortController().signal);
        const receipt = JSON.parse(result) as { operation_id?: string };
        expansion.receipt = receipt;
        if (typeof receipt.operation_id !== "string") throw new Error("workspace add omitted its operation identity");
        expansion.operationId = receipt.operation_id;
      } catch (error) {
        expansion.error = error instanceof Error ? error.message : String(error);
        throw error;
      }
      return;
    }
    if (text === expansion.reconcileText) {
      if (expansion.operationId === undefined) throw new Error("workspace operation identity missing for verification");
      const result = await managementTool(promptContext).execute({
        action: "thread-workspace-reconcile",
        short_id: expansion.shortId,
        mode: "verify",
        operation_id: expansion.operationId,
      }, new AbortController().signal);
      expansion.reconcileResult = JSON.parse(result) as unknown;
    }
  };
  const workers = options.workerFactory?.(prompt)
    ?? (options.moveFault === undefined
      ? new FakeWorkerFactory(prompt)
      : new MoveFaultWorkerFactory(prompt, options.moveFault));
  const worktrees = options.worktrees?.(root) ?? new RealGitWorktrees(root);
  const transport = new FakeTransport({ bot });
  const harness = await createCoreHarness({
    root,
    bot,
    transport,
    workers,
    worktreePort: worktrees,
    allowedGroupIds: [GROUP_ID],
  });

  try {
    const thread = await transport.createThread(GROUP_ID, "Existing single-project review thread");
    expansion.shortId = thread.shortId;
    const target = { channelId: thread.channelId, channelType: 5 as const };
    const store = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    try {
      store.ensureBinding({
        botUid: bot.uid,
        ...GROUP_TARGET,
        sessionId: "review-parent-session",
        cwd: sourceRepo,
        sessionFile: null,
        cwdPinned: true,
      });
      store.ensureBinding({
        botUid: bot.uid,
        ...target,
        sessionId: "review-original-thread-session",
        cwd: canonicalLegacyPath,
        sessionFile: null,
        cwdPinned: true,
      });
      store.saveThreadWorkspace({
        botUid: bot.uid,
        ...target,
        layout: "single",
        status: "ready",
        workspaceRoot: null,
        entryPath: null,
        projects: [{
          name: "legacy-project",
          repo: sourceRepo,
          path: canonicalLegacyPath,
          branch: LEGACY_BRANCH,
          created: true,
        }],
        error: null,
      });
    } finally {
      store.close();
    }

    if (options.primeSession !== false) {
      const primingTaskId = await submitTaskAndWaitForHandoff(harness, inbound({
        ...target,
        messageId: "prime-review-thread-session",
        senderId: "owner-1",
        text: PRIME_TEXT,
        mentionedUserIds: [bot.uid],
      }));
      const primed = await waitForTaskCompletion(harness, primingTaskId);
      if (primed.sessionId === null) {
        throw new Error("fixture failed to create the original thread session");
      }
    }

    const snapshotStore = await ChannelStore.open(join(harness.stateDir, "channel.sqlite"));
    let originalBinding: BindingRecord | null;
    try {
      originalBinding = snapshotStore.getBinding(bot.uid, target);
    } finally {
      snapshotStore.close();
    }
    if (
      originalBinding === null
      || (options.primeSession !== false && originalBinding.sessionFile === null)
    ) {
      throw new Error("fixture did not persist the original binding/session file");
    }
    return {
      root,
      harness,
      bot,
      thread,
      target,
      shortId: thread.shortId,
      sourceRepo,
      legacyPath: canonicalLegacyPath,
      additionalRepo,
      originalBinding,
      expansion,
      worktrees,
    };
  } catch (error) {
    await closeCoreHarness(harness, { remove: false });
    await rm(root, { recursive: true, force: true });
    throw error;
  }
}

async function submitExpansion(fixture: ReviewFixture): Promise<void> {
  const taskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
    ...GROUP_TARGET,
    messageId: `expand-review-${randomUUID()}`,
    senderId: "owner-1",
    text: EXPAND_TEXT,
    mentionedUserIds: [fixture.bot.uid],
  }));
  const task = await waitForTaskCompletion(fixture.harness, taskId);
  expect(task.state).toBe("completed");
  expect(fixture.expansion.error).toBeUndefined();
  expect(fixture.expansion.receipt).toMatchObject({ accepted: true, status: "queued" });
}

type ReviewSnapshot = {
  operation: ThreadWorkspaceOperationRecord | null;
  workspace: ThreadWorkspaceRecord | null;
  binding: BindingRecord | null;
  operationBlocked: boolean;
  ledger: WorkerLedgerRecord | null;
};

async function readSnapshot(
  root: string,
  botUid: string,
  target: ChatTarget,
): Promise<ReviewSnapshot> {
  const store = await ChannelStore.open(join(root, "state", "channel.sqlite"));
  try {
    const operation = store.getLatestThreadWorkspaceOperation(botUid, target);
    return {
      operation,
      workspace: store.getThreadWorkspace(botUid, target),
      binding: store.getBinding(botUid, target),
      operationBlocked: store.isThreadWorkspaceOperationBlocked(botUid, target),
      ledger: operation?.workerLedgerId === null || operation?.workerLedgerId === undefined
        ? null
        : store.getWorkerLedger(botUid, operation.workerLedgerId),
    };
  } finally {
    store.close();
  }
}

async function waitForTerminalOperation(
  root: string,
  botUid: string,
  target: ChatTarget,
): Promise<ReviewSnapshot> {
  const deadline = performance.now() + 15_000;
  while (performance.now() < deadline) {
    const snapshot = await readSnapshot(root, botUid, target);
    if (
      snapshot.operation !== null
      && ["complete", "failed", "cancelled", "unknown"].includes(snapshot.operation.status)
    ) return snapshot;
    const turn = Promise.withResolvers<void>();
    setImmediate(turn.resolve);
    await turn.promise;
  }
  throw new Error(`thread workspace operation did not settle: ${JSON.stringify(await readSnapshot(root, botUid, target))}`);
}
async function stageMoveConfirmedOperation(
  fixture: ReviewFixture,
  status: "running" | "unknown",
): Promise<ThreadWorkspaceOperationRecord> {
  const before = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
  const operation = before.operation;
  const entryPath = operation?.candidateWorkspace.entryPath;
  if (operation === null || entryPath === null || entryPath === undefined) {
    throw new Error("workspace operation lacks its candidate entry");
  }
  const store = await ChannelStore.open(join(fixture.root, "state", "channel.sqlite"));
  try {
    const confirmed = store.updateThreadWorkspaceOperation({
      ...operation,
      status,
      phase: "move-confirmed",
      workerLedgerId: null,
      candidateBinding: {
        ...operation.expectedBinding,
        cwd: entryPath,
        cwdPinned: true,
      },
    });
    if (confirmed === null) throw new Error("could not stage move-confirmed recovery");
    return confirmed;
  } finally {
    store.close();
  }
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await stat(path);
    return true;
  } catch (error) {
    if (typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT") {
      return false;
    }
    throw error;
  }
}

async function readSessionHeader(path: string): Promise<{ id?: unknown; cwd?: unknown }> {
  const firstLine = (await readFile(path, "utf8")).split("\n", 1)[0] ?? "";
  return JSON.parse(firstLine) as { id?: unknown; cwd?: unknown };
}

for (const fault of ["refreshState", "verification", "worker-stop"] as const) {
  test(`a non-cancellation ${fault} failure after native /move stays unknown and retains the original ownership`, async () => {
    const fixture = await createReviewFixture({ moveFault: fault });
    try {
      await submitExpansion(fixture);
      const snapshot = await waitForTerminalOperation(
        fixture.root,
        fixture.bot.uid,
        fixture.target,
      );
      const operation = snapshot.operation;
      expect(operation).not.toBeNull();
      if (operation === null) throw new Error("workspace operation disappeared");

      const workerFactory = fixture.harness.workers as MoveFaultWorkerFactory;
      expect(workerFactory.moveDispatches).toHaveLength(1);
      expect(operation).toMatchObject({
        status: "unknown",
        phase: "move-dispatch-intent",
        workerLedgerId: expect.any(String),
        expectedBinding: {
          sessionId: fixture.originalBinding.sessionId,
          cwd: fixture.legacyPath,
          sessionFile: fixture.originalBinding.sessionFile,
        },
        expectedWorkspace: {
          layout: "single",
          projects: [{
            name: "legacy-project",
            path: fixture.legacyPath,
            branch: LEGACY_BRANCH,
            created: true,
          }],
        },
      });
      expect(snapshot.workspace).toMatchObject({
        layout: "single",
        status: "ready",
        entryPath: null,
        projects: [{ path: fixture.legacyPath, branch: LEGACY_BRANCH, created: true }],
      });
      expect(snapshot.binding).toMatchObject({
        sessionId: fixture.originalBinding.sessionId,
        cwd: fixture.legacyPath,
        sessionFile: fixture.originalBinding.sessionFile,
      });
      expect(snapshot.operationBlocked).toBe(true);

      const operationWorkspace = operation.candidateWorkspace;
      expect(operationWorkspace.workspaceRoot).not.toBeNull();
      expect(operationWorkspace.entryPath).not.toBeNull();
      const entryPath = operationWorkspace.entryPath!;
      const addedProject = operationWorkspace.projects.find(({ name }) => name === "added-project");
      expect(addedProject).toMatchObject({
        repo: fixture.additionalRepo,
        path: join(entryPath, "added-project"),
        created: true,
      });
      expect(addedProject?.branch).toBeTruthy();
      if (addedProject === undefined || addedProject.path === null) {
        throw new Error("confirmed project ownership has no path");
      }
      expect(await git(addedProject.path, "rev-parse", "--show-toplevel")).toBe(addedProject.path);
      expect(await realpath(join(entryPath, "legacy-project"))).toBe(fixture.legacyPath);
      expect(await readSessionHeader(fixture.originalBinding.sessionFile!)).toMatchObject({
        id: fixture.originalBinding.sessionId,
        cwd: entryPath,
      });
      expect(snapshot.ledger).toMatchObject({
        sessionId: fixture.originalBinding.sessionId,
        sessionFile: fixture.originalBinding.sessionFile,
        cwd: fixture.legacyPath,
        moveTargetCwd: entryPath,
        state: fault === "worker-stop" ? "running" : "stopped",
      });
    } finally {
      await closeCoreHarness(fixture.harness, { remove: false });
      await rm(fixture.root, { recursive: true, force: true });
    }
  }, { timeout: 30_000 });
}

test("restart preserves the exact unknown move phase and original session instead of replaying native /move", async () => {
  const fixture = await createReviewFixture({ moveFault: "refreshState" });
  let restarted: CoreHarness | undefined;
  let fixtureClosed = false;
  try {
    await submitExpansion(fixture);
    const beforeRestart = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    const operation = beforeRestart.operation;
    if (operation === null) throw new Error("workspace operation disappeared before restart");
    expect(operation).toMatchObject({
      status: "unknown",
      phase: "move-dispatch-intent",
      workerLedgerId: expect.any(String),
      processIdentity: {
        identity: expect.stringContaining("fixture-git-worktree-"),
      },
    });
    expect(beforeRestart.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(beforeRestart.ledger).toMatchObject({
      state: "stopped",
      sessionId: fixture.originalBinding.sessionId,
      sessionFile: fixture.originalBinding.sessionFile,
      moveTargetCwd: operation.candidateWorkspace.entryPath,
    });
    const sessionHeader = await readSessionHeader(fixture.originalBinding.sessionFile!);

    await closeCoreHarness(fixture.harness, { remove: false });
    fixtureClosed = true;
    const transport = new FakeTransport({ bot: fixture.bot });
    transport.setThreads(GROUP_ID, [fixture.thread]);
    const workers = new FakeWorkerFactory();
    restarted = await createCoreHarness({
      root: fixture.root,
      bot: fixture.bot,
      transport,
      workers,
      worktreePort: fixture.worktrees,
      allowedGroupIds: [GROUP_ID],
    });
    const afterRestart = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);

    expect(afterRestart.operation).toMatchObject({
      id: operation.id,
      status: "unknown",
      phase: "move-dispatch-intent",
      workerLedgerId: operation.workerLedgerId,
      processIdentity: operation.processIdentity,
    });
    expect(afterRestart.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(afterRestart.operationBlocked).toBe(true);
    expect(afterRestart.ledger).toMatchObject({ state: "stopped", moveTargetCwd: operation.candidateWorkspace.entryPath });
    expect(workers.prompts.filter(({ text }) => text.startsWith("/move "))).toEqual([]);
    expect((fixture.harness.workers as MoveFaultWorkerFactory).moveDispatches).toHaveLength(1);
    expect(await readSessionHeader(fixture.originalBinding.sessionFile!)).toEqual(sessionHeader);
  } finally {
    if (restarted) await closeCoreHarness(restarted, { remove: false });
    if (!fixtureClosed) await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

for (const phase of ["move-dispatch-intent", "move-confirmed"] as const) {
  test(`workspace recovery does not publish ${phase} after a created project disappears`, async () => {
    const fixture = await createReviewFixture({ moveFault: "refreshState" });
    try {
      await submitExpansion(fixture);
      const before = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
      const operation = before.operation;
      if (operation === null) throw new Error("unknown move operation disappeared");
      const entryPath = operation.candidateWorkspace.entryPath;
      const project = operation.candidateWorkspace.projects.find(({ name }) => name === "added-project");
      if (entryPath === null || project?.path === null || project === undefined) {
        throw new Error("move operation lacks its created project path");
      }
      if (phase === "move-confirmed") {
        const store = await ChannelStore.open(join(fixture.root, "state", "channel.sqlite"));
        try {
          const confirmed = store.updateThreadWorkspaceOperation({
            ...operation,
            phase,
            status: "unknown",
            workerLedgerId: null,
            candidateBinding: {
              ...operation.expectedBinding,
              cwd: entryPath,
              cwdPinned: true,
            },
          });
          if (confirmed === null) throw new Error("could not stage the confirmed-move recovery phase");
        } finally {
          store.close();
        }
      }
      await rm(project.path, { recursive: true, force: true });

      fixture.expansion.reconcileText = `verify ${phase} after a created project disappears`;
      const verifyTaskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
        ...GROUP_TARGET,
        messageId: `verify-${phase}-with-missing-project`,
        senderId: "owner-1",
        text: fixture.expansion.reconcileText,
        mentionedUserIds: [fixture.bot.uid],
      }));
      await waitForTaskCompletion(fixture.harness, verifyTaskId);

      expect(fixture.expansion.reconcileResult).toMatchObject({
        mode: "verify",
        state: "unknown",
        changed: false,
        phase,
      });
      const after = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
      expect(after.operation).toMatchObject({ status: "unknown", phase });
      expect(after.workspace).toMatchObject({
        status: "ready",
        layout: "single",
        projects: [{ path: fixture.legacyPath, branch: LEGACY_BRANCH, created: true }],
      });
      expect(after.binding).toMatchObject({
        sessionId: fixture.originalBinding.sessionId,
        cwd: fixture.legacyPath,
        sessionFile: fixture.originalBinding.sessionFile,
      });
      expect(after.operationBlocked).toBe(true);
      expect(await pathExists(project.path)).toBe(false);
      expect(fixture.worktrees.requests).toHaveLength(1);
      expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toHaveLength(1);
    } finally {
      await closeCoreHarness(fixture.harness, { remove: false });
      await rm(fixture.root, { recursive: true, force: true });
    }
  }, { timeout: 45_000 });
}

test("restart automatically requeues a persisted move-confirmed workspace operation", async () => {
  const fixture = await createReviewFixture({ moveFault: "refreshState" });
  let restarted: CoreHarness | undefined;
  let fixtureClosed = false;
  try {
    await submitExpansion(fixture);
    const operation = await stageMoveConfirmedOperation(fixture, "running");
    const entryPath = operation.candidateWorkspace.entryPath;
    if (entryPath === null) throw new Error("workspace operation lacks its candidate entry");
    const project = operation.candidateWorkspace.projects.find(({ name }) => name === "added-project");
    const originalProject = operation.candidateWorkspace.projects.find(({ name }) => name === "legacy-project");
    if (project?.path === null || project === undefined || originalProject?.accessPath === undefined) {
      throw new Error("move operation lacks its created project or original alias");
    }
    const aliasPath = originalProject.accessPath;
    const sessionHeader = await readSessionHeader(fixture.originalBinding.sessionFile!);

    await closeCoreHarness(fixture.harness, { remove: false });
    fixtureClosed = true;
    const transport = new FakeTransport({ bot: fixture.bot });
    transport.setThreads(GROUP_ID, [fixture.thread]);
    const workers = new FakeWorkerFactory();
    restarted = await createCoreHarness({
      root: fixture.root,
      bot: fixture.bot,
      transport,
      workers,
      worktreePort: fixture.worktrees,
      allowedGroupIds: [GROUP_ID],
    });
    const after = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);

    expect(after.operation).toMatchObject({
      id: operation.id,
      status: "complete",
      phase: "committed",
      candidateBinding: {
        sessionId: fixture.originalBinding.sessionId,
        cwd: entryPath,
        sessionFile: fixture.originalBinding.sessionFile,
        cwdPinned: true,
      },
    });
    expect(after.workspace).toMatchObject({
      status: "ready",
      layout: "shared",
      entryPath,
      projects: expect.arrayContaining([
        expect.objectContaining({ name: "added-project", path: project.path, created: true }),
      ]),
    });
    expect(after.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: entryPath,
      sessionFile: fixture.originalBinding.sessionFile,
      cwdPinned: true,
    });
    expect(await realpath(aliasPath)).toBe(fixture.legacyPath);
    expect(await readSessionHeader(fixture.originalBinding.sessionFile!)).toEqual(sessionHeader);
    expect(fixture.worktrees.requests).toHaveLength(1);
    expect(workers.prompts.filter(({ text }) => text.startsWith("/move "))).toEqual([]);
    expect((fixture.harness.workers as MoveFaultWorkerFactory).moveDispatches).toHaveLength(1);
  } finally {
    if (restarted) await closeCoreHarness(restarted, { remove: false });
    if (!fixtureClosed) await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

test("normal native /move publishes from live verification without scanning recovery session roots", async () => {
  const fixture = await createReviewFixture();
  const serviceInternals = fixture.harness.service as unknown as {
    sessions: {
      findConfirmedMovedSession: (
        previous: BindingRecord,
        targetCwd: string,
      ) => Promise<{ sessionId: string; cwd: string; sessionFile: string | null } | undefined>;
    };
  };
  const sessions = serviceInternals.sessions;
  const originalFindMovedSession = sessions.findConfirmedMovedSession;
  try {
    sessions.findConfirmedMovedSession = async () => {
      throw new Error("live native /move must not invoke the recovery session-root search");
    };
    await submitExpansion(fixture);
    const after = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);

    expect(after.operation).toMatchObject({ status: "complete", phase: "committed" });
    expect(after.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: after.operation?.candidateWorkspace.entryPath,
      sessionFile: fixture.originalBinding.sessionFile,
      cwdPinned: true,
    });
    expect(fixture.worktrees.requests).toHaveLength(1);
    expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toHaveLength(1);
  } finally {
    sessions.findConfirmedMovedSession = originalFindMovedSession;
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

for (const missing of ["migrated session", "original project alias"] as const) {
  test(`restart does not republish move-confirmed workspace when its ${missing} is missing`, async () => {
    const fixture = await createReviewFixture({ moveFault: "refreshState" });
    let restarted: CoreHarness | undefined;
    let fixtureClosed = false;
    try {
      await submitExpansion(fixture);
      const operation = await stageMoveConfirmedOperation(fixture, "running");
      const originalProject = operation.candidateWorkspace.projects.find(({ name }) => name === "legacy-project");
      if (originalProject?.accessPath === undefined) throw new Error("move operation lacks its original project alias");
      const missingPath = missing === "migrated session"
        ? fixture.originalBinding.sessionFile
        : originalProject.accessPath;
      if (missingPath === null) throw new Error("fixture lacks the migrated session file");
      await rm(missingPath, { force: true });

      await closeCoreHarness(fixture.harness, { remove: false });
      fixtureClosed = true;
      const transport = new FakeTransport({ bot: fixture.bot });
      transport.setThreads(GROUP_ID, [fixture.thread]);
      const workers = new FakeWorkerFactory();
      restarted = await createCoreHarness({
        root: fixture.root,
        bot: fixture.bot,
        transport,
        workers,
        worktreePort: fixture.worktrees,
        allowedGroupIds: [GROUP_ID],
      });
      const after = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);

      expect(after.operation).toMatchObject({ id: operation.id, status: "unknown", phase: "move-confirmed" });
      expect(after.operation?.error?.toLowerCase()).toContain(missing === "migrated session" ? "session" : "alias");
      expect(after.workspace).toMatchObject({
        status: "ready",
        layout: "single",
        projects: [{ path: fixture.legacyPath, branch: LEGACY_BRANCH, created: true }],
      });
      expect(after.binding).toMatchObject({
        sessionId: fixture.originalBinding.sessionId,
        cwd: fixture.legacyPath,
        sessionFile: fixture.originalBinding.sessionFile,
      });
      expect(after.operationBlocked).toBe(true);
      expect(await pathExists(missingPath)).toBe(false);
      expect(fixture.worktrees.requests).toHaveLength(1);
      expect((fixture.harness.workers as MoveFaultWorkerFactory).moveDispatches).toHaveLength(1);
      expect(workers.prompts.filter(({ text }) => text.startsWith("/move "))).toEqual([]);

      const unrelatedTaskId = await submitTaskAndWaitForHandoff(restarted, inbound({
        ...GROUP_TARGET,
        messageId: `unrelated-after-${missing.replaceAll(" ", "-")}`,
        senderId: "owner-1",
        text: "unrelated group work",
        mentionedUserIds: [fixture.bot.uid],
      }));
      expect((await waitForTaskCompletion(restarted, unrelatedTaskId)).state).toBe("completed");
    } finally {
      if (restarted) await closeCoreHarness(restarted, { remove: false });
      if (!fixtureClosed) await closeCoreHarness(fixture.harness, { remove: false });
      await rm(fixture.root, { recursive: true, force: true });
    }
  }, { timeout: 45_000 });
}

for (const missing of ["migrated session", "original project alias"] as const) {
  test(`manual move verification keeps the operation unknown when its ${missing} is missing`, async () => {
    const fixture = await createReviewFixture({ moveFault: "refreshState" });
    try {
      await submitExpansion(fixture);
      const operation = await stageMoveConfirmedOperation(fixture, "unknown");
      const originalProject = operation.candidateWorkspace.projects.find(({ name }) => name === "legacy-project");
      if (originalProject?.accessPath === undefined) throw new Error("move operation lacks its original project alias");
      const missingPath = missing === "migrated session"
        ? fixture.originalBinding.sessionFile
        : originalProject.accessPath;
      if (missingPath === null) throw new Error("fixture lacks the migrated session file");
      await rm(missingPath, { force: true });

      fixture.expansion.reconcileText = `verify move with missing ${missing}`;
      const verifyTaskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
        ...GROUP_TARGET,
        messageId: `verify-missing-${missing.replaceAll(" ", "-")}`,
        senderId: "owner-1",
        text: fixture.expansion.reconcileText,
        mentionedUserIds: [fixture.bot.uid],
      }));
      await waitForTaskCompletion(fixture.harness, verifyTaskId);

      expect(fixture.expansion.reconcileResult).toMatchObject({
        mode: "verify",
        state: "unknown",
        changed: false,
        phase: "move-confirmed",
      });
      const result = fixture.expansion.reconcileResult;
      if (typeof result !== "object" || result === null || !("reason" in result)
        || typeof result.reason !== "string") {
        throw new Error("manual verification omitted its evidence failure reason");
      }
      expect(result.reason.toLowerCase()).toContain(missing === "migrated session" ? "session" : "alias");
      const after = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
      expect(after.operation).toMatchObject({ id: operation.id, status: "unknown", phase: "move-confirmed" });
      expect(after.operation?.error?.toLowerCase()).toContain(missing === "migrated session" ? "session" : "alias");
      expect(after.workspace).toMatchObject({
        status: "ready",
        layout: "single",
        projects: [{ path: fixture.legacyPath, branch: LEGACY_BRANCH, created: true }],
      });
      expect(after.binding).toMatchObject({
        sessionId: fixture.originalBinding.sessionId,
        cwd: fixture.legacyPath,
        sessionFile: fixture.originalBinding.sessionFile,
      });
      expect(after.operationBlocked).toBe(true);
      expect(await pathExists(missingPath)).toBe(false);
      expect(fixture.worktrees.requests).toHaveLength(1);
      expect((fixture.harness.workers as MoveFaultWorkerFactory).moveDispatches).toHaveLength(1);
    } finally {
      await closeCoreHarness(fixture.harness, { remove: false });
      await rm(fixture.root, { recursive: true, force: true });
    }
  }, { timeout: 45_000 });
}

test("manual move verification retains the valid path for an uninitialized session", async () => {
  const fixture = await createReviewFixture({ primeSession: false });
  const originalUpdate = ChannelStore.prototype.updateThreadWorkspaceOperation;
  let interrupted = false;
  try {
    if (fixture.originalBinding.sessionFile !== null) throw new Error("fixture unexpectedly initialized its session");
    ChannelStore.prototype.updateThreadWorkspaceOperation = function (
      this: ChannelStore,
      operation: ThreadWorkspaceOperationRecord,
    ) {
      if (!interrupted && operation.phase === "move-confirmed") {
        interrupted = true;
        const confirmed = originalUpdate.call(this, operation);
        if (confirmed === null) throw new Error("could not persist the simulated move confirmation");
        throw new Error("fixture interruption after persisting an uninitialized-session move confirmation");
      }
      return originalUpdate.call(this, operation);
    };

    await submitExpansion(fixture);
    const interruptedOperation = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(interrupted).toBe(true);
    expect(interruptedOperation.operation).toMatchObject({
      status: "unknown",
      phase: "move-confirmed",
      candidateBinding: { sessionId: fixture.originalBinding.sessionId, sessionFile: null },
    });

    ChannelStore.prototype.updateThreadWorkspaceOperation = originalUpdate;
    fixture.expansion.reconcileText = "verify uninitialized-session move";
    const verifyTaskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
      ...GROUP_TARGET,
      messageId: "verify-uninitialized-session-move",
      senderId: "owner-1",
      text: fixture.expansion.reconcileText,
      mentionedUserIds: [fixture.bot.uid],
    }));
    await waitForTaskCompletion(fixture.harness, verifyTaskId);
    expect(fixture.expansion.reconcileResult).toMatchObject({
      mode: "verify",
      state: "queued",
      phase: "move-confirmed",
      changed: true,
    });

    const after = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(after.operation).toMatchObject({ status: "complete", phase: "committed" });
    expect(after.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: after.operation?.candidateWorkspace.entryPath,
      sessionFile: null,
      cwdPinned: true,
    });
    expect(after.operationBlocked).toBe(false);
    expect(fixture.worktrees.requests).toHaveLength(1);
    expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toEqual([]);
  } finally {
    ChannelStore.prototype.updateThreadWorkspaceOperation = originalUpdate;
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });

test("a created project disappearing after verify queues but before its runner starts prevents ready publication", async () => {
  const fixture = await createReviewFixture({ moveFault: "refreshState" });
  const service = fixture.harness.service as unknown as {
    scheduleThreadWorkspaceOperation: (operation: ThreadWorkspaceOperationRecord) => void;
  };
  const schedule = service.scheduleThreadWorkspaceOperation.bind(fixture.harness.service);
  const queued: { operation: ThreadWorkspaceOperationRecord | null } = { operation: null };
  try {
    await submitExpansion(fixture);
    const before = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    const operation = before.operation;
    const project = operation?.candidateWorkspace.projects.find(({ name }) => name === "added-project");
    if (operation === null || project?.path === null || project === undefined) {
      throw new Error("move operation lacks its created project path");
    }

    service.scheduleThreadWorkspaceOperation = recovered => {
      queued.operation = recovered;
    };
    fixture.expansion.reconcileText = "verify then remove project before recovered runner";
    const verifyTaskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
      ...GROUP_TARGET,
      messageId: "verify-then-remove-before-runner",
      senderId: "owner-1",
      text: fixture.expansion.reconcileText,
      mentionedUserIds: [fixture.bot.uid],
    }));
    await waitForTaskCompletion(fixture.harness, verifyTaskId);
    expect(fixture.expansion.reconcileResult).toMatchObject({
      mode: "verify",
      state: "queued",
      phase: "move-confirmed",
      changed: true,
    });
    const queuedOperation = queued.operation;
    if (queuedOperation === null) throw new Error("verified operation was not handed to the scheduler");
    expect(queuedOperation).toMatchObject({ id: operation.id, status: "queued", phase: "move-confirmed" });

    await rm(project.path, { recursive: true, force: true });
    service.scheduleThreadWorkspaceOperation = schedule;
    schedule(queuedOperation);
    const after = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(after.operation).toMatchObject({ id: operation.id, status: "unknown", phase: "move-confirmed" });
    expect(after.workspace).toMatchObject({
      status: "ready",
      layout: "single",
      projects: [{ path: fixture.legacyPath, branch: LEGACY_BRANCH, created: true }],
    });
    expect(after.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(after.operationBlocked).toBe(true);
    expect(await pathExists(project.path)).toBe(false);
    expect(fixture.worktrees.requests).toHaveLength(1);
    expect((fixture.harness.workers as MoveFaultWorkerFactory).moveDispatches).toHaveLength(1);
  } finally {
    service.scheduleThreadWorkspaceOperation = schedule;
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });


test("a cancellation during worker drain after /move verification commits the confirmed move", async () => {
  let workers!: MoveConfirmedGateWorkerFactory;
  const fixture = await createReviewFixture({
    workerFactory: prompt => workers = new MoveConfirmedGateWorkerFactory(prompt),
  });
  try {
    await submitExpansion(fixture);
    const movedState = await workers.confirmedMove.promise;
    await workers.stopStarted.promise;
    const beforeCancel = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    const operation = beforeCancel.operation;
    if (operation === null) throw new Error("workspace operation disappeared during worker drain");
    expect(operation).toMatchObject({
      status: "running",
      phase: "move-dispatch-intent",
      processIdentity: { identity: expect.stringContaining("fixture-git-worktree-") },
    });
    expect(movedState).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: operation.candidateWorkspace.entryPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(beforeCancel.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });

    const cancelMessage = inbound({
      ...fixture.target,
      messageId: `cancel-after-move-verification-${randomUUID()}`,
      senderId: "owner-1",
      text: "/cancel",
      mentionedUserIds: [fixture.bot.uid],
    });
    const cancelJob = await submitAndWaitForIngressHandoff(fixture.harness, cancelMessage);
    expect(cancelJob).toMatchObject({
      state: "handed-off",
      channelType: fixture.target.channelType,
      channelId: fixture.target.channelId,
    });
    const afterCancel = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    expect(afterCancel.operation).toMatchObject({
      id: operation.id,
      status: "running",
      phase: "move-dispatch-intent",
      cancelRequested: true,
    });

    workers.releaseStop.resolve();
    const completed = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(completed.operation).toMatchObject({
      id: operation.id,
      status: "complete",
      phase: "committed",
      cancelRequested: true,
      processIdentity: operation.processIdentity,
    });
    expect(completed.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: operation.candidateWorkspace.entryPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(completed.operationBlocked).toBe(false);
    expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toHaveLength(1);
  } finally {
    workers.releaseStop.resolve();
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("a cancellation before the next project preserves the first exact receipt without reusing its process identity", async () => {
  let worktrees!: GateSecondProjectWorktrees;
  const fixture = await createReviewFixture({
    worktrees: root => worktrees = new GateSecondProjectWorktrees(
      root,
      join(root, "repos", "additional-second"),
    ),
  });
  try {
    const secondRepo = await createGitRepo(fixture.root, "additional-second");
    fixture.expansion.projects = [
      { name: "added-project", repo: fixture.additionalRepo },
      { name: "second-project", repo: secondRepo },
    ];
    await submitExpansion(fixture);
    await worktrees.secondProjectStarted.promise;
    const beforeCancel = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    const operation = beforeCancel.operation;
    if (operation === null) throw new Error("workspace operation disappeared before the next project");
    const firstProject = operation.candidateWorkspace.projects.find(item => item.name === "added-project");
    const secondProject = operation.candidateWorkspace.projects.find(item => item.name === "second-project");
    if (firstProject?.path === null || firstProject?.branch === null || firstProject === undefined) {
      throw new Error("the first project lost its exact creation receipt before cancellation");
    }
    if (secondProject?.path === null || secondProject === undefined) {
      throw new Error("the next project lost its planned path before cancellation");
    }
    expect(worktrees.firstProjectIdentity).toMatchObject({
      identity: expect.stringContaining("fixture-multi-worktree-"),
    });
    expect(operation).toMatchObject({
      status: "running",
      phase: "project-not-started",
      processIdentity: null,
      candidateWorkspace: {
        projects: expect.arrayContaining([
          expect.objectContaining({
            name: "added-project",
            repo: fixture.additionalRepo,
            path: firstProject.path,
            branch: firstProject.branch,
            created: true,
          }),
          expect.objectContaining({
            name: "second-project",
            repo: secondRepo,
            path: secondProject.path,
            branch: null,
            created: false,
          }),
        ]),
      },
    });
    expect(await pathExists(firstProject.path)).toBe(true);
    expect(await pathExists(secondProject.path)).toBe(false);

    const cancelMessage = inbound({
      ...fixture.target,
      messageId: `cancel-before-next-project-${randomUUID()}`,
      senderId: "owner-1",
      text: "/cancel",
      mentionedUserIds: [fixture.bot.uid],
    });
    const cancelJob = await submitAndWaitForIngressHandoff(fixture.harness, cancelMessage);
    expect(cancelJob).toMatchObject({
      state: "handed-off",
      channelType: fixture.target.channelType,
      channelId: fixture.target.channelId,
    });
    const terminal = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(terminal.operation).toMatchObject({
      id: operation.id,
      status: "cancelled",
      phase: "project-not-started",
      cancelRequested: true,
      processIdentity: null,
    });
    expect(terminal.workspace).toMatchObject({
      status: "failed",
      layout: "shared",
      projects: expect.arrayContaining([
        expect.objectContaining({
          name: "added-project",
          repo: fixture.additionalRepo,
          path: firstProject.path,
          branch: firstProject.branch,
          created: true,
        }),
        expect.objectContaining({
          name: "second-project",
          repo: secondRepo,
          path: secondProject.path,
          branch: null,
          created: false,
        }),
      ]),
    });
    expect(terminal.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(terminal.operationBlocked).toBe(false);
    expect(worktrees.requests).toHaveLength(1);
    expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toEqual([]);
    expect(await pathExists(firstProject.path)).toBe(true);
    expect(await pathExists(secondProject.path)).toBe(false);
    expect(await git(fixture.additionalRepo, "show-ref", "--verify", "--quiet", `refs/heads/${firstProject.branch}`)
      .then(() => true)).toBe(true);
  } finally {
    worktrees.releaseSecondProject.resolve();
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });



test("verify recovers only the exact workspace-add receipt after process exit without replaying create", async () => {
  const fixture = await createReviewFixture();
  const originalUpdate = ChannelStore.prototype.updateThreadWorkspaceOperation;
  let interrupted = false;
  try {
    ChannelStore.prototype.updateThreadWorkspaceOperation = function (
      this: ChannelStore,
      operation: ThreadWorkspaceOperationRecord,
    ) {
      if (
        !interrupted
        && operation.phase === "project-created"
        && operation.candidateWorkspace.projects.some(project => project.name === "added-project" && project.created)
      ) {
        const unknown = originalUpdate.call(this, {
          ...operation,
          status: "unknown",
          phase: "project-process-exited",
          candidateWorkspace: {
            ...operation.candidateWorkspace,
            projects: operation.candidateWorkspace.projects.map(project =>
              project.name === "added-project" ? { ...project, created: false } : project),
          },
          error: "fixture interruption after the exact create receipt was durably written",
        });
        if (unknown === null) throw new Error("could not persist the simulated post-receipt interruption");
        interrupted = true;
        return unknown;
      }
      return originalUpdate.call(this, operation);
    };

    await submitExpansion(fixture);
    const beforeVerify = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    const operation = beforeVerify.operation;
    const project = operation?.candidateWorkspace.projects.find(item => item.name === "added-project");
    if (operation === null || operation === undefined || project?.path === null || project?.branch === null || project === undefined) {
      throw new Error("exact receipt interruption did not retain its operation identity");
    }
    expect(interrupted).toBe(true);
    expect(operation).toMatchObject({
      status: "unknown",
      phase: "project-process-exited",
      processIdentity: { cwd: fixture.additionalRepo },
    });
    expect(project).toMatchObject({ repo: fixture.additionalRepo, created: false });
    expect(await pathExists(project.path)).toBe(true);

    ChannelStore.prototype.updateThreadWorkspaceOperation = originalUpdate;
    fixture.expansion.reconcileText = "verify exact receipt after a completed create process";
    const verifyTaskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
      ...GROUP_TARGET,
      messageId: "verify-exact-workspace-create-receipt",
      senderId: "owner-1",
      text: fixture.expansion.reconcileText,
      mentionedUserIds: [fixture.bot.uid],
    }));
    await waitForTaskCompletion(fixture.harness, verifyTaskId);
    expect(fixture.expansion.reconcileResult).toMatchObject({
      mode: "verify",
      state: "queued",
      changed: true,
    });

    let recovered = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline && recovered.operation?.status !== "complete") {
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
      recovered = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    }
    expect(recovered.operation).toMatchObject({
      id: operation.id,
      status: "complete",
      phase: "committed",
      processIdentity: operation.processIdentity,
      candidateWorkspace: {
        projects: expect.arrayContaining([
          expect.objectContaining({ name: "added-project", created: true, path: project.path, branch: project.branch }),
        ]),
      },
    });
    expect(recovered.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: recovered.operation?.candidateWorkspace.entryPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(fixture.worktrees.requests).toHaveLength(1);
    expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toHaveLength(1);
    expect(await pathExists(project.path)).toBe(true);
  } finally {
    ChannelStore.prototype.updateThreadWorkspaceOperation = originalUpdate;
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });
test("a verified pre-dispatch next project does not inherit the prior project's process identity", async () => {
  const fixture = await createReviewFixture({
    worktrees: root => new MultiProjectWorktrees(root),
  });
  const secondRepo = await createGitRepo(fixture.root, "additional-second");
  fixture.expansion.projects = [
    { name: "added-project", repo: fixture.additionalRepo },
    { name: "second-project", repo: secondRepo },
  ];
  fixture.expansion.reconcileText = "verify the interrupted next-project dispatch";
  const originalUpdate = ChannelStore.prototype.updateThreadWorkspaceOperation;
  let injectedUnknown = false;
  let priorProjectIdentity: ThreadWorkspaceOperationRecord["processIdentity"] | undefined;
  let interrupted: ThreadWorkspaceOperationRecord | undefined;

  try {
    ChannelStore.prototype.updateThreadWorkspaceOperation = function (
      this: ChannelStore,
      operation: ThreadWorkspaceOperationRecord,
    ) {
      const updated = originalUpdate.call(this, operation);
      if (updated === null) throw new Error("could not persist a multi-project operation update");
      const createdFirst = operation.candidateWorkspace.projects.some(
        project => project.name === "added-project" && project.created,
      );
      const pendingSecond = operation.candidateWorkspace.projects.some(
        project => project.name === "second-project" && !project.created,
      );
      if (operation.phase === "project-created" && createdFirst && priorProjectIdentity === undefined) {
        priorProjectIdentity = updated.processIdentity;
      }
      if (
        !injectedUnknown
        && operation.phase === "project-not-started"
        && createdFirst
        && pendingSecond
      ) {
        const unknown = originalUpdate.call(this, {
          ...updated,
          status: "unknown",
          error: "fixture interruption after the next project was durably marked not started",
        });
        if (unknown === null) throw new Error("could not persist the simulated pre-dispatch interruption");
        interrupted = unknown;
        injectedUnknown = true;
        throw new Error("simulated interruption before invoking the next worktree process");
      }
      return updated;
    };

    await submitExpansion(fixture);
    const beforeVerify = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(injectedUnknown).toBe(true);
    expect(priorProjectIdentity).not.toBeNull();
    expect(priorProjectIdentity).toBeDefined();
    expect(interrupted).toMatchObject({
      status: "unknown",
      phase: "project-not-started",
      workerLedgerId: null,
      processIdentity: null,
    });
    expect(beforeVerify.operation).toMatchObject({
      status: "unknown",
      phase: "project-not-started",
      workerLedgerId: null,
      processIdentity: null,
      candidateWorkspace: {
        projects: expect.arrayContaining([
          expect.objectContaining({ name: "added-project", created: true }),
          expect.objectContaining({ name: "second-project", created: false, branch: null }),
        ]),
      },
    });
    expect(beforeVerify.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(fixture.worktrees.requests).toHaveLength(1);
  } finally {
    ChannelStore.prototype.updateThreadWorkspaceOperation = originalUpdate;
  }

  try {
    const verifyTaskId = await submitTaskAndWaitForHandoff(fixture.harness, inbound({
      ...GROUP_TARGET,
      messageId: "verify-next-project-not-started",
      senderId: "owner-1",
      text: fixture.expansion.reconcileText!,
      mentionedUserIds: [fixture.bot.uid],
    }));
    await waitForTaskCompletion(fixture.harness, verifyTaskId);
    expect(fixture.expansion.reconcileResult).toMatchObject({ mode: "verify", state: "queued" });

    let recovered = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline && recovered.operation?.status !== "complete") {
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
      recovered = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    }
    expect(recovered.operation).toMatchObject({ status: "complete", phase: "committed" });
    expect(recovered.workspace).toMatchObject({
      status: "ready",
      layout: "shared",
      projects: expect.arrayContaining([
        expect.objectContaining({ name: "added-project", created: true }),
        expect.objectContaining({ name: "second-project", created: true }),
      ]),
    });
    expect(fixture.worktrees.requests).toHaveLength(2);
    expect(fixture.harness.workers.prompts.filter(({ text }) => text.startsWith("/move "))).toHaveLength(1);
  } finally {
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 60_000 });

test("a confirmed shared root remains owned when creating its entry fails", async () => {
  const fixture = await createReviewFixture();
  const originalUpdate = ChannelStore.prototype.updateThreadWorkspaceOperation;
  let injectedEntryPath: string | undefined;
  ChannelStore.prototype.updateThreadWorkspaceOperation = function (
    this: ChannelStore,
    operation: ThreadWorkspaceOperationRecord,
  ) {
    const updated = originalUpdate.call(this, operation);
    if (operation.phase === "entry-root-created" && injectedEntryPath === undefined) {
      injectedEntryPath = operation.candidateWorkspace.entryPath ?? undefined;
      if (injectedEntryPath === undefined) throw new Error("entry path missing at root confirmation");
      writeFileSync(injectedEntryPath, "occupied before mkdir\n", "utf8");
    }
    return updated;
  };

  try {
    await submitExpansion(fixture);
    const snapshot = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    const ownedRoot = snapshot.workspace?.workspaceRoot;
    if (typeof ownedRoot !== "string") {
      throw new Error("failed expansion did not preserve shared-root ownership");
    }
    expect(snapshot.operation).toMatchObject({
      status: "failed",
      phase: "entry-root-created",
      candidateWorkspace: {
        layout: "shared",
        workspaceRoot: ownedRoot,
        entryPath: injectedEntryPath,
      },
    });
    expect(snapshot.workspace).toMatchObject({
      layout: "shared",
      status: "failed",
      workspaceRoot: ownedRoot,
      entryPath: injectedEntryPath,
      projects: expect.arrayContaining([expect.objectContaining({
        name: "legacy-project",
        path: fixture.legacyPath,
        branch: LEGACY_BRANCH,
        created: true,
      })]),
    });
    expect(snapshot.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect((await stat(ownedRoot)).isDirectory()).toBe(true);
    expect(await readFile(injectedEntryPath!, "utf8")).toBe("occupied before mkdir\n");
    expect(await git(fixture.legacyPath, "branch", "--show-current")).toBe(LEGACY_BRANCH);
    expect(await readFile(join(fixture.legacyPath, "dirty.txt"), "utf8")).toBe(LEGACY_DIRTY_CONTENT);
  } finally {
    ChannelStore.prototype.updateThreadWorkspaceOperation = originalUpdate;
    await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 30_000 });

test("restart after entry mkdir but before its durable phase update keeps the operation unknown and does not create a project or move the session", async () => {
  const fixture = await createReviewFixture();
  const markerPath = join(fixture.root, "entry-mkdir-crash-marker.json");
  let child: Bun.Subprocess | undefined;
  let childStderr: Promise<string> | undefined;
  let restarted: CoreHarness | undefined;
  let fixtureClosed = false;

  try {
    await closeCoreHarness(fixture.harness, { remove: false });
    fixtureClosed = true;

    const fixtureUrl = new URL("./fixtures/core-fakes.ts", import.meta.url).href;
    const storeUrl = new URL("../src/store/index.ts", import.meta.url).href;
    const childSource = `
      import { writeFileSync } from "node:fs";
      const { ChannelStore } = await import(${JSON.stringify(storeUrl)});
      const { createCoreHarness, FakeTransport, FakeWorktrees, inbound } = await import(${JSON.stringify(fixtureUrl)});
      const root = process.env.REVIEW_EXPANSION_ROOT;
      const marker = process.env.REVIEW_ENTRY_MARKER;
      if (!root || !marker) throw new Error("restart fixture paths are missing");
      const originalUpdate = ChannelStore.prototype.updateThreadWorkspaceOperation;
      ChannelStore.prototype.updateThreadWorkspaceOperation = function(operation) {
        if (operation.phase === "entry-created") {
          writeFileSync(marker, JSON.stringify({
            workspaceRoot: operation.candidateWorkspace.workspaceRoot,
            entryPath: operation.candidateWorkspace.entryPath,
          }), "utf8");
          process.kill(process.pid, "SIGKILL");
        }
        return originalUpdate.call(this, operation);
      };
      const bot = ${JSON.stringify(fixture.bot)};
      const transport = new FakeTransport({ bot });
      transport.setThreads(${JSON.stringify(GROUP_ID)}, [${JSON.stringify(fixture.thread)}]);
      const harness = await createCoreHarness({
        root,
        bot,
        transport,
        allowedGroupIds: [${JSON.stringify(GROUP_ID)}],
        worktrees: new FakeWorktrees(root),
        prompt: async ({ text, promptContext }) => {
          if (text !== ${JSON.stringify(EXPAND_TEXT)}) return;
          const management = promptContext?.tools?.find(({ name }) => name === "octo_management");
          if (!management) throw new Error("octo_management host tool missing");
          await management.execute({
            action: "thread-workspace-add",
            short_id: ${JSON.stringify(fixture.shortId)},
            worktree_name: ${JSON.stringify(THREAD_WORKSPACE_NAME)},
            projects: [{ name: "added-project", repo: ${JSON.stringify(fixture.additionalRepo)} }],
          }, new AbortController().signal);
        },
      });
      // This child process must load the test modules into its own isolated runtime.
      const holdGate = Promise.withResolvers();
      process.stdin.once("data", holdGate.resolve);
      const hold = holdGate.promise;
      const receipt = harness.service.receive(inbound({
        channelId: ${JSON.stringify(GROUP_ID)},
        channelType: 2,
        messageId: "crash-after-entry-mkdir",
        senderId: "owner-1",
        text: ${JSON.stringify(EXPAND_TEXT)},
        mentionedUserIds: [bot.uid],
      }));
      await receipt.ackReady;
      await hold;
    `;
    child = Bun.spawn([process.execPath, "-e", childSource], {
      env: {
        ...process.env,
        REVIEW_EXPANSION_ROOT: fixture.root,
        REVIEW_ENTRY_MARKER: markerPath,
      },
      stdin: "pipe",
      stdout: "ignore",
      stderr: "pipe",
    });
    childStderr = new Response(child.stderr as ReadableStream<Uint8Array>).text();

    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline && !(await pathExists(markerPath))) {
      if (child.exitCode !== null) {
        throw new Error(`crash fixture exited before entry mkdir: ${await childStderr}`);
      }
      const turn = Promise.withResolvers<void>();
      setImmediate(turn.resolve);
      await turn.promise;
    }
    expect(await pathExists(markerPath)).toBe(true);
    expect(await child.exited).not.toBe(0);
    await childStderr;
    child = undefined;
    const marker = JSON.parse(await readFile(markerPath, "utf8")) as {
      workspaceRoot: string | null;
      entryPath: string | null;
    };
    expect(marker.workspaceRoot).toBeTruthy();
    expect(marker.entryPath).toBeTruthy();

    const interrupted = await readSnapshot(fixture.root, fixture.bot.uid, fixture.target);
    expect(interrupted.operation).toMatchObject({
      status: "running",
      phase: "entry-create-intent",
      candidateWorkspace: {
        workspaceRoot: marker.workspaceRoot,
        entryPath: marker.entryPath,
      },
    });
    expect((await stat(marker.workspaceRoot!)).isDirectory()).toBe(true);
    expect((await stat(marker.entryPath!)).isDirectory()).toBe(true);
    expect(await readdir(marker.entryPath!)).toEqual([]);

    const restartTransport = new FakeTransport({ bot: fixture.bot });
    restartTransport.setThreads(GROUP_ID, [fixture.thread]);
    const restartWorktrees = new FakeWorktrees(fixture.root);
    restarted = await createCoreHarness({
      root: fixture.root,
      bot: fixture.bot,
      transport: restartTransport,
      allowedGroupIds: [GROUP_ID],
      worktrees: restartWorktrees,
    });

    const recovered = await waitForTerminalOperation(fixture.root, fixture.bot.uid, fixture.target);
    expect(recovered.operation).toMatchObject({
      status: "unknown",
      candidateWorkspace: {
        layout: "shared",
        workspaceRoot: marker.workspaceRoot,
        entryPath: marker.entryPath,
      },
    });
    expect(recovered.workspace).toMatchObject({
      layout: "single",
      status: "ready",
      entryPath: null,
      projects: [{ path: fixture.legacyPath, branch: LEGACY_BRANCH, created: true }],
    });
    expect(recovered.binding).toMatchObject({
      sessionId: fixture.originalBinding.sessionId,
      cwd: fixture.legacyPath,
      sessionFile: fixture.originalBinding.sessionFile,
    });
    expect(recovered.operationBlocked).toBe(true);
    expect(restartWorktrees.requests).toHaveLength(0);
    expect(restarted.workers.prompts.some(({ text }) => text.startsWith("/move "))).toBe(false);
    expect((await stat(marker.workspaceRoot!)).isDirectory()).toBe(true);
    expect((await stat(marker.entryPath!)).isDirectory()).toBe(true);
    expect(await readdir(marker.entryPath!)).toEqual([]);
    expect(await git(fixture.legacyPath, "branch", "--show-current")).toBe(LEGACY_BRANCH);
    expect(await readFile(join(fixture.legacyPath, "dirty.txt"), "utf8")).toBe(LEGACY_DIRTY_CONTENT);
  } finally {
    if (child && child.exitCode === null) {
      child.kill("SIGKILL");
      await child.exited;
    }
    if (childStderr) await childStderr.catch(() => "");
    if (restarted) await closeCoreHarness(restarted, { remove: false });
    if (!fixtureClosed) await closeCoreHarness(fixture.harness, { remove: false });
    await rm(fixture.root, { recursive: true, force: true });
  }
}, { timeout: 45_000 });
