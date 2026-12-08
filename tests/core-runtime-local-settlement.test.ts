import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { AgentRuntimeFleet } from "../src/runtime/agent-runtime-fleet.ts";
import type { EnsureAgentRuntimeResult } from "../src/runtime/agent-runtime.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import type { TaskRecord } from "../src/store/store-records.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  inbound,
  submitAndWaitForIngressHandoff,
  type CoreHarness,
  type CoreHarnessOptions,
} from "./fixtures/core-fakes.ts";

const target = { channelId: "runtime-local-settlement-chat", channelType: 1 as const };
const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
const TASK_TIMEOUT_MS = 20_000;

type RuntimeHandle = EnsureAgentRuntimeResult["handle"];
type RuntimeOptions = NonNullable<CoreHarnessOptions["agentRuntime"]>;
type FixtureLogEntry = { kind: string; message?: string };

function runtimeOptions(scenario: string, logPath: string): RuntimeOptions {
  return {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", scenario,
      "--fixture-log", logPath,
      "--fixture-session-by-cwd", "yes",
    ],
    startupTimeoutMs: 5_000,
  };
}

async function openRuntimeHarness(
  root: string,
  bot: { uid: string; name: string },
  agentRuntime: RuntimeOptions,
): Promise<{ harness: CoreHarness; fleet: AgentRuntimeFleet; runtime: EnsureAgentRuntimeResult }> {
  const harness = await createCoreHarness({ root, bot, agentRuntime });
  const fleet = (harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet }).agentRuntimeFleet;
  return { harness, fleet, runtime: fleet.current };
}

// These polls observe subprocess, filesystem, and SQLite progress that fake timers cannot advance.
async function waitForState(
  condition: () => boolean | Promise<boolean>,
  description: string,
  timeoutMs = TASK_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await Bun.sleep(10);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

function getLatestTask(store: ChannelStore, botUid: string) {
  const task = store.getLatestTask(botUid, target);
  if (task === null) throw new Error("inbound task was not durably accepted");
  return task;
}

async function waitForCompletedTask(store: ChannelStore, taskId: string) {
  await waitForState(() => store.getTask(taskId)?.state === "completed", `task ${taskId} to complete`);
  const task = store.getTask(taskId);
  if (task === null) throw new Error(`completed task ${taskId} disappeared`);
  return task;
}

async function waitForRunSettled(fleet: AgentRuntimeFleet, taskId: string): Promise<void> {
  await waitForState(
    () => fleet.unsettledRunsForTask(taskId).length === 0,
    `runtime run for ${taskId} to settle`,
  );
}

async function readPromptMessages(logPath: string): Promise<string[]> {
  let contents: string;
  try {
    contents = await readFile(logPath, "utf8");
  } catch (error) {
    if (error && typeof error === "object" && "code" in error && error.code === "ENOENT") return [];
    throw error;
  }
  return contents
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as FixtureLogEntry)
    .filter((entry) => entry.kind === "prompt" && typeof entry.message === "string")
    .map((entry) => entry.message!);
}

async function waitForPrompt(logPath: string, marker: string): Promise<void> {
  await waitForState(async () => (await readPromptMessages(logPath)).some((message) => message.includes(marker)),
    `RPC prompt containing ${JSON.stringify(marker)}`);
}

function expectPromptSequence(messages: readonly string[], expectedMarkers: readonly string[]): void {
  expect(messages).toHaveLength(expectedMarkers.length);
  const positions = expectedMarkers.map((marker) => {
    const matches = messages
      .map((message, index) => message.includes(marker) ? index : -1)
      .filter((index) => index >= 0);
    expect(matches).toHaveLength(1);
    return matches[0]!;
  });
  expect(positions).toEqual([...positions].sort((left, right) => left - right));
}

async function expectOneDispatch(
  runtime: EnsureAgentRuntimeResult,
  taskId: string,
): Promise<void> {
  const worker = (await runtime.client.listWorkers()).find((candidate) => candidate.taskId === taskId);
  expect(worker?.dispatches).toHaveLength(1);
}

function readLocalTaskRow(stateDir: string, taskId: string): {
  state: string;
  prompt_started: number;
  prompt_accepted: number;
  result_text: string | null;
  final_result_text: string | null;
} | null {
  const db = new Database(join(stateDir, "channel.sqlite"));
  try {
    return db.query(`
      SELECT state, prompt_started, prompt_accepted, result_text, final_result_text
      FROM tasks WHERE id = ?
    `).get(taskId) as {
      state: string;
      prompt_started: number;
      prompt_accepted: number;
      result_text: string | null;
      final_result_text: string | null;
    } | null;
  } finally {
    db.close();
  }
}

function rememberRuntime(
  runtimes: Map<string, RuntimeHandle>,
  runtime: EnsureAgentRuntimeResult,
): void {
  runtimes.set(runtime.handle.runtimeId, runtime.handle);
}

async function cleanup(
  root: string,
  harness: CoreHarness | undefined,
  store: ChannelStore | undefined,
  runtimes: Map<string, RuntimeHandle>,
): Promise<void> {
  store?.close();
  if (harness) await closeCoreHarness(harness, { remove: false }).catch(() => {});
  for (const handle of runtimes.values()) await handle.shutdown().catch(() => {});
  await rm(root, { recursive: true, force: true });
}

test("local /retry settles once, drains its FIFO, and survives channel restart", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-local-retry-settlement-")));
  const logPath = join(root, "runtime.jsonl");
  const retryGate = `${logPath}.retry`;
  const bot = { uid: "fixture-local-retry-settlement", name: "Fixture Bot" };
  const agentRuntime = runtimeOptions("goal-recover-gated", logPath);
  const runtimes = new Map<string, RuntimeHandle>();
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;

  try {
    let opened = await openRuntimeHarness(root, bot, agentRuntime);
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    store = await openChannelStore(harness.stateDir);
    store.setChatMode(bot.uid, target, "queue");

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "retry-local-command",
      text: "/retry",
    }));
    const retryTask = getLatestTask(store, bot.uid);
    const retryStore = store;
    if (retryStore === undefined) throw new Error("retry store was not opened");
    await waitForState(() => existsSync(retryGate), "native /retry to reach its fixture gate");
    await waitForState(() => retryStore.getTask(retryTask.id)?.state === "running", "native retry task to be running");
    expect(store.getTask(retryTask.id)?.state).toBe("running");

    const queuedTexts = ["fifo-after-retry-one", "fifo-after-retry-two", "fifo-after-retry-three"];
    const queuedTasks: TaskRecord[] = [];
    for (const [index, text] of queuedTexts.entries()) {
      await submitAndWaitForIngressHandoff(harness, inbound({
        ...target,
        messageId: `retry-followup-${index + 1}`,
        text,
      }));
      const task = getLatestTask(store, bot.uid);
      expect(task.state).toBe("queued");
      queuedTasks.push(task);
    }
    expect(await readPromptMessages(logPath)).toHaveLength(1);

    await rm(retryGate, { force: true });
    await waitForCompletedTask(store, retryTask.id);
    for (const task of queuedTasks) await waitForCompletedTask(store, task.id);
    await waitForRunSettled(opened.fleet, retryTask.id);
    for (const task of queuedTasks) await waitForRunSettled(opened.fleet, task.id);

    expect(readLocalTaskRow(harness.stateDir, retryTask.id)).toEqual({
      state: "completed",
      prompt_started: 1,
      prompt_accepted: 0,
      result_text: null,
      final_result_text: null,
    });
    expect(opened.fleet.unsettledRunsForTask(retryTask.id)).toHaveLength(0);

    const originalSessionId = store.getTask(retryTask.id)?.sessionId;
    if (!originalSessionId) throw new Error("/retry did not retain its session identity");
    for (const task of queuedTasks) {
      expect(store.getTask(task.id)?.sessionId).toBe(originalSessionId);
      expect(opened.fleet.unsettledRunsForTask(task.id)).toHaveLength(0);
      await expectOneDispatch(opened.runtime, task.id);
    }
    await expectOneDispatch(opened.runtime, retryTask.id);
    const expectedBeforeRestart = ["/retry", ...queuedTexts];
    expectPromptSequence(await readPromptMessages(logPath), expectedBeforeRestart);

    const originalRuntimeId = opened.runtime.handle.runtimeId;
    store.close();
    store = undefined;
    await closeCoreHarness(harness, { remove: false });
    harness = undefined;

    opened = await openRuntimeHarness(root, bot, agentRuntime);
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    expect(opened.runtime.handle.runtimeId).toBe(originalRuntimeId);
    store = await openChannelStore(harness.stateDir);
    expect(store.getTask(retryTask.id)?.state).toBe("completed");
    expect(store.getBinding(bot.uid, target)?.sessionId).toBe(originalSessionId);

    const afterRestartText = "fifo-after-restart";
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "retry-followup-after-restart",
      text: afterRestartText,
    }));
    const afterRestartTask = getLatestTask(store, bot.uid);
    const completedAfterRestart = await waitForCompletedTask(store, afterRestartTask.id);
    expect(completedAfterRestart.sessionId).toBe(originalSessionId);
    await waitForRunSettled(opened.fleet, afterRestartTask.id);
    expect(opened.fleet.unsettledRunsForTask(retryTask.id)).toHaveLength(0);
    await expectOneDispatch(opened.runtime, afterRestartTask.id);
    expectPromptSequence(
      await readPromptMessages(logPath),
      [...expectedBeforeRestart, afterRestartText],
    );
  } finally {
    await rm(retryGate, { force: true }).catch(() => {});
    await cleanup(root, harness, store, runtimes);
  }
}, 60_000);

async function assertLocalCommandFollowup(scenario: string, command: string, label: string): Promise<void> {
  const root = await realpath(await mkdtemp(join(tmpdir(), `oco-local-${label}-settlement-`)));
  const logPath = join(root, "runtime.jsonl");
  const bot = { uid: `fixture-local-${label}-settlement`, name: "Fixture Bot" };
  const runtimes = new Map<string, RuntimeHandle>();
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;

  try {
    const opened = await openRuntimeHarness(root, bot, runtimeOptions(scenario, logPath));
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    store = await openChannelStore(harness.stateDir);
    store.setChatMode(bot.uid, target, "queue");

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: `local-${label}-command`,
      text: command,
    }));
    const commandTask = getLatestTask(store, bot.uid);
    const completedCommand = await waitForCompletedTask(store, commandTask.id);
    const nextText = `after-${label}-local-command`;
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: `local-${label}-followup`,
      text: nextText,
    }));
    const nextTask = getLatestTask(store, bot.uid);
    const completedNext = await waitForCompletedTask(store, nextTask.id);
    await waitForRunSettled(opened.fleet, commandTask.id);
    await waitForRunSettled(opened.fleet, nextTask.id);

    expect(completedNext.sessionId).toBe(completedCommand.sessionId);
    expect(opened.fleet.unsettledRunsForTask(commandTask.id)).toHaveLength(0);
    expectPromptSequence(await readPromptMessages(logPath), [command, nextText]);
    await expectOneDispatch(opened.runtime, commandTask.id);
    await expectOneDispatch(opened.runtime, nextTask.id);
  } finally {
    await cleanup(root, harness, store, runtimes);
  }
}

for (const commandCase of [
  { scenario: "compaction-manual-inline", command: "/compact", label: "compact" },
  { scenario: "context-card", command: "/context", label: "context" },
] as const) {
  test(`native local ${commandCase.command} completion releases the next same-session task`, async () => {
    await assertLocalCommandFollowup(commandCase.scenario, commandCase.command, commandCase.label);
  }, 30_000);
}

for (const completionCase of [
  {
    label: "ordinary turn with an empty assistant message",
    scenario: "message-end-empty",
    firstText: "empty-assistant-turn",
    expectedResult: "",
  },
  {
    label: "local notification-only command",
    scenario: "autoresearch",
    firstText: "/autoresearch",
    expectedResult: null,
    expectedNotification: "Autoresearch enabled—describe what to optimize",
  },
  {
    label: "ordinary assistant text turn",
    scenario: "normal",
    firstText: "normal-assistant-turn",
    expectedResult: "fixture completed",
  },
] as const) {
  test(`${completionCase.label} releases the next same-session task exactly once`, async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), "oco-terminal-output-settlement-")));
    const logPath = join(root, "runtime.jsonl");
    const bot = { uid: `fixture-output-settlement-${completionCase.scenario}`, name: "Fixture Bot" };
    const runtimes = new Map<string, RuntimeHandle>();
    let harness: CoreHarness | undefined;
    let store: ChannelStore | undefined;

    try {
      const opened = await openRuntimeHarness(
        root,
        bot,
        runtimeOptions(completionCase.scenario, logPath),
      );
      harness = opened.harness;
      rememberRuntime(runtimes, opened.runtime);
      store = await openChannelStore(harness.stateDir);
      store.setChatMode(bot.uid, target, "queue");

      await submitAndWaitForIngressHandoff(harness, inbound({
        ...target,
        messageId: `first-${completionCase.scenario}`,
        text: completionCase.firstText,
      }));
      const firstTask = getLatestTask(store, bot.uid);
      const completedFirst = await waitForCompletedTask(store, firstTask.id);
      expect(completedFirst.resultText).toBe(completionCase.expectedResult);
      if (completionCase.expectedNotification) {
        await waitForState(() => harness!.transport.listRemoteText(target)
          .some((message) => message.text.includes(completionCase.expectedNotification!)),
        "local command notification delivery");
      }

      const nextText = `followup-${completionCase.scenario}`;
      await submitAndWaitForIngressHandoff(harness, inbound({
        ...target,
        messageId: `followup-${completionCase.scenario}`,
        text: nextText,
      }));
      const nextTask = getLatestTask(store, bot.uid);
      const completedNext = await waitForCompletedTask(store, nextTask.id);
      await waitForRunSettled(opened.fleet, firstTask.id);
      await waitForRunSettled(opened.fleet, nextTask.id);

      expect(completedNext.sessionId).toBe(completedFirst.sessionId);
      expect(opened.fleet.unsettledRunsForTask(firstTask.id)).toHaveLength(0);
      expect(opened.fleet.unsettledRunsForTask(nextTask.id)).toHaveLength(0);
      expectPromptSequence(await readPromptMessages(logPath), [completionCase.firstText, nextText]);
      await expectOneDispatch(opened.runtime, firstTask.id);
      await expectOneDispatch(opened.runtime, nextTask.id);
    } finally {
      await cleanup(root, harness, store, runtimes);
    }
  }, 30_000);
}

test("unconfirmed runtime work retains its session claim across channel restart", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-unconfirmed-local-settlement-")));
  const logPath = join(root, "runtime.jsonl");
  const bot = { uid: "fixture-unconfirmed-local-settlement", name: "Fixture Bot" };
  const agentRuntime = runtimeOptions("interrupt-hang", logPath);
  const runtimes = new Map<string, RuntimeHandle>();
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;

  try {
    let opened = await openRuntimeHarness(root, bot, agentRuntime);
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    store = await openChannelStore(harness.stateDir);
    store.setChatMode(bot.uid, target, "queue");

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "unconfirmed-first",
      text: "unconfirmed-runtime-turn",
    }));
    const activeTask = getLatestTask(store, bot.uid);
    await waitForPrompt(logPath, "unconfirmed-runtime-turn");
    await waitForState(async () => {
      const worker = (await opened.runtime.client.listWorkers()).find((candidate) => candidate.taskId === activeTask.id);
      return worker?.stage === "active";
    }, "unconfirmed worker to remain active");
    const activeWorker = (await opened.runtime.client.listWorkers()).find((candidate) => candidate.taskId === activeTask.id);
    if (!activeWorker?.process) throw new Error("unconfirmed worker process identity is missing");

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "unconfirmed-followup",
      text: "must-wait-for-confirmed-terminal-state",
    }));
    const queuedTask = getLatestTask(store, bot.uid);
    expect(queuedTask.state).toBe("queued");
    expect(opened.fleet.unsettledRunsForTask(activeTask.id).length).toBeGreaterThan(0);
    expect(await readPromptMessages(logPath)).toHaveLength(1);

    const runtimeId = opened.runtime.handle.runtimeId;
    store.close();
    store = undefined;
    await closeCoreHarness(harness, { remove: false });
    harness = undefined;

    opened = await openRuntimeHarness(root, bot, agentRuntime);
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    expect(opened.runtime.handle.runtimeId).toBe(runtimeId);
    store = await openChannelStore(harness.stateDir);
    await waitForState(async () => {
      const worker = (await opened.runtime.client.listWorkers()).find((candidate) => candidate.taskId === activeTask.id);
      return worker?.stage === "active" && worker.process?.identity === activeWorker.process?.identity;
    }, "the original unconfirmed worker to survive channel restart");
    expect(store.getTask(activeTask.id)?.state).toBe("running");
    expect(store.getTask(queuedTask.id)?.state).toBe("queued");
    expect(opened.fleet.unsettledRunsForTask(activeTask.id).length).toBeGreaterThan(0);
    expect(await readPromptMessages(logPath)).toHaveLength(1);
  } finally {
    await cleanup(root, harness, store, runtimes);
  }
}, 60_000);
test("channel restart reconciles an exited terminal /retry whose prior claim release failed", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-terminal-release-recovery-")));
  const logPath = join(root, "runtime.jsonl");
  const retryGate = `${logPath}.retry`;
  const bot = { uid: "fixture-terminal-release-recovery", name: "Fixture Bot" };
  const agentRuntime = runtimeOptions("goal-recover-gated", logPath);
  const runtimes = new Map<string, RuntimeHandle>();
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;

  try {
    let opened = await openRuntimeHarness(root, bot, agentRuntime);
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    store = await openChannelStore(harness.stateDir);
    store.setChatMode(bot.uid, target, "queue");

    let unreleasedTaskId: string | undefined;
    let rejectedReleaseAttempts = 0;
    const releaseSession = opened.fleet.releaseSession.bind(opened.fleet);
    opened.fleet.releaseSession = async (input) => {
      if (input.taskId === unreleasedTaskId) {
        rejectedReleaseAttempts += 1;
        return false;
      }
      return releaseSession(input);
    };

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "terminal-release-retry",
      text: "/retry",
    }));
    const terminalTask = getLatestTask(store, bot.uid);
    unreleasedTaskId = terminalTask.id;
    await waitForState(() => existsSync(retryGate), "terminal /retry to reach its fixture gate");
    await rm(retryGate, { force: true });
    const completedTask = await waitForCompletedTask(store, terminalTask.id);
    await waitForState(async () => {
      const worker = (await opened.runtime.client.listWorkers())
        .find((candidate) => candidate.taskId === terminalTask.id);
      return worker !== undefined
        && worker.stage === "exited-confirmed"
        && worker.dispatches.some((dispatch) =>
          dispatch.dispatchId === terminalTask.id && dispatch.state === "completed");
    }, "completed /retry dispatch and confirmed worker exit");

    const exitedWorker = (await opened.runtime.client.listWorkers())
      .find((candidate) => candidate.taskId === terminalTask.id);
    expect(exitedWorker?.stage).toBe("exited-confirmed");
    expect(exitedWorker?.dispatches).toHaveLength(1);
    expect(exitedWorker?.dispatches[0]).toMatchObject({
      dispatchId: terminalTask.id,
      state: "completed",
    });
    expect(completedTask.resultText).toBeNull();
    expect(readLocalTaskRow(harness.stateDir, terminalTask.id)).toEqual({
      state: "completed",
      prompt_started: 1,
      prompt_accepted: 0,
      result_text: null,
      final_result_text: null,
    });
    expect(rejectedReleaseAttempts).toBeGreaterThan(0);
    await waitForState(
      () => opened.fleet.unsettledRunsForTask(terminalTask.id).length > 0,
      "the injected missed release to leave its old runtime claim unsettled",
    );

    const originalSessionId = completedTask.sessionId;
    const followupText = "queued-until-terminal-history-recovery";
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "terminal-release-followup",
      text: followupText,
    }));
    const queuedTask = getLatestTask(store, bot.uid);
    expect(queuedTask.state).toBe("queued");
    expect(await readPromptMessages(logPath)).toHaveLength(1);

    const originalRuntimeId = opened.runtime.handle.runtimeId;
    store.close();
    store = undefined;
    await closeCoreHarness(harness, { remove: false });
    const legacyDb = new Database(join(root, "state", "channel.sqlite"));
    try {
      legacyDb.query(
        "UPDATE tasks SET settlement_receipt_json = NULL, settlement_receipt_released_at = NULL WHERE id = ?",
      ).run(terminalTask.id);
    } finally {
      legacyDb.close();
    }
    harness = undefined;

    opened = await openRuntimeHarness(root, bot, agentRuntime);
    harness = opened.harness;
    rememberRuntime(runtimes, opened.runtime);
    expect(opened.runtime.handle.runtimeId).toBe(originalRuntimeId);
    store = await openChannelStore(harness.stateDir);
    expect(store.getTask(terminalTask.id)?.state).toBe("completed");

    const recoveredTask = await waitForCompletedTask(store, queuedTask.id);
    expect(recoveredTask.sessionId).toBe(originalSessionId);
    await waitForRunSettled(opened.fleet, terminalTask.id);
    await waitForRunSettled(opened.fleet, queuedTask.id);
    await expectOneDispatch(opened.runtime, terminalTask.id);
    await expectOneDispatch(opened.runtime, queuedTask.id);
    expectPromptSequence(await readPromptMessages(logPath), ["/retry", followupText]);
  } finally {
    await rm(retryGate, { force: true }).catch(() => {});
    await cleanup(root, harness, store, runtimes);
  }
}, 60_000);
