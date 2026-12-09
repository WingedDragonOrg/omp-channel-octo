import { createHash } from "node:crypto";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { tmpdir } from "node:os";
import type { ChatTarget, RestartPort } from "../src/contracts";
import type { ChannelStore } from "../src/store";
import { openChannelStore } from "../src/store";
import type { TaskRecord } from "../src/store/store-records";
import { agentRuntimeDomainPaths, ensureAgentRuntime, type EnsureAgentRuntimeResult } from "../src/runtime/agent-runtime.ts";
import type { AgentRuntimeWorkerSnapshot } from "../src/runtime/agent-runtime-protocol.ts";
import { getAgentRuntimeBuildIdentity } from "../src/runtime/aot-runtime.ts";
import type { AgentRuntimeFleet } from "../src/runtime/agent-runtime-fleet.ts";

import {
  FakeTransport,
  FakeWorkerFactory,
  closeCoreHarness,
  type CoreHarness,
  type FakePrompt,
  createCoreHarness,
  inbound,
  submitAndWaitForIngressHandoff,
  readText,
  waitForStatus,
} from "./fixtures/core-fakes";

/** A transport whose startup fails after the recovery batch was already scheduled. */
class FailingStartTransport extends FakeTransport {
  async start(): Promise<void> {
    throw new Error("fixture transport failed to start");
  }
}

function recordingPort(): { port: RestartPort; calls: () => number } {
  let calls = 0;
  return {
    port: {
      request: async (): Promise<void> => {
        calls += 1;
      },
    },
    calls: () => calls,
  };
}

const textsFor = (harness: CoreHarness, target: ChatTarget): string[] =>
  harness.transport.sent
    .filter(({ target: sent }) => sent.channelId === target.channelId && sent.channelType === target.channelType)
    .map(({ text }) => text);

/** 负向断言的观察窗：给异步唤醒一段明确的时间去犯错，而不是死睡。 */
async function observationWindow(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  await promise;
}

/**
 * A turn that stays in flight until its chat stops, then fails like the real RPC worker does when
 * `stop()` rejects the active prompt. That is the state a restart (graceful or crash) interrupts
 * in: the task row must keep its startup/prompt markers for the next process to resume.
 */
const suspendedPrompt: FakePrompt = async ({ isStopped, onStop }) => {
  await new Promise<void>((resolve) => {
    onStop(resolve);
    if (isStopped()) resolve();
  });
  if (isStopped()) throw new Error("OMP prompt cancelled");
};

/** The prompt handler a restarted process uses: record the dispatched text, then settle. */
const recordingPrompt: FakePrompt = async ({ text, append }) => {
  await append("effects.log", `${text}\n`);
};

/**
 * An in-flight turn that ends as soon as `/interrupt` aborts it (the worker keeps running, so the
 * chat is idle afterwards): the shape an explicit interrupt settles from.
 */
const abortablePrompt: FakePrompt = async ({ waitForAbort, onStop, isStopped }) => {
  const stopped = Promise.withResolvers<void>();
  onStop(stopped.resolve);
  const aborted = Promise.withResolvers<void>();
  void waitForAbort().then(aborted.resolve);
  await Promise.race([stopped.promise, aborted.promise]);
  if (isStopped()) throw new Error("OMP prompt cancelled");
};

async function withStore<T>(root: string, work: (store: ChannelStore) => T): Promise<T> {
  const store = await openChannelStore(join(root, "state"));
  try {
    return work(store);
  } finally {
    store.close();
  }
}

/** This integration test observes a real runtime subprocess; fake timers cannot advance its exit. */
async function waitForTaskUntil(
  readTask: () => TaskRecord | null,
  predicate: (task: TaskRecord) => boolean,
  label: string,
  timeoutMs = 10_000,
): Promise<TaskRecord> {
  const deadline = performance.now() + timeoutMs;
  let task: TaskRecord | null = null;
  while (performance.now() < deadline) {
    task = readTask();
    if (task && predicate(task)) return task;
    const remainingMs = deadline - performance.now();
    if (remainingMs <= 0) break;
    await new Promise<void>((resolve) => setTimeout(resolve, Math.min(25, remainingMs)));
  }
  task = readTask();
  if (task && predicate(task)) return task;
  throw new Error(
    `${label} was not reached within ${timeoutMs}ms (last task state: ${task?.state ?? "missing"})`,
  );
}

function seedQueuedTask(store: ChannelStore, task: TaskRecord): void {
  store.acceptTask(
    {
      botUid: task.botUid,
      target: { channelType: task.channelType, channelId: task.channelId },
      messageId: task.messageId,
      senderId: task.senderId,
      text: task.text,
      supported: true,
      kind: "task",
    },
    task,
  );
}

function taskRow(overrides: Partial<TaskRecord> & Pick<TaskRecord, "id" | "botUid" | "channelId" | "channelType">): TaskRecord {
  return {
    messageId: `message-${overrides.id}`,
    senderId: "owner-1",
    text: "seeded work",
    sessionId: "session-seeded",
    cwd: "/tmp",
    state: "queued",
    resultText: null,
    errorText: null,
    messageSeq: 0,
    historyEligible: true,
    relaySuppressed: false,
    ...overrides,
  };
}

test("a restart without a detected supervisor is refused instead of guessed", async () => {
  const harness = await createCoreHarness();
  const target: ChatTarget = { channelId: "dm-restart-unconfigured", channelType: 1 };
  try {
    await harness.service.submitInbound(
      inbound({ messageId: "restart-unconfigured", ...target, text: "/restart" }),
    );
    await waitForStatus(harness.service, target, (status) => status.outbox === 0);
    expect(textsFor(harness, target).some((text) => text.includes("未检测到守护进程"))).toBe(true);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("restart arguments other than now are rejected with usage", async () => {
  const target: ChatTarget = { channelId: "dm-restart-usage", channelType: 1 };
  const { port, calls } = recordingPort();
  const harness = await createCoreHarness({ restart: port });
  try {
    await harness.service.submitInbound(
      inbound({ messageId: "restart-usage", ...target, text: "/restart maybe" }),
    );
    await waitForStatus(harness.service, target, (status) => status.outbox === 0);
    expect(textsFor(harness, target).join("\n")).toContain("用法：/restart [now]");
    expect(calls()).toBe(0);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a restart is accepted while work is running and never cancels it", async () => {
  const busy: ChatTarget = { channelId: "dm-restart-busy", channelType: 1 };
  const requester: ChatTarget = { channelId: "dm-restart-requester", channelType: 1 };
  const { port, calls } = recordingPort();
  const harness = await createCoreHarness({ restart: port, prompt: suspendedPrompt });
  try {
    await harness.service.submitInbound(inbound({ messageId: "restart-busy-task", ...busy, text: "hold" }));
    await harness.workers.waitForPromptCount(1);
    await harness.service.submitInbound(
      inbound({ messageId: "restart-while-busy", ...requester, text: "/restart" }),
    );
    await waitForStatus(harness.service, requester, (status) => status.outbox === 0);
    expect(calls()).toBe(1);
    expect(textsFor(harness, requester).join("\n")).toContain("正在重启 channel");
    const row = await withStore(harness.root, (store) =>
      store.getLatestTask(harness.bot.uid, busy),
    );
    expect(row?.state).toBe("running");
    expect(await withStore(harness.root, (store) => store.isTaskResuming(row!.id))).toBe(true);
    expect(textsFor(harness, busy).join("\n")).not.toContain("任务已取消");
    // `now` stays valid syntax and behaves identically.
    await harness.service.submitInbound(
      inbound({ messageId: "restart-now-again", ...requester, text: "/restart now" }),
    );
    await waitForStatus(harness.service, requester, (status) => status.outbox === 0);
    expect(calls()).toBe(2);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a restart resumes the interrupted turn in its own session without replaying its input", async () => {
  const group: ChatTarget = { channelId: "group-allowed", channelType: 2 };
  const target: ChatTarget = { channelId: "group-allowed____thread-resume", channelType: 5 };
  const first = await createCoreHarness({
    prompt: async (context) => {
      context.emit({ type: "text", messageId: "assistant-1", text: "第一步已保存", final: true });
      await suspendedPrompt(context);
    },
  });
  try {
    await first.service.submitInbound(inbound({
      messageId: "resume-thread-model-policy",
      ...group,
      text: "/thread model fixture/fast:high",
      mentionedUserIds: [first.bot.uid],
    }));
    await first.service.submitInbound(inbound({
      messageId: "resume-running",
      ...target,
      text: "长任务第一步",
      mentionedUserIds: [first.bot.uid],
    }));
    await first.workers.waitForPromptCount(1);
    await waitForStatus(first.service, target, (status) =>
      status.outbox === 0 && textsFor(first, target).includes("第一步已保存"));
    expect(first.workers.creations.at(-1)?.model).toBe("fixture/fast:high");
  } finally {
    await closeCoreHarness(first, { remove: false });
  }
  const settled = await withStore(first.root, (store) => {
    const row = store.getLatestTask(first.bot.uid, target);
    return { state: row?.state, resumable: row ? store.isTaskResuming(row.id) : false };
  });
  // Stopping preserves the startup state: the row stays in flight with its prompt accepted.
  expect(settled.state).toBe("running");
  expect(settled.resumable).toBe(true);
  const bindingBefore = await withStore(first.root, (store) => store.getBinding(first.bot.uid, target));

  const restarted = await createCoreHarness({
    root: first.root,
    bot: first.bot,
    prompt: async (context) => {
      await recordingPrompt(context);
      context.emit({ type: "text", messageId: "assistant-1", text: "接着完成后续步骤", final: true });
    },
  });
  try {
    await waitForStatus(restarted.service, target, (status) => status.state === "completed" && status.outbox === 0);
    expect(restarted.workers.creations.at(-1)?.model).toBe("fixture/fast:high");
    expect(restarted.workers.prompts.map((prompt) => prompt.text)).toEqual(["/retry"]);
    expect((await readText(join(first.root, "tmp", "effects.log"))).trim().split("\n")).toEqual(["/retry"]);
    // 续接沿用同一会话：绑定行没有被换掉。
    expect(await withStore(restarted.root, (store) => store.getBinding(first.bot.uid, target)))
      .toEqual(bindingBefore);
    const delivered = textsFor(restarted, target).join("\n");
    expect(delivered).toContain("接着完成后续步骤");
    expect(delivered).not.toContain("因重启中断");
    expect(delivered).not.toContain("任务已取消");
    expect(delivered).not.toContain("任务已中断");
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an accepted ratchet task resumes with the ratchet prelude after restart", async () => {
  const target: ChatTarget = { channelId: "dm-ratchet-recovery", channelType: 1 };
  const ratchetText = "/ratchet eval recovery-flow";
  const first = await createCoreHarness({ prompt: suspendedPrompt });
  try {
    await submitAndWaitForIngressHandoff(
      first,
      inbound({ messageId: "ratchet-recovery-task", ...target, text: ratchetText }),
    );
    await first.workers.waitForPromptCount(1);
    await waitForStatus(first.service, target, status => status.state === "running");
    expect(first.workers.prompts[0]?.text).toBe(ratchetText);
  } finally {
    await closeCoreHarness(first, { remove: false });
  }

  const resumed = await withStore(first.root, store => {
    const task = store.getLatestTask(first.bot.uid, target);
    return { task, resuming: task === null ? false : store.isTaskResuming(task.id) };
  });
  expect(resumed.task?.state).toBe("running");
  expect(resumed.resuming).toBe(true);

  const restarted = await createCoreHarness({
    root: first.root,
    bot: first.bot,
    prompt: recordingPrompt,
  });
  try {
    await waitForStatus(
      restarted.service,
      target,
      status => status.state === "completed" && status.outbox === 0,
    );
    expect(restarted.workers.prompts.map(({ text }) => text)).toEqual(["/retry"]);
    expect(restarted.workers.creations.at(-1)?.ratchetEnabled).toBe(true);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("a resumed thread without a chat or parent model leaves selection to OMP", async () => {
  const target: ChatTarget = { channelId: "group-b____thread-resume-omp-default", channelType: 5 };
  const first = await createCoreHarness({ prompt: suspendedPrompt });
  try {
    await first.service.submitInbound(inbound({
      messageId: "resume-omp-default",
      ...target,
      text: "hold this resumable turn",
      mentionedUserIds: [first.bot.uid],
    }));
    await first.workers.waitForPromptCount(1);
    await waitForStatus(first.service, target, status => status.state === "running");
  } finally {
    await closeCoreHarness(first, { remove: false });
  }

  const restarted = await createCoreHarness({
    root: first.root,
    bot: first.bot,
    prompt: recordingPrompt,
  });
  try {
    await waitForStatus(restarted.service, target, status => status.state === "completed" && status.outbox === 0);
    expect(restarted.workers.creations.at(-1)?.model).toBeUndefined();
    expect(restarted.workers.prompts.map(prompt => prompt.text)).toEqual(["/retry"]);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("queued work survives a restart and runs behind the resumed turn", async () => {
  const target: ChatTarget = { channelId: "dm-resume-queue", channelType: 1 };
  const first = await createCoreHarness({ prompt: suspendedPrompt });
  try {
    await first.service.submitInbound(inbound({ messageId: "queue-running", ...target, text: "running step" }));
    await first.workers.waitForPromptCount(1);
    await first.service.submitInbound(
      inbound({ messageId: "queue-second", ...target, text: "/queue 排队步骤" }),
    );
    await waitForStatus(first.service, target, (status) => status.queued === 1);
  } finally {
    await closeCoreHarness(first, { remove: false });
  }

  const restarted = await createCoreHarness({
    root: first.root,
    bot: first.bot,
    prompt: recordingPrompt,
  });
  try {
    await waitForStatus(
      restarted.service,
      target,
      (status) => status.state === "completed" && status.queued === 0 && status.outbox === 0,
    );
    expect(restarted.workers.prompts.map((prompt) => prompt.text)).toEqual(["/retry", "排队步骤"]);
    expect((await readText(join(first.root, "tmp", "effects.log"))).trim().split("\n")).toEqual([
      "/retry",
      "排队步骤",
    ]);
    // Both recovered rows are terminal and nothing is left queued.
    await restarted.service.stop();
    const rows = await withStore(restarted.root, (store) => ({
      latest: store.getLatestTask(first.bot.uid, target)?.state,
      queued: store.listQueuedTasks().length,
    }));
    expect(rows.latest).toBe("completed");
    expect(rows.queued).toBe(0);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an explicit cancel stays terminal across a restart and is never resumed", async () => {
  const target: ChatTarget = { channelId: "dm-cancel-restart", channelType: 1 };
  const first = await createCoreHarness({ prompt: suspendedPrompt });
  try {
    await first.service.submitInbound(inbound({ messageId: "cancel-running", ...target, text: "cancel me" }));
    await first.workers.waitForPromptCount(1);
    await first.service.submitInbound(inbound({ messageId: "cancel-command", ...target, text: "/cancel" }));
    await waitForStatus(first.service, target, (status) => status.state === "cancelled" && status.outbox === 0);
    expect(textsFor(first, target).join("\n")).toContain("当前任务已取消");
  } finally {
    await closeCoreHarness(first, { remove: false });
  }

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    // Stopping settles every scheduled recovery before the negative assertions run.
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
    expect(await withStore(restarted.root, (store) => store.getLatestTask(first.bot.uid, target)?.state))
      .toBe("cancelled");
    expect(textsFor(restarted, target)).toEqual([]);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("legacy restart-notice rows are consumed silently", async () => {
  const target: ChatTarget = { channelId: "dm-restart-notice", channelType: 1 };
  const first = await createCoreHarness();
  const botUid = first.bot.uid;
  await closeCoreHarness(first, { remove: false });
  await withStore(first.root, (store) => {
    const db = new Database(store.path);
    try {
      const insert = db.query(
        "INSERT INTO restart_notices(id, bot_uid, channel_type, channel_id, requested_at) VALUES (?, ?, ?, ?, ?)",
      );
      insert.run("legacy-notice", botUid, target.channelType, target.channelId, Date.now());
      insert.run("legacy-other", `${botUid}-other`, 1, "other-chat", Date.now());
    } finally {
      db.close();
    }
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    await restarted.service.stop();
    expect(textsFor(restarted, target)).toEqual([]);
    await withStore(restarted.root, (store) => {
      const db = new Database(store.path, { readonly: true });
      try {
        expect(db.query("SELECT bot_uid FROM restart_notices").all()).toEqual([
          { bot_uid: `${botUid}-other` },
        ]);
      } finally {
        db.close();
      }
    });
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an unverifiable recovery input is settled interrupted instead of replayed", async () => {
  const target: ChatTarget = { channelId: "dm-uncertain", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  await withStore(first.root, (store) => {
    seedQueuedTask(
      store,
      taskRow({ id: "uncertain-task", botUid: first.bot.uid, ...target, cwd: join(first.root, "tmp") }),
    );
    store.markStarted("uncertain-task");
    // prompt 已落标记、OMP 是否接受未知（prompt_accepted 保持 0）：不得回放，也不得误续接。
    store.markTaskPromptStarted("uncertain-task", "session-uncertain");
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    await waitForStatus(restarted.service, target, (status) => status.state === "interrupted" && status.outbox === 0);
    expect(textsFor(restarted, target).join("\n")).toContain("任务未自动恢复");
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("a recovery whose session file is gone fails closed without rebinding", async () => {
  const target: ChatTarget = { channelId: "dm-missing-session", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  const missingSessionFile = join(first.root, "sessions", "gone.jsonl");
  await withStore(first.root, (store) => {
    store.ensureBinding({
      botUid: first.bot.uid,
      channelType: target.channelType,
      channelId: target.channelId,
      sessionId: "session-gone",
      cwd: join(first.root, "tmp"),
      sessionFile: missingSessionFile,
    });
    seedQueuedTask(
      store,
      taskRow({
        id: "missing-session-task",
        botUid: first.bot.uid,
        ...target,
        sessionId: "session-gone",
        cwd: join(first.root, "tmp"),
      }),
    );
    store.markStarted("missing-session-task");
    store.markTaskPromptStarted("missing-session-task", "session-gone");
    store.markTaskPromptAccepted("missing-session-task");
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    await waitForStatus(restarted.service, target, (status) => status.state === "failed" && status.outbox === 0);
    expect(textsFor(restarted, target).join("\n")).toContain("任务未启动：绑定的工作目录或会话不可用（session-invalid）。");
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
    expect(existsSync(missingSessionFile)).toBe(false);
    const binding = await withStore(restarted.root, (store) => store.getBinding(first.bot.uid, target));
    expect(binding?.sessionId).toBe("session-gone");
    expect(binding?.sessionFile).toBe(missingSessionFile);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("a failed startup never runs recovered tasks", async () => {
  const target: ChatTarget = { channelId: "dm-startup-failed", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  await withStore(first.root, (store) => {
    seedQueuedTask(
      store,
      taskRow({ id: "startup-failed-task", botUid: first.bot.uid, ...target, cwd: join(first.root, "tmp") }),
    );
  });

  const workers = new FakeWorkerFactory();
  const transport = new FailingStartTransport({ bot: first.bot, startOnline: true });
  let failure: unknown;
  try {
    await createCoreHarness({ root: first.root, bot: first.bot, transport, workers });
  } catch (error) {
    failure = error;
  }
  expect(failure).toBeInstanceOf(Error);
  // 启动门拒绝后，已排定的恢复任务一次都不执行：没有 worker，行仍在队列等下一次进程。
  expect(workers.creations).toHaveLength(0);
  expect(workers.prompts).toHaveLength(0);
  expect(await withStore(first.root, (store) => store.getTask("startup-failed-task")?.state)).toBe("queued");
  await rm(first.root, { recursive: true, force: true });
});

test("a confirmed empty runtime exit settles an undispatched recovered task", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-channel-octo-runtime-recovery-")));
  const cwd = join(root, "tmp");
  const sessionDir = join(root, "sessions");
  const ompCommand = join(root, "failing-omp");
  const bot = { uid: "bot-runtime-recovery", name: "Fixture Bot" };
  const target: ChatTarget = { channelId: "dm-runtime-recovery", channelType: 1 };
  const taskId = "runtime-startup-recovery-task";
  let runtime: EnsureAgentRuntimeResult | undefined;
  let harness: CoreHarness | undefined;
  let stateObserver: ChannelStore | undefined;
  try {
    await mkdir(cwd, { recursive: true });
    await mkdir(sessionDir, { recursive: true });
    await writeFile(ompCommand, "#!/bin/sh\nsleep 0.5\nexit 23\n");
    await chmod(ompCommand, 0o755);
    const runtimeOptions = {
      stateDir: join(root, "state"),
      botUid: bot.uid,
      ompCommand,
      startupTimeoutMs: 3_000,
    };
    runtime = await ensureAgentRuntime(runtimeOptions);
    let startupError: unknown;
    try {
      await runtime.client.createWorker({
        taskId,
        runId: "confirmed-old-run",
        workerOptions: { cwd, sessionDir },
      });
    } catch (error) {
      startupError = error;
    }
    expect(startupError).toBeInstanceOf(Error);
    const oldSnapshot = (await runtime.client.listWorkers()).find(
      (snapshot) => snapshot.taskId === taskId && snapshot.runId === "confirmed-old-run",
    );
    expect(oldSnapshot).toMatchObject({
      stage: "exited-confirmed",
      process: { cwd },
      activeDispatchId: null,
      dispatches: [],
    });
    await runtime.client.disconnect();

    await withStore(root, (store) => {
      seedQueuedTask(store, taskRow({ id: taskId, botUid: bot.uid, ...target, cwd }));
      expect(store.markStarted(taskId)).toBe(true);
    });
    harness = await createCoreHarness({
      root,
      bot,
      agentRuntime: { ompCommand, startupTimeoutMs: 3_000 },
    });
    stateObserver = await openChannelStore(join(root, "state"));
    const taskStore = stateObserver;
    const recovered = await waitForTaskUntil(
      () => taskStore.getTask(taskId),
      (task) => task.state === "failed",
      "recovered task failure",
    );
    expect(recovered.state).toBe("failed");

    const task = await withStore(root, (store) => store.getTask(taskId));
    expect(task?.state).toBe("failed");
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-recovery-followup", ...target, text: "follow-up" }),
    );
    const followup = await waitForTaskUntil(
      () => taskStore.getLatestTask(bot.uid, target),
      (task) => task.id !== taskId && task.state === "failed",
      "follow-up task failure",
    );
    expect(followup.id).not.toBe(taskId);
    expect(followup.state).toBe("failed");
    const database = new Database(join(root, "state", "channel.sqlite"), { readonly: true });
    let markers: { prompt_started: number; prompt_accepted: number };
    try {
      markers = database.query(
        "SELECT prompt_started, prompt_accepted FROM tasks WHERE id = ?",
      ).get(taskId) as { prompt_started: number; prompt_accepted: number };
    } finally {
      database.close();
    }
    expect(markers).toEqual({ prompt_started: 0, prompt_accepted: 0 });

    if (harness) await closeCoreHarness(harness, { remove: false });
    harness = undefined;
    runtime = await ensureAgentRuntime(runtimeOptions);
    const taskSnapshots = (await runtime.client.listWorkers()).filter(
      (snapshot) => snapshot.taskId === taskId,
    );
    expect(taskSnapshots).toHaveLength(1);
    expect(taskSnapshots.every((snapshot) =>
      snapshot.stage === "exited-confirmed"
      && snapshot.process?.cwd === cwd
      && snapshot.activeDispatchId === null
      && snapshot.dispatches.length === 0)).toBe(true);
  } finally {
    stateObserver?.close();
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (runtime) {
      await runtime.client.disconnect();
      await runtime.handle.shutdown().catch(() => {});
    }
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

test("confirmed startup exit reschedules related queued work without reversing FIFO", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-channel-octo-runtime-release-")));
  const cwd = join(root, "tmp");
  const ompCommand = join(root, "unused-omp");
  const bot = { uid: "bot-runtime-release", name: "Fixture Bot" };
  const target: ChatTarget = { channelId: "dm-runtime-release", channelType: 1 };
  const laterTarget: ChatTarget = { channelId: "dm-runtime-release-later", channelType: 1 };
  const creationStarted = Promise.withResolvers<void>();
  const releaseCreation = Promise.withResolvers<void>();
  const probeStarted = Promise.withResolvers<void>();
  const releaseProbe = Promise.withResolvers<readonly AgentRuntimeWorkerSnapshot[]>();
  let runtime: EnsureAgentRuntimeResult | undefined;
  let harness: CoreHarness | undefined;
  let firstRun: { taskId: string; runId: string; cwd: string } | undefined;
  let lastRun: { taskId: string; runId: string; cwd: string } | undefined;
  const createOrder: string[] = [];
  try {
    await mkdir(cwd, { recursive: true });
    await writeFile(ompCommand, "#!/bin/sh\nexit 0\n");
    await chmod(ompCommand, 0o755);
    const runtimeOptions = {
      stateDir: join(root, "state"),
      botUid: bot.uid,
      ompCommand,
      startupTimeoutMs: 3_000,
    };
    harness = await createCoreHarness({
      root,
      bot,
      agentRuntime: { ompCommand, startupTimeoutMs: 3_000 },
    });
    runtime = await ensureAgentRuntime(runtimeOptions);

    type RuntimeClientForTest = {
      createWorker(input: {
        taskId: string;
        runId: string;
        workerOptions: { cwd: string };
      }, hostTools?: readonly unknown[]): Promise<unknown>;
      listWorkers(): Promise<readonly AgentRuntimeWorkerSnapshot[]>;
    };
    const internal = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      scheduler: {
        settle(): Promise<unknown>;
        waitForTaskSettlement(taskId: string): Promise<void>;
      };
    };
    const client = internal.agentRuntimeFleet.current.client as unknown as RuntimeClientForTest;
    client.createWorker = async input => {
      const run = { taskId: input.taskId, runId: input.runId, cwd: input.workerOptions.cwd };
      createOrder.push(run.taskId);
      lastRun = run;
      if (firstRun === undefined) {
        firstRun = run;
        creationStarted.resolve();
        await releaseCreation.promise;
      }
      throw new Error("fixture runtime worker creation failed");
    };
    let firstProbe = true;
    client.listWorkers = async () => {
      if (firstProbe) {
        firstProbe = false;
        probeStarted.resolve();
        return await releaseProbe.promise;
      }
      if (!lastRun) return [];
      return [{
        botUid: bot.uid,
        taskId: lastRun.taskId,
        runId: lastRun.runId,
        runtimeId: internal.agentRuntimeFleet.current.handle.runtimeId,
        sessionId: "fixture-session",
        sessionFile: join(lastRun.cwd, "fixture-session.jsonl"),
        process: {
          pid: 4242,
          pgid: 4242,
          identity: `fixture-exited-${lastRun.taskId}`,
          cwd: lastRun.cwd,
        },
        stage: "exited-confirmed",
        activeDispatchId: null,
        dispatches: [],
      }];
    };

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-release-first", ...target, text: "start worker" }),
    );
    await creationStarted.promise;
    const task = await withStore(root, store => store.getLatestTask(bot.uid, target));
    if (!task) throw new Error("runtime startup task was not durably accepted");
    releaseCreation.resolve();
    await probeStarted.promise;

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-release-mode", ...laterTarget, text: "/mode queue" }),
    );
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-release-later-1", ...laterTarget, text: "first queued task" }),
    );
    const firstQueued = await withStore(root, store => store.getLatestTask(bot.uid, laterTarget));
    if (!firstQueued) throw new Error("first queued task was not durably accepted");
    await waitForStatus(harness.service, laterTarget, status => status.queued === 1);
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-release-later-2", ...laterTarget, text: "second queued task" }),
    );
    const secondQueued = await withStore(root, store => store.getLatestTask(bot.uid, laterTarget));
    if (!secondQueued || secondQueued.id === firstQueued.id) {
      throw new Error("second queued task was not durably accepted");
    }
    if (!firstRun) throw new Error("runtime create request was not captured");
    expect(firstQueued.cwd).toBe(firstRun.cwd);
    expect(secondQueued.cwd).toBe(firstRun.cwd);
    await waitForStatus(harness.service, laterTarget, status => status.queued === 2);
    await Promise.all([
      internal.scheduler.waitForTaskSettlement(firstQueued.id),
      internal.scheduler.waitForTaskSettlement(secondQueued.id),
    ]);
    expect(createOrder).toHaveLength(1);

    releaseProbe.resolve([{
      botUid: bot.uid,
      taskId: firstRun.taskId,
      runId: firstRun.runId,
      runtimeId: internal.agentRuntimeFleet.current.handle.runtimeId,
      sessionId: "fixture-session",
      sessionFile: join(firstRun.cwd, "fixture-session.jsonl"),
      process: {
        pid: 4242,
        pgid: 4242,
        identity: "fixture-confirmed-exit",
        cwd: firstRun.cwd,
      },
      stage: "exited-confirmed",
      activeDispatchId: null,
      dispatches: [],
    }]);
    await internal.scheduler.waitForTaskSettlement(task.id);
    await internal.scheduler.settle();

    const rows = await withStore(root, store => ({
      failed: store.getTask(task.id)?.state,
      first: store.getTask(firstQueued.id)?.state,
      second: store.getTask(secondQueued.id)?.state,
    }));
    expect(rows).toEqual({ failed: "failed", first: "failed", second: "failed" });
    expect(createOrder).toEqual([task.id, firstQueued.id, secondQueued.id]);
  } finally {
    releaseCreation.resolve();
    releaseProbe.resolve([]);
    if (harness) await closeCoreHarness(harness, { remove: false, shutdownRuntimes: true });
    if (runtime) {
      await runtime.client.disconnect();
      await runtime.handle.shutdown().catch(() => {});
    }
    await rm(root, { recursive: true, force: true });
  }
});

test("cancel racing an unconfirmed runtime worker creation keeps related queued work blocked", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-channel-octo-runtime-cancel-race-")));
  const cwd = join(root, "tmp");
  const ompCommand = join(root, "unused-omp");
  const bot = { uid: "bot-runtime-cancel-race", name: "Fixture Bot" };
  const target: ChatTarget = { channelId: "dm-runtime-cancel-race", channelType: 1 };
  const laterTarget: ChatTarget = { channelId: "dm-runtime-cancel-race-later", channelType: 1 };
  const creationStarted = Promise.withResolvers<void>();
  const releaseCreation = Promise.withResolvers<void>();
  const probeStarted = Promise.withResolvers<void>();
  const releaseProbe = Promise.withResolvers<readonly AgentRuntimeWorkerSnapshot[]>();
  let runtime: EnsureAgentRuntimeResult | undefined;
  let harness: CoreHarness | undefined;
  let run: { taskId: string; runId: string; cwd: string } | undefined;
  let createCalls = 0;
  try {
    await mkdir(cwd, { recursive: true });
    await writeFile(ompCommand, "#!/bin/sh\nexit 0\n");
    await chmod(ompCommand, 0o755);
    const runtimeOptions = {
      stateDir: join(root, "state"),
      botUid: bot.uid,
      ompCommand,
      startupTimeoutMs: 3_000,
    };
    harness = await createCoreHarness({
      root,
      bot,
      agentRuntime: { ompCommand, startupTimeoutMs: 3_000 },
    });
    runtime = await ensureAgentRuntime(runtimeOptions);

    type RuntimeClientForTest = {
      createWorker(input: {
        taskId: string;
        runId: string;
        workerOptions: { cwd: string };
      }, hostTools?: readonly unknown[]): Promise<unknown>;
      listWorkers(): Promise<readonly AgentRuntimeWorkerSnapshot[]>;
    };
    const internal = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      scheduler: {
        settle(): Promise<unknown>;
        waitForTaskSettlement(taskId: string): Promise<void>;
      };
    };
    const client = internal.agentRuntimeFleet.current.client as unknown as RuntimeClientForTest;
    Object.defineProperty(client, "protocolVersion", { configurable: true, value: 3 });
    client.createWorker = async input => {
      createCalls += 1;
      if (createCalls !== 1) throw new Error("unexpected worker create while exit is unconfirmed");
      run = { taskId: input.taskId, runId: input.runId, cwd: input.workerOptions.cwd };
      creationStarted.resolve();
      await releaseCreation.promise;
      throw new Error("fixture runtime worker creation failed");
    };
    client.listWorkers = async () => {
      probeStarted.resolve();
      return await releaseProbe.promise;
    };

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-cancel-race-task", ...target, text: "start worker" }),
    );
    await creationStarted.promise;
    const task = await withStore(root, store => store.getLatestTask(bot.uid, target));
    if (!task) throw new Error("runtime startup task was not durably accepted");
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-cancel-race-cancel", ...target, text: "/cancel" }),
    );
    await harness.transport.waitForTextRequest(({ text }) => text.includes("尚未确认"));

    releaseCreation.resolve();
    await Promise.race([
      probeStarted.promise,
      internal.scheduler.waitForTaskSettlement(task.id).then(() => {
        throw new Error("cancelled startup failure settled without checking runtime exit");
      }),
    ]);
    if (!run) throw new Error("runtime create request was not captured");
    const unknownWorker: AgentRuntimeWorkerSnapshot = {
      botUid: bot.uid,
      taskId: run.taskId,
      runId: run.runId,
      runtimeId: internal.agentRuntimeFleet.current.handle.runtimeId,
      sessionId: task.sessionId,
      sessionFile: join(run.cwd, "unknown.jsonl"),
      process: {
        pid: 4242,
        pgid: 4242,
        identity: "fixture-unknown-runtime-worker",
        cwd: run.cwd,
      },
      stage: "unknown",
      activeDispatchId: null,
      dispatches: [],
    };

    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "runtime-cancel-race-later", ...laterTarget, text: "must stay queued" }),
    );
    const laterTask = await withStore(root, store => store.getLatestTask(bot.uid, laterTarget));
    expect(laterTask?.cwd).toBe(run.cwd);
    await waitForStatus(harness.service, laterTarget, status => status.queued === 1);

    releaseProbe.resolve([unknownWorker]);
    await internal.scheduler.settle();
    const rows = await withStore(root, store => ({
      task: store.getTask(task.id)?.state,
      cancelIntent: store.hasTaskStopIntent(task.id),
      later: store.getTask(laterTask?.id ?? "")?.state,
    }));
    expect(rows).toEqual({ task: "running", cancelIntent: true, later: "queued" });
    expect(createCalls).toBe(1);
  } finally {
    releaseCreation.resolve();
    releaseProbe.resolve([]);
    if (harness) await closeCoreHarness(harness, { remove: false, shutdownRuntimes: true });
    if (runtime) {
      await runtime.client.disconnect();
      await runtime.handle.shutdown().catch(() => {});
    }
    await rm(root, { recursive: true, force: true });
  }
});

test("an explicit interrupt stays terminal when the process stops before the turn unwinds", async () => {
  const target: ChatTarget = { channelId: "dm-interrupt-stop", channelType: 1 };
  const first = await createCoreHarness({
    prompt: async ({ waitForAbort, isStopped, onStop }) => {
      // 等 /interrupt 的中止信号，然后像真 worker 一样让停机把这条 prompt 打成拒绝。
      await waitForAbort();
      await new Promise<void>((resolve) => {
        onStop(resolve);
        if (isStopped()) resolve();
      });
      if (isStopped()) throw new Error("OMP prompt cancelled");
    },
  });
  try {
    await first.service.submitInbound(inbound({ messageId: "interrupt-stop-task", ...target, text: "hold" }));
    await first.workers.waitForPromptCount(1);
    await first.service.submitInbound(
      inbound({ messageId: "interrupt-stop-command", ...target, text: "/interrupt" }),
    );
    await waitForStatus(first.service, target, (status) => status.outbox === 0);
    expect(textsFor(first, target).join("\n")).toContain("已中断当前回合");
    await first.service.stop();
  } finally {
    await closeCoreHarness(first, { remove: false });
  }
  expect(await withStore(first.root, (store) => store.getLatestTask(first.bot.uid, target)?.state))
    .toBe("interrupted");

  // 用户的中断不能被一次重启续上：新进程既不续接也不重放。
  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
    expect(await withStore(restarted.root, (store) => store.getLatestTask(first.bot.uid, target)?.state))
      .toBe("interrupted");
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("a resumed group turn keeps its context injection receipt and commits it", async () => {
  const group: ChatTarget = { channelId: "group-a", channelType: 2 };
  const context = {
    content: "Group A instructions",
    version: 3,
    updatedAt: "2026-09-12T00:00:00.000Z",
    updatedBy: "admin-a",
  };
  const first = await createCoreHarness({ prompt: suspendedPrompt });
  let sessionId = "";
  try {
    first.transport.setGroupContext(group, context);
    await first.service.submitInbound(
      inbound({
        messageId: "group-resume-task",
        ...group,
        text: "群任务",
        mentionedUserIds: [first.bot.uid],
      }),
    );
    await first.workers.waitForPromptCount(1);
    sessionId = first.workers.prompts[0]?.sessionId ?? "";
    expect(sessionId.length).toBeGreaterThan(0);
  } finally {
    await closeCoreHarness(first, { remove: false });
  }

  const transport = new FakeTransport({ bot: first.bot, startOnline: true });
  transport.setGroupContext(group, context);
  const restarted = await createCoreHarness({
    root: first.root,
    bot: first.bot,
    transport,
    prompt: recordingPrompt,
  });
  try {
    await waitForStatus(restarted.service, group, (status) => status.state === "completed" && status.outbox === 0);
    expect(restarted.workers.prompts.map((prompt) => prompt.text)).toEqual(["/retry"]);
    // 续跑回合沿用了同一会话的注入事务，并在真实回合结束时提交 ledger。
    const ledger = await withStore(restarted.root, (store) =>
      store.getContextLedger(first.bot.uid, group, sessionId),
    );
    expect(ledger?.phase).toBe("committed");
    expect(ledger?.version).toBe(context.version);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("a recovery whose pinned workspace is gone fails closed without rebinding", async () => {
  const target: ChatTarget = { channelId: "dm-pinned-gone", channelType: 1 };
  const freshTarget: ChatTarget = { channelId: "dm-pinned-gone-fresh", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  const pinnedDir = join(first.root, "workspace-gone");
  await mkdir(pinnedDir, { recursive: true });
  const sessionFile = join(first.root, "sessions", "pinned.jsonl");
  await mkdir(dirname(sessionFile), { recursive: true });
  await writeFile(
    sessionFile,
    `${JSON.stringify({ type: "session", version: 3, id: "session-pinned", cwd: pinnedDir })}\n`,
    "utf8",
  );
  await withStore(first.root, (store) => {
    store.ensureBinding({
      botUid: first.bot.uid,
      channelType: target.channelType,
      channelId: target.channelId,
      sessionId: "session-pinned",
      cwd: pinnedDir,
      sessionFile,
      cwdPinned: true,
    });
    seedQueuedTask(
      store,
      taskRow({
        id: "pinned-gone-task",
        botUid: first.bot.uid,
        ...target,
        sessionId: "session-pinned",
        cwd: pinnedDir,
      }),
    );
    store.markStarted("pinned-gone-task");
    store.markTaskPromptStarted("pinned-gone-task", "session-pinned");
    store.markTaskPromptAccepted("pinned-gone-task");
    // A new task keeps the ordinary pinned-workspace fallback: no verified session yet, so the
    // default work directory is resolved instead of failing the acceptance.
    store.ensureBinding({
      botUid: first.bot.uid,
      channelType: freshTarget.channelType,
      channelId: freshTarget.channelId,
      sessionId: "session-fresh",
      cwd: pinnedDir,
      sessionFile: null,
      cwdPinned: true,
    });
  });
  await rm(pinnedDir, { recursive: true, force: true });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    await waitForStatus(restarted.service, target, (status) => status.state === "failed" && status.outbox === 0);
    // 原绑定原样保留：没有换会话、没有把 cwd 落到默认目录、也没有重建会话文件。
    const binding = await withStore(restarted.root, (store) => store.getBinding(first.bot.uid, target));
    expect(binding?.sessionId).toBe("session-pinned");
    expect(binding?.sessionFile).toBe(sessionFile);
    expect(binding?.cwd).toBe(pinnedDir);
    expect(JSON.parse(await readText(sessionFile))).toMatchObject({ id: "session-pinned", cwd: pinnedDir });

    await restarted.service.submitInbound(
      inbound({ messageId: "pinned-gone-fresh", ...freshTarget, text: "new work" }),
    );
    await waitForStatus(restarted.service, freshTarget, (status) => status.state === "completed" && status.outbox === 0);
    const freshBinding = await withStore(restarted.root, (store) => store.getBinding(first.bot.uid, freshTarget));
    expect(freshBinding?.cwd).toBe(join(first.root, "tmp"));
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an unconfirmed worker death keeps the task queued instead of failing it", async () => {
  const blocked: ChatTarget = { channelId: "dm-blocked", channelType: 1 };
  const later: ChatTarget = { channelId: "dm-blocked-later", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  const cwd = join(first.root, "tmp");
  await withStore(first.root, (store) => {
    store.recordWorker({
      id: "ledger-unknown",
      botUid: first.bot.uid,
      sessionId: "session-unknown",
      sessionFile: join(cwd, "unknown.jsonl"),
      pid: 4242,
      pgid: 4242,
      identity: "fixture-unknown",
      cwd,
      moveTargetCwd: null,
      state: "running",
    });
    seedQueuedTask(
      store,
      taskRow({ id: "blocked-task", botUid: first.bot.uid, ...blocked, sessionId: "session-unknown", cwd }),
    );
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    // The same directory must not accept a second writer while the old group is unconfirmed.
    await restarted.service.submitInbound(
      inbound({ messageId: "blocked-later-message", ...later, text: "later work" }),
    );
    await waitForStatus(restarted.service, later, (status) => status.queued === 1);
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
    const rows = await withStore(restarted.root, (store) => ({
      blocked: store.getTask("blocked-task")?.state,
      later: store.getLatestTask(first.bot.uid, later)?.state,
      queued: store.listQueuedTasks().length,
    }));
    expect(rows.blocked).toBe("queued");
    expect(rows.later).toBe("queued");
    expect(rows.queued).toBe(2);
    expect(textsFor(restarted, blocked)).toEqual([]);
    expect(textsFor(restarted, later)).toEqual([]);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an interrupt acknowledged before the abrupt death is never resumed", async () => {
  const inFlight: ChatTarget = { channelId: "dm-interrupt-killed", channelType: 1 };
  const preDispatch: ChatTarget = { channelId: "dm-interrupt-killed-early", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  const cwd = join(first.root, "tmp");
  await withStore(first.root, (store) => {
    // 已在途（1/1）：控制已被接受，但进程在回合收束前就死了。
    seedQueuedTask(
      store,
      taskRow({ id: "interrupted-in-flight", botUid: first.bot.uid, ...inFlight, sessionId: "session-interrupted", cwd }),
    );
    store.markStarted("interrupted-in-flight");
    store.markTaskPromptStarted("interrupted-in-flight", "session-interrupted");
    store.markTaskPromptAccepted("interrupted-in-flight");
    store.markTaskStopIntent("interrupted-in-flight", "interrupt");
    store.createQuestion({
      id: "interrupted-question",
      botUid: first.bot.uid,
      taskId: "interrupted-in-flight",
      ...inFlight,
      payload: JSON.stringify({ question: "还继续吗", toolCallId: "call-interrupted" }),
    });
    // 连派发都没走到（0/0）：同样是用户已经中断过的任务。
    seedQueuedTask(store, taskRow({ id: "interrupted-pre-dispatch", botUid: first.bot.uid, ...preDispatch, cwd }));
    store.markStarted("interrupted-pre-dispatch");
    store.markTaskStopIntent("interrupted-pre-dispatch", "interrupt");
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot, prompt: recordingPrompt });
  try {
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
    const rows = await withStore(restarted.root, (store) => ({
      inFlight: store.getTask("interrupted-in-flight"),
      preDispatch: store.getTask("interrupted-pre-dispatch"),
    }));
    expect(rows.inFlight?.state).toBe("interrupted");
    expect(rows.inFlight?.errorText).toContain("用户中断");
    expect(rows.preDispatch?.state).toBe("interrupted");
    expect(rows.preDispatch?.errorText).toContain("用户中断");
    // 用户中断是终局：它遗留的提问一并关闭（只关自己那条任务），迟到答复不再另起回合。
    expect(await withStore(restarted.root, (store) => store.getQuestion("interrupted-question")?.state))
      .toBe("cancelled");
    // 用户中断是终局：不续接、不重放、也不再有额外说明（两个聊天都是）。
    expect(textsFor(restarted, inFlight)).toEqual([]);
    expect(textsFor(restarted, preDispatch)).toEqual([]);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an accepted interrupt leaves the turn running instead of cancelling the task", async () => {
  const target: ChatTarget = { channelId: "dm-interrupt-durable", channelType: 1 };
  const harness = await createCoreHarness({ prompt: suspendedPrompt });
  try {
    await harness.service.submitInbound(inbound({ messageId: "interrupt-durable-task", ...target, text: "hold" }));
    await harness.workers.waitForPromptCount(1);
    await harness.service.submitInbound(
      inbound({ messageId: "interrupt-durable-command", ...target, text: "/interrupt" }),
    );
    await waitForStatus(harness.service, target, (status) => status.outbox === 0);
    expect(textsFor(harness, target).join("\n")).toContain("已中断当前回合");
    // 中断只停这一轮：任务行保持未结算（停止意图随行落盘，进程若在此刻被杀也不会被续接）。
    const row = await withStore(harness.root, (store) => store.getLatestTask(harness.bot.uid, target));
    expect(row?.state).toBe("running");
    expect(textsFor(harness, target).join("\n")).not.toContain("当前任务已取消");
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a question-timeout stop recovers as interrupted and keeps its question answerable", async () => {
  const target: ChatTarget = { channelId: "dm-question-timeout", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  await withStore(first.root, (store) => {
    seedQueuedTask(
      store,
      taskRow({
        id: "timeout-task",
        botUid: first.bot.uid,
        ...target,
        sessionId: "session-timeout",
        cwd: join(first.root, "tmp"),
      }),
    );
    store.markStarted("timeout-task");
    store.markTaskPromptStarted("timeout-task", "session-timeout");
    store.markTaskPromptAccepted("timeout-task");
    store.markTaskStopIntent("timeout-task", "question_timeout");
    store.createQuestion({
      id: "timeout-question",
      botUid: first.bot.uid,
      taskId: "timeout-task",
      ...target,
      payload: JSON.stringify({ question: "继续吗", toolCallId: "call-timeout" }),
    });
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot, prompt: recordingPrompt });
  try {
    await restarted.service.stop();
    expect(restarted.workers.prompts).toHaveLength(0);
    const rows = await withStore(restarted.root, (store) => ({
      task: store.getTask("timeout-task"),
      question: store.getQuestion("timeout-question")?.state,
    }));
    expect(rows.task?.state).toBe("interrupted");
    expect(rows.task?.errorText).toContain("等待回答超时");
    // 提问超时只是停在这一轮：待答问题保留，迟到答复照在线路径唤醒新回合。
    expect(rows.question).toBe("pending");
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an answer to a recovered turn's question is not replayed as new work", async () => {
  const target: ChatTarget = { channelId: "dm-recovery-answer", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  // 这个目录被上个进程未确认的 worker 占着；默认工作目录（root/tmp）保持空闲，好让「答复被当成
  // 新输入」这条路真的走得通——否则唤醒会失败，回归就失去判别力。
  const cwd = join(first.root, "blocked-cwd");
  await withStore(first.root, (store) => {
    store.recordWorker({
      id: "ledger-recovery-answer",
      botUid: first.bot.uid,
      sessionId: "session-recovery-answer",
      sessionFile: join(cwd, "recovery-answer.jsonl"),
      pid: 4243,
      pgid: 4243,
      identity: "fixture-recovery-answer",
      cwd,
      moveTargetCwd: null,
      state: "running",
    });
    seedQueuedTask(
      store,
      taskRow({ id: "recovery-answer-task", botUid: first.bot.uid, ...target, sessionId: "session-recovery-answer", cwd }),
    );
    store.markStarted("recovery-answer-task");
    store.markTaskPromptStarted("recovery-answer-task", "session-recovery-answer");
    store.markTaskPromptAccepted("recovery-answer-task");
    store.createQuestion({
      id: "recovery-answer-question",
      botUid: first.bot.uid,
      taskId: "recovery-answer-task",
      ...target,
      payload: JSON.stringify({
        question: "继续吗",
        toolCallId: "call-recovery-answer",
        textOutboxIds: ["recovery-answer-question-text"],
        textOutboxHash: createHash("sha256").update("问题：继续吗").digest("hex"),
      }),
    });
    store.enqueueOutbox({
      id: "recovery-answer-question-text",
      botUid: first.bot.uid,
      taskId: "recovery-answer-task",
      ...target,
      kind: "text",
      text: "问题：继续吗",
      path: null,
      fileKind: null,
      clientMsgNo: "recovery-answer-question-text",
    });
    store.markOutboxSent("recovery-answer-question-text");
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot, prompt: recordingPrompt });
  try {
    await waitForStatus(restarted.service, target, (status) => status.queued === 1);
    await restarted.service.submitInbound(
      inbound({ messageId: "recovery-answer-reply", ...target, text: "继续" }),
    );
    // 答复是异步唤醒的：先给这条歧路一段明确的机会去犯错，再断言它没有多出任何任务。
    const deadline = Date.now() + 200;
    let latest: string | undefined = "recovery-answer-task";
    while (Date.now() < deadline) {
      latest = await withStore(restarted.root, (store) => store.getLatestTask(first.bot.uid, target)?.id);
      if (latest !== "recovery-answer-task") break;
      await observationWindow(10);
    }
    // 答复归它自己的那一轮提问：不会因为「此刻没有在跑的回合」多出一个任务，也不重复派发。
    const after = await withStore(restarted.root, (store) => ({
      state: store.getTask("recovery-answer-task")?.state,
      question: store.getQuestion("recovery-answer-question")?.state,
      queued: store.listQueuedTasks().length,
    }));
    expect(latest).toBe("recovery-answer-task");
    expect(after.question).toBe("answered");
    expect(after.state).toBe("queued");
    expect(after.queued).toBe(1);
    expect(restarted.workers.prompts).toHaveLength(0);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("an explicit interrupt drops unclaimed recovery answers instead of waking a new turn", async () => {
  const target: ChatTarget = { channelId: "dm-interrupt-snapshot", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  const cwd = join(first.root, "tmp");
  await mkdir(cwd, { recursive: true });
  const sessionFile = join(first.root, "sessions", "interrupt-snapshot.jsonl");
  await mkdir(dirname(sessionFile), { recursive: true });
  await writeFile(
    sessionFile,
    `${JSON.stringify({ type: "session", version: 3, id: "session-interrupt-snapshot", cwd })}\n`,
    "utf8",
  );
  await withStore(first.root, (store) => {
    // 上一进程遗留：可续接任务 + 一条「已答复但从未被认领」的提问（属于恢复快照）。
    store.ensureBinding({
      botUid: first.bot.uid,
      channelType: target.channelType,
      channelId: target.channelId,
      sessionId: "session-interrupt-snapshot",
      cwd,
      sessionFile,
    });
    seedQueuedTask(
      store,
      taskRow({
        id: "interrupt-snapshot-task",
        botUid: first.bot.uid,
        ...target,
        sessionId: "session-interrupt-snapshot",
        cwd,
      }),
    );
    store.markStarted("interrupt-snapshot-task");
    store.markTaskPromptStarted("interrupt-snapshot-task", "session-interrupt-snapshot");
    store.markTaskPromptAccepted("interrupt-snapshot-task");
    store.createQuestion({
      id: "unclaimed-answer",
      botUid: first.bot.uid,
      taskId: "interrupt-snapshot-task",
      ...target,
      payload: JSON.stringify({ question: "上一轮的问题", toolCallId: "call-unclaimed" }),
    });
    expect(store.answerQuestion("unclaimed-answer", first.bot.uid, target, "上一轮的答复", "owner-1")).toBe(true);
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot, prompt: abortablePrompt });
  try {
    // 续跑已派发且活跃，但这一轮还没来得及重新发起那轮 ask。
    await restarted.workers.waitForPromptCount(1);
    await restarted.service.submitInbound(
      inbound({ messageId: "interrupt-snapshot-command", ...target, text: "/interrupt" }),
    );
    await waitForStatus(restarted.service, target, (status) => status.state === "interrupted");
    await observationWindow(100);
    const rows = await withStore(restarted.root, (store) => ({
      latest: store.getLatestTask(first.bot.uid, target)?.id,
      answer: store.getQuestion("unclaimed-answer")?.state,
      queued: store.listQueuedTasks().length,
    }));
    // 显式中断后那条答复不再有认领方：不补投成新回合、不另起任务，行保持已答复。
    expect(rows.latest).toBe("interrupt-snapshot-task");
    expect(rows.answer).toBe("answered");
    expect(rows.queued).toBe(0);
    expect(restarted.workers.prompts).toHaveLength(1);
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("cancelling queued recovery work closes its open question card", async () => {
  const target: ChatTarget = { channelId: "dm-cancel-queued-card", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  // 恢复的续接任务等在仍被未确认 worker 占用的目录里：它是「排队中的恢复任务」。
  const cwd = join(first.root, "blocked-cwd");
  await withStore(first.root, (store) => {
    store.recordWorker({
      id: "ledger-cancel-queued",
      botUid: first.bot.uid,
      sessionId: "session-cancel-queued",
      sessionFile: join(cwd, "cancel-queued.jsonl"),
      pid: 4245,
      pgid: 4245,
      identity: "fixture-cancel-queued",
      cwd,
      moveTargetCwd: null,
      state: "running",
    });
    seedQueuedTask(
      store,
      taskRow({
        id: "queued-card-task",
        botUid: first.bot.uid,
        ...target,
        sessionId: "session-cancel-queued",
        cwd,
      }),
    );
    store.markStarted("queued-card-task");
    store.markTaskPromptStarted("queued-card-task", "session-cancel-queued");
    store.markTaskPromptAccepted("queued-card-task");
    store.createQuestion({
      id: "queued-card-question",
      botUid: first.bot.uid,
      taskId: "queued-card-task",
      ...target,
      payload: JSON.stringify({ question: "继续吗", toolCallId: "call-queued-card" }),
    });
    store.setQuestionCard("queued-card-question", "card-queued-open");
  });

  const restarted = await createCoreHarness({ root: first.root, bot: first.bot });
  try {
    await waitForStatus(restarted.service, target, (status) => status.queued === 1);
    await restarted.service.submitInbound(
      inbound({ messageId: "cancel-queued-card-command", ...target, text: "/cancel" }),
    );
    // 存储域取消排队任务时已把提问行置 cancelled，聊天级清扫看不到它；卡片必须被逐任务收口，
    // 否则它会一直留在「等你回答」的开放状态。
    const edit = await Promise.race([
      restarted.transport.waitForCardEdit(({ messageId }) => messageId === "card-queued-open"),
      observationWindow(500).then(() => undefined),
    ]);
    expect(edit).toBeDefined();
    const state = await withStore(restarted.root, (store) => store.getQuestion("queued-card-question")?.state);
    expect(state).toBe("cancelled");
  } finally {
    await closeCoreHarness(restarted);
  }
});

test("a question timeout closes unclaimed recovery rows in the same commit", async () => {
  const target: ChatTarget = { channelId: "dm-timeout-window", channelType: 1 };
  const first = await createCoreHarness();
  await closeCoreHarness(first, { remove: false });
  const cwd = join(first.root, "tmp");
  await mkdir(cwd, { recursive: true });
  const sessionFile = join(first.root, "sessions", "timeout-window.jsonl");
  await mkdir(dirname(sessionFile), { recursive: true });
  await writeFile(
    sessionFile,
    `${JSON.stringify({ type: "session", version: 3, id: "session-timeout-window", cwd })}\n`,
    "utf8",
  );
  await withStore(first.root, (store) => {
    // 上一进程遗留：可续接任务 + 一条从未被认领的待答老问题（A，在恢复快照里）。
    store.ensureBinding({
      botUid: first.bot.uid,
      channelType: target.channelType,
      channelId: target.channelId,
      sessionId: "session-timeout-window",
      cwd,
      sessionFile,
    });
    seedQueuedTask(
      store,
      taskRow({
        id: "timeout-window-task",
        botUid: first.bot.uid,
        ...target,
        sessionId: "session-timeout-window",
        cwd,
      }),
    );
    store.markStarted("timeout-window-task");
    store.markTaskPromptStarted("timeout-window-task", "session-timeout-window");
    store.markTaskPromptAccepted("timeout-window-task");
    store.createQuestion({
      id: "leftover-question",
      botUid: first.bot.uid,
      taskId: "timeout-window-task",
      ...target,
      payload: JSON.stringify({ question: "上一轮的问题", toolCallId: "call-leftover" }),
    });
  });

  const stopStarted = Promise.withResolvers<void>();
  const releaseStop = Promise.withResolvers<void>();

  // 续跑这一轮重新发起 ask（当前问题 B）：超时把停止意图写清，但回合本身留在「未收束」——杀在
  // 这一刻正是要覆盖的窗口，所以测试必须能在收束之前看到库里的状态。
  const askingPrompt: FakePrompt = async ({ promptContext, onStop, isStopped }) => {
    const stopped = Promise.withResolvers<void>();
    onStop(stopped.resolve);
    const ask = promptContext?.tools?.find((tool) => tool.name === "ask");
    const current = ask?.execute(
      { questions: [{ question: "当前这一轮的问题" }] },
      new AbortController().signal,
      "call-current",
    ) ?? Promise.resolve("");
    await current.then(() => undefined, () => undefined);
    await stopped.promise;
    if (isStopped()) throw new Error("OMP prompt cancelled");
  };

  const workers = new FakeWorkerFactory(askingPrompt);
  const createWorker = workers.create.bind(workers);
  workers.create = async options => {
    const worker = await createWorker(options);
    const stop = worker.stop.bind(worker);
    worker.stop = async () => {
      stopStarted.resolve();
      await releaseStop.promise;
      return stop();
    };
    return worker;
  };

  const restarted = await createCoreHarness({
    root: first.root,
    bot: first.bot,
    workers,
    ask: { timeoutMs: 150 },
  });
  try {
    // 本轮提问 B 先落地；停止请求到达后，确认退出仍受 releaseStop 控制。
    const deadline = Date.now() + 3_000;
    let issued = 0;
    while (Date.now() < deadline && issued === 0) {
      issued = await withStore(restarted.root, (store) =>
        store.listTaskQuestions("timeout-window-task").filter(({ id }) => id !== "leftover-question").length);
      if (issued === 0) await observationWindow(20);
    }
    expect(issued).toBe(1);
    await stopStarted.promise;
    const rows = await withStore(restarted.root, (store) => ({
      task: store.getTask("timeout-window-task")?.state,
      leftover: store.getQuestion("leftover-question")?.state,
      current: store
        .listTaskQuestions("timeout-window-task")
        .filter(({ id }) => id !== "leftover-question")
        .map(({ state }) => state),
    }));
    // 老问题 A 与停止意图同一事务写清（进程此刻被杀也已经取消）；当前问题 B 保持待答，迟到答复
    // 照在线路径唤醒新回合；而回合本身还没收束——这就是被杀会命中的窗口。
    expect(rows.task).toBe("running");
    expect(rows.leftover).toBe("cancelled");
    expect(rows.current).toEqual(["pending"]);
  } finally {
    releaseStop.resolve();
    await closeCoreHarness(restarted);
  }
});
test("settled terminal runtime history releases queued work in the same cwd", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omp-terminal-runtime-history-")));
  const cwd = join(root, "tmp");
  const stateDir = join(root, "state");
  const rpcLog = join(root, "rpc.log");
  const bot = { uid: "bot-terminal-history", name: "Fixture Bot" };
  const target: ChatTarget = { channelId: "terminal-history-chat", channelType: 1 };
  const queuedTaskId = "terminal-history-followup";
  const fixture = join(import.meta.dir, "fixtures/omp-rpc-worker.ts");
  const runtimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario",
      "retry-resume",
      "--fixture-session-by-cwd",
      "yes",
      "--fixture-log",
      rpcLog,
    ],
    startupTimeoutMs: 5_000,
  };
  let harness: CoreHarness | undefined;
  let observer: ChannelStore | undefined;
  let runtimeHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  try {
    await mkdir(cwd, { recursive: true });
    harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
    await submitAndWaitForIngressHandoff(
      harness,
      inbound({ messageId: "terminal-history-original", ...target, text: "settled prompt" }),
    );
    observer = await openChannelStore(stateDir);
    const completedTask = await waitForTaskUntil(
      () => observer!.getLatestTask(bot.uid, target),
      task => task.state === "completed",
      "original terminal task",
    );
    const runtimeState = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
    };
    runtimeHandle = runtimeState.agentRuntimeFleet.current.handle;
    await runtimeState.scheduler.waitForTaskSettlement(completedTask.id);
    const completedSnapshot = (await runtimeState.agentRuntimeFleet.current.client.listWorkers())
      .find(snapshot => snapshot.taskId === completedTask.id);
    if (!completedSnapshot) throw new Error("completed task runtime history is missing");
    expect(completedSnapshot.stage).toBe("exited-confirmed");
    expect(completedSnapshot.dispatches).toMatchObject([
      { dispatchId: completedTask.id, state: "completed" },
    ]);
    expect(observer.getWorkerLedgerForTask(completedTask.id)?.state).toBe("stopped");
    const receiptBeforeRestart = observer.getTaskSettlementReceipt(bot.uid, completedTask.id);
    if (receiptBeforeRestart === null || receiptBeforeRestart.settledBy === null) {
      throw new Error("completed task settlement receipt is missing its settled run");
    }
    const priorSettlement = receiptBeforeRestart.settledBy;
    const priorReceiptRun = receiptBeforeRestart.runs.find(run => run.runId === completedSnapshot.runId);
    if (priorReceiptRun === undefined) throw new Error("completed task settlement receipt run is missing");
    expect(priorSettlement).toMatchObject({
      runId: completedSnapshot.runId,
      dispatchId: completedTask.id,
    });
    expect(priorReceiptRun.runtimeId).toBe(priorSettlement.runtimeId);
    expect(runtimeState.agentRuntimeFleet.sameRuntimeDomain(
      priorReceiptRun.runtimeId,
      completedSnapshot.runtimeId,
    )).toBe(true);
    expect(priorReceiptRun).toMatchObject({
      stage: "exited-confirmed",
      dispatches: [{ dispatchId: completedTask.id, state: "completed" }],
    });
    if (priorReceiptRun.process === null || completedSnapshot.process === null) {
      throw new Error("completed task process identity is missing from settlement evidence");
    }
    expect(priorReceiptRun.process).toEqual({
      pid: completedSnapshot.process.pid,
      pgid: completedSnapshot.process.pgid,
      identity: completedSnapshot.process.identity,
    });

    observer.close();
    observer = undefined;
    await closeCoreHarness(harness, { remove: false });
    await runtimeHandle.shutdown();
    runtimeHandle = undefined;
    harness = undefined;

    const workersPath = agentRuntimeDomainPaths(stateDir, bot.uid, getAgentRuntimeBuildIdentity()).ledgerPath;
    type StoredDispatch = {
      dispatchId: string;
      kind: "prompt" | "resume" | "goal";
      state: "active" | "completed" | "failed" | "unknown";
      nextSeq: number;
      fingerprint: string;
      events: unknown[];
      result?: unknown;
      error?: string;
    };
    type StoredWorker = {
      taskId: string;
      runId: string;
      sessionId: string;
      sessionFile: string;
      process: AgentRuntimeWorkerSnapshot["process"];
      stage: AgentRuntimeWorkerSnapshot["stage"];
      activeDispatchId: string | null;
      dispatchMap: Record<string, StoredDispatch>;
      startupFailure?: { code: string; diagnostic?: string };
      startupCwd?: string;
      startupFenced?: boolean;
      sessionKeys?: string[];
    };
    const storedWorkers = JSON.parse(await readFile(workersPath, "utf8")) as StoredWorker[];
    const completedRecord = storedWorkers.find(worker => worker.taskId === completedTask.id);
    if (!completedRecord) throw new Error("completed runtime ledger row is missing");
    const completedDispatch = completedRecord.dispatchMap[completedTask.id];
    if (!completedDispatch) throw new Error("completed runtime dispatch is missing");
    const noSessionStartup = {
      ...completedRecord,
      runId: "old-no-session-startup",
      sessionId: "",
      sessionFile: completedRecord.sessionFile,
      process: completedRecord.process,
      stage: "exited-confirmed" as const,
      activeDispatchId: null,
      startupFailure: { code: "spawn-failed", diagnostic: "old startup attempt" },
      startupCwd: cwd,
      sessionKeys: [],
      dispatchMap: {},
    };
    const unknownDispatch = { ...completedDispatch, state: "unknown" as const };
    delete unknownDispatch.result;
    delete unknownDispatch.error;
    const oldUnknownRun = {
      ...completedRecord,
      runId: "old-unknown-dispatch",
      dispatchMap: { [completedTask.id]: unknownDispatch },
    };
    await writeFile(workersPath, JSON.stringify([noSessionStartup, oldUnknownRun, completedRecord]));

    await withStore(root, store => {
      seedQueuedTask(store, taskRow({
        id: queuedTaskId,
        botUid: bot.uid,
        ...target,
        text: "queued after confirmed history",
        sessionId: completedTask.sessionId,
        cwd,
      }));
    });

    harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
    observer = await openChannelStore(stateDir);
    const followup = await waitForTaskUntil(
      () => observer!.getTask(queuedTaskId),
      task => task.state === "completed",
      "same-directory queued task",
    );
    expect(followup).toMatchObject({ state: "completed", cwd });
    const receiptAfterRestart = observer.getTaskSettlementReceipt(bot.uid, completedTask.id);
    if (receiptAfterRestart === null) throw new Error("recovered task settlement receipt is missing");
    expect(receiptAfterRestart.settledBy).toEqual(receiptBeforeRestart.settledBy);
    expect(receiptAfterRestart.runs.filter(run => run.runId === priorReceiptRun.runId)).toEqual([priorReceiptRun]);
    const recoveredService = harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet };
    const recoveredRuntime = recoveredService.agentRuntimeFleet.current;
    expect(recoveredRuntime.handle.runtimeId).not.toBe(priorSettlement.runtimeId);
    expect(recoveredService.agentRuntimeFleet.sameRuntimeDomain(
      priorSettlement.runtimeId,
      recoveredRuntime.handle.runtimeId,
    )).toBe(true);
    runtimeHandle = recoveredRuntime.handle;
    const retainedHistory = (await recoveredRuntime.client.listWorkers())
      .filter(snapshot => snapshot.taskId === completedTask.id);
    expect(retainedHistory.map(snapshot => snapshot.runId)).toEqual([
      "old-no-session-startup",
      "old-unknown-dispatch",
      completedSnapshot.runId,
    ]);
    expect(retainedHistory[0]).toMatchObject({
      stage: "exited-confirmed",
      sessionId: "",
      activeDispatchId: null,
      dispatches: [],
    });
    expect(retainedHistory[1]?.dispatches).toMatchObject([
      { dispatchId: completedTask.id, state: "unknown" },
    ]);
    expect(retainedHistory[2]?.dispatches).toMatchObject([
      { dispatchId: completedTask.id, state: "completed" },
    ]);
    const rpcEntries = (await readFile(rpcLog, "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as { kind: string; message?: string });
    expect(rpcEntries.some(entry =>
      entry.kind === "prompt" && entry.message === "queued after confirmed history")).toBe(true);
  } finally {
    observer?.close();
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (runtimeHandle) await runtimeHandle.shutdown().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

for (const mismatch of [false, true]) {
  test(`unknown runtime dispatch ${mismatch ? "with a mismatched ID remains blocked" : "recovers its ask while preserving scope isolation"}`, async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), "oco-unknown-ask-")));
    const cwd = join(root, "tmp");
    const otherCwd = join(root, "other");
    const stateDir = join(root, "state");
    const rpcLog = join(root, "rpc.log");
    const bot = { uid: "bot-unknown-ask", name: "Fixture Bot" };
    const target: ChatTarget = { channelId: "unknown-chat", channelType: 1 };
    const other: ChatTarget = { channelId: "other-chat", channelType: 1 };
    const taskId = "unknown-ask-task";
    const questionId = "unknown-ask-question";
    const fixture = join(import.meta.dir, "fixtures/omp-rpc-worker.ts");
    const commonArgs = [fixture, "--fixture-scenario", "retry-resume", "--fixture-session-by-cwd", "yes", "--fixture-log", rpcLog];
    let runtime: EnsureAgentRuntimeResult | undefined;
    let harness: CoreHarness | undefined;
    let recoveredRuntime: EnsureAgentRuntimeResult["handle"] | undefined;
    try {
      await mkdir(cwd, { recursive: true });
      await mkdir(otherCwd, { recursive: true });
      runtime = await ensureAgentRuntime({ stateDir, botUid: bot.uid, ompCommand: process.execPath, ompExtraArgs: commonArgs });
      const worker = await runtime.client.createWorker({ taskId, runId: "old-run", workerOptions: { cwd, sessionDir: cwd } });
      await worker.dispatch({ dispatchId: taskId, kind: "prompt", text: "original prompt" });
      expect((await worker.watchRun(taskId, 0, () => {})).state).toBe("completed");
      expect(await worker.stop()).toBe(true);
      const snapshot = (await runtime.client.listWorkers()).find(value => value.taskId === taskId)!;
      expect(snapshot.stage).toBe("exited-confirmed");
      await runtime.client.disconnect();
      await runtime.handle.shutdown();
      runtime = undefined;

      const digest = createHash("sha256").update(stateDir).update("\0").update(bot.uid).digest("hex").slice(0, 24);
      const workersPath = join(stateDir, "agent-runtime", digest, "workers.json");
      const workers = JSON.parse(await readFile(workersPath, "utf8")) as Array<{
        taskId: string;
        dispatchMap: Record<string, { dispatchId: string; state: string; result?: unknown; error?: string }>;
      }>;
      const dispatch = workers.find(value => value.taskId === taskId)!.dispatchMap[taskId]!;
      dispatch.state = "unknown";
      delete dispatch.result;
      delete dispatch.error;
      if (mismatch) {
        dispatch.dispatchId = "other-dispatch";
        workers.find(value => value.taskId === taskId)!.dispatchMap["other-dispatch"] = dispatch;
        delete workers.find(value => value.taskId === taskId)!.dispatchMap[taskId];
      }
      const priorRecord = workers.find(value => value.taskId === taskId)!;
      const emptyStartupAttempt = {
        ...priorRecord,
        sessionId: "",
        sessionFile: snapshot.sessionFile,
        process: snapshot.process,
        stage: "exited-confirmed",
        activeDispatchId: null,
        dispatches: [],
        startupFailure: { code: "spawn-failed", diagnostic: "fixture startup before session" },
        startupCwd: cwd,
        sessionKeys: [],
        dispatchMap: {},
      };
      await writeFile(workersPath, JSON.stringify([
        ...workers,
        { ...emptyStartupAttempt, runId: "old-no-session-startup-1" },
        { ...emptyStartupAttempt, runId: "old-no-session-startup-2" },
      ]));

      await withStore(root, store => {
        store.ensureBinding({ botUid: bot.uid, ...target, sessionId: snapshot.sessionId, sessionFile: snapshot.sessionFile, cwd });
        store.ensureBinding({ botUid: bot.uid, ...other, sessionId: "other-session", sessionFile: null, cwd: otherCwd });
        seedQueuedTask(store, taskRow({ id: taskId, botUid: bot.uid, ...target, sessionId: snapshot.sessionId, cwd }));
        expect(store.markStarted(taskId)).toBe(true);
        store.markTaskPromptStarted(taskId, snapshot.sessionId);
        store.markTaskPromptAccepted(taskId);
        const questionText = "问题：Continue?\n直接回复即可，内容会作为答案返回。";
        const textOutboxId = "fixture-existing-ask-text";
        const textOutboxHash = createHash("sha256").update(questionText).digest("hex");
        store.createQuestion({
          id: questionId,
          botUid: bot.uid,
          taskId,
          ...target,
          payload: JSON.stringify({
            question: "Continue?",
            toolCallId: "fixture-tool-call-1",
            ...(mismatch ? {} : {
              askGroup: "fixture-tool-call-1",
              textOutboxIds: [textOutboxId],
              textOutboxHash,
            }),
          }),
        });
        if (!mismatch) {
          store.enqueueOutbox({
            id: textOutboxId,
            botUid: bot.uid,
            ...target,
            taskId,
            kind: "text",
            text: questionText,
            path: null,
            fileKind: null,
            clientMsgNo: textOutboxId,
          });
          store.markOutboxSent(textOutboxId);
        }
        seedQueuedTask(store, taskRow({
          id: "independent-task",
          botUid: bot.uid,
          ...other,
          cwd: otherCwd,
          text: "independent prompt",
        }));
      });

      harness = await createCoreHarness({
        root,
        bot,
        agentRuntime: {
          ompCommand: process.execPath,
          ompExtraArgs: [
            ...commonArgs,
            "--fixture-context-receipt",
            "yes",
            "--fixture-retry-ask",
            "yes",
            "--host-tool-name",
            "ask",
            "--host-tool-args",
            JSON.stringify({ questions: [{ question: "Continue?" }] }),
          ],
          startupTimeoutMs: 5_000,
        },
      });
      harness.transport.cardSupported = true;
      const runtimeState = harness.service as unknown as {
        agentRuntimeFleet: AgentRuntimeFleet;
        unknownDispatchScopes: Map<string, unknown>;
        coldRuntimeHandoffs: Map<string, unknown>;
        hotTaskSnapshots: Map<string, unknown>;
        scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
        releaseSettledRuntimeTaskClaims: (
          botUid: string,
          taskId: string,
          expectedRuns: readonly {
            readonly runtimeId: string;
            readonly runId: string;
            readonly process?: AgentRuntimeWorkerSnapshot["process"];
          }[],
          knownSnapshots?: readonly AgentRuntimeWorkerSnapshot[],
          settledBy?: { readonly runtimeId: string; readonly runId: string; readonly dispatchId: string } | null,
        ) => Promise<boolean>;
      };
      const domainHistories = await Promise.all(runtimeState.agentRuntimeFleet.all().map(async runtime => ({
        runtime,
        workers: await runtime.client.listWorkers(),
      })));
      const taskDomain = domainHistories.find(domain => domain.workers.some(value => value.taskId === taskId));
      if (!taskDomain) throw new Error("recovered runtime task is missing from the fleet");
      recoveredRuntime = taskDomain.runtime.handle;
      expect(taskDomain.workers.find(value => value.taskId === taskId)?.dispatches[0]?.state).toBe("unknown");
      const taskHistory = taskDomain.workers.filter(value => value.taskId === taskId);
      expect(taskHistory).toHaveLength(3);
      expect(taskHistory.filter(value => value.sessionId === ""
        && value.activeDispatchId === null && value.dispatches.length === 0)).toHaveLength(2);
      expect(taskHistory.find(value => value.runId === "old-run")).toMatchObject({
        stage: "exited-confirmed",
        process: snapshot.process,
      });
      expect(runtimeState.unknownDispatchScopes.has(taskId)).toBe(true);
      const observer = await openChannelStore(stateDir);
      try {
        const independent = await waitForTaskUntil(
          () => observer.getTask("independent-task"),
          task => task.state === "completed" || task.state === "failed",
          "independent task",
        );
        expect(independent.state).toBe("completed");
        if (mismatch) {
          expect((harness.service as unknown as { blockedDirectories: Set<string> }).blockedDirectories.has(cwd)).toBe(true);
          expect(observer.getTask(taskId)?.state).toBe("running");
          expect(observer.getQuestion(questionId)?.state).toBe("pending");
          expect(await readFile(rpcLog, "utf8")).not.toContain('"message":"/retry"');
          return;
        }

        expect(observer.getQuestion(questionId)?.state).toBe("pending");
        expect(harness.transport.sentCards).toHaveLength(0);
        await submitAndWaitForIngressHandoff(harness, inbound({ messageId: "later", ...target, text: "/queue later prompt" }));
        const later = observer.getLatestTask(bot.uid, target);
        if (!later || later.id === taskId) throw new Error("later task was not accepted");
        expect(later.state).toBe("queued");
        let partialHistoryVerified = false;
        const settlementService = harness.service as unknown as {
          releaseSettledRuntimeTaskClaims: typeof runtimeState.releaseSettledRuntimeTaskClaims;
        };
        const releaseSettlement = runtimeState.releaseSettledRuntimeTaskClaims.bind(harness.service);
        settlementService.releaseSettledRuntimeTaskClaims = async (
          releaseBotUid,
          releaseTaskId,
          expectedRuns,
          knownSnapshots,
          settledBy,
        ) => {
          if (releaseTaskId === taskId && knownSnapshots === undefined && !partialHistoryVerified) {
            const partialSnapshots = (await runtimeState.agentRuntimeFleet.current.client.listWorkers())
              .filter(snapshot => snapshot.botUid === bot.uid && snapshot.taskId === taskId);
            expect(partialSnapshots.length).toBeGreaterThan(0);
            const claimsBefore = runtimeState.agentRuntimeFleet.unsettledRunsForTask(taskId);
            expect(claimsBefore).toHaveLength(4);
            const draftBefore = observer.getTaskSettlementReceipt(bot.uid, taskId);
            if (draftBefore === null) throw new Error("completed task settlement draft is missing");
            expect(await releaseSettlement(
              releaseBotUid,
              releaseTaskId,
              expectedRuns,
              partialSnapshots,
              settledBy,
            )).toBe(false);
            expect(runtimeState.agentRuntimeFleet.unsettledRunsForTask(taskId)).toEqual(claimsBefore);
            expect(observer.getTaskSettlementReceipt(bot.uid, taskId)).toEqual(draftBefore);
            partialHistoryVerified = true;
          }
          return await releaseSettlement(
            releaseBotUid,
            releaseTaskId,
            expectedRuns,
            knownSnapshots,
            settledBy,
          );
        };
        await submitAndWaitForIngressHandoff(harness, inbound({ messageId: "answer", ...target, text: "yes" }));
        expect(observer.getQuestion(questionId))
          .toMatchObject({ state: "answered", answer: "yes", answeredBy: "owner-1" });
        const resumed = await waitForTaskUntil(
          () => observer.getTask(taskId),
          task => task.state === "completed" || task.state === "failed",
          "recovered question task",
        );
        expect(resumed.state).toBe("completed");
        await runtimeState.scheduler.waitForTaskSettlement(taskId);
        expect(partialHistoryVerified).toBe(true);
        const receiptAfterResume = observer.getTaskSettlementReceipt(bot.uid, taskId);
        if (receiptAfterResume === null) throw new Error("resumed task settlement receipt is missing");
        expect(receiptAfterResume.runs.map(run => run.runId).sort()).toEqual([
          "old-no-session-startup-1",
          "old-no-session-startup-2",
          "old-run",
          receiptAfterResume.settledBy?.runId ?? "",
        ].sort());
        expect(runtimeState.agentRuntimeFleet.unsettledRunsForTask(taskId)).toEqual([]);
        expect(runtimeState.unknownDispatchScopes.has(taskId)).toBe(false);
        const resumedLater = await waitForTaskUntil(
          () => observer.getTask(later.id),
          task => task.state === "completed",
          "queued follow-up after confirmed old runtime exit",
        );
        expect(resumedLater.state).toBe("completed");
        expect(runtimeState.unknownDispatchScopes.has(taskId)).toBe(false);
        expect(observer.getQuestion(questionId)).toMatchObject({ state: "answered", answer: "yes", answeredBy: "owner-1" });
        const log = (await readFile(rpcLog, "utf8")).trim().split("\n")
          .map(line => JSON.parse(line) as { kind: string; message?: string; result?: string });
        expect(log.filter(entry => entry.kind === "prompt" && entry.message === "original prompt")).toHaveLength(1);
        expect(log.filter(entry => entry.kind === "prompt" && entry.message === "/retry")).toHaveLength(1);
        expect(log.filter(entry => entry.kind === "prompt" && entry.message === "later prompt")).toHaveLength(1);
        expect(log.filter(entry => entry.kind === "prompt" && entry.message === "independent prompt")).toHaveLength(1);
        const answers = log.filter(entry => entry.kind === "retry_ask_result");
        expect(answers).toHaveLength(1);
        expect(JSON.parse(answers[0]!.result!)).toMatchObject({
          answers: [{ questionId, answer: "yes", answeredBy: "owner-1" }],
        });
      } finally {
        observer.close();
      }
    } finally {
      if (harness) await closeCoreHarness(harness, { remove: false, shutdownRuntimes: true });
      if (runtime) {
        await runtime.client.disconnect().catch(() => {});
        await runtime.handle.shutdown().catch(() => {});
      }
      if (recoveredRuntime) await recoveredRuntime.shutdown().catch(() => {});
      await rm(root, { recursive: true, force: true });
    }
  }, 30_000);
}
