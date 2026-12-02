import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { EnsureAgentRuntimeResult } from "../src/runtime/agent-runtime.ts";
import type { AgentRuntimeFleet } from "../src/runtime/agent-runtime-fleet.ts";
import type { AgentRuntimeWorkerSnapshot } from "../src/runtime/agent-runtime-protocol.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  inbound,
  submitAndWaitForIngressHandoff,
  type CoreHarness,
} from "./fixtures/core-fakes.ts";

test("/cancel atomically seals a runtime task before settling its stop intent", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-cancel-runtime-race-")));
  const bot = { uid: "bot-cancel-runtime-race", name: "Fixture Bot" };
  const target = { channelId: "cancel-runtime-race", channelType: 2 as const };
  const cwd = join(root, "workspace");
  const other = join(cwd, "other");
  const audit = join(root, "worker-audit.jsonl");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const agentRuntime = {
    ompCommand: process.execPath,
    ompExtraArgs: [fixture, "--fixture-scenario", "interrupt", "--fixture-session-by-cwd", "yes", "--fixture-log", audit],
    startupTimeoutMs: 5_000,
  };
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  let handle: EnsureAgentRuntimeResult["handle"] | undefined;
  try {
    await mkdir(other, { recursive: true });
    harness = await createCoreHarness({ root, bot, allowedGroupIds: [target.channelId], agentRuntime });
    const service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      hotTaskSnapshots: Map<string, AgentRuntimeWorkerSnapshot>;
      blockedDirectories: Set<string>;
    };
    const runtime = service.agentRuntimeFleet.current;
    handle = runtime.handle;
    store = await openChannelStore(harness.stateDir);
    const normalTarget = { channelId: "normal-runtime-cancel", channelType: 1 as const };
    const normalCwd = join(root, "normal-workspace");
    await mkdir(normalCwd, { recursive: true });
    const normalWorker = await runtime.client.createWorker({
      taskId: "normal-task",
      runId: "normal-run",
      workerOptions: { cwd: normalCwd, sessionDir: normalCwd },
    });
    await normalWorker.dispatch({ dispatchId: "normal-task", kind: "prompt", text: "normal runtime prompt" });
    const normalSnapshot = (await runtime.client.listWorkers()).find(worker => worker.taskId === "normal-task")!;
    expect(normalSnapshot.stage).toBe("active");
    store.ensureBinding({
      botUid: bot.uid,
      ...normalTarget,
      sessionId: normalSnapshot.sessionId,
      sessionFile: normalSnapshot.sessionFile,
      cwd: normalCwd,
    });
    const normalTask = {
      id: "normal-task",
      botUid: bot.uid,
      ...normalTarget,
      messageId: "normal-original",
      senderId: "owner-1",
      text: "normal runtime prompt",
      sessionId: normalSnapshot.sessionId,
      cwd: normalCwd,
      state: "queued" as const,
      resultText: null,
      errorText: null,
      messageSeq: 0,
      historyEligible: true,
      relaySuppressed: false,
    };
    store.acceptTask({
      botUid: bot.uid,
      target: normalTarget,
      messageId: normalTask.messageId,
      senderId: normalTask.senderId,
      text: normalTask.text,
      supported: true,
      kind: "task",
    }, normalTask);
    expect(store.markStarted(normalTask.id)).toBe(true);
    store.markTaskHostCallTrackingStarted(normalTask.id);
    store.markTaskPromptStarted(normalTask.id, normalSnapshot.sessionId);
    store.markTaskPromptAccepted(normalTask.id);
    store.recordWorker({
      id: normalTask.id,
      botUid: bot.uid,
      sessionId: normalSnapshot.sessionId,
      sessionFile: normalSnapshot.sessionFile,
      ...normalSnapshot.process!,
      moveTargetCwd: null,
      runtimeId: runtime.handle.runtimeId,
      state: "running",
    });
    service.hotTaskSnapshots.set(normalTask.id, normalSnapshot);
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...normalTarget,
      messageId: "normal-cancel",
      text: "/cancel",
    }));
    await harness.transport.waitForTextRequest(({ target: sent, text }) =>
      sent.channelId === normalTarget.channelId && text.includes("已取消"));
    expect(store.getTask(normalTask.id)?.state).toBe("cancelled");
    expect(service.agentRuntimeFleet.unsettledRunsForTask(normalTask.id)).toHaveLength(0);
    expect((await runtime.client.listWorkers()).find(worker => worker.runId === "normal-run")?.stage).toBe("exited-confirmed");
    const first = await runtime.client.createWorker({
      taskId: "race-task",
      runId: "first-run",
      workerOptions: { cwd, sessionDir: cwd },
    });
    await first.dispatch({ dispatchId: "race-task", kind: "prompt", text: "original prompt" });
    const snapshot = (await runtime.client.listWorkers()).find(worker => worker.taskId === "race-task")!;
    expect(snapshot.stage).toBe("active");
    expect(snapshot.process).not.toBeNull();

    store.ensureBinding({ botUid: bot.uid, ...target, sessionId: snapshot.sessionId, sessionFile: snapshot.sessionFile, cwd });
    const task = {
      id: "race-task",
      botUid: bot.uid,
      ...target,
      messageId: "race-original",
      senderId: "owner-1",
      text: "original prompt",
      sessionId: snapshot.sessionId,
      cwd,
      state: "queued" as const,
      resultText: null,
      errorText: null,
      messageSeq: 0,
      historyEligible: true,
      relaySuppressed: false,
    };
    store.acceptTask({
      botUid: bot.uid,
      target,
      messageId: task.messageId,
      senderId: task.senderId,
      text: task.text,
      supported: true,
      kind: "task",
    }, task);
    expect(store.markStarted(task.id)).toBe(true);
    store.markTaskHostCallTrackingStarted(task.id);
    store.markTaskPromptStarted(task.id, snapshot.sessionId);
    store.markTaskPromptAccepted(task.id);
    store.recordWorker({
      id: task.id,
      botUid: bot.uid,
      sessionId: snapshot.sessionId,
      sessionFile: snapshot.sessionFile,
      ...snapshot.process!,
      moveTargetCwd: null,
      runtimeId: runtime.handle.runtimeId,
      state: "running",
    });
    service.hotTaskSnapshots.set(task.id, snapshot);

    const fleet = service.agentRuntimeFleet;
    const sealTask = fleet.sealTask.bind(fleet);
    let raced = false;
    fleet.sealTask = async taskId => {
      const seal = await sealTask(taskId);
      if (taskId === task.id) {
        fleet.sealTask = sealTask;
        // A second same-domain channel supersedes this client; verify the fence through Fleet's owner.
        await expect(runtime.client.createWorker({
          taskId: task.id,
          runId: "second-run",
          workerOptions: { cwd: other, sessionDir: other },
        })).rejects.toThrow("sealed");
        raced = true;
      }
      return seal;
    };

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "race-cancel",
      text: "/cancel",
      mentionedUserIds: [bot.uid],
    }));
    await harness.transport.waitForTextRequest(({ text }) => text.includes("已取消"));
    expect(raced).toBe(true);
    const afterCancel = await runtime.client.listWorkers();
    expect(afterCancel.find(worker => worker.runId === "first-run")?.stage).toBe("exited-confirmed");
    expect(afterCancel.some(worker => worker.runId === "second-run")).toBe(false);
    expect(store.getTask(task.id)?.state).toBe("cancelled");
    expect(fleet.unsettledRunsForTask(task.id)).toHaveLength(0);
    expect(store.hasTaskStopIntent(task.id)).toBe(false);
    expect(store.getWorkerLedger(bot.uid, task.id)?.state).toBe("stopped");
    expect(service.blockedDirectories.has(cwd)).toBe(false);

    const promptRecords = (await readFile(audit, "utf8")).split("\n").filter(Boolean)
      .map(line => JSON.parse(line) as { kind: string; message?: string })
      .filter(row => row.kind === "prompt");
    expect(promptRecords.filter(row => row.message === "original prompt")).toHaveLength(1);
    expect(promptRecords.some(row => row.message === "competing run")).toBe(false);

    await closeCoreHarness(harness, { remove: false });
    harness = undefined;
    if (handle === undefined) throw new Error("runtime handle was not captured");
    await handle.shutdown();
    handle = undefined;
    harness = await createCoreHarness({ root, bot, allowedGroupIds: [target.channelId], agentRuntime });
    const restarted = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      hotTaskSnapshots: Map<string, AgentRuntimeWorkerSnapshot>;
      blockedDirectories: Set<string>;
    };
    handle = restarted.agentRuntimeFleet.current.handle;
    await expect(restarted.agentRuntimeFleet.current.client.createWorker({
      taskId: task.id,
      runId: "after-restart",
      workerOptions: { cwd, sessionDir: cwd },
    })).rejects.toThrow("sealed");
    const legacyTarget = { channelId: "legacy-runtime-cancel", channelType: 1 as const };
    const legacyCwd = join(root, "legacy-workspace");
    const legacyOther = join(legacyCwd, "other");
    await mkdir(legacyOther, { recursive: true });
    const legacyClient = restarted.agentRuntimeFleet.current.client;
    Object.defineProperty(legacyClient, "protocolVersion", { configurable: true, value: 3 });
    const legacyWorker = await legacyClient.createWorker({
      taskId: "legacy-task",
      runId: "legacy-run",
      workerOptions: { cwd: legacyCwd, sessionDir: legacyCwd },
    });
    await legacyWorker.dispatch({ dispatchId: "legacy-task", kind: "prompt", text: "legacy prompt" });
    const legacySnapshot = (await legacyClient.listWorkers()).find(worker => worker.taskId === "legacy-task")!;
    store.ensureBinding({
      botUid: bot.uid,
      ...legacyTarget,
      sessionId: legacySnapshot.sessionId,
      sessionFile: legacySnapshot.sessionFile,
      cwd: legacyCwd,
    });
    const legacyTask = {
      id: "legacy-task",
      botUid: bot.uid,
      ...legacyTarget,
      messageId: "legacy-original",
      senderId: "owner-1",
      text: "legacy prompt",
      sessionId: legacySnapshot.sessionId,
      cwd: legacyCwd,
      state: "queued" as const,
      resultText: null,
      errorText: null,
      messageSeq: 0,
      historyEligible: true,
      relaySuppressed: false,
    };
    store.acceptTask({
      botUid: bot.uid,
      target: legacyTarget,
      messageId: legacyTask.messageId,
      senderId: legacyTask.senderId,
      text: legacyTask.text,
      supported: true,
      kind: "task",
    }, legacyTask);
    expect(store.markStarted(legacyTask.id)).toBe(true);
    store.markTaskHostCallTrackingStarted(legacyTask.id);
    store.markTaskPromptStarted(legacyTask.id, legacySnapshot.sessionId);
    store.markTaskPromptAccepted(legacyTask.id);
    store.recordWorker({
      id: legacyTask.id,
      botUid: bot.uid,
      sessionId: legacySnapshot.sessionId,
      sessionFile: legacySnapshot.sessionFile,
      ...legacySnapshot.process!,
      moveTargetCwd: null,
      runtimeId: restarted.agentRuntimeFleet.current.handle.runtimeId,
      state: "running",
    });
    restarted.hotTaskSnapshots.set(legacyTask.id, legacySnapshot);
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...legacyTarget,
      messageId: "legacy-cancel",
      text: "/cancel",
    }));
    await harness.transport.waitForTextRequest(({ text }) => text.includes("尚未确认"));
    expect(store.getTask(legacyTask.id)?.state).toBe("running");
    expect(store.hasTaskStopIntent(legacyTask.id)).toBe(true);
    expect(store.getWorkerLedger(bot.uid, legacyTask.id)?.state).toBe("running");
    expect((await legacyClient.listWorkers()).find(worker => worker.runId === "legacy-run")?.stage)
      .toBe("exited-confirmed");
    expect(restarted.blockedDirectories.has(legacyCwd)).toBe(true);

    const legacyCompetitor = await legacyClient.createWorker({
      taskId: legacyTask.id,
      runId: "legacy-late-run",
      workerOptions: { cwd: legacyOther, sessionDir: legacyOther },
    });
    await legacyCompetitor.dispatch({
      dispatchId: "legacy-late-dispatch",
      kind: "prompt",
      text: "late competing run",
    });
    expect((await legacyClient.listWorkers()).find(worker => worker.runId === "legacy-late-run")?.stage)
      .toBe("active");
  } finally {
    store?.close();
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (handle) await handle.shutdown().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
