import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { HostTool } from "../src/contracts.ts";
import { TurnContext } from "../src/session/turn-context.ts";
import {
    AgentRuntimeSessionBusyError,
    type AgentRuntimeFleet,
} from "../src/runtime/agent-runtime-fleet.ts";
import {
    agentRuntimeDomainPaths,
    ensureAgentRuntime,
    type EnsureAgentRuntimeResult,
} from "../src/runtime/agent-runtime.ts";
import type { AgentRuntimeWorkerSnapshot } from "../src/runtime/agent-runtime-protocol.ts";
import { queryProcess, queryProcessGroup, queryProcessState } from "../src/omp/process.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import type { TaskRecord } from "../src/store/store-records.ts";
import {
    closeCoreHarness,
    createCoreHarness,
    inbound,
    submitAndWaitForIngressHandoff,
    type CoreHarness,
} from "./fixtures/core-fakes.ts";

// These waits observe real subprocess/file-system events; fake timers cannot advance them.

async function waitForState(
  condition: () => boolean | Promise<boolean>,
  description: string,
  timeoutMs = 15_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await Bun.sleep(10);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

function createDirectTurnContext(
  store: ChannelStore,
  stateDir: string,
  botUid: string,
  target: { readonly channelId: string; readonly channelType: 1 },
): TurnContext {
  return new TurnContext({
    store,
    transport: { getGroupContext: async () => null },
    stateDir,
    botUid,
    target,
    cliReady: true,
  });
}

async function prepareDirectTurnContext(context: TurnContext, sessionId: string): Promise<void> {
  await context.load(sessionId, new AbortController().signal);
  await context.prepare(sessionId, { cliReady: true });
}
type ProcessCleanupTarget = {
  readonly pid: number;
  readonly identity: string;
  readonly label: string;
  readonly pgid?: number;
};

async function assertProcessIdentityGone(target: ProcessCleanupTarget): Promise<void> {
  await waitForState(async () => {
    const current = await queryProcess(target.pid);
    const members = target.pgid === undefined ? undefined : await queryProcessGroup(target.pgid);
    return current?.identity !== target.identity
      && (target.pgid === undefined
        || (members !== undefined && !members.some(member => member.identity === target.identity)));
  }, `${target.label} process identity to exit`);
}

test("process state distinguishes a real exited child from a failed ps query", async () => {
  const child = Bun.spawn(["/bin/sleep", "30"], {
    stdin: "ignore",
    stdout: "ignore",
    stderr: "ignore",
  });
  const pid = child.pid;
  try {
    expect((await queryProcessState(pid)).kind).toBe("present");
    child.kill("SIGTERM");
    await child.exited;
    expect(await queryProcessState(pid)).toEqual({ kind: "absent" });
    if (process.platform === "darwin") {
      expect(await queryProcessState(99_999_999)).toEqual({ kind: "unknown" });
    }
  } finally {
    if (child.exitCode === null) child.kill("SIGKILL");
    await child.exited;
  }
});

test("runtime rollout keeps old runs attached, serializes sessions, drains retired domains, and survives restart", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-runtime-rollout-")));
  const stateDir = join(root, "state");
  const oldCwd = join(root, "old-workspace");
  const oldGate = join(root, "old-turn.gate");
  const oldLog = join(root, "old-runtime.jsonl");
  const currentGate = join(root, "current-turn.gate");
  const currentLog = join(root, "current-runtime.jsonl");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const bot = { uid: "bot-runtime-rollout", name: "Fixture Bot" };
  const oldTarget = { channelId: "rollout-old-chat", channelType: 1 as const };
  const currentTarget = { channelId: "rollout-current-group", channelType: 2 as const };
  const oldTaskId = "rollout-old-task";
  const oldRunId = "rollout-old-run";
  const allowedGroupIds = [currentTarget.channelId];
  const currentRuntimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", "session-settled",
      "--fixture-marker", currentGate,
      "--fixture-log", currentLog,
      "--fixture-context-receipt",
    ],
    startupTimeoutMs: 5_000,
  };
  let harness: CoreHarness | undefined;
  let oldRuntime: EnsureAgentRuntimeResult | undefined;
  let currentHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  let store: ChannelStore | undefined;
  let oldSnapshot: AgentRuntimeWorkerSnapshot | undefined;

  try {
    await mkdir(oldCwd, { recursive: true });
    await mkdir(stateDir, { recursive: true });
    oldRuntime = await ensureAgentRuntime({
      stateDir,
      botUid: bot.uid,
      ompCommand: process.execPath,
      ompExtraArgs: [
        fixture,
        "--fixture-scenario", "session-settled-output",
        "--fixture-marker", oldGate,
        "--fixture-log", oldLog,
        "--fixture-session-by-cwd", "yes",
      ],
      startupTimeoutMs: 5_000,
    });
    store = await openChannelStore(stateDir);
    const turnContext = createDirectTurnContext(store, stateDir, bot.uid, oldTarget);
    const oldWorker = await oldRuntime.client.createWorker({
      taskId: oldTaskId,
      runId: oldRunId,
      workerOptions: { cwd: oldCwd, sessionDir: oldCwd, contextScope: turnContext.workerScope },
    });
    oldSnapshot = (await oldRuntime.client.listWorkers()).find(worker => worker.taskId === oldTaskId);
    if (!oldSnapshot?.process) throw new Error("legacy runtime did not start the old worker");
    const oldSessionId = oldSnapshot.sessionId;
    const oldSessionFile = oldSnapshot.sessionFile;
    await writeFile(oldSnapshot.sessionFile, `${JSON.stringify({
      type: "session",
      version: 3,
      id: oldSnapshot.sessionId,
      timestamp: new Date().toISOString(),
      cwd: oldCwd,
    })}\n`);

    store.ensureBinding({
      botUid: bot.uid,
      ...oldTarget,
      sessionId: oldSnapshot.sessionId,
      sessionFile: oldSnapshot.sessionFile,
      cwd: oldCwd,
    });
    const oldTask = {
      id: oldTaskId,
      botUid: bot.uid,
      ...oldTarget,
      messageId: "rollout-old-original",
      senderId: "owner-1",
      text: "old attached turn",
      sessionId: oldSnapshot.sessionId,
      cwd: oldCwd,
      state: "queued" as const,
      resultText: null,
      errorText: null,
      messageSeq: 0,
      historyEligible: true,
      relaySuppressed: false,
    };
    store.acceptTask({
      botUid: bot.uid,
      target: oldTarget,
      messageId: oldTask.messageId,
      senderId: oldTask.senderId,
      text: oldTask.text,
      supported: true,
      kind: "task",
    }, oldTask);
    if (!store.markStarted(oldTaskId)) throw new Error("old task was not marked started");
    store.markTaskPromptStarted(oldTaskId, oldSnapshot.sessionId);
    store.markTaskPromptAccepted(oldTaskId);
    store.recordWorker({
      id: oldTaskId,
      botUid: bot.uid,
      sessionId: oldSnapshot.sessionId,
      sessionFile: oldSnapshot.sessionFile,
      ...oldSnapshot.process,
      moveTargetCwd: null,
      runtimeId: oldRuntime.handle.runtimeId,
      state: "running",
    });
    await prepareDirectTurnContext(turnContext, oldSnapshot.sessionId);
    await oldWorker.dispatch({ dispatchId: oldTaskId, kind: "prompt", text: "old attached turn" });
    await waitForState(() => existsSync(oldGate), "legacy worker's pre-settlement gate");
    store.close();
    store = undefined;

    harness = await createCoreHarness({
      root,
      bot,
      allowedGroupIds,
      agentRuntime: currentRuntimeOptions,
    });
    let service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      runtimes: Map<string, { lease?: { snapshot: AgentRuntimeWorkerSnapshot } }>;
      scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
    };
    currentHandle = service.agentRuntimeFleet.current.handle;
    const firstCurrentRuntimeId = service.agentRuntimeFleet.current.handle.runtimeId;
    const firstOldDomain = service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId);
    if (!firstOldDomain) throw new Error("legacy worker domain was not discovered by the fleet");
    expect(firstCurrentRuntimeId).not.toBe(oldRuntime.handle.runtimeId);
    await waitForState(
      () => service.runtimes.get(oldTaskId)?.lease?.snapshot.runtimeId === oldRuntime!.handle.runtimeId,
      "old task attachment to its exact legacy runtime",
    );
    expect(service.runtimes.get(oldTaskId)?.lease?.snapshot.runtimeId).toBe(oldRuntime.handle.runtimeId);
    expect((await firstOldDomain.client.listWorkers()).find(worker => worker.taskId === oldTaskId)?.process?.pid)
      .toBe(oldSnapshot.process.pid);

    await closeCoreHarness(harness, { remove: false });
    harness = undefined;

    harness = await createCoreHarness({
      root,
      bot,
      allowedGroupIds,
      agentRuntime: currentRuntimeOptions,
    });
    service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      runtimes: Map<string, { lease?: { snapshot: AgentRuntimeWorkerSnapshot } }>;
      scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
    };
    currentHandle = service.agentRuntimeFleet.current.handle;
    const currentRuntime = service.agentRuntimeFleet.current;
    const oldDomain = service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId);
    if (!oldDomain) throw new Error("legacy runtime domain did not survive service restart");
    expect(currentRuntime.handle.runtimeId).toBe(firstCurrentRuntimeId);
    await waitForState(
      () => service.runtimes.get(oldTaskId)?.lease?.snapshot.runtimeId === oldRuntime!.handle.runtimeId,
      "reattachment to the same old runtime after service restart",
    );
    expect((await oldDomain.client.listWorkers()).find(worker => worker.taskId === oldTaskId)?.process?.pid)
      .toBe(oldSnapshot.process.pid);
    expect((await oldDomain.client.listWorkers()).find(worker => worker.taskId === oldTaskId)?.dispatches)
      .toHaveLength(1);

    store = await openChannelStore(harness.stateDir);
    const sessionClaimAttempt = service.agentRuntimeFleet.claimSession({
      taskId: "rollout-session-contender",
      runId: "contender-run",
      sessionId: oldSnapshot.sessionId,
      sessionFile: oldSnapshot.sessionFile,
    });
    let sessionClaimError: unknown;
    try {
      await sessionClaimAttempt;
    } catch (error) {
      sessionClaimError = error;
    }
    expect(sessionClaimError).toBeInstanceOf(AgentRuntimeSessionBusyError);

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...currentTarget,
      messageId: "rollout-current-work",
      text: "parallel current-runtime work",
      mentionedUserIds: [bot.uid],
    }));
    const currentTask = store.getLatestTask(bot.uid, currentTarget);
    if (!currentTask) throw new Error("current runtime task was not durably accepted");
    await waitForState(() => existsSync(currentGate), "current runtime worker's session gate");
    const currentWorker = (await currentRuntime.client.listWorkers()).find(worker => worker.taskId === currentTask.id);
    const oldWorkerDuringParallel = (await oldDomain.client.listWorkers()).find(worker => worker.taskId === oldTaskId);
    expect(currentWorker?.runtimeId).toBe(currentRuntime.handle.runtimeId);
    expect(currentWorker?.runtimeId).not.toBe(oldRuntime.handle.runtimeId);
    expect(currentWorker?.sessionId).not.toBe(oldSnapshot.sessionId);
    expect(currentWorker?.stage).toBe("active");
    expect(oldWorkerDuringParallel?.runtimeId).toBe(oldRuntime.handle.runtimeId);
    expect(oldWorkerDuringParallel?.stage).toBe("active");

    store.setChatMode(bot.uid, oldTarget, "queue");
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...oldTarget,
      messageId: "rollout-old-followup",
      text: "follow up on the original session",
      mentionedUserIds: [bot.uid],
    }));
    const followupTask = store.getLatestTask(bot.uid, oldTarget);
    if (!followupTask) throw new Error("same-chat follow-up was not durably accepted");
    expect(followupTask.state).toBe("queued");
    expect((await currentRuntime.client.listWorkers()).some(worker => worker.taskId === followupTask.id)).toBe(false);

    await rm(currentGate, { force: true });
    await waitForState(() => existsSync(`${currentLog}.settled`), "current turn's session_settled gate");
    expect(store.getTask(currentTask.id)?.state).toBe("running");
    expect((await currentRuntime.client.listWorkers()).find(worker => worker.taskId === currentTask.id)?.stage)
      .toBe("active");
    await rm(`${currentLog}.settled`, { force: true });
    await service.scheduler.waitForTaskSettlement(currentTask.id);
    expect(store.getTask(currentTask.id)?.state).toBe("completed");
    expect((await currentRuntime.client.listWorkers()).find(worker => worker.taskId === currentTask.id)?.stage)
      .toBe("exited-confirmed");

    await rm(oldGate, { force: true });
    await waitForState(() => existsSync(`${oldLog}.settled`), "old turn's session_settled gate");
    expect(store.getTask(oldTaskId)?.state).toBe("running");
    expect((await oldDomain.client.listWorkers()).find(worker => worker.taskId === oldTaskId)?.stage)
      .toBe("active");
    await rm(`${oldLog}.settled`, { force: true });
    await service.scheduler.waitForTaskSettlement(oldTaskId);
    expect(store.getTask(oldTaskId)?.state).toBe("completed");
    expect(store.getTask(oldTaskId)?.resultText).toContain("fixture initial output");
    await waitForState(
      () => service.agentRuntimeFleet.byRuntimeId(oldRuntime!.handle.runtimeId) === undefined,
      "retired legacy runtime drain after settled worker closure",
      15_000,
    );

    await waitForState(async () => {
      const worker = (await currentRuntime.client.listWorkers()).find(candidate => candidate.taskId === followupTask.id);
      return worker?.runtimeId === currentRuntime.handle.runtimeId
        && worker.sessionId === oldSessionId
        && worker.sessionFile === oldSessionFile
        && worker.process?.cwd === oldCwd
        && worker.stage === "active";
    }, "same-chat follow-up to resume the original session after the old run settles");
    const resumedWorker = (await currentRuntime.client.listWorkers()).find(worker => worker.taskId === followupTask.id);
    expect(resumedWorker?.runtimeId).toBe(currentRuntime.handle.runtimeId);
    expect(resumedWorker?.sessionId).toBe(oldSnapshot.sessionId);
    expect(resumedWorker?.sessionFile).toBe(oldSnapshot.sessionFile);
    expect(resumedWorker?.process?.cwd).toBe(oldCwd);
    await waitForState(() => existsSync(currentGate), "current runtime follow-up's session gate");
    await rm(currentGate, { force: true });
    await waitForState(() => existsSync(`${currentLog}.settled`), "follow-up session_settled gate");
    expect(store.getTask(followupTask.id)?.state).toBe("running");
    await rm(`${currentLog}.settled`, { force: true });
    await service.scheduler.waitForTaskSettlement(followupTask.id);
    expect(store.getTask(followupTask.id)?.state).toBe("completed");
  } finally {
    for (const gate of [oldGate, `${oldLog}.settled`, currentGate, `${currentLog}.settled`]) {
      await rm(gate, { force: true }).catch(() => {});
    }
    store?.close();
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (currentHandle) await currentHandle.shutdown().catch(() => {});
    if (oldRuntime) {
      await oldRuntime.handle.shutdown().catch(() => {});
    }
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
for (const identityMismatch of [false, true]) {
  const scenario = identityMismatch ? "unknown-identity" : "confirmed-exit";
  test(`terminal runtime worker recovery after channel SIGKILL state: ${scenario}`, async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), `oco-terminal-recovery-${scenario}-`)));
    const stateDir = join(root, "state");
    const cwd = join(root, "workspace");
    const gate = join(root, "terminal-turn.gate");
    const rpcLog = join(root, "runtime.jsonl");
    const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
    const bot = { uid: `bot-terminal-recovery-${scenario}`, name: "Fixture Bot" };
    const target = { channelId: "terminal-recovery-chat", channelType: 1 as const };
    const taskId = `terminal-recovery-${scenario}`;
    const runId = `run-${taskId}`;
    const followupId = `followup-${taskId}`;
    const runtimeOptions = {
      ompCommand: process.execPath,
      ompExtraArgs: [
        fixture,
        "--fixture-scenario", "session-settled-output",
        "--fixture-marker", gate,
        "--fixture-log", rpcLog,
        "--fixture-session-by-cwd", "yes",
      ],
      startupTimeoutMs: 5_000,
    };
    let oldRuntime: EnsureAgentRuntimeResult | undefined;
    let harness: CoreHarness | undefined;
    let store: ChannelStore | undefined;
    let observer: ChannelStore | undefined;
    let workerTarget: ProcessCleanupTarget | undefined;

    try {
      await mkdir(cwd, { recursive: true });
      harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
      const initialService = harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet };
      oldRuntime = initialService.agentRuntimeFleet.current;
      const worker = await oldRuntime.client.createWorker({
        taskId,
        runId,
        workerOptions: { cwd, sessionDir: cwd },
      });
      const initialSnapshot = (await oldRuntime.client.listWorkers())
        .find(snapshot => snapshot.taskId === taskId);
      if (initialSnapshot?.process === null || initialSnapshot?.process === undefined) {
        throw new Error("terminal recovery fixture worker has no process identity");
      }
      workerTarget = {
        pid: initialSnapshot.process.pid,
        pgid: initialSnapshot.process.pgid,
        identity: initialSnapshot.process.identity,
        label: "terminal fixture worker",
      };
      await writeFile(initialSnapshot.sessionFile, `${JSON.stringify({
        type: "session",
        version: 3,
        id: initialSnapshot.sessionId,
        timestamp: new Date().toISOString(),
        cwd,
      })}\n`);

      store = await openChannelStore(stateDir);
      store.ensureBinding({
        botUid: bot.uid,
        ...target,
        sessionId: initialSnapshot.sessionId,
        sessionFile: initialSnapshot.sessionFile,
        cwd,
      });
      const task: TaskRecord = {
        id: taskId,
        botUid: bot.uid,
        ...target,
        messageId: `message-${taskId}`,
        senderId: "owner-1",
        text: "durable completed prompt",
        sessionId: initialSnapshot.sessionId,
        cwd,
        state: "queued",
        resultText: null,
        errorText: null,
        messageSeq: 0,
        historyEligible: true,
        relaySuppressed: false,
      };
      expect(store.acceptTask({
        botUid: bot.uid,
        target,
        messageId: task.messageId,
        senderId: task.senderId,
        text: task.text,
        supported: true,
        kind: "task",
      }, task)).toBe(true);
      expect(store.markStarted(taskId)).toBe(true);
      store.markTaskPromptStarted(taskId, initialSnapshot.sessionId);
      store.markTaskPromptAccepted(taskId);
      await initialService.agentRuntimeFleet.claimSession({
        taskId,
        runId,
        sessionId: initialSnapshot.sessionId,
        sessionFile: initialSnapshot.sessionFile,
      });
      store.recordWorker({
        id: taskId,
        botUid: bot.uid,
        sessionId: initialSnapshot.sessionId,
        sessionFile: initialSnapshot.sessionFile,
        ...initialSnapshot.process,
        moveTargetCwd: null,
        runtimeId: oldRuntime.handle.runtimeId,
        state: "running",
      });

      store.markTaskHostCallTrackingStarted(taskId);
      await worker.dispatch({
        dispatchId: taskId,
        kind: "prompt",
        text: task.text,
      });
      const originalRun = worker.watchRun(taskId, 0, () => {});
      await waitForState(() => existsSync(gate), "terminal task fixture gate");
      await rm(gate, { force: true });
      await waitForState(() => existsSync(`${rpcLog}.settled`), "terminal task session settlement");
      await rm(`${rpcLog}.settled`, { force: true });
      expect((await originalRun).state).toBe("completed");

      const completedSnapshot = (await oldRuntime.client.listWorkers())
        .find(snapshot => snapshot.taskId === taskId);
      if (completedSnapshot?.process === null || completedSnapshot?.process === undefined) {
        throw new Error("completed runtime worker process identity is missing");
      }
      expect(completedSnapshot.stage).toBe("omp-ready");
      expect(completedSnapshot.dispatches).toMatchObject([
        { dispatchId: taskId, state: "completed" },
      ]);
      store.markCompleted(taskId, "fixture initial output", {
        runtimeId: oldRuntime.handle.runtimeId,
        runId,
        dispatchId: taskId,
      });
      store.setChatMode(bot.uid, target, "queue");
      const followup: TaskRecord = {
        id: followupId,
        botUid: bot.uid,
        ...target,
        messageId: `message-${followupId}`,
        senderId: "owner-1",
        text: "continue the same session",
        sessionId: completedSnapshot.sessionId,
        cwd,
        state: "queued",
        resultText: null,
        errorText: null,
        messageSeq: 0,
        historyEligible: true,
        relaySuppressed: false,
      };
      expect(store.acceptTask({
        botUid: bot.uid,
        target,
        messageId: followup.messageId,
        senderId: followup.senderId,
        text: followup.text,
        supported: true,
        kind: "task",
      }, followup)).toBe(true);

      if (identityMismatch) {
        store.markWorkerStopped(taskId);
        store.recordWorker({
          id: taskId,
          botUid: bot.uid,
          sessionId: completedSnapshot.sessionId,
          sessionFile: completedSnapshot.sessionFile,
          ...completedSnapshot.process,
          identity: `${completedSnapshot.process.identity}-unconfirmed`,
          moveTargetCwd: null,
          runtimeId: oldRuntime.handle.runtimeId,
          state: "running",
        });
      }
      store.close();
      store = undefined;
      await closeCoreHarness(harness, { remove: false });
      harness = undefined;

      harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
      const service = harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet };
      const oldDomain = service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId);
      if (!oldDomain) throw new Error("terminal recovery runtime domain was not rediscovered");
      observer = await openChannelStore(stateDir);
      const taskReceipt = observer.getTaskSettlementReceipt(bot.uid, taskId);
      expect(taskReceipt).not.toBeNull();
      expect(observer.getTask(taskId)?.state).toBe("completed");

      if (identityMismatch) {
        expect(observer.listTaskSettlementReceipts(bot.uid).some(receipt => receipt.taskId === taskId)).toBe(true);
        expect(observer.getWorkerLedgerForTask(taskId)?.identity).toBe(`${completedSnapshot.process.identity}-unconfirmed`);
        expect(observer.getTask(followupId)?.state).toBe("queued");
        const liveWorker = (await oldDomain.client.listWorkers())
          .find(snapshot => snapshot.taskId === taskId);
        expect(liveWorker?.stage).toBe("omp-ready");
        expect((await queryProcess(completedSnapshot.process.pid))?.identity)
          .toBe(completedSnapshot.process.identity);
        let claimError: unknown;
        try {
          await service.agentRuntimeFleet.claimSession({
            taskId: "terminal-recovery-competitor",
            runId: "terminal-recovery-competitor-run",
            sessionId: completedSnapshot.sessionId,
            sessionFile: completedSnapshot.sessionFile,
          });
        } catch (error) {
          claimError = error;
        }
        expect(claimError).toBeInstanceOf(AgentRuntimeSessionBusyError);
        const entries = (await readFile(rpcLog, "utf8")).trim().split("\n")
          .map(line => JSON.parse(line) as { kind: string });
        expect(entries.filter(entry => entry.kind === "session_settled")).toHaveLength(1);
      } else {
        await waitForState(() => existsSync(gate), "same-session task after terminal worker recovery");
        await rm(gate, { force: true });
        await waitForState(() => existsSync(`${rpcLog}.settled`), "same-session follow-up settlement");
        await rm(`${rpcLog}.settled`, { force: true });
        await waitForState(
          () => observer!.getTask(followupId)?.state === "completed",
          "same-session follow-up task completion",
          15_000,
        );
        expect(observer.getTask(followupId)).toMatchObject({
          state: "completed",
          sessionId: completedSnapshot.sessionId,
          cwd,
        });
        expect(observer.getWorkerLedgerForTask(taskId)?.state).toBe("stopped");
        expect(observer.listTaskSettlementReceipts(bot.uid).some(receipt => receipt.taskId === taskId)).toBe(false);
        await waitForState(
          async () => (await oldDomain.client.listWorkers())
            .find(snapshot => snapshot.taskId === followupId)?.stage === "exited-confirmed",
          "same-session follow-up worker exit",
        );
        const recoveredWorkers = await oldDomain.client.listWorkers();
        expect(recoveredWorkers.find(snapshot => snapshot.taskId === taskId)?.stage).toBe("exited-confirmed");
        expect(recoveredWorkers.find(snapshot => snapshot.taskId === followupId)).toMatchObject({
          stage: "exited-confirmed",
          sessionId: completedSnapshot.sessionId,
          sessionFile: completedSnapshot.sessionFile,
        });
        await assertProcessIdentityGone(workerTarget!);
        const entries = (await readFile(rpcLog, "utf8")).trim().split("\n")
          .map(line => JSON.parse(line) as { kind: string });
        expect(entries.filter(entry => entry.kind === "session_settled")).toHaveLength(2);
      }
    } finally {
      observer?.close();
      store?.close();
      if (harness) await closeCoreHarness(harness, { remove: false });
      if (oldRuntime) {
        await oldRuntime.handle.shutdown().catch(() => {});
        await assertProcessIdentityGone({
          pid: oldRuntime.handle.pid,
          identity: oldRuntime.handle.processIdentity,
          label: "terminal recovery fixture runtime",
        });
      }
      if (workerTarget) await assertProcessIdentityGone(workerTarget);
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
}

test("graceful shutdown closes a completed runtime worker before releasing its same-session queue", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-terminal-shutdown-")));
  const stateDir = join(root, "state");
  const gate = join(root, "turn.gate");
  const rpcLog = join(root, "runtime.jsonl");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const bot = { uid: "bot-terminal-shutdown", name: "Fixture Bot" };
  const target = { channelId: "terminal-shutdown-chat", channelType: 1 as const };
  const runtimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", "session-settled-output",
      "--fixture-marker", gate,
      "--fixture-log", rpcLog,
      "--fixture-session-by-cwd", "yes",
    ],
    startupTimeoutMs: 5_000,
  };
  let harness: CoreHarness | undefined;
  let observer: ChannelStore | undefined;
  let runtimeHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  let workerTarget: ProcessCleanupTarget | undefined;
  let releaseClose: (() => void) | undefined;
  let shutdownPromise: Promise<void> | undefined;

  try {
    harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
    const service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      store: ChannelStore;
      runtimes: Map<string, {
        lease?: {
          readonly snapshot: AgentRuntimeWorkerSnapshot;
          close(recoverOnFailure?: boolean): Promise<boolean>;
          detach(): Promise<void>;
        };
      }>;
      stopping: boolean;
    };
    runtimeHandle = service.agentRuntimeFleet.current.handle;
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "terminal-shutdown-original",
      text: "complete before shutdown",
    }));
    observer = await openChannelStore(stateDir);
    await waitForState(() => {
      const task = observer!.getLatestTask(bot.uid, target);
      const binding = observer!.getBinding(bot.uid, target);
      return task?.state === "running"
        && service.runtimes.get(task.id)?.lease !== undefined
        && binding !== null
        && binding !== undefined
        && binding.sessionFile !== null;
    }, "original task startup with a verified session binding and runtime worker lease");
    const originalTask = observer.getLatestTask(bot.uid, target);
    if (originalTask === null) throw new Error("original task was not durably accepted");

    const runtimeTask = service.runtimes.get(originalTask.id);
    const lease = runtimeTask?.lease;
    if (lease === undefined || !("snapshot" in lease)) {
      throw new Error("original task did not retain its runtime worker lease");
    }
    const originalBinding = observer.getBinding(bot.uid, target);
    if (!originalBinding || originalBinding.sessionFile === null) {
      throw new Error("original task did not persist its verified session binding");
    }
    expect(originalBinding.sessionId).toBe(lease.snapshot.sessionId);
    expect(originalBinding.sessionFile).toBe(lease.snapshot.sessionFile);
    const process = lease.snapshot.process;
    if (process === null) throw new Error("original task process identity is missing");
    workerTarget = {
      pid: process.pid,
      pgid: process.pgid,
      identity: process.identity,
      label: "graceful terminal worker",
    };

    const closeGate = Promise.withResolvers<void>();
    releaseClose = () => closeGate.resolve();
    const closeEntered = Promise.withResolvers<void>();
    const closeFinished = Promise.withResolvers<boolean>();
    const detachEntered = Promise.withResolvers<void>();
    const originalClose = lease.close.bind(lease);
    const originalDetach = lease.detach.bind(lease);
    lease.close = async (recoverOnFailure = false) => {
      closeEntered.resolve();
      await closeGate.promise;
      const stopped = await originalClose(recoverOnFailure);
      closeFinished.resolve(stopped);
      return stopped;
    };
    lease.detach = async () => {
      detachEntered.resolve();
      await originalDetach();
    };
    const markCompleted = service.store.markCompleted.bind(service.store);
    service.store.markCompleted = (...args) => {
      markCompleted(...args);
      if (args[0] === originalTask!.id && shutdownPromise === undefined) {
        shutdownPromise = harness!.service.stop();
      }
    };

    observer.setChatMode(bot.uid, target, "queue");
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "terminal-shutdown-followup",
      text: "continue after restart",
    }));
    const queuedTask = observer.getLatestTask(bot.uid, target);
    if (queuedTask === null) throw new Error("same-session follow-up was not durably accepted");
    expect(queuedTask.state).toBe("queued");
    const bindingAtQueue = observer.getBinding(bot.uid, target);
    if (!bindingAtQueue || bindingAtQueue.sessionFile === null) {
      throw new Error("same-session queue lost its verified binding");
    }
    expect(bindingAtQueue.sessionId).toBe(originalBinding.sessionId);
    expect(bindingAtQueue.sessionFile).toBe(originalBinding.sessionFile);
    expect(queuedTask.sessionId).toBe(bindingAtQueue.sessionId);

    await waitForState(() => existsSync(gate), "original task completion gate");
    await rm(gate, { force: true });
    await waitForState(() => existsSync(`${rpcLog}.settled`), "original task session settlement");
    await rm(`${rpcLog}.settled`, { force: true });
    const shutdownAction = await Promise.race([
      closeEntered.promise.then(() => "close" as const),
      detachEntered.promise.then(() => "detach" as const),
    ]);
    expect(shutdownAction).toBe("close");
    expect(observer.getTask(originalTask.id)?.state).toBe("completed");
    expect(service.stopping).toBe(true);
    if (shutdownPromise === undefined) throw new Error("shutdown did not start after durable completion");

    releaseClose();
    expect(await closeFinished.promise).toBe(true);
    await shutdownPromise;
    const bindingAfterClose = observer.getBinding(bot.uid, target);
    if (!bindingAfterClose || bindingAfterClose.sessionFile === null) {
      throw new Error("graceful close lost the settled session binding");
    }
    expect(bindingAfterClose.sessionId).toBe(originalBinding.sessionId);
    expect(bindingAfterClose.sessionFile).toBe(originalBinding.sessionFile);
    expect(observer.getWorkerLedgerForTask(originalTask.id)?.state).toBe("stopped");
    expect(observer.listTaskSettlementReceipts(bot.uid).some(receipt => receipt.taskId === originalTask!.id))
      .toBe(false);
    await assertProcessIdentityGone(workerTarget);
    observer.close();
    observer = undefined;
    await closeCoreHarness(harness, { remove: false });
    harness = undefined;

    harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
    const restartedService = harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet };
    runtimeHandle = restartedService.agentRuntimeFleet.current.handle;
    observer = await openChannelStore(stateDir);
    await waitForState(() => existsSync(gate), "queued task after graceful restart");
    await rm(gate, { force: true });
    await waitForState(() => existsSync(`${rpcLog}.settled`), "queued task settlement after restart");
    await rm(`${rpcLog}.settled`, { force: true });
    await waitForState(
      () => observer!.getTask(queuedTask.id)?.state === "completed",
      "same-session queued task completion after restart",
    );
    expect(observer.getTask(queuedTask.id)).toMatchObject({
      state: "completed",
      sessionId: originalBinding.sessionId,
    });
    await waitForState(
      async () => (await restartedService.agentRuntimeFleet.current.client.listWorkers())
        .find(snapshot => snapshot.taskId === queuedTask.id)?.stage === "exited-confirmed",
      "same-session queued worker exit",
    );
    const workers = await restartedService.agentRuntimeFleet.current.client.listWorkers();
    expect(workers.find(snapshot => snapshot.taskId === queuedTask.id)).toMatchObject({
      stage: "exited-confirmed",
      sessionId: originalBinding.sessionId,
      sessionFile: originalBinding.sessionFile,
    });
    const entries = (await readFile(rpcLog, "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as { kind: string });
    expect(entries.filter(entry => entry.kind === "session_settled")).toHaveLength(2);
  } finally {
    releaseClose?.();
    if (shutdownPromise) await shutdownPromise.catch(() => {});
    observer?.close();
    if (harness) await closeCoreHarness(harness, { remove: false }).catch(() => {});
    if (runtimeHandle) {
      await runtimeHandle.shutdown().catch(() => {});
      await assertProcessIdentityGone({
        pid: runtimeHandle.pid,
        identity: runtimeHandle.processIdentity,
        label: "graceful shutdown fixture runtime",
      });
    }
    if (workerTarget) await assertProcessIdentityGone(workerTarget);
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

test("terminal runtime close keeps the session claim when worker exit is unconfirmed", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-terminal-unknown-exit-")));
  const stateDir = join(root, "state");
  const gate = join(root, "turn.gate");
  const rpcLog = join(root, "runtime.jsonl");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const bot = { uid: "bot-terminal-unknown-exit", name: "Fixture Bot" };
  const target = { channelId: "terminal-unknown-exit-chat", channelType: 1 as const };
  const runtimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", "session-settled-output",
      "--fixture-marker", gate,
      "--fixture-log", rpcLog,
      "--fixture-session-by-cwd", "yes",
    ],
    startupTimeoutMs: 5_000,
  };
  let harness: CoreHarness | undefined;
  let observer: ChannelStore | undefined;
  let runtimeHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  let workerTarget: ProcessCleanupTarget | undefined;
  let releaseDisconnect: (() => void) | undefined;
  let shutdownPromise: Promise<void> | undefined;

  try {
    harness = await createCoreHarness({ root, bot, agentRuntime: runtimeOptions });
    const service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      store: ChannelStore;
      runtimes: Map<string, {
        lease?: {
          readonly snapshot: AgentRuntimeWorkerSnapshot;
          close(recoverOnFailure?: boolean): Promise<boolean>;
          detach(): Promise<void>;
        };
      }>;
      stopping: boolean;
    };
    const fleet = service.agentRuntimeFleet;
    runtimeHandle = fleet.current.handle;
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "terminal-unknown-exit",
      text: "complete before unconfirmed close",
    }));
    observer = await openChannelStore(stateDir);
    await waitForState(() => {
      const task = observer!.getLatestTask(bot.uid, target);
      return task?.state === "running" && service.runtimes.get(task.id)?.lease !== undefined;
    }, "task startup with its runtime worker lease");
    const originalTask = observer.getLatestTask(bot.uid, target);
    if (originalTask === null) throw new Error("terminal task was not durably accepted");
    const lease = service.runtimes.get(originalTask.id)?.lease;
    if (lease === undefined || !("snapshot" in lease)) {
      throw new Error("terminal task did not retain its runtime worker lease");
    }
    const process = lease.snapshot.process;
    if (process === null) throw new Error("terminal worker process identity is missing");
    workerTarget = {
      pid: process.pid,
      pgid: process.pgid,
      identity: process.identity,
      label: "unconfirmed terminal worker",
    };

    const disconnectGate = Promise.withResolvers<void>();
    const disconnectEntered = Promise.withResolvers<void>();
    const originalDisconnect = fleet.disconnect.bind(fleet);
    fleet.disconnect = async () => {
      disconnectEntered.resolve();
      await disconnectGate.promise;
      await originalDisconnect();
    };
    releaseDisconnect = () => disconnectGate.resolve();
    const closeEntered = Promise.withResolvers<void>();
    const closeFinished = Promise.withResolvers<boolean>();
    const detachEntered = Promise.withResolvers<void>();
    const originalDetach = lease.detach.bind(lease);
    lease.close = async () => {
      closeEntered.resolve();
      closeFinished.resolve(false);
      return false;
    };
    lease.detach = async () => {
      detachEntered.resolve();
      await originalDetach();
    };
    const markCompleted = service.store.markCompleted.bind(service.store);
    service.store.markCompleted = (...args) => {
      markCompleted(...args);
      if (args[0] === originalTask.id && shutdownPromise === undefined) {
        shutdownPromise = harness!.service.stop();
      }
    };

    await waitForState(() => existsSync(gate), "terminal task completion gate");
    await rm(gate, { force: true });
    await waitForState(() => existsSync(`${rpcLog}.settled`), "terminal task session settlement");
    await rm(`${rpcLog}.settled`, { force: true });
    const shutdownAction = await Promise.race([
      closeEntered.promise.then(() => "close" as const),
      detachEntered.promise.then(() => "detach" as const),
    ]);
    expect(shutdownAction).toBe("close");
    expect(await closeFinished.promise).toBe(false);
    await disconnectEntered.promise;
    expect(observer.getTask(originalTask.id)?.state).toBe("completed");
    expect(observer.getWorkerLedgerForTask(originalTask.id)?.state).toBe("running");
    expect(observer.getTaskSettlementReceipt(bot.uid, originalTask.id)).not.toBeNull();
    expect((await queryProcess(process.pid))?.identity).toBe(process.identity);
    let claimError: unknown;
    try {
      await fleet.claimSession({
        taskId: "terminal-unknown-exit-competitor",
        runId: "terminal-unknown-exit-competitor-run",
        sessionId: originalTask.sessionId,
        sessionFile: lease.snapshot.sessionFile,
      });
    } catch (error) {
      claimError = error;
    }
    expect(claimError).toBeInstanceOf(AgentRuntimeSessionBusyError);
    const entries = (await readFile(rpcLog, "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as { kind: string });
    expect(entries.filter(entry => entry.kind === "session_settled")).toHaveLength(1);
    if (shutdownPromise === undefined) throw new Error("shutdown did not start after durable completion");

    releaseDisconnect();
    await shutdownPromise;
  } finally {
    releaseDisconnect?.();
    if (shutdownPromise) await shutdownPromise.catch(() => {});
    observer?.close();
    if (harness) await closeCoreHarness(harness, { remove: false }).catch(() => {});
    if (runtimeHandle) {
      await runtimeHandle.shutdown().catch(() => {});
      await assertProcessIdentityGone({
        pid: runtimeHandle.pid,
        identity: runtimeHandle.processIdentity,
        label: "unknown-exit fixture runtime",
      });
    }
    if (workerTarget) await assertProcessIdentityGone(workerTarget);
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

test("releases terminal untracked legacy histories without replaying host calls", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-runtime-rollout-legacy-untracked-")));
  const stateDir = join(root, "state");
  const cwd = join(root, "legacy-workspace");
  const sessionFile = join(cwd, "legacy-session.jsonl");
  const currentGate = join(root, "current-turn.gate");
  const currentLog = join(root, "current-runtime.jsonl");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const bot = { uid: "bot-runtime-rollout-legacy-untracked", name: "Fixture Bot" };
  const target = { channelId: "dm-owner", channelType: 1 as const };
  const sessionId = randomUUID();
  const completedTaskIds = Array.from({ length: 14 }, (_, index) => `legacy-untracked-completed-${index}`);
  const failedWithoutDispatchTaskId = "legacy-untracked-failed-no-dispatch";
  const cancelledTaskIds = Array.from({ length: 2 }, (_, index) => `legacy-untracked-cancelled-${index}`);
  const failedDispatchTaskIds = Array.from({ length: 2 }, (_, index) => `legacy-untracked-failed-${index}`);
  const taskIds = [
    ...completedTaskIds,
    failedWithoutDispatchTaskId,
    ...cancelledTaskIds,
    ...failedDispatchTaskIds,
  ];
  const failedDispatchIds = [...cancelledTaskIds, ...failedDispatchTaskIds];
  const runtimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", "host-tool",
      "--host-tool-name", "fixture_echo",
      "--fixture-session-by-cwd", "yes",
    ],
    startupTimeoutMs: 5_000,
  };
  const currentRuntimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", "session-settled",
      "--fixture-marker", currentGate,
      "--fixture-log", currentLog,
      "--fixture-session-by-cwd", "yes",
    ],
    startupTimeoutMs: 5_000,
  };
  let store: ChannelStore | undefined;
  let oldRuntime: EnsureAgentRuntimeResult | undefined;
  let currentHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  let harness: CoreHarness | undefined;
  let hostCallsExecuted = 0;
  let abortedHostCalls = 0;
  let activeHostCalls = 0;
  const runtimeProcesses: ProcessCleanupTarget[] = [];
  const workerProcesses: ProcessCleanupTarget[] = [];
  const rememberRuntimeProcess = async (
    handle: EnsureAgentRuntimeResult["handle"],
    label: string,
    requireLive = false,
  ): Promise<void> => {
    if (runtimeProcesses.some(target => target.identity === handle.processIdentity)) return;
    const observed = await queryProcess(handle.pid).catch(() => undefined);
    runtimeProcesses.push({
      pid: handle.pid,
      identity: handle.processIdentity,
      label,
      ...(observed?.identity === handle.processIdentity ? { pgid: observed.pgid } : {}),
    });
    if (requireLive && observed?.identity !== handle.processIdentity) {
      throw new Error(`${label} process identity was not live after startup`);
    }
  };
  const rememberWorkerProcess = (snapshot: AgentRuntimeWorkerSnapshot, label: string): void => {
    const processInfo = snapshot.process;
    if (processInfo == null || workerProcesses.some(target => target.identity === processInfo.identity)) return;
    workerProcesses.push({
      pid: processInfo.pid,
      pgid: processInfo.pgid,
      identity: processInfo.identity,
      label,
    });
  };

  try {
    await mkdir(cwd, { recursive: true });
    await mkdir(stateDir, { recursive: true });
    await writeFile(sessionFile, `${JSON.stringify({
      type: "session",
      version: 3,
      id: sessionId,
      timestamp: new Date().toISOString(),
      cwd,
    })}\n`);
    store = await openChannelStore(stateDir);
    store.ensureBinding({ botUid: bot.uid, ...target, sessionId, sessionFile, cwd });
    oldRuntime = await ensureAgentRuntime({
      stateDir,
      botUid: bot.uid,
      ...runtimeOptions,
    });
    await rememberRuntimeProcess(oldRuntime.handle, "legacy runtime", true);

    if (!store || !oldRuntime) throw new Error("legacy fixture setup did not complete");
    const legacyStore = store;
    const legacyClient = oldRuntime.client;
    const createTask = (taskId: string, text: string): void => {
      const task: TaskRecord = {
        id: taskId,
        botUid: bot.uid,
        ...target,
        messageId: `message-${taskId}`,
        senderId: "owner-1",
        text,
        sessionId,
        cwd,
        state: "queued",
        resultText: null,
        errorText: null,
        messageSeq: 0,
        historyEligible: true,
        relaySuppressed: false,
      };
      expect(legacyStore.acceptTask({
        botUid: bot.uid,
        target,
        messageId: task.messageId,
        senderId: task.senderId,
        text: task.text,
        supported: true,
        kind: "task",
      }, task)).toBe(true);
      expect(legacyStore.markStarted(taskId)).toBe(true);
    };
    const createWorker = async (taskId: string, tools: HostTool[]) => {
      const worker = await legacyClient.createWorker({
        taskId,
        runId: `run-${taskId}`,
        workerOptions: { cwd, sessionDir: cwd, sessionFile },
      }, tools);
      const snapshot = (await legacyClient.listWorkers()).find(candidate => candidate.taskId === taskId);
      if (snapshot?.process === null || snapshot?.process === undefined
        || snapshot.sessionId !== sessionId || snapshot.sessionFile !== sessionFile) {
        throw new Error(`legacy worker ${taskId} did not retain the original session identity`);
      }
      rememberWorkerProcess(snapshot, `legacy worker ${taskId}`);
      legacyStore.recordWorker({
        id: taskId,
        botUid: bot.uid,
        sessionId: snapshot.sessionId,
        sessionFile: snapshot.sessionFile,
        ...snapshot.process,
        moveTargetCwd: null,
        runtimeId: snapshot.runtimeId,
        state: "running",
      });
      return worker;
    };
    const assertWorkerStopped = async (taskId: string): Promise<void> => {
      const stopped = (await legacyClient.listWorkers()).find(candidate => candidate.taskId === taskId);
      expect(stopped?.stage).toBe("exited-confirmed");
      legacyStore.markWorkerStopped(taskId);
    };

    const legacyTool: HostTool = {
      name: "fixture_echo",
      description: "Execute one real legacy runtime host call.",
      parameters: {
        type: "object",
        properties: { message: { type: "string" } },
        required: ["message"],
        additionalProperties: false,
      },
      execute: async () => {
        hostCallsExecuted += 1;
        return `untracked legacy host-call result ${hostCallsExecuted}`;
      },
    };
    for (const [index, taskId] of completedTaskIds.entries()) {
      const text = `complete ${taskId}`;
      createTask(taskId, text);
      const worker = await createWorker(taskId, [legacyTool]);
      legacyStore.markTaskPromptStarted(taskId, sessionId);
      await worker.dispatch({
        dispatchId: taskId,
        kind: "prompt",
        text,
        context: { tools: [legacyTool] },
      });
      if (index >= 2) legacyStore.markTaskPromptAccepted(taskId);
      expect((await worker.watchRun(taskId, 0, () => {})).state).toBe("completed");
      expect(hostCallsExecuted).toBe(index + 1);
      expect(await worker.stop()).toBe(true);
      await assertWorkerStopped(taskId);
      legacyStore.markCompleted(taskId, index < 2 ? null : `legacy completed result ${taskId}`);
    }

    createTask(failedWithoutDispatchTaskId, "fail before dispatch");
    const noDispatchWorker = await createWorker(failedWithoutDispatchTaskId, []);
    expect(await noDispatchWorker.stop()).toBe(true);
    await assertWorkerStopped(failedWithoutDispatchTaskId);
    legacyStore.markFailed(failedWithoutDispatchTaskId, "legacy worker exited before dispatch");

    for (const taskId of failedDispatchIds) {
      const text = `stop during host call ${taskId}`;
      createTask(taskId, text);
      const callStarted = Promise.withResolvers<void>();
      const callSettled = Promise.withResolvers<void>();
      const pendingTool: HostTool = {
        name: "fixture_echo",
        description: "Wait for the legacy worker to exit.",
        parameters: {
          type: "object",
          properties: { message: { type: "string" } },
          required: ["message"],
          additionalProperties: false,
        },
        execute: async (_args, signal) => {
          activeHostCalls += 1;
          callStarted.resolve();
          const result = Promise.withResolvers<string>();
          const abort = (): void => {
            abortedHostCalls += 1;
            result.reject(new Error("legacy host call aborted"));
          };
          try {
            if (signal.aborted) abort();
            else signal.addEventListener("abort", abort, { once: true });
            return await result.promise;
          } finally {
            activeHostCalls -= 1;
            callSettled.resolve();
          }
        },
      };
      const worker = await createWorker(taskId, [pendingTool]);
      legacyStore.markTaskPromptStarted(taskId, sessionId);
      await worker.dispatch({
        dispatchId: taskId,
        kind: "prompt",
        text,
        context: { tools: [pendingTool] },
      });
      legacyStore.markTaskPromptAccepted(taskId);
      const run = worker.watchRun(taskId, 0, () => {});
      await callStarted.promise;
      expect(await worker.stop()).toBe(true);
      await assertWorkerStopped(taskId);
      expect((await run).state).toBe("failed");
      await waitForState(() => activeHostCalls === 0, "legacy host callback settled after worker exit");
      await callSettled.promise;
      if (cancelledTaskIds.includes(taskId)) {
        legacyStore.markCancelled(taskId, `legacy cancelled dispatch ${taskId}`);
      } else {
        legacyStore.markFailed(taskId, `legacy failed dispatch ${taskId}`);
      }
    }

    expect(hostCallsExecuted).toBe(completedTaskIds.length);
    expect(abortedHostCalls).toBe(failedDispatchIds.length);
    expect(activeHostCalls).toBe(0);
    for (const taskId of taskIds) {
      const evidence = legacyStore.getTaskSettlementEvidence(taskId);
      expect(evidence.hostCallTrackingStartedAt).toBeNull();
      expect(evidence.hostCalls).toHaveLength(0);
      expect(legacyStore.getTaskSettlementReceipt(bot.uid, taskId)).toBeNull();
    }

    const nativeLedger = JSON.parse(await readFile(
      agentRuntimeDomainPaths(stateDir, bot.uid).ledgerPath,
      "utf8",
    )) as {
      taskId: string;
      dispatchMap: Record<string, { state: string; events: unknown[] }>;
    }[];
    expect(nativeLedger).toHaveLength(taskIds.length);
    for (const worker of nativeLedger) {
      const expectedDispatchState = completedTaskIds.includes(worker.taskId)
        ? "completed"
        : failedDispatchIds.includes(worker.taskId)
          ? "failed"
          : undefined;
      if (expectedDispatchState === undefined) {
        expect(worker.dispatchMap).toEqual({});
      } else {
        expect(worker.dispatchMap[worker.taskId]?.state).toBe(expectedDispatchState);
        expect(worker.dispatchMap[worker.taskId]?.events).toEqual([]);
      }
      expect(Object.keys(worker).some(key => key.toLowerCase().includes("hostcall"))).toBe(false);
    }
    expect(hostCallsExecuted).toBe(completedTaskIds.length);
    expect(abortedHostCalls).toBe(failedDispatchIds.length);

    await oldRuntime.client.disconnect();
    store.close();
    store = undefined;
    harness = await createCoreHarness({ root, bot, agentRuntime: currentRuntimeOptions });
    const service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
    };
    const currentRuntime = service.agentRuntimeFleet.current;
    currentHandle = currentRuntime.handle;
    await rememberRuntimeProcess(currentHandle, "current runtime", true);
    store = await openChannelStore(stateDir);
    for (const [index, taskId] of completedTaskIds.entries()) {
      expect(store.getTask(taskId)).toMatchObject({
        state: "completed",
        resultText: index < 2 ? null : `legacy completed result ${taskId}`,
      });
    }
    expect(store.getTask(failedWithoutDispatchTaskId)).toMatchObject({
      state: "failed",
      errorText: "legacy worker exited before dispatch",
    });
    for (const taskId of cancelledTaskIds) {
      expect(store.getTask(taskId)).toMatchObject({
        state: "cancelled",
        errorText: `legacy cancelled dispatch ${taskId}`,
      });
    }
    for (const taskId of failedDispatchTaskIds) {
      expect(store.getTask(taskId)).toMatchObject({
        state: "failed",
        errorText: `legacy failed dispatch ${taskId}`,
      });
    }
    for (const taskId of taskIds) {
      expect(store.getTaskSettlementEvidence(taskId).hostCallTrackingStartedAt).toBeNull();
      expect(store.getTaskSettlementReceipt(bot.uid, taskId)).toBeNull();
      expect(service.agentRuntimeFleet.unsettledRunsForTask(taskId)).toHaveLength(0);
    }
    expect(service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId)).toBeUndefined();
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "legacy-session-followup",
      text: "continue the original session",
    }));
    const followup = store.getLatestTask(bot.uid, target);
    if (!followup) throw new Error("legacy-session follow-up was not durably accepted");
    await waitForState(() => existsSync(currentGate), "follow-up worker opened the original session");
    const active = (await currentRuntime.client.listWorkers()).find(worker => worker.taskId === followup.id);
    expect(active).toMatchObject({
      runtimeId: currentHandle.runtimeId,
      sessionId,
      sessionFile,
      stage: "active",
    });
    if (!active?.process) throw new Error("follow-up worker process identity is missing");
    rememberWorkerProcess(active, "original-session follow-up worker");
    await rm(currentGate, { force: true });
    await waitForState(() => existsSync(`${currentLog}.settled`), "follow-up session_settled gate");
    await rm(`${currentLog}.settled`, { force: true });
    await service.scheduler.waitForTaskSettlement(followup.id);
    const resumed = (await currentRuntime.client.listWorkers()).find(worker => worker.taskId === followup.id);
    expect(resumed).toMatchObject({
      runtimeId: currentHandle.runtimeId,
      sessionId,
      sessionFile,
      stage: "exited-confirmed",
    });
    expect(store.getTask(followup.id)?.state).toBe("completed");
    expect(hostCallsExecuted).toBe(completedTaskIds.length);
    expect(abortedHostCalls).toBe(failedDispatchIds.length);
    expect(activeHostCalls).toBe(0);

  } finally {
    await rm(currentGate, { force: true }).catch(() => {});
    await rm(`${currentLog}.settled`, { force: true }).catch(() => {});
    if (harness) {
      const service = harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet };
      const fleet = service.agentRuntimeFleet;
      for (const runtime of fleet.all()) {
        await rememberRuntimeProcess(runtime.handle, `runtime ${runtime.handle.runtimeId}`).catch(() => {});
        const snapshots = await runtime.client.listWorkers().catch(() => []);
        for (const snapshot of snapshots) rememberWorkerProcess(snapshot, `worker ${snapshot.taskId}`);
      }
    }
    if (oldRuntime) {
      await rememberRuntimeProcess(oldRuntime.handle, "legacy runtime").catch(() => {});
      const snapshots = await oldRuntime.client.listWorkers().catch(() => []);
      for (const snapshot of snapshots) rememberWorkerProcess(snapshot, `legacy worker ${snapshot.taskId}`);
    }
    if (currentHandle) await rememberRuntimeProcess(currentHandle, "current runtime").catch(() => {});
    store?.close();
    if (harness) await closeCoreHarness(harness, { remove: false }).catch(() => {});
    await currentHandle?.shutdown().catch(() => {});
    if (oldRuntime) {
      await oldRuntime.client.disconnect().catch(() => {});
      await oldRuntime.handle.shutdown().catch(() => {});
    }
    try {
      for (const target of [...runtimeProcesses, ...workerProcesses]) {
        await assertProcessIdentityGone(target);
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }
}, 60_000);


test("steer-mode input reaches an active run in its retired runtime domain", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-runtime-rollout-steer-")));
  const stateDir = join(root, "state");
  const cwd = join(root, "legacy-workspace");
  const audit = join(root, "legacy-runtime.jsonl");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const bot = { uid: "bot-runtime-rollout-steer", name: "Fixture Bot" };
  const target = { channelId: "rollout-steer-old-chat", channelType: 1 as const };
  const taskId = "rollout-steer-old-task";
  const runId = "rollout-steer-old-run";
  const steeringText = "steer the active legacy run";
  const legacyRuntimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [
      fixture,
      "--fixture-scenario", "steer-session-settled",
      "--fixture-session-by-cwd", "yes",
      "--fixture-log", audit,
    ],
    startupTimeoutMs: 5_000,
  };
  const currentRuntimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [fixture, "--fixture-scenario", "normal", "--fixture-session-by-cwd", "yes"],
    startupTimeoutMs: 5_000,
  };
  let oldRuntime: EnsureAgentRuntimeResult | undefined;
  let currentHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;

  try {
    await mkdir(cwd, { recursive: true });
    oldRuntime = await ensureAgentRuntime({
      stateDir,
      botUid: bot.uid,
      ...legacyRuntimeOptions,
    });
    store = await openChannelStore(stateDir);
    const turnContext = createDirectTurnContext(store, stateDir, bot.uid, target);
    const oldWorker = await oldRuntime.client.createWorker({
      taskId,
      runId,
      workerOptions: { cwd, sessionDir: cwd, contextScope: turnContext.workerScope },
    });
    const oldSnapshot = (await oldRuntime.client.listWorkers()).find(worker => worker.taskId === taskId);
    if (!oldSnapshot?.process) throw new Error("legacy steer worker did not start");
    await writeFile(oldSnapshot.sessionFile, `${JSON.stringify({
      type: "session",
      version: 3,
      id: oldSnapshot.sessionId,
      timestamp: new Date().toISOString(),
      cwd,
    })}\n`);

    store.ensureBinding({
      botUid: bot.uid,
      ...target,
      sessionId: oldSnapshot.sessionId,
      sessionFile: oldSnapshot.sessionFile,
      cwd,
    });
    const task = {
      id: taskId,
      botUid: bot.uid,
      ...target,
      messageId: "rollout-steer-old-original",
      senderId: "owner-1",
      text: "original active legacy run",
      sessionId: oldSnapshot.sessionId,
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
    if (!store.markStarted(taskId)) throw new Error("legacy steer task was not marked started");
    store.markTaskPromptStarted(taskId, oldSnapshot.sessionId);
    store.markTaskPromptAccepted(taskId);
    store.recordWorker({
      id: taskId,
      botUid: bot.uid,
      sessionId: oldSnapshot.sessionId,
      sessionFile: oldSnapshot.sessionFile,
      ...oldSnapshot.process,
      moveTargetCwd: null,
      runtimeId: oldRuntime.handle.runtimeId,
      state: "running",
    });
    await prepareDirectTurnContext(turnContext, oldSnapshot.sessionId);
    await oldWorker.dispatch({ dispatchId: taskId, kind: "prompt", text: "original active legacy run" });
    store.close();
    store = undefined;

    harness = await createCoreHarness({
      root,
      bot,
      allowedGroupIds: [target.channelId],
      agentRuntime: currentRuntimeOptions,
    });
    const service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      runtimes: Map<string, { promptInFlight: boolean; lease?: { snapshot: AgentRuntimeWorkerSnapshot } }>;
      scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
    };
    currentHandle = service.agentRuntimeFleet.current.handle;
    const oldDomain = service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId);
    if (oldDomain === undefined) throw new Error("legacy active run was not connected through its Fleet domain");
    await waitForState(
      () => service.runtimes.get(taskId)?.promptInFlight === true
        && service.runtimes.get(taskId)?.lease?.snapshot.runId === runId,
      "service attachment and active prompt in the legacy domain",
    );

    store = await openChannelStore(stateDir);
    store.setChatMode(bot.uid, target, "steer");
    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "rollout-steer-old-followup",
      text: steeringText,
      mentionedUserIds: [bot.uid],
    }));
    await waitForState(async () => {
      try {
        return (await readFile(audit, "utf8")).split("\n").filter(Boolean).some(line => {
          const row = JSON.parse(line) as { kind?: string; message?: string };
          return row.kind === "steer" && row.message === steeringText;
        });
      } catch {
        return false;
      }
    }, "steer delivery to the attached legacy worker");
    expect(store.getLatestTask(bot.uid, target)?.id).toBe(taskId);
    expect((await service.agentRuntimeFleet.current.client.listWorkers())
      .some(worker => worker.taskId === taskId)).toBe(false);
    expect((await oldDomain.client.listWorkers()).find(worker => worker.runId === runId)?.runtimeId)
      .toBe(oldDomain.handle.runtimeId);

    await service.scheduler.waitForTaskSettlement(taskId);
    expect(store.getTask(taskId)?.state).toBe("completed");
    expect(store.getTask(taskId)?.resultText).toContain("fixture steered turn");
    await waitForState(
      () => service.agentRuntimeFleet.byRuntimeId(oldRuntime!.handle.runtimeId) === undefined,
      "legacy runtime drain after the steered run settles",
      15_000,
    );
  } finally {
    store?.close();
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (currentHandle) await currentHandle.shutdown().catch(() => {});
    if (oldRuntime) await oldRuntime.handle.shutdown().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
test("an empty legacy runtime drains after the new channel starts", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-runtime-empty-legacy-")));
  const bot = { uid: "bot-runtime-empty-legacy", name: "Fixture Bot" };
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  let oldRuntime: EnsureAgentRuntimeResult | undefined;
  let harness: CoreHarness | undefined;
  let currentHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  try {
    oldRuntime = await ensureAgentRuntime({
      stateDir: join(root, "state"),
      botUid: bot.uid,
      ompCommand: process.execPath,
      ompExtraArgs: [fixture, "--fixture-scenario", "normal"],
      startupTimeoutMs: 5_000,
    });
    await oldRuntime.client.disconnect();
    harness = await createCoreHarness({
      root,
      bot,
      agentRuntime: {
        ompCommand: process.execPath,
        ompExtraArgs: [fixture, "--fixture-scenario", "normal"],
        startupTimeoutMs: 5_000,
      },
    });
    const service = harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet };
    currentHandle = service.agentRuntimeFleet.current.handle;
    await waitForState(
      () => service.agentRuntimeFleet.byRuntimeId(oldRuntime!.handle.runtimeId) === undefined,
      "empty legacy runtime to drain",
    );
    await assertProcessIdentityGone({
      pid: oldRuntime.handle.pid,
      identity: oldRuntime.handle.processIdentity,
      label: "empty legacy runtime",
    });
  } finally {
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (currentHandle) await currentHandle.shutdown();
    if (oldRuntime) await oldRuntime.handle.shutdown();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

test("an in-flight legacy ask survives channel restart and gates retired-domain drain", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-runtime-rollout-ask-")));
  const stateDir = join(root, "state");
  const cwd = join(root, "legacy-ask-workspace");
  const fixture = fileURLToPath(new URL("./fixtures/omp-rpc-worker.ts", import.meta.url));
  const bot = { uid: "bot-runtime-rollout-ask", name: "Fixture Bot" };
  const target = { channelId: "rollout-ask-old-chat", channelType: 1 as const };
  const taskId = "rollout-ask-old-task";
  const runId = "rollout-ask-old-run";
  const askArguments = JSON.stringify({
    questions: [{
      id: "rollout-ask-choice",
      question: "Which deployment target?",
      options: [{ label: "staging" }, { label: "production" }],
    }],
  });
  const currentRuntimeOptions = {
    ompCommand: process.execPath,
    ompExtraArgs: [fixture, "--fixture-scenario", "normal", "--fixture-session-by-cwd", "yes"],
    startupTimeoutMs: 5_000,
  };
  let oldRuntime: EnsureAgentRuntimeResult | undefined;
  let currentHandle: EnsureAgentRuntimeResult["handle"] | undefined;
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  let oldPid: number | undefined;
  let askController: AbortController | undefined;

  try {
    await mkdir(cwd, { recursive: true });
    store = await openChannelStore(stateDir);
    const turnContext = createDirectTurnContext(store, stateDir, bot.uid, target);
    oldRuntime = await ensureAgentRuntime({
      stateDir,
      botUid: bot.uid,
      ompCommand: process.execPath,
      ompExtraArgs: [
        fixture,
        "--fixture-scenario", "host-tool",
        "--host-tool-name", "ask",
        "--host-tool-args", askArguments,
        "--fixture-session-by-cwd", "yes",
      ],
      startupTimeoutMs: 5_000,
    });
    await oldRuntime.client.createWorker({
      taskId,
      runId,
      workerOptions: { cwd, sessionDir: cwd, contextScope: turnContext.workerScope },
    });
    const createdSnapshot = (await oldRuntime.client.listWorkers()).find(worker => worker.taskId === taskId);
    if (createdSnapshot === undefined) throw new Error("legacy ask worker was not recorded");
    await oldRuntime.client.disconnect();

    harness = await createCoreHarness({ root, bot, agentRuntime: currentRuntimeOptions });
    harness.transport.cardSupported = true;
    const service = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      hostToolHost(): {
        askQuestions(
          task: TaskRecord,
          chatTarget: typeof target,
          args: Record<string, unknown>,
          signal: AbortSignal,
          toolCallId?: string,
        ): Promise<string>;
      };
    };
    const oldDomain = service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId);
    if (oldDomain === undefined) throw new Error("legacy ask runtime was not discovered");
    const controller = new AbortController();
    askController = controller;
    let askTask: TaskRecord | undefined;
    const askBridge = service.hostToolHost();
    const askTool: HostTool = {
      name: "ask",
      description: "Ask the chat a question.",
      parameters: {
        type: "object",
        properties: { questions: { type: "array" } },
        required: ["questions"],
        additionalProperties: false,
      },
      execute: async (args: Record<string, unknown>, _signal: AbortSignal, toolCallId?: string): Promise<string> => {
        if (askTask === undefined) throw new Error("ask task was not initialized");
        if (toolCallId === undefined) throw new Error("legacy ask native tool call identity was missing");
        return await askBridge.askQuestions(askTask, target, args, controller.signal, toolCallId);
      },
      onRuntimeCallStarted: async call => {
        if (store === undefined || call.taskId !== taskId || call.runtimeId !== oldRuntime?.handle.runtimeId) {
          throw new Error("legacy ask started outside its owning runtime domain");
        }
        return store.beginTaskHostToolCall(taskId, {
          runtimeCallId: call.runtimeCallId,
          runtimeId: call.runtimeId,
          runId: call.runId,
          dispatchId: call.dispatchId,
          toolCallId: call.toolCallId ?? null,
          toolName: call.toolName,
        }) === "execute" ? "execute" : "skip";
      },
      onRuntimeCallSettled: async call => {
        if (store === undefined || call.taskId !== taskId || call.runtimeId !== oldRuntime?.handle.runtimeId
          || !store.settleTaskHostToolCall(taskId, {
            runtimeCallId: call.runtimeCallId,
            runtimeId: call.runtimeId,
            runId: call.runId,
            dispatchId: call.dispatchId,
            toolCallId: call.toolCallId ?? null,
            toolName: call.toolName,
            state: call.state,
            resultHash: call.resultHash,
          })) {
          throw new Error("legacy ask result did not settle its owning runtime call");
        }
      },
    };
    const oldWorker = await oldDomain.client.attachWorker({
      taskId,
      runId,
      sessionId: createdSnapshot.sessionId,
    }, [askTool]);
    const task: TaskRecord = {
      id: taskId,
      botUid: bot.uid,
      ...target,
      messageId: "rollout-ask-old-original",
      senderId: "owner-1",
      text: "ask before channel restart",
      sessionId: createdSnapshot.sessionId,
      cwd,
      state: "queued",
      resultText: null,
      errorText: null,
      messageSeq: 0,
      historyEligible: true,
      relaySuppressed: false,
    };
    store.ensureBinding({
      botUid: bot.uid,
      ...target,
      sessionId: createdSnapshot.sessionId,
      sessionFile: createdSnapshot.sessionFile,
      cwd,
    });
    expect(store.acceptTask({
      botUid: bot.uid,
      target,
      messageId: task.messageId,
      senderId: task.senderId,
      text: task.text,
      supported: true,
      kind: "task",
    }, task)).toBe(true);
    expect(store.markStarted(taskId)).toBe(true);
    store.markTaskPromptStarted(taskId, createdSnapshot.sessionId);
    store.markTaskPromptAccepted(taskId);
    await prepareDirectTurnContext(turnContext, createdSnapshot.sessionId);
    store.markTaskHostCallTrackingStarted(taskId);
    askTask = store.getTask(taskId) ?? undefined;
    if (askTask === undefined) throw new Error("legacy ask task was not persisted");

    const dispatchPromise = oldWorker.dispatch({
      dispatchId: taskId,
      kind: "prompt",
      text: task.text,
      context: { tools: [askTool] },
    });
    void dispatchPromise.catch(() => {});
    await waitForState(async () =>
      (await oldDomain.client.listWorkers()).find(worker => worker.taskId === taskId)?.process !== null,
    "legacy ask worker process to start");
    const oldSnapshot = (await oldDomain.client.listWorkers()).find(worker => worker.taskId === taskId);
    if (!oldSnapshot?.process) throw new Error("legacy ask worker did not start");
    oldPid = oldSnapshot.process.pid;
    await writeFile(oldSnapshot.sessionFile, `${JSON.stringify({
      type: "session",
      version: 3,
      id: oldSnapshot.sessionId,
      timestamp: new Date().toISOString(),
      cwd,
    })}\n`);
    store.recordWorker({
      id: taskId,
      botUid: bot.uid,
      sessionId: oldSnapshot.sessionId,
      sessionFile: oldSnapshot.sessionFile,
      ...oldSnapshot.process,
      moveTargetCwd: null,
      runtimeId: oldRuntime.handle.runtimeId,
      state: "running",
    });
    await waitForState(
      () => store!.listTaskQuestions(taskId).some(question => question.settledAt === null),
      "legacy host ask to become pending",
    );
    const pendingBeforeRestart = store.listTaskQuestions(taskId);
    expect(pendingBeforeRestart).toHaveLength(1);
    const questionId = pendingBeforeRestart[0]!.id;
    expect(pendingBeforeRestart[0]!.cardMessageId).not.toBeNull();
    expect(oldSnapshot.runtimeId).toBe(oldRuntime.handle.runtimeId);
    expect(oldSnapshot.runId).toBe(runId);
    expect(oldSnapshot.stage).toBe("active");
    expect(service.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId)).toBeDefined();

    store.close();
    store = undefined;
    await closeCoreHarness(harness, { remove: false });
    harness = undefined;

    harness = await createCoreHarness({ root, bot, agentRuntime: currentRuntimeOptions });
    const resumedService = harness.service as unknown as {
      agentRuntimeFleet: AgentRuntimeFleet;
      runtimes: Map<string, { lease?: { snapshot: AgentRuntimeWorkerSnapshot } }>;
      scheduler: { waitForTaskSettlement(taskId: string): Promise<void> };
    };
    currentHandle = resumedService.agentRuntimeFleet.current.handle;
    expect(resumedService.agentRuntimeFleet.current.handle.runtimeId).not.toBe(oldRuntime.handle.runtimeId);
    const resumedOldDomain = resumedService.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId);
    if (resumedOldDomain === undefined) throw new Error("legacy ask runtime did not survive channel restart");
    await waitForState(
      () => resumedService.runtimes.get(taskId)?.lease?.snapshot.runId === runId,
      "reattachment to the same legacy ask run after restart",
    );
    store = await openChannelStore(stateDir);
    await waitForState(
      () => store!.listTaskQuestions(taskId).some(question =>
        question.id === questionId && question.settledAt === null),
      "the original pending ask to be restored after restart",
    );
    expect(harness.transport.sentCards).toHaveLength(0);
    expect(store.listTaskQuestions(taskId)).toHaveLength(1);
    const activeAfterRestart = (await resumedOldDomain.client.listWorkers()).find(worker => worker.runId === runId);
    expect(activeAfterRestart?.runtimeId).toBe(oldRuntime.handle.runtimeId);
    expect(activeAfterRestart?.process?.pid).toBe(oldPid);
    expect(activeAfterRestart?.stage).toBe("active");
    expect((await resumedService.agentRuntimeFleet.current.client.listWorkers())
      .some(worker => worker.taskId === taskId)).toBe(false);
    expect(resumedService.agentRuntimeFleet.byRuntimeId(oldRuntime.handle.runtimeId)).toBeDefined();

    await submitAndWaitForIngressHandoff(harness, inbound({
      ...target,
      messageId: "rollout-ask-answer",
      text: "2",
    }));
    await resumedService.scheduler.waitForTaskSettlement(taskId);
    expect(store.getTask(taskId)?.state).toBe("completed");
    expect(store.getTask(taskId)?.resultText).toContain("fixture tool returned:");
    expect(store.listTaskQuestions(taskId).find(question => question.id === questionId)?.settledAt)
      .not.toBeNull();
    await waitForState(
      () => resumedService.agentRuntimeFleet.byRuntimeId(oldRuntime!.handle.runtimeId) === undefined,
      "legacy runtime drain after the ask and tool result settle",
      15_000,
    );
  } finally {
    askController?.abort();
    store?.close();
    if (harness) await closeCoreHarness(harness, { remove: false });
    if (currentHandle) await currentHandle.shutdown().catch(() => {});
    if (oldRuntime) await oldRuntime.handle.shutdown().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
