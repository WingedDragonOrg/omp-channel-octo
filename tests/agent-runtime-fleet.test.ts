import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { describe, expect, test } from "bun:test";
import {
  AgentRuntimeDispatchRejectedError,
  agentRuntimeDomainPaths,
  ensureAgentRuntime,
  type EnsureAgentRuntimeResult,
} from "../src/runtime/agent-runtime.ts";
import {
  AGENT_RUNTIME_SESSION_BUSY_CODE,
  AGENT_RUNTIME_SUPERSEDED_CODE,
  ensureAgentRuntimeFleet,
  type AgentRuntimeFleet,
  type AgentRuntimeSettledTaskReceipt,
} from "../src/runtime/agent-runtime-fleet.ts";
import { AgentRuntimeFleetStore, AgentRuntimeSessionBusyError } from "../src/runtime/agent-runtime-fleet-store.ts";
import { queryProcess } from "../src/omp/process.ts";
import type { AgentRuntimeWorkerSnapshot } from "../src/runtime/agent-runtime-protocol.ts";
import { getAgentRuntimeBuildIdentity } from "../src/runtime/aot-runtime.ts";
import { openChannelStore, type ChannelStore } from "../src/store";
import {
  closeCoreHarness,
  createCoreHarness,
  inbound,
  type CoreHarness,
} from "./fixtures/core-fakes";

const fixturePath = resolve(import.meta.dir, "fixtures/omp-rpc-worker.ts");
const timezoneFixturePath = resolve(import.meta.dir, "fixtures/agent-runtime-timezone.ts");
const botUid = "agent-runtime-fleet-test-bot";

function workerOptions(cwd: string, sessionFile?: string) {
  return {
    cwd,
    sessionDir: cwd,
    ...(sessionFile === undefined ? {} : { sessionFile }),
  };
}

function emptySettlementEvidence() {
  return {
    outputs: [],
    hostCallTrackingStartedAt: 1,
    hostCalls: [],
  };
}

async function settledReceiptForTask(
  fleet: AgentRuntimeFleet,
  taskId: string,
  terminalState: AgentRuntimeSettledTaskReceipt["terminalState"],
): Promise<AgentRuntimeSettledTaskReceipt> {
  const snapshots: AgentRuntimeWorkerSnapshot[] = [];
  for (const runtime of fleet.all()) {
    snapshots.push(...(await runtime.client.listWorkers()).filter(snapshot => snapshot.taskId === taskId));
  }
  const runs = snapshots.map(snapshot => {
    if (snapshot.stage !== "exited-confirmed" && snapshot.stage !== "not-spawned") {
      throw new Error(`Test receipt cannot settle live worker ${snapshot.runId}`);
    }
    const dispatches = snapshot.dispatches.map(dispatch => {
      if (!["completed", "failed", "unknown"].includes(dispatch.state)) {
        throw new Error(`Test receipt cannot settle active dispatch ${dispatch.dispatchId}`);
      }
      return {
        dispatchId: dispatch.dispatchId,
        state: dispatch.state as "completed" | "failed" | "unknown",
      };
    });
    return {
      runtimeId: snapshot.runtimeId,
      runId: snapshot.runId,
      stage: snapshot.stage,
      process: snapshot.process === null ? null : {
        pid: snapshot.process.pid,
        pgid: snapshot.process.pgid,
        identity: snapshot.process.identity,
      },
      dispatches,
    };
  });
  const witness = runs.flatMap(run => run.dispatches.map(dispatch => ({ run, dispatch })))
    .find(({ dispatch }) => dispatch.state === "completed"
      || (terminalState !== "completed" && dispatch.state === "failed"));
  return {
    taskId,
    terminalState,
    resultHash: "a".repeat(64),
    settledBy: witness
      ? { runtimeId: witness.run.runtimeId, runId: witness.run.runId, dispatchId: witness.dispatch.dispatchId }
      : null,
    ...emptySettlementEvidence(),
    runs,
  };
}


function launchOptions(stateDir: string, fixtureLog: string) {
  return {
    stateDir,
    botUid,
    ompCommand: process.execPath,
    ompExtraArgs: [fixturePath, "--mode", "interactive", "--fixture-scenario", "normal", "--fixture-session-by-cwd", "yes", "--fixture-log", fixtureLog],
    startupTimeoutMs: 5_000,
    cancelTimeoutMs: 500,
  };
}

async function processIsAlive(pid: number): Promise<boolean> {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ESRCH") return false;
    if ((error as NodeJS.ErrnoException).code === "EPERM") return true;
    throw error;
  }
}

async function queryProcessInTimeZone(
  pid: number,
  timeZone: string,
): Promise<{ identity: string; pgid: number }> {
  const child = Bun.spawn([
    process.execPath,
    timezoneFixturePath,
    "query-process",
    String(pid),
  ], {
    env: { ...process.env, TZ: timeZone },
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  const [output, diagnostic, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (exitCode !== 0) throw new Error(`Process identity probe failed: ${diagnostic}`);
  return JSON.parse(output) as { identity: string; pgid: number };
}

// Real detached runtime processes must be observed through the OS; fake timers cannot verify shutdown ordering.
async function waitForExit(pid: number): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (!await processIsAlive(pid)) return;
    await Bun.sleep(10);
  }
  throw new Error(`runtime ${pid} did not exit`);
}
async function expectRuntimeErrorCode(operation: Promise<unknown>, code: string): Promise<void> {
  const error = await operation.then(() => undefined, reason => reason);
  expect(error).toMatchObject({ code });
}
test("source runtime identity is content-derived rather than a protocol version", () => {
  const buildIdentity = getAgentRuntimeBuildIdentity();
  expect(buildIdentity).toMatch(/^source:[0-9a-f]{64}$/u);
  expect(getAgentRuntimeBuildIdentity()).toBe(buildIdentity);
});

test("publishes a new runtime without dropping an in-flight old-domain session claim", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-create-switch-test-")));
  const storePath = join(tempDir, "fleet.sqlite");
  const oldBuild = "source:old-create-domain";
  const newBuild = "source:new-create-domain";
  const oldRuntimeId = "runtime-old-create-domain";
  const newRuntimeId = "runtime-new-create-domain";
  const taskId = "old-create-task";
  const runId = "old-create-run";
  const sessionId = "old-create-session";
  const sessionFile = join(tempDir, "old-create-session.jsonl");
  let store = new AgentRuntimeFleetStore(storePath);
  try {
    for (const [buildIdentity, runtimeId] of [[oldBuild, oldRuntimeId], [newBuild, newRuntimeId]] as const) {
      store.registerDomain({
        buildIdentity,
        runtimeDir: tempDir,
        manifestPath: join(tempDir, `${buildIdentity}.json`),
        ledgerPath: join(tempDir, `${buildIdentity}.workers.json`),
        legacy: false,
      });
      store.updateDomainRuntime(buildIdentity, runtimeId, 18, 20_001, `identity-${runtimeId}`);
    }
    store.setDomainStatus(oldBuild, "current");
    store.claimSession({ runtimeId: oldRuntimeId, taskId, runId, sessionId, sessionFile }, oldBuild);
    store.beginWorkerCreate({ runtimeId: oldRuntimeId, taskId, runId, sessionId, sessionFile }, oldBuild);

    const switching = store.beginVersionSwitch(newBuild);
    expect(switching.previousCurrent).toBe(oldBuild);
    expect(() => store.beginWorkerCreate({
      runtimeId: oldRuntimeId,
      taskId: "late-old-create-task",
      runId: "late-old-create-run",
      sessionId: "late-old-create-session",
      sessionFile: join(tempDir, "late-old-create-session.jsonl"),
    }, oldBuild)).toThrow("Agent runtime domain is not the current creation target");
    store.publishVersionSwitch(newBuild);
    expect(store.currentBuildIdentity()).toBe(newBuild);
    expect(store.hasCreateIntents(taskId, oldBuild)).toBe(true);

    store.close();
    store = new AgentRuntimeFleetStore(storePath);
    expect(store.currentBuildIdentity()).toBe(newBuild);
    expect(store.hasCreateIntents(taskId, oldBuild)).toBe(true);
    expect(() => store.claimSession({
      runtimeId: newRuntimeId,
      taskId: "same-session-new-domain",
      runId: "same-session-new-run",
      sessionId,
      sessionFile,
    }, newBuild)).toThrow(AgentRuntimeSessionBusyError);
    expect(() => store.claimSession({
      runtimeId: newRuntimeId,
      taskId: "independent-session-new-domain",
      runId: "independent-session-new-run",
      sessionId: "independent-create-session",
      sessionFile: join(tempDir, "independent-create-session.jsonl"),
    }, newBuild)).not.toThrow();
  } finally {
    store.close();
    await rm(tempDir, { recursive: true, force: true });
  }
});

test("settles an offline create intent only when the durable terminal snapshot matches its exact session", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-offline-create-test-")));
  const store = new AgentRuntimeFleetStore(join(tempDir, "fleet.sqlite"));
  const oldBuild = "source:offline-create-domain";
  const newBuild = "source:offline-create-target";
  const oldRuntimeId = "runtime-offline-create-domain";
  const newRuntimeId = "runtime-offline-create-target";
  const taskId = "offline-create-task";
  const runId = "offline-create-run";
  const sessionId = "offline-create-session";
  const sessionFile = join(tempDir, "offline-create-session.jsonl");
  try {
    for (const [buildIdentity, runtimeId] of [[oldBuild, oldRuntimeId], [newBuild, newRuntimeId]] as const) {
      store.registerDomain({
        buildIdentity,
        runtimeDir: tempDir,
        manifestPath: join(tempDir, `${buildIdentity}.json`),
        ledgerPath: join(tempDir, `${buildIdentity}.workers.json`),
        legacy: false,
      });
      store.updateDomainRuntime(buildIdentity, runtimeId, 18, 20_002, `identity-${runtimeId}`);
    }
    store.setDomainStatus(oldBuild, "current");
    store.claimSession({ runtimeId: oldRuntimeId, taskId, runId, sessionId, sessionFile }, oldBuild);
    store.beginWorkerCreate({ runtimeId: oldRuntimeId, taskId, runId, sessionId, sessionFile }, oldBuild);
    store.beginVersionSwitch(newBuild);
    store.publishVersionSwitch(newBuild);

    const terminal = {
      botUid,
      taskId,
      runId,
      runtimeId: oldRuntimeId,
      sessionId,
      sessionFile,
      process: null,
      stage: "not-spawned" as const,
      activeDispatchId: null,
      dispatches: [],
      startupCwd: tempDir,
    };
    expect(store.reconcileOfflineCreateIntent(oldBuild, {
      ...terminal,
      sessionFile: join(tempDir, "different-session.jsonl"),
    })).toBe(false);
    expect(store.hasCreateIntents(taskId, oldBuild)).toBe(true);
    expect(() => store.claimSession({
      runtimeId: newRuntimeId,
      taskId: "mismatch-must-stay-busy",
      runId: "mismatch-must-stay-busy",
      sessionId,
      sessionFile,
    }, newBuild)).toThrow(AgentRuntimeSessionBusyError);

    expect(store.reconcileOfflineCreateIntent(oldBuild, terminal)).toBe(true);
    expect(store.hasCreateIntents(taskId, oldBuild)).toBe(false);
    expect(store.unsettledRunsForTask(taskId)).toHaveLength(0);
    expect(() => store.claimSession({
      runtimeId: newRuntimeId,
      taskId: "after-confirmed-not-spawned",
      runId: "after-confirmed-not-spawned",
      sessionId,
      sessionFile,
    }, newBuild)).not.toThrow();
  } finally {
    store.close();
    await rm(tempDir, { recursive: true, force: true });
  }
});

test("extends a settled receipt when later terminal runtime history is discovered", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-receipt-expansion-test-")));
  const buildIdentity = "source:receipt-expansion-test";
  const sessionFile = join(tempDir, "expanded-session.jsonl");
  const store = new AgentRuntimeFleetStore(join(tempDir, "fleet.sqlite"));
  store.registerDomain({
    buildIdentity,
    runtimeDir: tempDir,
    manifestPath: join(tempDir, "runtime.json"),
    ledgerPath: join(tempDir, "workers.json"),
    legacy: false,
  });
  const snapshot = (
    runId: string,
    stage: AgentRuntimeWorkerSnapshot["stage"],
    dispatches: AgentRuntimeWorkerSnapshot["dispatches"] = [],
  ): AgentRuntimeWorkerSnapshot => ({
    botUid,
    taskId: "receipt-expansion-task",
    runId,
    runtimeId: "runtime-receipt-expansion",
    sessionId: "receipt-expansion-session",
    sessionFile,
    process: null,
    stage,
    activeDispatchId: null,
    dispatches,
  });
  const evidence = (
    worker: AgentRuntimeWorkerSnapshot,
  ): AgentRuntimeSettledTaskReceipt["runs"][number] => ({
    runtimeId: worker.runtimeId,
    runId: worker.runId,
    stage: worker.stage as "exited-confirmed" | "not-spawned",
    process: worker.process,
    dispatches: worker.dispatches.map(dispatch => ({
      dispatchId: dispatch.dispatchId,
      state: dispatch.state as "completed" | "failed" | "unknown",
    })),
  });
  const receiptFor = (runs: AgentRuntimeSettledTaskReceipt["runs"]): AgentRuntimeSettledTaskReceipt => ({
    taskId: "receipt-expansion-task",
    terminalState: "completed",
    resultHash: "c".repeat(64),
    settledBy: {
      runtimeId: "runtime-receipt-expansion",
      runId: "original-run",
      dispatchId: "original-dispatch",
    },
    ...emptySettlementEvidence(),
    runs,
  });
  try {
    const original = snapshot("original-run", "exited-confirmed", [{
      dispatchId: "original-dispatch",
      kind: "prompt",
      state: "completed",
      nextSeq: 1,
    }]);
    store.importWorkerSnapshot(buildIdentity, original);
    const initialReceipt = receiptFor([evidence(original)]);
    store.reconcileSettledTaskHistory([initialReceipt], [{ buildIdentity, snapshot: original }]);
    expect(store.hasSettledTaskReceipt(initialReceipt)).toBe(true);

    const notSpawned = snapshot("later-not-spawned-run", "not-spawned");
    const unknownDispatchRun = snapshot("later-unknown-dispatch-run", "exited-confirmed", [{
      dispatchId: "legacy-duplicate-dispatch",
      kind: "prompt",
      state: "unknown",
      nextSeq: 0,
    }]);
    store.importWorkerSnapshot(buildIdentity, notSpawned);
    store.importWorkerSnapshot(buildIdentity, unknownDispatchRun);
    const expandedReceipt = receiptFor([
      evidence(original),
      evidence(notSpawned),
      evidence(unknownDispatchRun),
    ]);
    store.reconcileSettledTaskHistory([expandedReceipt], [
      { buildIdentity, snapshot: original },
      { buildIdentity, snapshot: notSpawned },
      { buildIdentity, snapshot: unknownDispatchRun },
    ]);
    expect(store.hasSettledTaskReceipt(expandedReceipt)).toBe(true);
    expect(store.hasSettledTaskReceipt(initialReceipt)).toBe(false);
  } finally {
    store.close();
    await rm(tempDir, { recursive: true, force: true });
  }
});
test("settles historical runs across a persisted runtime alias without crossing domains", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-alias-settlement-test-")));
  const store = new AgentRuntimeFleetStore(join(tempDir, "fleet.sqlite"));
  const buildIdentity = "source:runtime-alias-settlement";
  const oldRuntimeId = "runtime-before-restart";
  const currentRuntimeId = "runtime-after-restart";
  const sessionFile = join(tempDir, "shared-session.jsonl");
  try {
    store.registerDomain({
      buildIdentity,
      runtimeDir: tempDir,
      manifestPath: join(tempDir, "runtime.json"),
      ledgerPath: join(tempDir, "workers.json"),
      legacy: false,
    });
    store.updateDomainRuntime(buildIdentity, oldRuntimeId, 18, 10_001, "runtime-process-before");
    store.recoverRuntimeStart(buildIdentity, currentRuntimeId, 18, 10_002, "runtime-process-after");
    store.setDomainStatus(buildIdentity, "current");

    const snapshot = (runId: string, pid: number, identity: string, dispatchId: string): AgentRuntimeWorkerSnapshot => ({
      botUid,
      taskId: "alias-settlement-task",
      runId,
      runtimeId: currentRuntimeId,
      sessionId: "alias-settlement-session",
      sessionFile,
      process: { pid, pgid: pid, identity, cwd: tempDir },
      stage: "exited-confirmed",
      activeDispatchId: null,
      dispatches: [{ dispatchId, kind: "prompt", state: "completed", nextSeq: 1 }],
    });
    const evidenceFor = (
      worker: AgentRuntimeWorkerSnapshot,
      runtimeId: string,
    ): AgentRuntimeSettledTaskReceipt["runs"][number] => ({
      runtimeId,
      runId: worker.runId,
      stage: "exited-confirmed",
      process: worker.process === null ? null : {
        pid: worker.process.pid,
        pgid: worker.process.pgid,
        identity: worker.process.identity,
      },
      dispatches: worker.dispatches.map(dispatch => ({
        dispatchId: dispatch.dispatchId,
        state: dispatch.state as "completed" | "failed" | "unknown",
      })),
    });
    const receiptFor = (
      taskId: string,
      runs: AgentRuntimeSettledTaskReceipt["runs"],
      settledBy: AgentRuntimeSettledTaskReceipt["settledBy"],
    ): AgentRuntimeSettledTaskReceipt => ({
      taskId,
      terminalState: "completed",
      resultHash: "b".repeat(64),
      settledBy,
      ...emptySettlementEvidence(),
      runs,
    });

    const first = snapshot("historical-run-one", 20_001, "worker-process-one", "dispatch-one");
    const second = snapshot("historical-run-two", 20_002, "worker-process-two", "dispatch-two");
    store.importWorkerSnapshot(buildIdentity, first);
    store.importWorkerSnapshot(buildIdentity, second);
    const receipt = receiptFor(
      "alias-settlement-task",
      [evidenceFor(first, oldRuntimeId), evidenceFor(second, oldRuntimeId)],
      { runtimeId: oldRuntimeId, runId: first.runId, dispatchId: "dispatch-one" },
    );
    expect(store.findDomainByRuntimeId(oldRuntimeId)?.buildIdentity).toBe(buildIdentity);
    expect(store.findDomainByRuntimeId(currentRuntimeId)?.buildIdentity).toBe(buildIdentity);
    store.reconcileSettledTaskHistory([receipt], [
      { buildIdentity, snapshot: first },
      { buildIdentity, snapshot: second },
    ]);
    expect(store.hasSettledTaskReceipt(receipt)).toBe(true);

    const otherBuildIdentity = "source:other-runtime-alias-domain";
    const otherRuntimeId = "runtime-other-domain";
    store.registerDomain({
      buildIdentity: otherBuildIdentity,
      runtimeDir: tempDir,
      manifestPath: join(tempDir, "other-runtime.json"),
      ledgerPath: join(tempDir, "other-workers.json"),
      legacy: false,
    });
    store.updateDomainRuntime(otherBuildIdentity, otherRuntimeId, 18, 10_003, "other-runtime-process");
    const crossDomainSnapshot: AgentRuntimeWorkerSnapshot = {
      ...snapshot("cross-domain-run", 20_003, "worker-process-cross-domain", "dispatch-cross-domain"),
      taskId: "cross-domain-alias-task",
      sessionId: "cross-domain-alias-session",
      sessionFile: join(tempDir, "cross-domain-session.jsonl"),
    };
    store.importWorkerSnapshot(buildIdentity, crossDomainSnapshot);
    const crossDomainReceipt = receiptFor(
      "cross-domain-alias-task",
      [evidenceFor(crossDomainSnapshot, otherRuntimeId)],
      { runtimeId: otherRuntimeId, runId: crossDomainSnapshot.runId, dispatchId: "dispatch-cross-domain" },
    );
    expect(() => store.reconcileSettledTaskHistory([crossDomainReceipt], [
      { buildIdentity, snapshot: crossDomainSnapshot },
    ])).toThrow("Agent runtime task receipt does not match worker history");
  } finally {
    store.close();
    await rm(tempDir, { recursive: true, force: true });
  }
});

test("completed task receipts require a completed RPC dispatch", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-completed-receipt-test-")));
  const buildIdentity = "source:completed-receipt-test";
  const taskId = "task-completed-with-failed-dispatch";
  const sessionFile = join(tempDir, "shared-session.jsonl");
  const store = new AgentRuntimeFleetStore(join(tempDir, "fleet.sqlite"));
  const failedSnapshot: AgentRuntimeWorkerSnapshot = {
    botUid,
    taskId,
    runId: "failed-run",
    runtimeId: "runtime-completed-receipt-test",
    sessionId: "shared-session",
    sessionFile,
    process: null,
    stage: "exited-confirmed",
    activeDispatchId: null,
    dispatches: [{
      dispatchId: taskId,
      kind: "prompt",
      state: "failed",
      nextSeq: 1,
    }],
  };
  const receipt = (terminalState: AgentRuntimeSettledTaskReceipt["terminalState"]): AgentRuntimeSettledTaskReceipt => ({
    taskId,
    terminalState,
    resultHash: "c".repeat(64),
    settledBy: {
      runtimeId: failedSnapshot.runtimeId,
      runId: failedSnapshot.runId,
      dispatchId: taskId,
    },
    ...emptySettlementEvidence(),
    runs: [{
      runtimeId: failedSnapshot.runtimeId,
      runId: failedSnapshot.runId,
      stage: "exited-confirmed",
      process: null,
      dispatches: [{ dispatchId: taskId, state: "failed" }],
    }],
  });
  try {
    store.registerDomain({
      buildIdentity,
      runtimeDir: tempDir,
      manifestPath: join(tempDir, "runtime.json"),
      ledgerPath: join(tempDir, "workers.json"),
      legacy: false,
    });
    store.importWorkerSnapshot(buildIdentity, failedSnapshot);

    const completedReceipt = receipt("completed");
    expect(() => store.reconcileSettledTaskHistory(
      [completedReceipt],
      [{ buildIdentity, snapshot: failedSnapshot }],
    )).toThrow("Agent runtime task settlement evidence is incomplete");
    expect(store.hasSettledTaskReceipt(completedReceipt)).toBe(false);
    expect(() => store.importWorkerSnapshot(buildIdentity, {
      ...failedSnapshot,
      taskId: "next-task",
      runId: "next-run",
      stage: "active",
      dispatches: [],
    })).toThrow(AgentRuntimeSessionBusyError);

    const failedReceipt = receipt("failed");
    store.reconcileSettledTaskHistory([failedReceipt], [{ buildIdentity, snapshot: failedSnapshot }]);
    expect(store.hasSettledTaskReceipt(failedReceipt)).toBe(true);
    expect(() => store.importWorkerSnapshot(buildIdentity, {
      ...failedSnapshot,
      taskId: "next-task",
      runId: "next-run",
      stage: "active",
      dispatches: [],
    })).not.toThrow();
  } finally {
    store.close();
    await rm(tempDir, { recursive: true, force: true });
  }
});

test("explicit dispatch refusal settles failure and releases the shared session", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-rejected-dispatch-test-")));
  const stateDir = join(tempDir, "state");
  const fixtureLog = join(tempDir, "omp-fixture.jsonl");
  const taskId = "task-explicit-dispatch-refusal";
  const runId = "run-explicit-dispatch-refusal";
  const sessionId = "shared-refusal-session";
  const sessionFile = join(tempDir, "shared-session.jsonl");
  let fleet: AgentRuntimeFleet | undefined;
  try {
    fleet = await ensureAgentRuntimeFleet(launchOptions(stateDir, fixtureLog));
    await fleet.claimSession({ taskId, runId, sessionId, sessionFile });
    const worker = await fleet.current.client.createWorker({
      taskId,
      runId,
      workerOptions: workerOptions(tempDir, sessionFile),
    });

    const refusal = await worker.dispatch({
      dispatchId: "",
      kind: "prompt",
      text: "must not be dispatched",
    }).catch(error => error);
    expect(refusal).toBeInstanceOf(AgentRuntimeDispatchRejectedError);
    expect((await fleet.current.client.listWorkers())
      .find(snapshot => snapshot.taskId === taskId)?.dispatches).toEqual([]);
    expect(await readFile(fixtureLog, "utf8").catch(() => ""))
      .not.toContain("must not be dispatched");

    expect(await worker.stop()).toBe(true);
    const failedReceipt = await settledReceiptForTask(fleet, taskId, "failed");
    expect(failedReceipt.terminalState).toBe("failed");
    expect(failedReceipt.settledBy).toBeNull();
    expect(await fleet.releaseSession({
      runtimeId: fleet.current.handle.runtimeId,
      taskId,
      runId,
      receipt: failedReceipt,
    })).toBe(true);

    const nextTaskId = "task-after-explicit-dispatch-refusal";
    const nextRunId = "run-after-explicit-dispatch-refusal";
    await fleet.claimSession({
      taskId: nextTaskId,
      runId: nextRunId,
      sessionId,
      sessionFile,
    });
    const nextWorker = await fleet.current.client.createWorker({
      taskId: nextTaskId,
      runId: nextRunId,
      workerOptions: workerOptions(tempDir, sessionFile),
    });
    expect(nextWorker.sessionFile).toBe(sessionFile);
    expect(await nextWorker.stop()).toBe(true);
    expect(await fleet.releaseSession({
      runtimeId: fleet.current.handle.runtimeId,
      taskId: nextTaskId,
      runId: nextRunId,
      receipt: await settledReceiptForTask(fleet, nextTaskId, "cancelled"),
    })).toBe(true);
  } finally {
    if (fleet) {
      const runtimes = fleet.all();
      await fleet.disconnect().catch(() => {});
      for (const runtime of runtimes) {
        await runtime.handle.shutdown().catch(() => {});
        await waitForExit(runtime.handle.pid);
      }
    }
    await rm(tempDir, { recursive: true, force: true });
  }
}, 60_000);

test("service fails an explicit dispatch refusal and runs the same-session follow-up", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-service-refusal-test-")));
  const bot = { uid: "agent-runtime-service-refusal-test", name: "Fixture Bot" };
  const target = { channelId: "dm-runtime-service-refusal", channelType: 1 as const };
  const fixtureLog = join(root, "omp-fixture.jsonl");
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  let refusedDispatches = 0;
  try {
    harness = await createCoreHarness({
      root,
      bot,
      agentRuntime: {
        ompCommand: process.execPath,
        ompExtraArgs: [
          fixturePath,
          "--mode",
          "interactive",
          "--approval-mode",
          "always-ask",
          "--fixture-scenario",
          "normal",
          "--fixture-session-by-cwd",
          "yes",
          "--fixture-log",
          fixtureLog,
        ],
        startupTimeoutMs: 5_000,
        cancelTimeoutMs: 500,
      },
    });
    store = await openChannelStore(harness.stateDir);
    const taskStore = store;
    const fleet = (harness.service as unknown as { agentRuntimeFleet: AgentRuntimeFleet }).agentRuntimeFleet;
    const client = fleet.current.client;
    const originalCreateWorker = client.createWorker.bind(client);
    const mutableClient = client as unknown as { createWorker: typeof client.createWorker };
    let refuseNextDispatch = true;
    mutableClient.createWorker = async (...args) => {
      const worker = await originalCreateWorker(...args);
      if (refuseNextDispatch) {
        refuseNextDispatch = false;
        const mutableWorker = worker as unknown as { dispatch: typeof worker.dispatch };
        mutableWorker.dispatch = async () => {
          refusedDispatches += 1;
          throw new AgentRuntimeDispatchRejectedError(
            "fixture confirmed dispatch refusal",
            new Error("explicit fixture rejection"),
          );
        };
      }
      return worker;
    };

    // This crosses a live OMP child and SQLite, so observe its durable task state on the real clock.
    const waitForTaskState = async (messageId: string, expected: "failed" | "completed") => {
      const deadline = Date.now() + 15_000;
      while (Date.now() < deadline) {
        const task = taskStore.getTaskByMessageId(bot.uid, target, messageId);
        if (task?.state === expected) return task;
        await Bun.sleep(10);
      }
      throw new Error(`task ${messageId} did not reach ${expected}`);
    };
    const firstMessageId = "explicit-dispatch-refusal-first";
    await harness.service.submitInbound(inbound({
      ...target,
      messageId: firstMessageId,
      text: "first turn",
    }));
    const failed = await waitForTaskState(firstMessageId, "failed");
    expect(failed.state).toBe("failed");
    expect(refusedDispatches).toBe(1);

    const followupMessageId = "explicit-dispatch-refusal-followup";
    await harness.service.submitInbound(inbound({
      ...target,
      messageId: followupMessageId,
      text: "follow-up turn",
    }));
    const followup = await waitForTaskState(followupMessageId, "completed");
    expect(followup.state).toBe("completed");
  } finally {
    if (harness) {
      await closeCoreHarness(harness, { remove: false, shutdownRuntimes: true });
    }
    store?.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

test("unconfirmed dispatch rollback stays unknown, blocks the session, and is not replayed", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-unknown-dispatch-test-")));
  const stateDir = join(tempDir, "state");
  const fixtureLog = join(tempDir, "omp-fixture.jsonl");
  const taskId = "task-unconfirmed-dispatch-rollback";
  const runId = "run-unconfirmed-dispatch-rollback";
  const sessionId = "shared-unknown-session";
  const sessionFile = join(tempDir, "shared-session.jsonl");
  const ledgerPath = agentRuntimeDomainPaths(stateDir, botUid, getAgentRuntimeBuildIdentity()).ledgerPath;
  let fleet: AgentRuntimeFleet | undefined;
  let ledgerPathBlocked = false;
  const restoreLedgerPath = async (): Promise<void> => {
    if (!ledgerPathBlocked) return;
    await rm(ledgerPath, { recursive: true, force: true });
    ledgerPathBlocked = false;
  };
  try {
    fleet = await ensureAgentRuntimeFleet(launchOptions(stateDir, fixtureLog));
    await fleet.claimSession({ taskId, runId, sessionId, sessionFile });
    const worker = await fleet.current.client.createWorker({
      taskId,
      runId,
      workerOptions: workerOptions(tempDir, sessionFile),
    });

    await rm(ledgerPath, { recursive: true, force: true });
    await mkdir(ledgerPath);
    ledgerPathBlocked = true;
    const dispatch = { dispatchId: taskId, kind: "prompt" as const, text: "must not be dispatched" };
    const rollbackError = await worker.dispatch(dispatch).catch(error => error);
    expect(rollbackError).toBeInstanceOf(Error);
    expect(rollbackError).not.toBeInstanceOf(AgentRuntimeDispatchRejectedError);
    const unknownSnapshot = (await fleet.current.client.listWorkers())
      .find(snapshot => snapshot.taskId === taskId);
    expect(unknownSnapshot).toMatchObject({
      stage: "unknown",
      activeDispatchId: null,
      dispatches: [{ dispatchId: taskId, state: "unknown" }],
    });

    await restoreLedgerPath();
    const repeatError = await worker.dispatch(dispatch).catch(error => error);
    expect(repeatError).toBeInstanceOf(Error);
    expect(repeatError).not.toBeInstanceOf(AgentRuntimeDispatchRejectedError);
    const afterRepeat = (await fleet.current.client.listWorkers())
      .find(snapshot => snapshot.taskId === taskId);
    expect(afterRepeat?.dispatches).toHaveLength(1);
    expect(afterRepeat?.dispatches[0]?.state).toBe("unknown");
    expect(await readFile(fixtureLog, "utf8").catch(() => ""))
      .not.toContain("must not be dispatched");

    if (!afterRepeat) throw new Error("Unknown dispatch worker disappeared");
    const unprovenReceipt = {
      taskId,
      terminalState: "interrupted",
      resultHash: "d".repeat(64),
      settledBy: null,
      ...emptySettlementEvidence(),
      runs: [{
        runtimeId: afterRepeat.runtimeId,
        runId: afterRepeat.runId,
        stage: afterRepeat.stage,
        process: afterRepeat.process === null ? null : {
          pid: afterRepeat.process.pid,
          pgid: afterRepeat.process.pgid,
          identity: afterRepeat.process.identity,
        },
        dispatches: afterRepeat.dispatches.map(dispatch => ({
          dispatchId: dispatch.dispatchId,
          state: dispatch.state,
        })),
      }],
    } as unknown as AgentRuntimeSettledTaskReceipt;
    expect(await fleet.releaseSession({
      runtimeId: fleet.current.handle.runtimeId,
      taskId,
      runId,
      receipt: unprovenReceipt,
    })).toBe(false);
    await expect(fleet.claimSession({
      taskId: "task-after-unknown-dispatch",
      runId: "run-after-unknown-dispatch",
      sessionId,
      sessionFile,
    })).rejects.toBeInstanceOf(AgentRuntimeSessionBusyError);
  } finally {
    await restoreLedgerPath();
    if (fleet) {
      const runtimes = fleet.all();
      await fleet.disconnect().catch(() => {});
      for (const runtime of runtimes) {
        await runtime.handle.shutdown().catch(() => {});
        await waitForExit(runtime.handle.pid);
      }
    }
    await rm(tempDir, { recursive: true, force: true });
  }
}, 60_000);

test("terminal histories share a session claim until a complete receipt settles every run", async () => {
  const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-claims-test-")));
  const buildIdentity = "source:terminal-claim-test";
  const sessionFile = join(tempDir, "shared-session.jsonl");
  const store = new AgentRuntimeFleetStore(join(tempDir, "fleet.sqlite"));
  store.registerDomain({
    buildIdentity,
    runtimeDir: tempDir,
    manifestPath: join(tempDir, "runtime.json"),
    ledgerPath: join(tempDir, "workers.json"),
    legacy: false,
  });
  const snapshot = (
    runId: string,
    stage: AgentRuntimeWorkerSnapshot["stage"],
    taskId = "shared-task",
  ): AgentRuntimeWorkerSnapshot => ({
    botUid,
    taskId,
    runId,
    runtimeId: "runtime-claim-test",
    sessionId: "shared-session",
    sessionFile,
    process: null,
    stage,
    activeDispatchId: null,
    dispatches: [],
  });
  const evidence = (
    worker: AgentRuntimeWorkerSnapshot,
  ): AgentRuntimeSettledTaskReceipt["runs"][number] => {
    if (worker.stage !== "exited-confirmed" && worker.stage !== "not-spawned") {
      throw new Error("Test receipt must describe a terminal worker");
    }
    return {
      runtimeId: worker.runtimeId,
      runId: worker.runId,
      stage: worker.stage,
      process: worker.process,
      dispatches: [],
    };
  };
  try {
    const first = snapshot("terminal-before", "exited-confirmed");
    const second = snapshot("terminal-also-unsettled", "exited-confirmed");
    store.importWorkerSnapshot(buildIdentity, first);
    store.importWorkerSnapshot(buildIdentity, second);
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      snapshot("competing-before-settle", "active"),
    )).toThrow(AgentRuntimeSessionBusyError);
    const allRuns = [
      { buildIdentity, snapshot: first },
      { buildIdentity, snapshot: second },
    ];
    const receipt: AgentRuntimeSettledTaskReceipt = {
      taskId: "shared-task",
      terminalState: "cancelled",
      resultHash: "a".repeat(64),
      settledBy: null,
      ...emptySettlementEvidence(),
      runs: [evidence(first), evidence(second)],
    };
    expect(() => store.reconcileSettledTaskHistory([{
      ...receipt,
      runs: receipt.runs.slice(0, 1),
    }], allRuns.slice(0, 1))).toThrow(/omits unsettled worker history/);
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      snapshot("competing-after-partial-receipt", "active"),
    )).toThrow(AgentRuntimeSessionBusyError);
    store.reconcileSettledTaskHistory([receipt], allRuns);
    expect(store.isDomainDrained(buildIdentity)).toBe(true);

    const partialSessionFile = join(tempDir, "partial-session.jsonl");
    const partialSnapshot = (
      runId: string,
      stage: AgentRuntimeWorkerSnapshot["stage"],
      taskId = "partial-task",
    ) => ({
      ...snapshot(runId, stage, taskId),
      sessionId: "partial-session",
      sessionFile: partialSessionFile,
    });
    store.importWorkerSnapshot(buildIdentity, partialSnapshot("partial-first", "not-spawned"));
    store.importWorkerSnapshot(buildIdentity, partialSnapshot("partial-second", "not-spawned"));
    store.sealTask("partial-task");
    const claimOnlyReceipt: AgentRuntimeSettledTaskReceipt = {
      taskId: "partial-task",
      terminalState: "cancelled",
      resultHash: "b".repeat(64),
      settledBy: null,
      ...emptySettlementEvidence(),
      runs: [],
    };
    expect(store.reconcileNotSpawnedTaskReceipt(claimOnlyReceipt, {
      runtimeId: "runtime-claim-test",
      runId: "partial-first",
    })).toBe(true);
    expect(store.hasSettledTaskReceipt(claimOnlyReceipt)).toBe(false);
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      partialSnapshot("competing-partial", "active", "competing-partial-task"),
    )).toThrow(AgentRuntimeSessionBusyError);
    expect(store.reconcileNotSpawnedTaskReceipt(claimOnlyReceipt, {
      runtimeId: "runtime-claim-test",
      runId: "partial-second",
    })).toBe(true);
    expect(store.hasSettledTaskReceipt(claimOnlyReceipt)).toBe(true);
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      partialSnapshot("after-partial-settlement", "active", "after-partial-task"),
    )).not.toThrow();

    store.importWorkerSnapshot(buildIdentity, snapshot("live-writer", "active", "live-task"));
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      snapshot("terminal-history", "exited-confirmed", "live-task"),
    )).toThrow(AgentRuntimeSessionBusyError);
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      snapshot("competing-writer", "active", "live-task"),
    )).toThrow(AgentRuntimeSessionBusyError);
    store.updateRunStage({
      buildIdentity,
      runtimeId: "runtime-claim-test",
      taskId: "live-task",
      runId: "live-writer",
      stage: "exited-confirmed",
    });
    expect(() => store.importWorkerSnapshot(
      buildIdentity,
      snapshot("competing-after-terminal-stage", "active", "live-task"),
    )).toThrow(AgentRuntimeSessionBusyError);
  } finally {
    store.close();
    await rm(tempDir, { recursive: true, force: true });
  }
});



describe("agent runtime fleet", () => {
  test("imports unresolved terminal history from a real legacy ledger without releasing its session", async () => {
    const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-legacy-history-test-")));
    const stateDir = join(tempDir, "state");
    const fixtureLog = join(tempDir, "omp-fixture.jsonl");
    const sessionFile = join(tempDir, "shared-session.jsonl");
    const legacyPaths = agentRuntimeDomainPaths(stateDir, botUid, "legacy");
    const options = launchOptions(stateDir, fixtureLog);
    let legacy: EnsureAgentRuntimeResult | undefined;
    let fleet: AgentRuntimeFleet | undefined;
    const handles = new Map<string, EnsureAgentRuntimeResult["handle"]>();

    try {
      legacy = await ensureAgentRuntime(options);
      const legacyRuntimeId = legacy.handle.runtimeId;
      handles.set(legacyRuntimeId, legacy.handle);
      for (const runId of ["run-old-unknown", "run-final-completed"]) {
        const dispatchId = `dispatch-${runId}`;
        const worker = await legacy.client.createWorker({
          taskId: "task-legacy-history",
          runId,
          workerOptions: workerOptions(tempDir, sessionFile),
        });
        await worker.dispatch({ dispatchId, kind: "prompt", text: `complete ${runId}` });
        expect((await worker.watchRun(dispatchId, 0, () => {})).state).toBe("completed");
        expect(await worker.stop()).toBe(true);
      }

      await legacy.client.disconnect();
      await legacy.handle.shutdown();
      await waitForExit(legacy.handle.pid);

      type LedgerEntry = {
        readonly runId: string;
        readonly dispatchMap: Record<string, { state: string }>;
      };
      const ledger = JSON.parse(await readFile(legacyPaths.ledgerPath, "utf8")) as LedgerEntry[];
      const unresolved = ledger.find(entry => entry.runId === "run-old-unknown");
      const finalRun = ledger.find(entry => entry.runId === "run-final-completed");
      if (!unresolved?.dispatchMap["dispatch-run-old-unknown"]) {
        throw new Error("The legacy fixture did not persist its first dispatch");
      }
      if (!finalRun?.dispatchMap["dispatch-run-final-completed"]) {
        throw new Error("The legacy fixture did not persist its final dispatch");
      }
      unresolved.dispatchMap["dispatch-run-old-unknown"].state = "unknown";
      expect(finalRun.dispatchMap["dispatch-run-final-completed"].state).toBe("completed");
      await writeFile(legacyPaths.ledgerPath, JSON.stringify(ledger));

      const recoveredFleet = await ensureAgentRuntimeFleet(options);
      fleet = recoveredFleet;
      const recoveredLegacy = recoveredFleet.byRuntimeId(legacyRuntimeId);
      expect(recoveredLegacy).toBeDefined();
      expect(recoveredLegacy!.handle.processIdentity).not.toBe(legacy.handle.processIdentity);
      await expectRuntimeErrorCode(recoveredFleet.current.client.createWorker({
        taskId: "task-competing-legacy-history",
        runId: "run-competing-legacy-history",
        workerOptions: workerOptions(tempDir, sessionFile),
      }), AGENT_RUNTIME_SESSION_BUSY_CODE);
    } finally {
      if (fleet) {
        const runtimes = fleet.all();
        await fleet.disconnect().catch(() => {});
        for (const runtime of runtimes) handles.set(runtime.handle.runtimeId, runtime.handle);
      }
      if (legacy) {
        await legacy.client.disconnect().catch(() => {});
        await legacy.handle.shutdown().catch(() => {});
      }
      for (const handle of handles.values()) {
        await handle.shutdown().catch(() => {});
        await waitForExit(handle.pid).catch(() => {});
      }
      await rm(tempDir, { recursive: true, force: true });
    }
  }, 60_000);
  test("keeps claim-only sessions busy when the runtime cannot be connected", async () => {
    const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-unreachable-claim-test-")));
    const stateDir = join(tempDir, "state");
    const runtimePaths = agentRuntimeDomainPaths(stateDir, botUid, getAgentRuntimeBuildIdentity());
    let fleet: AgentRuntimeFleet | undefined;
    let runtimeHandle: EnsureAgentRuntimeResult["handle"] | undefined;
    let store: AgentRuntimeFleetStore | undefined;
    let originalManifest: string | undefined;
    try {
      fleet = await ensureAgentRuntimeFleet(launchOptions(stateDir, join(tempDir, "fixture.jsonl")));
      runtimeHandle = fleet.current.handle;
      originalManifest = await readFile(runtimePaths.manifestPath, "utf8");
      await fleet.claimSession({
        taskId: "task-unreachable-claim",
        runId: "run-unreachable-claim",
        sessionId: "unreachable-session",
      });
      const manifest = JSON.parse(originalManifest) as Record<string, unknown>;
      manifest.secret = "invalid-runtime-secret";
      await writeFile(runtimePaths.manifestPath, JSON.stringify(manifest));
      await fleet.current.client.disconnect();

      const receipt: AgentRuntimeSettledTaskReceipt = {
        taskId: "task-unreachable-claim",
        terminalState: "cancelled",
        resultHash: "a".repeat(64),
        settledBy: null,
        ...emptySettlementEvidence(),
        runs: [],
      };
      expect(fleet.isTaskReceiptSettled(receipt)).toBe(false);
      expect(await fleet.releaseSession({
        runtimeId: runtimeHandle.runtimeId,
        taskId: "task-unreachable-claim",
        runId: "run-unreachable-claim",
        receipt,
      })).toBe(false);
      expect(fleet.isTaskReceiptSettled(receipt)).toBe(false);

      store = new AgentRuntimeFleetStore(runtimePaths.fleetStorePath);
      expect(() => store!.claimSession({
        runtimeId: runtimeHandle!.runtimeId,
        taskId: "task-unreachable-competitor",
        runId: "run-unreachable-competitor",
        sessionId: "unreachable-session",
      }, getAgentRuntimeBuildIdentity())).toThrow(AgentRuntimeSessionBusyError);
    } finally {
      if (originalManifest !== undefined) {
        await writeFile(runtimePaths.manifestPath, originalManifest);
      }
      store?.close();
      if (fleet) await fleet.disconnect().catch(() => {});
      if (runtimeHandle) {
        await runtimeHandle.shutdown().catch(() => {});
        await waitForExit(runtimeHandle.pid).catch(() => {});
      }
      await rm(tempDir, { recursive: true, force: true });
    }
  }, 30_000);
  test("keeps a session claim when a live worker PID is observed with another timezone's identity", async () => {
    const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-tz-claim-test-")));
    const stateDir = join(tempDir, "state");
    const buildIdentity = getAgentRuntimeBuildIdentity();
    const runtimePaths = agentRuntimeDomainPaths(stateDir, botUid, buildIdentity);
    const taskId = "task-tz-identity";
    const runId = "run-tz-identity";
    const sessionId = "tz-session";
    const sessionFile = join(tempDir, "tz-session.jsonl");
    let fleet: AgentRuntimeFleet | undefined;
    let store: AgentRuntimeFleetStore | undefined;
    let sentinel: ReturnType<typeof Bun.spawn> | undefined;

    try {
      fleet = await ensureAgentRuntimeFleet({
        ...launchOptions(stateDir, join(tempDir, "fixture.jsonl")),
        startupTimeoutMs: 15_000,
      });
      const runtimeId = fleet.current.handle.runtimeId;
      sentinel = Bun.spawn(["/bin/sleep", "30"], {
        cwd: tempDir,
        detached: true,
        stdin: "ignore",
        stdout: "ignore",
        stderr: "ignore",
      });
      const currentProcess = await queryProcess(sentinel.pid);
      if (!currentProcess) throw new Error("Could not verify the worker sentinel process");
      const foreignProcess = (await Promise.all(["UTC", "Asia/Shanghai"].map(timeZone =>
        queryProcessInTimeZone(sentinel!.pid, timeZone)
      ))).find(snapshot => snapshot.identity !== currentProcess.identity);
      if (!foreignProcess) throw new Error("Could not reproduce a timezone-formatted process identity mismatch");

      const snapshot: AgentRuntimeWorkerSnapshot = {
        botUid,
        taskId,
        runId,
        runtimeId,
        sessionId,
        sessionFile,
        process: {
          pid: sentinel.pid,
          pgid: currentProcess.pgid,
          identity: foreignProcess.identity,
          cwd: tempDir,
        },
        stage: "exited-confirmed",
        activeDispatchId: null,
        dispatches: [{ dispatchId: "dispatch-tz-identity", kind: "prompt", state: "completed", nextSeq: 1 }],
      };
      store = new AgentRuntimeFleetStore(runtimePaths.fleetStorePath);
      store.importWorkerSnapshot(buildIdentity, snapshot);
      Object.defineProperty(fleet.current.client, "listWorkers", {
        configurable: true,
        value: async () => [snapshot],
      });
      const receipt: AgentRuntimeSettledTaskReceipt = {
        taskId,
        terminalState: "completed",
        resultHash: "a".repeat(64),
        settledBy: { runtimeId, runId, dispatchId: "dispatch-tz-identity" },
        ...emptySettlementEvidence(),
        runs: [{
          runtimeId,
          runId,
          stage: "exited-confirmed",
          process: { pid: sentinel.pid, pgid: currentProcess.pgid, identity: foreignProcess.identity },
          dispatches: [{ dispatchId: "dispatch-tz-identity", state: "completed" }],
        }],
      };

      expect(await fleet.releaseSession({ runtimeId, taskId, runId, receipt })).toBe(false);
      expect(await processIsAlive(sentinel.pid)).toBe(true);
      expect(() => store!.claimSession({
        runtimeId,
        taskId: "task-tz-competitor",
        runId: "run-tz-competitor",
        sessionId,
      }, buildIdentity)).toThrow(AgentRuntimeSessionBusyError);
    } finally {
      store?.close();
      try {
        if (fleet) {
          const handle = fleet.current.handle;
          await fleet.disconnect().catch(() => {});
          await handle.shutdown().catch(() => {});
          await waitForExit(handle.pid);
        }
      } finally {
        if (sentinel) {
          if (await processIsAlive(sentinel.pid)) sentinel.kill("SIGTERM");
          await sentinel.exited.catch(() => -1);
        }
        await rm(tempDir, { recursive: true, force: true });
      }
    }
  }, 30_000);
  test("adopts a live legacy domain, excludes the same session, fences cancellation across domains, and drains only after settlement", async () => {
    const tempDir = await realpath(await mkdtemp(join(tmpdir(), "agent-runtime-fleet-test-")));
    const stateDir = join(tempDir, "state");
    const fixtureLog = join(tempDir, "omp-fixture.jsonl");
    const sharedSessionFile = join(tempDir, "shared-session.jsonl");
    const legacyOptions = launchOptions(stateDir, fixtureLog);
    let legacy: EnsureAgentRuntimeResult | undefined;
    let fleet: AgentRuntimeFleet | undefined;
    const domainHandles = new Map<string, EnsureAgentRuntimeResult["handle"]>();

    try {
      legacy = await ensureAgentRuntime(legacyOptions);
      domainHandles.set(legacy.handle.runtimeId, legacy.handle);
      const legacyWorker = await legacy.client.createWorker({
        taskId: "task-cross-domain-cancel",
        runId: "run-legacy",
        workerOptions: workerOptions(tempDir, sharedSessionFile),
      });

      fleet = await ensureAgentRuntimeFleet(legacyOptions);
      for (const runtime of fleet.all()) domainHandles.set(runtime.handle.runtimeId, runtime.handle);
      await expectRuntimeErrorCode(legacy.client.listWorkers(), AGENT_RUNTIME_SUPERSEDED_CODE);
      expect(fleet.current.client.connected).toBe(true);

      const firstCurrentRuntimeId = fleet.current.handle.runtimeId;
      const firstCurrentHandle = fleet.current.handle;
      await fleet.disconnect();
      await firstCurrentHandle.shutdown();
      await waitForExit(firstCurrentHandle.pid);
      fleet = await ensureAgentRuntimeFleet(legacyOptions);
      for (const runtime of fleet.all()) domainHandles.set(runtime.handle.runtimeId, runtime.handle);
      expect(fleet.current.handle.runtimeId).not.toBe(firstCurrentRuntimeId);
      expect(fleet.sameRuntimeDomain(firstCurrentRuntimeId, fleet.current.handle.runtimeId)).toBe(true);

      const adoptedLegacy = fleet.byRuntimeId(legacy.handle.runtimeId);
      expect(adoptedLegacy).toBeDefined();
      expect(fleet.sameRuntimeDomain(legacy.handle.runtimeId, fleet.current.handle.runtimeId)).toBe(false);
      expect(fleet.all().map(runtime => runtime.handle.runtimeId)).toContain(legacy.handle.runtimeId);
      expect(adoptedLegacy!.handle.runtimeId).toBe(legacy.handle.runtimeId);

      const claimReceipt: AgentRuntimeSettledTaskReceipt = {
        taskId: "task-claim-session",
        terminalState: "cancelled",
        resultHash: "a".repeat(64),
        settledBy: null,
        ...emptySettlementEvidence(),
        runs: [],
      };
      expect(fleet.isTaskReceiptSettled(claimReceipt)).toBe(false);
      expect(await fleet.releaseSession({
        runtimeId: fleet.current.handle.runtimeId,
        taskId: "task-claim-session",
        runId: "run-claim-session",
        receipt: claimReceipt,
      })).toBe(false);
      await fleet.claimSession({
        taskId: "task-claim-session",
        runId: "run-claim-session",
        sessionId: "claim-only-session",
      });
      expect(await fleet.releaseSession({
        runtimeId: fleet.current.handle.runtimeId,
        taskId: "task-claim-session",
        runId: "run-claim-session",
        receipt: claimReceipt,
      })).toBe(true);
      expect(fleet.isTaskReceiptSettled(claimReceipt)).toBe(true);

      const alteredReceipt: AgentRuntimeSettledTaskReceipt = {
        ...claimReceipt,
        runs: [{
          runtimeId: "forged-runtime",
          runId: "forged-run",
          stage: "not-spawned",
          process: null,
          dispatches: [],
        }],
      };
      expect(fleet.isTaskReceiptSettled(alteredReceipt)).toBe(false);
      await expectRuntimeErrorCode(fleet.current.client.createWorker({
        taskId: "task-competing-session",
        runId: "run-competing-session",
        workerOptions: workerOptions(tempDir, sharedSessionFile),
      }), AGENT_RUNTIME_SESSION_BUSY_CODE);

      const attachedLegacy = await adoptedLegacy!.client.attachWorker({
        taskId: legacyWorker.snapshot.taskId,
        runId: legacyWorker.snapshot.runId,
        sessionId: legacyWorker.sessionId,
      });
      const currentCwd = join(tempDir, "current-cwd");
      await mkdir(currentCwd);
      const currentWorker = await fleet.current.client.createWorker({
        taskId: "task-cross-domain-cancel",
        runId: "run-current",
        workerOptions: workerOptions(currentCwd, join(currentCwd, "current-session.jsonl")),
      });

      const seals = await fleet.sealTask("task-cross-domain-cancel");
      expect(seals.flatMap(seal => seal.workers).map(worker => worker.runId).sort()).toEqual([
        "run-current",
        "run-legacy",
      ]);
      expect(await attachedLegacy.stop()).toBe(true);
      expect(await currentWorker.stop()).toBe(true);
      const cancellationReceipt = await settledReceiptForTask(
        fleet,
        "task-cross-domain-cancel",
        "cancelled",
      );
      expect(await fleet.releaseSession({
        runtimeId: legacy.handle.runtimeId,
        taskId: "task-cross-domain-cancel",
        runId: "run-legacy",
        receipt: cancellationReceipt,
      })).toBe(true);
      expect(await fleet.releaseSession({
        runtimeId: fleet.current.handle.runtimeId,
        taskId: "task-cross-domain-cancel",
        runId: "run-current",
        receipt: cancellationReceipt,
      })).toBe(true);

      const replacement = await fleet.current.client.createWorker({
        taskId: "task-session-after-release",
        runId: "run-session-after-release",
        workerOptions: workerOptions(tempDir, sharedSessionFile),
      });
      expect(replacement.sessionFile).toBe(sharedSessionFile);
      expect(await replacement.stop()).toBe(true);
      expect(await fleet.releaseSession({
        runtimeId: fleet.current.handle.runtimeId,
        taskId: "task-session-after-release",
        runId: "run-session-after-release",
        receipt: await settledReceiptForTask(fleet, "task-session-after-release", "cancelled"),
      })).toBe(true);

      await fleet.drainRetired();
      await waitForExit(legacy.handle.pid);
      expect(fleet.byRuntimeId(legacy.handle.runtimeId)).toBeUndefined();
    } finally {
      if (fleet) {
        const all = fleet.all();
        await fleet.disconnect().catch(() => {});
        for (const runtime of all) {
          await runtime.handle.shutdown().catch(() => {});
          domainHandles.set(runtime.handle.runtimeId, runtime.handle);
        }
      }
      if (legacy) {
        await legacy.client.disconnect().catch(() => {});
        await legacy.handle.shutdown().catch(() => {});
      }
      for (const handle of domainHandles.values()) await handle.shutdown().catch(() => {});
      for (const handle of domainHandles.values()) await waitForExit(handle.pid).catch(() => {});
      await rm(tempDir, { recursive: true, force: true });
    }
  }, 60_000);
});
