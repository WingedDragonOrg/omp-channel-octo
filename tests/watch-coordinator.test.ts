import { expect, test, vi } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatTarget, WorkerProcess } from "../src/contracts.ts";
import type { InboundClaim, TaskRecord } from "../src/store/store-records.ts";
import { openChannelStore } from "../src/store/index.ts";
import type { ChannelStore } from "../src/store/index.ts";
import type { WatchRecord } from "../src/watch/types.ts";
import { WatchCoordinator } from "../src/watch/index.ts";

const botUid = "watch-coordinator-bot";
const target: ChatTarget = { channelType: 5, channelId: "coordinator-parent____topic" };
const spawnedProcess: WorkerProcess = {
  pid: 1_234_567,
  pgid: 1_234_567,
  identity: "watch-test-process-identity",
  cwd: "/tmp",
};

function tempRoot(): Promise<string> {
  return mkdtemp(join(tmpdir(), "oco-watch-coordinator-"));
}

async function advanceWatchTimersByTime(milliseconds: number): Promise<void> {
  vi.advanceTimersByTime(milliseconds);
  for (let turn = 0; turn < 20; turn += 1) {
    await Promise.resolve();
    vi.advanceTimersByTime(0);
  }
}

function watch(overrides: Partial<WatchRecord> = {}): WatchRecord {
  const id = overrides.id ?? "watch-1";
  return {
    id,
    botUid,
    target,
    sourceTaskId: `source-${id}`,
    creationKey: `creation-${id}`,
    spec: { argv: ["/usr/bin/true"], cwd: "/tmp", condition: "the report is ready", intervalMs: 60_000, timeoutMs: 600_000 },
    createdAt: 1_000,
    deadlineAt: 601_000,
    nextAt: 1_000,
    checks: 0,
    maxChecks: 10,
    generation: 0,
    failures: 0,
    state: "waiting",
    latest: null,
    matchedEvidence: null,
    process: null,
    wakeTaskId: null,
    wakeStatus: "none",
    stopReason: null,
    matchedAt: null,
    ...overrides,
  };
}

function taskRecord(id: string, messageId: string): TaskRecord {
  return {
    ...target,
    id,
    botUid,
    messageId,
    senderId: "watch-owner",
    text: "Please monitor the report.",
    sessionId: `session-${id}`,
    cwd: "/tmp",
    state: "queued",
    resultText: null,
    errorText: null,
    messageSeq: 0,
    historyEligible: false,
    relaySuppressed: false,
  };
}

async function persistFailureNotice(
  store: ChannelStore,
  record: WatchRecord,
  text: string,
): Promise<void> {
  const id = `watch-failed:${record.id}`;
  if (store.getOutbox(id)) return;
  store.enqueueOutbox({
    id,
    botUid: record.botUid,
    channelType: record.target.channelType,
    channelId: record.target.channelId,
    taskId: null,
    kind: "text",
    text,
    path: null,
    fileKind: null,
    clientMsgNo: id,
    noticeGuard: { kind: "watch-failure", watchId: record.id },
  });
}

test("immediate successful check publishes one stable match and queues only an independent wake", async () => {
  const root = await tempRoot();
  const store = await openChannelStore(root);
  const deliveredSignal = Promise.withResolvers<void>();
  const delivered: string[] = [];
  let acquisitions = 0;
  let releases = 0;
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async (_spec, _signal, onSpawn, onExit) => {
      onSpawn(spawnedProcess);
      onExit();
      return { kind: "success", stdout: "verified report" };
    },
    judge: async () => ({ kind: "judgment", choice: "satisfied", probability: 0.99 }),
    permitted: () => true,
    deliver: async (_record, text) => {
      delivered.push(text);
      deliveredSignal.resolve();
      return "wake-task-1";
    },
    notifyFailure: async () => undefined,
    acquireUse: async () => {
      acquisitions += 1;
      return () => { releases += 1; };
    },
    now: () => 1_000,
  });
  try {
    store.createWatch(watch());
    await coordinator.start();
    await deliveredSignal.promise;
    await Promise.resolve();
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({ state: "matched", wakeTaskId: "wake-task-1", wakeStatus: "accepted" });
    expect(store.getWatchMatchEvent("watch-1")?.messageId).toBe("watch:watch-1");
    expect(delivered).toHaveLength(1);
    expect(delivered[0]).toContain("watch:watch-1");
    expect(acquisitions).toBe(1);
    expect(releases).toBe(1);
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("stop revokes before abort; a late successful check cannot match or release an unconfirmed process use", async () => {
  const root = await tempRoot();
  const store = await openChannelStore(root);
  const collected = Promise.withResolvers<{ signal: AbortSignal; onExit: () => void }>();
  const result = Promise.withResolvers<{ kind: "success"; stdout: string }>();
  let releases = 0;
  let deliveries = 0;
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async (_spec, signal, onSpawn, onExit) => {
      onSpawn(spawnedProcess);
      collected.resolve({ signal, onExit });
      return result.promise;
    },
    judge: async () => ({ kind: "judgment", choice: "satisfied", probability: 0.99 }),
    permitted: () => true,
    deliver: async () => { deliveries += 1; return "wake-task-1"; },
    notifyFailure: async () => undefined,
    acquireUse: async () => () => { releases += 1; },
    now: () => 1_000,
  });
  try {
    store.createWatch(watch());
    await coordinator.start();
    const running = await collected.promise;
    const stopped = await coordinator.stopWatch(target, "watch-1");
    expect(stopped[0]?.state).toBe("stopped");
    expect(running.signal.aborted).toBe(true);
    expect(store.getWatch(botUid, "watch-1")?.process?.identity).toBe(spawnedProcess.identity);
    expect(releases).toBe(0);

    running.onExit();
    result.resolve({ kind: "success", stdout: "verified report" });
    await coordinator.stop();
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({ state: "stopped", process: null, matchedEvidence: null });
    expect(releases).toBe(1);
    expect(deliveries).toBe(0);
  } finally {
    result.resolve({ kind: "success", stdout: "late report" });
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("disabled startup recovers persisted checks before returning and launches no collector", async () => {
  const root = await tempRoot();
  const store = await openChannelStore(root);
  let collections = 0;
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => false,
    collect: async () => { collections += 1; return { kind: "success", stdout: "unexpected" }; },
    judge: undefined,
    permitted: () => true,
    deliver: async () => "unexpected-task",
    notifyFailure: async () => undefined,
    acquireUse: async () => () => undefined,
    now: () => 2_000,
  });
  try {
    store.createWatch(watch({
      checks: 1,
      generation: 1,
      state: "checking",
      process: { pid: 2_147_483_000, pgid: 2_147_483_000, identity: "pid=2147483000;start=stale", cwd: "/tmp" },
    }));
    await coordinator.start();
    expect(collections).toBe(0);
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({ state: "waiting", process: null, checks: 1, failures: 1 });
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});
test("deadline expiry is durable before an in-flight collector is aborted", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  const running = Promise.withResolvers<{ signal: AbortSignal; onExit: () => void }>();
  const aborted = Promise.withResolvers<void>();
  const result = Promise.withResolvers<{ kind: "failure"; code: string }>();
  let now = 1_000;
  let releases = 0;
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async (_spec, signal, onSpawn, onExit) => {
      onSpawn(spawnedProcess);
      signal.addEventListener("abort", () => aborted.resolve(), { once: true });
      running.resolve({ signal, onExit });
      return result.promise;
    },
    judge: async () => ({ kind: "judgment", choice: "satisfied", probability: 0.99 }),
    permitted: () => true,
    deliver: async () => "unexpected-task",
    notifyFailure: async () => undefined,
    acquireUse: async () => () => { releases += 1; },
    now: () => now,
  });
  try {
    store.createWatch(watch({ deadlineAt: 2_000 }));
    await coordinator.start();
    vi.advanceTimersByTime(0);
    const job = await running.promise;
    now = 2_000;
    vi.advanceTimersByTime(1_000);
    await aborted.promise;
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({
      state: "expired",
      process: { identity: spawnedProcess.identity },
    });
    expect(releases).toBe(0);

    job.onExit();
    result.resolve({ kind: "failure", code: "cancelled" });
    await coordinator.stop();
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({ state: "expired", process: null });
    expect(releases).toBe(1);
  } finally {
    result.resolve({ kind: "failure", code: "cancelled" });
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});
test("unidentified unknown result keeps cwd use blocked and is reacquired after restart", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  const collected = Promise.withResolvers<void>();
  let collections = 0;
  let acquisitions = 0;
  let releases = 0;
  const common = {
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => {
      collections += 1;
      collected.resolve();
      return { kind: "unknown" as const, code: "process-identity-unavailable" };
    },
    judge: undefined,
    permitted: () => true,
    deliver: async () => "unexpected-task",
    notifyFailure: async () => undefined,
    acquireUse: async () => {
      acquisitions += 1;
      return () => { releases += 1; };
    },
    now: () => 1_000,
  };
  const coordinator = new WatchCoordinator(common);
  const recovered = new WatchCoordinator({ ...common, enabled: () => false });
  try {
    store.createWatch(watch());
    await coordinator.start();
    vi.advanceTimersByTime(0);
    await collected.promise;
    await coordinator.stop();
    expect(store.getWatch(botUid, "watch-1")?.state).toBe("unknown");
    expect(store.listWatchProcessRecords()).toMatchObject([{ id: "watch-1", process: null }]);
    expect(collections).toBe(1);
    expect(releases).toBe(0);

    await recovered.start();
    expect(collections).toBe(1);
    expect(acquisitions).toBe(2);
  } finally {
    await coordinator.stop();
    await recovered.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});
test("create uses native tool call identity idempotently and rejects watch wake self-chaining", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => ({ kind: "success", stdout: "unused" }),
    judge: async () => ({ kind: "judgment", choice: "not_satisfied", probability: 0.99 }),
    permitted: () => true,
    deliver: async () => null,
    notifyFailure: async () => undefined,
    acquireUse: async () => () => undefined,
    now: () => 1_000,
  });
  try {
    const source = taskRecord("source-task", "source-message");
    const sourceClaim: InboundClaim = {
      botUid,
      target,
      messageId: source.messageId,
      senderId: source.senderId,
      text: source.text,
      supported: true,
      kind: "task",
    };
    expect(store.acceptTask(sourceClaim, source)).toBe(true);
    const args = { script: "printf 'ready\\n'", cwd: "/tmp", condition: "the report is ready", interval: 60, timeout: 120 };
    const created = await coordinator.create(source, args, "native-tool-call-1");
    expect(created).toMatchObject({
      kind: "created",
      record: { sourceTaskId: source.id, creationKey: "native-tool-call-1", maxChecks: 2 },
    });
    const replay = await coordinator.create(source, { ...args, script: "printf 'different\\n'" }, "native-tool-call-1");
    expect(replay).toMatchObject({ kind: "duplicate", record: { id: created.record?.id, spec: created.record?.spec } });

    const wake = taskRecord("wake-task", "watch:existing-watch");
    const wakeClaim: InboundClaim = {
      ...sourceClaim,
      messageId: wake.messageId,
      text: wake.text,
    };
    expect(store.acceptTask(wakeClaim, wake)).toBe(true);
    await expect(coordinator.create(wake, args, "native-tool-call-2")).rejects.toThrow("cannot create another watch");
    expect(store.listWatchRecords(botUid)).toHaveLength(1);
  } finally {
    coordinator.seal();
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});
test("shutdown preserves an unaccepted match instead of marking its wake failed", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  const dispatching = Promise.withResolvers<void>();
  const delivered = Promise.withResolvers<string | null>();
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => ({ kind: "success", stdout: "unused" }),
    judge: undefined,
    permitted: () => true,
    deliver: async () => {
      dispatching.resolve();
      return delivered.promise;
    },
    notifyFailure: async () => undefined,
    acquireUse: async () => () => undefined,
    now: () => 1_000,
  });
  try {
    store.createWatch(watch({
      state: "matched",
      latest: { kind: "judgment", collectedAt: 1_000, stdout: "ready", choice: "satisfied", probability: 0.99 },
      matchedEvidence: "ready",
      matchedAt: 1_000,
      wakeStatus: "queued",
    }));
    await coordinator.start();
    vi.advanceTimersByTime(0);
    await dispatching.promise;
    coordinator.seal();
    const stopping = coordinator.stop();
    delivered.resolve(null);
    await stopping;
    expect(store.getWatch(botUid, "watch-1")?.wakeStatus).toBe("queued");
  } finally {
    delivered.resolve(null);
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});
test("permission revocation durably stops a persisted watch before it can collect again", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  let collections = 0;
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => {
      collections += 1;
      return { kind: "success", stdout: "unexpected" };
    },
    judge: undefined,
    permitted: () => false,
    deliver: async () => "unexpected-task",
    notifyFailure: async () => undefined,
    acquireUse: async () => () => undefined,
    now: () => 1_000,
  });
  try {
    store.createWatch(watch());
    await coordinator.start();
    vi.advanceTimersByTime(0);
    await coordinator.stop();
    expect(collections).toBe(0);
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({ state: "stopped", stopReason: "permission-revoked" });
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});
test("three consecutive failures persist one bounded chat notice without creating a wake", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  let now = 1_000;
  let noticeCalls = 0;
  let wakeCalls = 0;
  let noticeText = "";
  const options = {
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => ({ kind: "failure" as const, code: "collector-failed" }),
    judge: undefined,
    permitted: () => true,
    deliver: async () => { wakeCalls += 1; return "unexpected-task"; },
    notifyFailure: async (record: WatchRecord, text: string) => {
      noticeCalls += 1;
      noticeText = text;
      await persistFailureNotice(store, record, text);
    },
    acquireUse: async () => () => undefined,
    now: () => now,
  };
  const coordinator = new WatchCoordinator(options);
  try {
    store.createWatch(watch({
      spec: { argv: ["/usr/bin/true"], cwd: "/tmp", condition: "private condition", intervalMs: 1_000, timeoutMs: 8_000 },
      createdAt: 1_000,
      deadlineAt: 9_000,
      nextAt: 1_000,
      maxChecks: 8,
    }));
    await coordinator.start();
    await advanceWatchTimersByTime(0);
    for (const nextTime of [2_000, 3_000]) {
      now = nextTime;
      await advanceWatchTimersByTime(1_000);
    }

    expect(store.getWatch(botUid, "watch-1")).toMatchObject({
      state: "failed",
      failures: 3,
      stopReason: "three-consecutive-failures",
    });
    expect(noticeCalls).toBe(1);
    expect(wakeCalls).toBe(0);
    expect(noticeText).toContain("watch:watch-1");
    expect(noticeText).toContain("/watch watch-1");
    expect(noticeText).not.toContain("private condition");
    expect(noticeText).not.toContain("collector-failed");
    expect(Buffer.byteLength(noticeText, "utf8")).toBeLessThan(256);
    expect(store.getOutbox("watch-failed:watch-1")).toMatchObject({
      taskId: null,
      text: noticeText,
      noticeGuard: { kind: "watch-failure", watchId: "watch-1" },
    });
    expect(store.listWatchFailureNotices(botUid, 50)).toEqual([]);

    await coordinator.stop();
    const restarted = new WatchCoordinator(options);
    await restarted.start();
    await advanceWatchTimersByTime(0);
    await restarted.stop();
    expect(noticeCalls).toBe(1);
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});

test("restart recovery reaching the failure threshold emits the same durable notice", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  let noticeCalls = 0;
  const options = {
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => { throw new Error("recovered process must not be recollected"); },
    judge: undefined,
    permitted: () => true,
    deliver: async () => null,
    notifyFailure: async (record: WatchRecord, text: string) => {
      noticeCalls += 1;
      await persistFailureNotice(store, record, text);
    },
    acquireUse: async () => () => undefined,
    now: () => 1_000,
  };
  const coordinator = new WatchCoordinator(options);
  try {
    store.createWatch(watch({ failures: 2, checks: 2 }));
    const [claimed] = store.claimDueWatches(1_000, 2, botUid);
    expect(claimed).toBeDefined();
    expect(store.setWatchProcess(claimed!.id, claimed!.generation, {
      pid: 2_147_483_000,
      pgid: 2_147_483_000,
      identity: "pid=2147483000;start=stale",
      cwd: "/tmp",
    })).toBe(true);

    await coordinator.start();
    await advanceWatchTimersByTime(0);
    expect(store.getWatch(botUid, "watch-1")).toMatchObject({
      state: "failed",
      failures: 3,
      stopReason: "three-consecutive-failures",
      latest: { kind: "failure", code: "interrupted-by-restart" },
    });
    expect(noticeCalls).toBe(1);
    expect(store.getOutbox("watch-failed:watch-1")).toMatchObject({
      taskId: null,
      noticeGuard: { kind: "watch-failure", watchId: "watch-1" },
    });
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});

test("failure notices do not cross an authorization boundary", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  let noticeCalls = 0;
  const deniedTarget = { channelType: 5 as const, channelId: "denied-chat" };
  const coordinator = new WatchCoordinator({
    store,
    botUid: () => botUid,
    enabled: () => true,
    collect: async () => ({ kind: "failure", code: "unexpected" }),
    judge: undefined,
    permitted: () => false,
    deliver: async () => null,
    notifyFailure: async () => { noticeCalls += 1; },
    acquireUse: async () => () => undefined,
    now: () => 1_000,
  });
  try {
    store.createWatch(watch({
      target: deniedTarget,
      state: "failed",
      failures: 3,
      stopReason: "three-consecutive-failures",
      latest: { kind: "failure", collectedAt: 1_000, code: "collector-failed" },
    }));
    await coordinator.start();
    await advanceWatchTimersByTime(0);
    await coordinator.stop();
    expect(noticeCalls).toBe(0);
    expect(store.getWatch(botUid, "watch-1")?.state).toBe("failed");
    expect(store.getOutbox("watch-failed:watch-1")).toBeNull();
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});

test("an inconclusive permission read retries the failed watch's notice without another watch event", async () => {
  vi.useFakeTimers();
  const root = await tempRoot();
  const store = await openChannelStore(root);
  let now = 1_000;
  let unavailable = true;
  const coordinator = new WatchCoordinator({
    store, botUid: () => botUid, enabled: () => true,
    collect: async () => { throw new Error("terminated watch must not collect"); },
    judge: undefined,
    permitted: () => {
      if (unavailable) throw new Error("permission read temporarily unavailable");
      return true;
    },
    deliver: async () => null,
    notifyFailure: (record, text) => persistFailureNotice(store, record, text),
    acquireUse: async () => () => undefined,
    now: () => now,
  });
  try {
    store.createWatch(watch({ state: "failed", failures: 3, stopReason: "three-consecutive-failures" }));
    await coordinator.start();
    await advanceWatchTimersByTime(0);
    expect(store.getOutbox("watch-failed:watch-1")).toBeNull();
    unavailable = false;
    now += 30_000;
    await advanceWatchTimersByTime(30_000);
    expect(store.getOutbox("watch-failed:watch-1")?.noticeGuard).toEqual({ kind: "watch-failure", watchId: "watch-1" });
  } finally {
    await coordinator.stop();
    store.close();
    await rm(root, { recursive: true, force: true });
    vi.useRealTimers();
  }
});
