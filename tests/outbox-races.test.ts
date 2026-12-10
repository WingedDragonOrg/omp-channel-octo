import { expect, test, vi } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createOutboxDelivery } from "../src/outbox.ts";
import { openChannelStore } from "../src/store/index.ts";
import { FakeTransport } from "./fixtures/core-fakes.ts";

test("a late failure of old content cannot exhaust the newer snapshot's retry budget", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-race-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 1 as const, channelId: "stale-failure" };
  const receipt = await transport.sendText(target, "original", "stable-message");
  store.enqueueOutbox({
    id: "row", botUid: transport.bot.uid, ...target, taskId: null, kind: "text",
    text: "old snapshot", path: null, fileKind: null, clientMsgNo: "stable-message",
    streamMessageId: "stream", remoteMessageId: receipt.messageId!, desiredVersion: 1, ackedVersion: 0,
  });
  for (let i = 0; i < 5; i++) store.failTextOutbox("row", 1, "earlier failure");
  const attempted = Promise.withResolvers<void>();
  const failure = Promise.withResolvers<void>();
  const edit = transport.editText.bind(transport);
  transport.editText = async (...args) => {
    if (args[2] === "old snapshot") {
      attempted.resolve();
      await failure.promise;
    }
    await edit(...args);
  };
  let started = true;
  const outbox = createOutboxDelivery({ store, transport, botUid: () => transport.bot.uid, started: () => started });
  vi.useFakeTimers();
  try {
    const draining = outbox.flush(target);
    await attempted.promise;
    store.updateTextOutbox("row", "new authoritative snapshot", 2);
    failure.reject(new Error("late old-content failure"));
    await draining;
    vi.advanceTimersByTime(1_000);
    await outbox.settle();
    expect(transport.visibleText(target)).toBe("new authoritative snapshot");
    expect(store.getOutbox("row")?.state).toBe("sent");
  } finally {
    failure.resolve();
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("shutdown cancellation does not spend the last delivery attempt or discard pending text", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-stop-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 1 as const, channelId: "shutdown-retry" };
  const receipt = await transport.sendText(target, "original", "stable-message");
  store.enqueueOutbox({
    id: "row", botUid: transport.bot.uid, ...target, taskId: null, kind: "text",
    text: "pending final", path: null, fileKind: null, clientMsgNo: "stable-message",
    streamMessageId: "stream", remoteMessageId: receipt.messageId!, desiredVersion: 1, ackedVersion: 0,
  });
  for (let i = 0; i < 5; i++) store.failTextOutbox("row", 1, "earlier failure");
  const attempted = Promise.withResolvers<void>();
  const edit = transport.editText.bind(transport);
  transport.editText = async (_target, _messageId, _text, signal) => {
    attempted.resolve();
    await new Promise<void>((_, reject) => {
      if (signal?.aborted) reject(new Error("aborted"));
      else signal?.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
    });
  };
  let started = true;
  const outbox = createOutboxDelivery({ store, transport, botUid: () => transport.bot.uid, started: () => started });
  vi.useFakeTimers();
  try {
    const draining = outbox.flush(target);
    await attempted.promise;
    started = false;
    outbox.abortAll();
    await draining;
    expect(store.getOutbox("row")?.state).toBe("unknown");
    expect(store.getOutbox("row")?.attempts).toBe(5);
    outbox.stopTimers();
    transport.editText = edit;
    started = true;
    await outbox.flush(target);
    expect(transport.visibleText(target)).toBe("pending final");
    expect(store.getOutbox("row")?.state).toBe("sent");
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("shutdown interrupts a hung non-stream text send and the pending row recovers exactly once", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-text-stop-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 1 as const, channelId: "nonstream-stop" };
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const original = transport.sendText.bind(transport);
  let deliverySignal: AbortSignal | undefined;
  transport.sendText = async (_peer, _text, _clientMsgNo, signal) => {
    deliverySignal = signal;
    entered.resolve();
    return new Promise<never>((_, reject) => {
      if (signal?.aborted) {
        reject(new Error("delivery aborted"));
        return;
      }
      signal?.addEventListener("abort", () => reject(new Error("delivery aborted")), { once: true });
      void release.promise.then(() => reject(new Error("released by test teardown")));
    });
  };
  let started = true;
  const outbox = createOutboxDelivery({ store, transport, botUid: () => transport.bot.uid, started: () => started });
  try {
    outbox.enqueueText(target, "durable notice", null);
    await entered.promise;
    const draining = outbox.flush(target);
    const rowId = store.listPendingOutbox(transport.bot.uid, target)[0]?.id;
    expect(rowId).toBeDefined();
    started = false;
    outbox.abortAll();
    expect(deliverySignal?.aborted).toBe(true);
    // The drain must settle from the abort alone, before the test releases the hung send.
    await draining;
    expect(store.getOutbox(rowId!)?.state).toBe("pending");
    expect(store.getOutbox(rowId!)?.attempts).toBe(0);
    transport.sendText = original;
    started = true;
    await outbox.flush(target);
    expect(transport.visibleText(target)).toBe("durable notice");
    expect(transport.sent.filter((message) => message.text === "durable notice")).toHaveLength(1);
    expect(store.getOutbox(rowId!)?.state).toBe("sent");
  } finally {
    started = false;
    release.resolve();
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("shutdown interrupts a hung file send and the pending row recovers exactly once", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-file-stop-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 1 as const, channelId: "file-stop" };
  const spoolPath = join(root, "clip.txt");
  await writeFile(spoolPath, "payload");
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const original = transport.sendFile.bind(transport);
  let deliverySignal: AbortSignal | undefined;
  transport.sendFile = async (_peer, _path, _kind, _clientMsgNo, signal) => {
    deliverySignal = signal;
    entered.resolve();
    return new Promise<never>((_, reject) => {
      if (signal?.aborted) {
        reject(new Error("delivery aborted"));
        return;
      }
      signal?.addEventListener("abort", () => reject(new Error("delivery aborted")), { once: true });
      void release.promise.then(() => reject(new Error("released by test teardown")));
    });
  };
  let started = true;
  const outbox = createOutboxDelivery({ store, transport, botUid: () => transport.bot.uid, started: () => started });
  try {
    store.enqueueOutbox({
      id: "file-row", botUid: transport.bot.uid, ...target, taskId: null, kind: "file",
      text: null, path: spoolPath, fileKind: "file", clientMsgNo: "stable-file",
    });
    const draining = outbox.flush(target);
    await entered.promise;
    started = false;
    outbox.abortAll();
    expect(deliverySignal?.aborted).toBe(true);
    // The drain must settle from the abort alone, before the test releases the hung send.
    await draining;
    expect(store.getOutbox("file-row")?.state).toBe("pending");
    expect(store.getOutbox("file-row")?.attempts).toBe(0);
    transport.sendFile = original;
    started = true;
    await outbox.flush(target);
    expect(transport.sentFiles.filter((file) => file.path === spoolPath)).toHaveLength(1);
    expect(store.getOutbox("file-row")?.state).toBe("sent");
  } finally {
    started = false;
    release.resolve();
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("stopping during the unknown-delivery notice never starts the real send", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-stop-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 1 as const, channelId: "notice-stop" };
  store.enqueueOutbox({
    id: "row", botUid: transport.bot.uid, ...target, taskId: null, kind: "text",
    text: "durable retry", path: null, fileKind: null, clientMsgNo: "stable-real",
  });
  store.markOutboxFailure("row", "earlier outage");
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const original = transport.sendText.bind(transport);
  const calls: Array<{ clientMsgNo: string; signal: AbortSignal | undefined }> = [];
  transport.sendText = async (_peer, _text, clientMsgNo, signal) => {
    calls.push({ clientMsgNo, signal });
    entered.resolve();
    return new Promise<never>((_, reject) => {
      if (signal?.aborted) {
        reject(new Error("delivery aborted"));
        return;
      }
      signal?.addEventListener("abort", () => reject(new Error("delivery aborted")), { once: true });
      void release.promise.then(() => reject(new Error("released by test teardown")));
    });
  };
  let started = true;
  const outbox = createOutboxDelivery({ store, transport, botUid: () => transport.bot.uid, started: () => started });
  try {
    const draining = outbox.flush(target, true);
    await entered.promise;
    expect(calls[0]?.clientMsgNo).toBe("delivery-unknown-row");
    started = false;
    outbox.abortAll();
    expect(calls[0]?.signal?.aborted).toBe(true);
    await draining;
    expect(calls.filter((call) => call.clientMsgNo === "stable-real")).toHaveLength(0);
    expect(store.getOutbox("row")?.state).toBe("unknown");
    expect(store.getOutbox("row")?.attempts).toBe(1);
    transport.sendText = original;
    started = true;
    await outbox.flush(target, true);
    expect(transport.sent.filter((message) => message.text === "durable retry")).toHaveLength(1);
    expect(store.getOutbox("row")?.state).toBe("sent");
  } finally {
    started = false;
    release.resolve();
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});
test("a current guarded notice keeps the ordinary outbox retry behavior", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-retry-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-retry" };
  const guard = { kind: "loop" as const, workspaceId: "workspace-retry", bindingVersion: 3 };
  let started = false;
  let currentWorkspace = guard.workspaceId;
  let currentVersion = guard.bindingVersion;
  let attempts = 0;
  const sendText = transport.sendText.bind(transport);
  transport.sendText = async (...args) => {
    if (args[2] === "loop-notice-retry" && attempts++ === 0) throw new Error("temporary transport failure");
    return sendText(...args);
  };
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: (_target, _botUid, notice) =>
      notice.kind !== "loop"
      || (notice.workspaceId === currentWorkspace && notice.bindingVersion === currentVersion),
  });
  vi.useFakeTimers();
  try {
    outbox.enqueueNotice(target, "Loop scan recovered.", guard, "loop-notice-retry");
    expect(store.getOutbox("loop-notice-retry")?.noticeGuard).toEqual(guard);
    started = true;
    await outbox.flush(target);
    expect(store.getOutbox("loop-notice-retry")).toMatchObject({ state: "unknown", attempts: 1 });

    vi.advanceTimersByTime(2_000);
    await outbox.settle();
    expect(attempts).toBe(2);
    expect(transport.sent.filter((message) => message.clientMsgNo === "loop-notice-retry")).toHaveLength(1);
    expect(store.getOutbox("loop-notice-retry")?.state).toBe("sent");
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("expired or unauthorized guarded notices are dropped without blocking ordinary messages", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-guard-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  let started = false;
  const currentBindingVersion = 8;
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: (_target, _botUid, guard) => {
      if (guard.kind === "watch-failure") return false;
      return guard.workspaceId !== "rebound-workspace"
        && guard.bindingVersion === currentBindingVersion;
    },
  });
  const cases = [
    {
      name: "expired",
      target: { channelType: 2 as const, channelId: "expired-notice" },
      guard: { kind: "watch-failure" as const, watchId: "expired-watch" },
    },
    {
      name: "revoked",
      target: { channelType: 2 as const, channelId: "revoked-notice" },
      guard: { kind: "watch-failure" as const, watchId: "revoked-watch" },
    },
    {
      name: "rebound",
      target: { channelType: 2 as const, channelId: "rebound-notice" },
      guard: { kind: "loop" as const, workspaceId: "rebound-workspace", bindingVersion: 7 },
    },
  ];
  try {
    for (const item of cases) {
      outbox.enqueueNotice(item.target, `guarded ${item.name}`, item.guard, `guarded-${item.name}`);
      if (item.name === "expired") {
        const id = "watch-failed:ordinary-message";
        store.enqueueOutbox({
          id,
          botUid: transport.bot.uid,
          ...item.target,
          taskId: null,
          kind: "text",
          text: `ordinary ${item.name}`,
          path: null,
          fileKind: null,
          clientMsgNo: id,
        });
      } else {
        outbox.enqueueText(item.target, `ordinary ${item.name}`, null);
      }
    }
    started = true;
    for (const item of cases) {
      await outbox.flush(item.target);
      expect(store.getOutbox(`guarded-${item.name}`)?.state).toBe("dead");
      expect(transport.sent.some((message) => message.text === `guarded ${item.name}`)).toBe(false);
      expect(transport.sent.some((message) => message.text === `ordinary ${item.name}`)).toBe(true);
    }
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});
test("a guarded stable-ID collision never replaces an ordinary outbox row", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-id-collision-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-id-collision" };
  const id = "watch-failed:collision-watch";
  store.enqueueOutbox({
    id,
    botUid: transport.bot.uid,
    ...target,
    taskId: null,
    kind: "text",
    text: "ordinary stable message",
    path: null,
    fileKind: null,
    clientMsgNo: id,
  });
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => false,
    noticeAllowed: () => true,
  });
  try {
    expect(() => outbox.enqueueNotice(
      target,
      "A watch failure notice.",
      { kind: "watch-failure", watchId: "collision-watch" },
      id,
    )).toThrow("stable notice outbox identity conflicts with a different delivery");
    expect(store.getOutbox(id)).toMatchObject({
      state: "pending",
      text: "ordinary stable message",
      noticeGuard: null,
    });
    expect(transport.sent).toHaveLength(0);
  } finally {
    outbox.abortAll();
    outbox.stopTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});


test("revocation during the awaited unknown-delivery notice prevents the guarded send", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-revoked-after-unknown-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "unknown-notice-revoked" };
  const noticeId = "watch-failed:unknown-watch";
  const guard = { kind: "watch-failure" as const, watchId: "unknown-watch" };
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const original = transport.sendText.bind(transport);
  const calls: string[] = [];
  transport.sendText = async (...args) => {
    calls.push(args[2]);
    if (args[2] === `delivery-unknown-${noticeId}`) {
      entered.resolve();
      await release.promise;
    }
    return original(...args);
  };
  let allowed = true;
  let started = false;
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: () => allowed,
  });
  try {
    outbox.enqueueNotice(target, "Watch has failed.", guard, noticeId);
    store.markOutboxFailure(noticeId, "delivery state was unknown");
    started = true;
    const draining = outbox.flush(target, true);
    await entered.promise;
    allowed = false;
    release.resolve();
    await draining;
    expect(calls).toEqual([`delivery-unknown-${noticeId}`]);
    expect(store.getOutbox(noticeId)?.state).toBe("dead");
  } finally {
    started = false;
    release.resolve();
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});
test("a guarded retry is revalidated after its backoff", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-rebind-retry-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-rebind-retry" };
  const guard = { kind: "loop" as const, workspaceId: "workspace", bindingVersion: 1 };
  let currentVersion = guard.bindingVersion;
  let started = false;
  let attempts = 0;
  const sendText = transport.sendText.bind(transport);
  transport.sendText = async (...args) => {
    if (args[2] === "notice-rebind-retry" && attempts++ === 0) {
      throw new Error("temporary transport failure");
    }
    return sendText(...args);
  };
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: (_target, _botUid, notice) =>
      notice.kind === "loop" && notice.bindingVersion === currentVersion,
  });
  vi.useFakeTimers();
  try {
    outbox.enqueueNotice(target, "Old workspace alert.", guard, "notice-rebind-retry");
    started = true;
    await outbox.flush(target);
    expect(store.getOutbox("notice-rebind-retry")?.state).toBe("unknown");
    currentVersion += 1;

    vi.advanceTimersByTime(10_000);
    await outbox.settle();
    expect(attempts).toBe(1);
    expect(store.getOutbox("notice-rebind-retry")?.state).toBe("dead");
    expect(transport.sent).toHaveLength(0);
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a guarded outbox row recovered after restart is checked against the current binding", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-restart-rebind-"));
  let store = await openChannelStore(root);
  let storeClosed = false;
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-restart-rebind" };
  const guard = { kind: "loop" as const, workspaceId: "old-workspace", bindingVersion: 4 };
  const id = "notice-restart-rebind";
  try {
    store.enqueueOutbox({
      id,
      botUid: transport.bot.uid,
      ...target,
      taskId: null,
      kind: "text",
      text: "An old binding alert.",
      path: null,
      fileKind: null,
      clientMsgNo: id,
      noticeGuard: guard,
    });
    store.close();
    storeClosed = true;
    store = await openChannelStore(root);
    storeClosed = false;
    const outbox = createOutboxDelivery({
      store,
      transport,
      botUid: () => transport.bot.uid,
      started: () => true,
      noticeAllowed: (_target, _botUid, notice) =>
        notice.kind === "loop" && notice.workspaceId === "new-workspace",
    });
    await outbox.flush(target);
    expect(store.getOutbox(id)?.noticeGuard).toEqual(guard);
    expect(store.getOutbox(id)?.state).toBe("dead");
    expect(transport.sent).toHaveLength(0);
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
  } finally {
    if (!storeClosed) store.close();
    await rm(root, { recursive: true, force: true });
  }
});
test("a guarded notice retries a transient permission lookup failure and sends once", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-read-retry-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-read-retry" };
  const guard = { kind: "watch-failure" as const, watchId: "watch-read-retry" };
  let permissionReads = 0;
  let started = true;
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: () => {
      permissionReads += 1;
      if (permissionReads === 1) throw new Error("permission store temporarily unavailable");
      return true;
    },
  });
  vi.useFakeTimers();
  try {
    outbox.enqueueNotice(target, "Watch recovered.", guard, "watch-read-retry");
    await outbox.flush(target);
    expect(transport.sent).toHaveLength(0);
    expect(store.getOutbox("watch-read-retry")).toMatchObject({
      state: "pending",
      attempts: 1,
      lastError: "permission store temporarily unavailable",
    });

    vi.advanceTimersByTime(2_000);
    await outbox.settle();
    expect(permissionReads).toBe(2);
    expect(transport.sent.filter((message) => message.text === "Watch recovered.")).toHaveLength(1);
    expect(transport.sent.find((message) => message.text === "Watch recovered.")?.clientMsgNo)
      .toBe("watch-read-retry");
    expect(store.getOutbox("watch-read-retry")?.state).toBe("sent");
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a guarded notice revoked while its permission retry waits is dead without sending", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-read-revoked-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-read-revoked" };
  let permissionReads = 0;
  let started = true;
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: () => {
      permissionReads += 1;
      if (permissionReads === 1) throw new Error("permission store temporarily unavailable");
      return false;
    },
  });
  vi.useFakeTimers();
  try {
    outbox.enqueueNotice(
      target,
      "No longer authorized.",
      { kind: "watch-failure", watchId: "watch-read-revoked" },
      "watch-read-revoked",
    );
    await outbox.flush(target);
    expect(store.getOutbox("watch-read-revoked")?.state).toBe("pending");
    expect(transport.sent).toHaveLength(0);

    vi.advanceTimersByTime(2_000);
    await outbox.settle();
    expect(permissionReads).toBe(2);
    expect(store.getOutbox("watch-read-revoked")).toMatchObject({
      state: "dead",
      lastError: "notice is no longer current or authorized",
    });
    expect(transport.sent).toHaveLength(0);
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a temporary notice permission read failure defers only that item and exhausts with its real cause", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-read-budget-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-read-budget" };
  const permissionFailure = new Error("permission database is locked");
  let started = true;
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: () => {
      throw permissionFailure;
    },
  });
  vi.useFakeTimers();
  try {
    outbox.enqueueNotice(
      target,
      "Must not leak.",
      { kind: "watch-failure", watchId: "watch-read-budget" },
      "watch-read-budget",
    );
    outbox.enqueueText(target, "Independent message.", null);

    await outbox.flush(target);
    expect(transport.sent.map((message) => message.text)).toEqual(["Independent message."]);
    expect(store.getOutbox("watch-read-budget")?.state).toBe("pending");
    expect(store.getOutbox("watch-read-budget")?.lastError).toBe("permission database is locked");

    for (let attempt = 1; attempt < 6; attempt += 1) {
      vi.advanceTimersByTime(30_000);
      await outbox.settle();
    }
    expect(store.getOutbox("watch-read-budget")).toMatchObject({
      state: "dead",
      attempts: 6,
      lastError: "permission database is locked",
    });
    expect(transport.sent.map((message) => message.text)).toEqual(["Independent message."]);
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    vi.useRealTimers();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a guarded notice recovered after restart keeps its stable client message ID", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-notice-read-restart-"));
  let store = await openChannelStore(root);
  let storeClosed = false;
  const transport = new FakeTransport();
  const target = { channelType: 2 as const, channelId: "notice-read-restart" };
  const id = "watch-read-restart";
  let started = true;
  const first = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
    noticeAllowed: () => {
      throw new Error("permission database is locked");
    },
  });
  vi.useFakeTimers();
  try {
    first.enqueueNotice(
      target,
      "Recovered after restart.",
      { kind: "watch-failure", watchId: "watch-restart" },
      id,
    );
    await first.flush(target);
    expect(store.getOutbox(id)).toMatchObject({ state: "pending", attempts: 1, clientMsgNo: id });

    started = false;
    first.abortAll();
    first.stopTimers();
    await first.settle();
    store.close();
    storeClosed = true;

    store = await openChannelStore(root);
    storeClosed = false;
    started = true;
    const recovered = createOutboxDelivery({
      store,
      transport,
      botUid: () => transport.bot.uid,
      started: () => started,
      noticeAllowed: () => true,
    });
    await recovered.flush(target);
    expect(transport.sent.filter((message) => message.text === "Recovered after restart."))
      .toHaveLength(1);
    expect(transport.sent.find((message) => message.text === "Recovered after restart.")?.clientMsgNo)
      .toBe(id);
    expect(store.getOutbox(id)?.state).toBe("sent");
    recovered.abortAll();
    recovered.stopTimers();
    await recovered.settle();
  } finally {
    started = false;
    if (!storeClosed) store.close();
    vi.useRealTimers();
    await rm(root, { recursive: true, force: true });
  }
});

test("tracked text enqueue always returns a stable delivery receipt", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-outbox-tracked-text-"));
  const store = await openChannelStore(root);
  const transport = new FakeTransport();
  const target = { channelType: 1 as const, channelId: "tracked-text" };
  let started = true;
  const outbox = createOutboxDelivery({
    store,
    transport,
    botUid: () => transport.bot.uid,
    started: () => started,
  });
  try {
    const receipt = outbox.enqueueTrackedText(target, "Tracked result.", "task-tracked", "result:task-tracked");
    expect(receipt.ids).toEqual(["result:task-tracked"]);
    expect(store.getOutbox("result:task-tracked")).toMatchObject({
      taskId: "task-tracked",
      clientMsgNo: "result:task-tracked",
      text: "Tracked result.",
    });
    await expect(receipt.wait(new AbortController().signal)).resolves.toBe("sent");
  } finally {
    started = false;
    outbox.abortAll();
    outbox.stopTimers();
    await outbox.settle();
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});
