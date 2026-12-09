import { expect, test } from "bun:test";
import { copyFile, mkdir, rename, rm } from "node:fs/promises";
import { basename, join } from "node:path";
import type { InboundMessage } from "../src/contracts.ts";
import { recvIngressSourceId, type IngressJobRecord } from "../src/inbound/ingress-types.ts";
import { findMovedSession, loadValidatedSessionState } from "../src/session/project-session.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  FakeTransport,
  FakeWorkerFactory,
  inbound,
  type CoreHarness,
} from "./fixtures/core-fakes.ts";

const WAIT_TIMEOUT_MS = 5_000;
type Target = { channelType: 1; channelId: string };

interface SessionRootsGate {
  readonly entered: Promise<void>;
  readonly release: () => void;
}

async function waitUntil(check: () => boolean | Promise<boolean>, label: string): Promise<void> {
  const deadline = performance.now() + WAIT_TIMEOUT_MS;
  while (performance.now() < deadline) {
    if (await check()) return;
    const next = Promise.withResolvers<void>();
    setImmediate(next.resolve);
    await next.promise;
  }
  throw new Error(`did not observe ${label} within ${WAIT_TIMEOUT_MS} ms`);
}

async function awaitBounded<T>(promise: Promise<T>, label: string): Promise<T> {
  let result:
    | { readonly kind: "fulfilled"; readonly value: T }
    | { readonly kind: "rejected"; readonly error: unknown }
    | undefined;
  void promise.then(
    value => { result = { kind: "fulfilled", value }; },
    error => { result = { kind: "rejected", error }; },
  );
  await waitUntil(() => result !== undefined, `settlement of ${label}`);
  if (result === undefined) throw new Error(`no result for ${label}`);
  if (result.kind === "rejected") throw result.error;
  return result.value;
}

function ingressJob(store: ChannelStore, harness: CoreHarness, message: InboundMessage): IngressJobRecord | null {
  return store.getIngressJobBySource({
    botUid: harness.bot.uid,
    sourceKind: "recv",
    sourceId: recvIngressSourceId(message.channelType, message.channelId, message.messageId),
  });
}

async function waitForSentText(
  harness: CoreHarness,
  target: Target,
  startIndex: number,
  predicate: (text: string) => boolean,
  label: string,
): Promise<string> {
  let text: string | undefined;
  await waitUntil(() => {
    text = harness.transport.sent.slice(startIndex).find(message =>
      message.target.channelType === target.channelType
      && message.target.channelId === target.channelId
      && predicate(message.text))?.text;
    return text !== undefined;
  }, label);
  if (text === undefined) throw new Error(`missing ${label}`);
  return text;
}
/** Gate SessionLifecycle's real awaited root lookup; its first caller is /status, then /move proceeds. */
function gateFirstSessionRootsResolution(workers: FakeWorkerFactory): SessionRootsGate {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let firstCall = true;
  Object.assign(workers, {
    sessionRootsFor: async (_cwd: string): Promise<readonly string[]> => {
      if (firstCall) {
        firstCall = false;
        entered.resolve();
        await release.promise;
      }
      return [];
    },
  });
  return { entered: entered.promise, release: release.resolve };
}

async function bindInitialSession(
  harness: CoreHarness,
  store: ChannelStore,
  target: Target,
  cwd: string,
) {
  const message = inbound({ ...target, messageId: "unknown-move-binding-initial", text: `/new ${cwd}` });
  const outputStart = harness.transport.sent.length;
  await awaitBounded(harness.service.receive(message).ackReady, "initial /new admission");
  await waitUntil(() => {
    const binding = store.getBinding(harness.bot.uid, target);
    return binding !== null && binding.sessionId !== null && binding.sessionFile !== null;
  }, "initial /new binding");
  const binding = store.getBinding(harness.bot.uid, target);
  if (binding === null || binding.sessionId === null || binding.sessionFile === null) {
    throw new Error("initial /new did not publish a complete session binding");
  }
  await waitForSentText(
    harness,
    target,
    outputStart,
    text => text.includes("已创建会话") && text.includes(binding.sessionId!),
    "initial /new receipt",
  );
  return { sessionId: binding.sessionId, sessionFile: binding.sessionFile, cwd: binding.cwd };
}

/** Let the fixture's native /move update its session file, then make state verification uncertain. */
function failNextRefreshState(workers: FakeWorkerFactory): void {
  const createWorker = workers.create.bind(workers);
  let intercepted = false;
  workers.create = async options => {
    const worker = await createWorker(options);
    if (intercepted) return worker;
    intercepted = true;
    return new Proxy(worker, {
      get(target, property) {
        if (property === "refreshState") {
          return async () => {
            throw new Error("fixture refreshState failed after native /move");
          };
        }
        return Reflect.get(target, property, target);
      },
    });
  };
}

/** Fail before the fixture worker performs the native command, so recovery has no moved target to adopt. */
function failNextMovePrompt(workers: FakeWorkerFactory): void {
  const createWorker = workers.create.bind(workers);
  let intercepted = false;
  workers.create = async options => {
    const worker = await createWorker(options);
    if (intercepted) return worker;
    intercepted = true;
    return new Proxy(worker, {
      get(target, property) {
        if (property === "prompt") {
          return async () => {
            throw new Error("fixture native /move prompt failed before execution");
          };
        }
        return Reflect.get(target, property, target);
      },
    });
  };
}
async function createUnknownMoveWithNativeMigration(
  harness: CoreHarness,
  store: ChannelStore,
  target: Target,
  original: { readonly sessionId: string; readonly sessionFile: string; readonly cwd: string },
  moveCwd: string,
  messageId: string,
) {
  failNextRefreshState(harness.workers);
  const message = inbound({ ...target, messageId, text: `/move ${moveCwd}` });
  const outputStart = harness.transport.sent.length;
  await awaitBounded(harness.service.receive(message).ackReady, "unknown /move admission");
  await waitUntil(() => ingressJob(store, harness, message)?.state === "unknown", "unknown /move outcome");
  const notice = await waitForSentText(
    harness,
    target,
    outputStart,
    text => text.includes("无法确认 OMP 原生 /move 是否完成") && text.includes("本次不会自动重试"),
    "unknown /move notice",
  );
  expect(notice).toContain("源与目标目录保持保护");

  const job = ingressJob(store, harness, message);
  if (job === null) throw new Error("unknown /move ingress was not persisted");
  expect(job).toMatchObject({
    state: "unknown",
    ackReady: true,
    operationCheckpoint: { kind: "command", action: "move", phase: "dispatch-intent" },
  });
  const ledgerId = `move-ingress-${job.id}`;
  expect(store.getWorkerLedger(harness.bot.uid, ledgerId)).toMatchObject({
    state: "stopped",
    sessionId: original.sessionId,
    sessionFile: original.sessionFile,
    cwd: original.cwd,
    moveTargetCwd: moveCwd,
  });
  expect(store.getBinding(harness.bot.uid, target)).toMatchObject(original);

  const moveWorkerOptions = harness.workers.creations.at(-1);
  if (moveWorkerOptions === undefined || moveWorkerOptions.sessionFile !== original.sessionFile) {
    throw new Error("fixture /move did not use the bound native session file");
  }
  const justMoved = await loadValidatedSessionState(original.sessionFile, original.sessionId);
  expect(justMoved.state).toMatchObject({ sessionId: original.sessionId, cwd: moveCwd });
  expect(justMoved.previousSessionFiles).toContain(original.sessionFile);

  // The fixture's native /move wrote a valid OMP header; place that artifact in the destination
  // project's session directory so the production external-move search can discover it.
  const migrationFile = join(moveWorkerOptions.sessionDir, basename(original.sessionFile));
  await rename(original.sessionFile, migrationFile);
  const migrated = await loadValidatedSessionState(migrationFile, original.sessionId);
  expect(migrated.state).toMatchObject({
    sessionId: original.sessionId,
    sessionFile: migrationFile,
    cwd: moveCwd,
  });
  expect(migrated.previousSessionFiles).toContain(original.sessionFile);
  expect(await findMovedSession(
    { sessionId: original.sessionId, sessionFile: original.sessionFile, cwd: original.cwd },
    { roots: [join(harness.stateDir, "sessions")] },
  )).toEqual(migrated.state);
  return { message, job, ledgerId, migrationFile };
}

test("a lost /move receipt is recovered from the same exact session after restart", async () => {
  const workers = new FakeWorkerFactory();
  const first = await createCoreHarness({ workers });
  const target: Target = { channelType: 1, channelId: "dm-unknown-move-native-binding" };
  const sourceCwd = join(first.root, "unknown-move-source");
  const moveCwd = join(first.root, "unknown-move-target");
  await Promise.all([sourceCwd, moveCwd].map(path => mkdir(path, { recursive: true })));

  let firstStore: ChannelStore | undefined = await openChannelStore(first.stateDir);
  let firstStopped = false;
  let restarted: CoreHarness | undefined;
  let restartedStore: ChannelStore | undefined;
  try {
    const store = firstStore;
    if (store === undefined) throw new Error("initial store is unavailable");
    const original = await bindInitialSession(first, store, target, sourceCwd);
    const creationsBeforeMove = workers.creations.length;
    const {
      message: moveMessage,
      job: unknownMove,
      ledgerId: moveLedgerId,
      migrationFile,
    } = await createUnknownMoveWithNativeMigration(
      first,
      store,
      target,
      original,
      moveCwd,
      "unknown-move-binding-move",
    );
    expect(store.getBinding(first.bot.uid, target)).toMatchObject(original);
    expect(workers.creations).toHaveLength(creationsBeforeMove + 1);

    firstStore.close();
    firstStore = undefined;
    await closeCoreHarness(first, { remove: false });
    firstStopped = true;

    const transport = new FakeTransport({ bot: first.bot });
    restarted = await createCoreHarness({ root: first.root, bot: first.bot, transport, workers });
    restartedStore = await openChannelStore(restarted.stateDir);
    const recoveredStore = restartedStore;
    if (recoveredStore === undefined) throw new Error("restarted store is unavailable");
    await waitUntil(() => {
      const binding = recoveredStore.getBinding(restarted!.bot.uid, target);
      const job = ingressJob(recoveredStore, restarted!, moveMessage);
      return binding?.sessionId === original.sessionId
        && binding.cwd === moveCwd
        && binding.sessionFile === migrationFile
        && job?.state === "handed-off";
    }, "same-session /move recovery after restart");
    expect(recoveredStore.getWorkerLedger(restarted.bot.uid, moveLedgerId)).toMatchObject({ state: "stopped" });
    expect(ingressJob(recoveredStore, restarted, moveMessage)).toMatchObject({
      state: "handed-off",
      consumerKind: "operation",
      consumerId: `session-command:${unknownMove.id}`,
      operationCheckpoint: {
        kind: "session-handoff-outcome",
        action: "move",
        binding: {
          sessionId: original.sessionId,
          cwd: moveCwd,
          sessionFile: migrationFile,
        },
      },
    });
    const recoveredBinding = recoveredStore.getBinding(restarted.bot.uid, target);
    if (recoveredBinding === null) throw new Error("recovered /move binding is unavailable");
    expect(recoveredBinding).toMatchObject({
      sessionId: original.sessionId,
      cwd: moveCwd,
      sessionFile: migrationFile,
    });
    const recoveryOutput = await waitForSentText(
      restarted,
      target,
      0,
      text => text.includes("已迁移会话") && text.includes(original.sessionId),
      "recovered /move receipt",
    );
    expect(recoveryOutput).toContain(`cwd=${moveCwd}`);
    expect(workers.creations).toHaveLength(creationsBeforeMove + 1);
    expect(workers.prompts.filter(prompt => prompt.text === `/move ${moveCwd}`)).toHaveLength(1);
    expect(await loadValidatedSessionState(migrationFile, original.sessionId)).toMatchObject({
      state: { sessionId: original.sessionId, cwd: moveCwd },
    });

    const statusMessage = inbound({
      ...target,
      messageId: "unknown-move-binding-status-after-recovery",
      text: "/status",
    });
    const statusOutputStart = transport.sent.length;
    await awaitBounded(restarted.service.receive(statusMessage).ackReady, "recovered /status admission");
    const status = await waitForSentText(
      restarted,
      target,
      statusOutputStart,
      text => text.includes(`session=${original.sessionId}`),
      "recovered /status response",
    );
    expect(status).toContain(`cwd=${moveCwd}`);
    expect(recoveredStore.getBinding(restarted.bot.uid, target)).toMatchObject(recoveredBinding);
  } finally {
    firstStore?.close();
    restartedStore?.close();
    if (!firstStopped) await closeCoreHarness(first).catch(() => {});
    if (restarted !== undefined) {
      await closeCoreHarness(restarted);
    } else if (firstStopped) {
      await rm(first.root, { recursive: true, force: true });
    }
  }
}, 20_000);

test("an unconfirmed /move keeps its old binding and does not block an unrelated chat after restart", async () => {
  const workers = new FakeWorkerFactory();
  const first = await createCoreHarness({ workers });
  const target: Target = { channelType: 1, channelId: "dm-unconfirmed-move" };
  const unrelated: Target = { channelType: 1, channelId: "dm-independent-after-move" };
  const sourceCwd = join(first.root, "unconfirmed-move-source");
  const moveCwd = join(first.root, "unconfirmed-move-target");
  const unrelatedCwd = join(first.root, "independent-after-move");
  await Promise.all([sourceCwd, moveCwd, unrelatedCwd].map(path => mkdir(path, { recursive: true })));

  let firstStore: ChannelStore | undefined = await openChannelStore(first.stateDir);
  let firstStopped = false;
  let restarted: CoreHarness | undefined;
  let restartedStore: ChannelStore | undefined;
  try {
    const store = firstStore;
    if (store === undefined) throw new Error("initial store is unavailable");
    const original = await bindInitialSession(first, store, target, sourceCwd);
    const creationsBeforeMove = workers.creations.length;
    failNextMovePrompt(workers);
    const moveMessage = inbound({
      ...target,
      messageId: "unconfirmed-move-before-execution",
      text: `/move ${moveCwd}`,
    });
    await awaitBounded(first.service.receive(moveMessage).ackReady, "unconfirmed /move admission");
    await waitUntil(() => ingressJob(store, first, moveMessage)?.state === "unknown", "unconfirmed /move state");
    expect(store.getBinding(first.bot.uid, target)).toMatchObject(original);
    expect(workers.creations).toHaveLength(creationsBeforeMove + 1);

    firstStore.close();
    firstStore = undefined;
    await closeCoreHarness(first, { remove: false });
    firstStopped = true;

    const transport = new FakeTransport({ bot: first.bot });
    restarted = await createCoreHarness({ root: first.root, bot: first.bot, transport, workers });
    restartedStore = await openChannelStore(restarted.stateDir);
    const recoveredStore = restartedStore;
    if (recoveredStore === undefined) throw new Error("restarted store is unavailable");
    expect(ingressJob(recoveredStore, restarted, moveMessage)).toMatchObject({ state: "unknown" });
    expect(recoveredStore.getBinding(restarted.bot.uid, target)).toMatchObject(original);
    expect(workers.creations).toHaveLength(creationsBeforeMove + 1);

    const independentMessage = inbound({
      ...unrelated,
      messageId: "unrelated-chat-after-unknown-move",
      text: `/new ${unrelatedCwd}`,
    });
    const outputStart = transport.sent.length;
    await awaitBounded(restarted.service.receive(independentMessage).ackReady, "unrelated chat admission");
    const receipt = await waitForSentText(
      restarted,
      unrelated,
      outputStart,
      text => text.includes("已创建会话"),
      "unrelated chat /new receipt",
    );
    const independentBinding = recoveredStore.getBinding(restarted.bot.uid, unrelated);
    if (independentBinding === null || independentBinding.sessionFile === null) {
      throw new Error("unrelated chat did not create its own session");
    }
    expect(receipt).toContain(independentBinding.sessionId);
    expect(independentBinding).toMatchObject({ cwd: unrelatedCwd });
    expect(workers.creations).toHaveLength(creationsBeforeMove + 2);
  } finally {
    firstStore?.close();
    restartedStore?.close();
    if (!firstStopped) await closeCoreHarness(first).catch(() => {});
    if (restarted !== undefined) {
      await closeCoreHarness(restarted);
    } else if (firstStopped) {
      await rm(first.root, { recursive: true, force: true });
    }
  }
}, 20_000);

test("a pre-dispatch /move rejection keeps the original session available to the next message", async () => {
  const workers = new FakeWorkerFactory();
  const harness = await createCoreHarness({ workers });
  const target: Target = { channelType: 1, channelId: "dm-pre-dispatch-move" };
  const sourceCwd = join(harness.root, "pre-dispatch-move-source");
  const missingCwd = join(harness.root, "pre-dispatch-move-missing-target");
  await mkdir(sourceCwd, { recursive: true });
  let store: ChannelStore | undefined = await openChannelStore(harness.stateDir);
  try {
    const original = await bindInitialSession(harness, store, target, sourceCwd);
    const creationsBeforeMove = workers.creations.length;
    const moveMessage = inbound({
      ...target,
      messageId: "pre-dispatch-move-invalid-target",
      text: `/move ${missingCwd}`,
    });
    const moveOutputStart = harness.transport.sent.length;
    await awaitBounded(harness.service.receive(moveMessage).ackReady, "pre-dispatch /move admission");
    const moveReceipt = await waitForSentText(
      harness,
      target,
      moveOutputStart,
      text => text.includes("目录无效"),
      "pre-dispatch /move rejection",
    );
    expect(moveReceipt).toContain("目录无效");
    expect(store.getBinding(harness.bot.uid, target)).toMatchObject(original);
    expect(workers.creations).toHaveLength(creationsBeforeMove);

    const nextMessage = inbound({
      ...target,
      messageId: "pre-dispatch-move-next-message",
      text: "继续",
    });
    await awaitBounded(harness.service.receive(nextMessage).ackReady, "message after pre-dispatch /move rejection");
    await waitUntil(
      () => workers.prompts.some(prompt => prompt.text === "继续"),
      "next message on the preserved session",
    );
    const resumedPrompt = workers.prompts.filter(prompt => prompt.text === "继续").at(-1);
    expect(resumedPrompt).toMatchObject({
      text: "继续",
      sessionId: original.sessionId,
      cwd: sourceCwd,
    });
    expect(workers.creations.at(-1)).toMatchObject({
      cwd: sourceCwd,
      sessionFile: original.sessionFile,
    });
  } finally {
    store?.close();
    await closeCoreHarness(harness);
  }
}, 20_000);

test("ambiguous copies of a moved session never recover an unknown /move binding", async () => {
  const workers = new FakeWorkerFactory();
  const first = await createCoreHarness({ workers });
  const target: Target = { channelType: 1, channelId: "dm-ambiguous-move" };
  const sourceCwd = join(first.root, "ambiguous-move-source");
  const moveCwd = join(first.root, "ambiguous-move-target");
  await Promise.all([sourceCwd, moveCwd].map(path => mkdir(path, { recursive: true })));

  let firstStore: ChannelStore | undefined = await openChannelStore(first.stateDir);
  let firstStopped = false;
  let restarted: CoreHarness | undefined;
  let restartedStore: ChannelStore | undefined;
  try {
    const store = firstStore;
    if (store === undefined) throw new Error("initial store is unavailable");
    const original = await bindInitialSession(first, store, target, sourceCwd);
    const creationsBeforeMove = workers.creations.length;
    const { message, migrationFile } = await createUnknownMoveWithNativeMigration(
      first,
      store,
      target,
      original,
      moveCwd,
      "ambiguous-move-copies",
    );
    const flatSessionRoot = join(first.stateDir, "sessions");
    await mkdir(flatSessionRoot, { recursive: true });
    await copyFile(migrationFile, join(flatSessionRoot, basename(original.sessionFile)));

    firstStore.close();
    firstStore = undefined;
    await closeCoreHarness(first, { remove: false });
    firstStopped = true;

    const transport = new FakeTransport({ bot: first.bot });
    restarted = await createCoreHarness({ root: first.root, bot: first.bot, transport, workers });
    restartedStore = await openChannelStore(restarted.stateDir);
    const recoveredStore = restartedStore;
    if (recoveredStore === undefined) throw new Error("restarted store is unavailable");
    expect(ingressJob(recoveredStore, restarted, message)).toMatchObject({ state: "unknown" });
    expect(recoveredStore.getBinding(restarted.bot.uid, target)).toMatchObject(original);
    expect(workers.creations).toHaveLength(creationsBeforeMove + 1);
    expect(workers.prompts.filter(prompt => prompt.text === `/move ${moveCwd}`)).toHaveLength(1);

    const status = inbound({
      ...target,
      messageId: "ambiguous-move-status",
      text: "/status",
    });
    const outputStart = transport.sent.length;
    await awaitBounded(restarted.service.receive(status).ackReady, "ambiguous /status admission");
    const statusText = await waitForSentText(
      restarted,
      target,
      outputStart,
      text => text.includes("session=") && text.includes("cwd="),
      "ambiguous /status receipt",
    );
    expect(statusText).toContain(`session=${original.sessionId}`);
    expect(statusText).toContain(`cwd=${sourceCwd}`);
    expect(statusText).not.toContain(`cwd=${moveCwd}`);
    expect(recoveredStore.getBinding(restarted.bot.uid, target)).toMatchObject(original);
  } finally {
    firstStore?.close();
    restartedStore?.close();
    if (!firstStopped) await closeCoreHarness(first).catch(() => {});
    if (restarted !== undefined) {
      await closeCoreHarness(restarted);
    } else if (firstStopped) {
      await rm(first.root, { recursive: true, force: true });
    }
  }
}, 20_000);

test("a /status external-session lookup already awaiting roots cannot rebind after /move becomes unknown", async () => {
  const workers = new FakeWorkerFactory();
  const harness = await createCoreHarness({ workers });
  const target: Target = { channelType: 1, channelId: "dm-unknown-move-scan-race" };
  const sourceCwd = join(harness.root, "scan-race-source");
  const moveCwd = join(harness.root, "scan-race-target");
  await Promise.all([sourceCwd, moveCwd].map(path => mkdir(path, { recursive: true })));
  const store = await openChannelStore(harness.stateDir);
  let rootsGate: SessionRootsGate | undefined;
  try {
    const original = await bindInitialSession(harness, store, target, sourceCwd);
    const creationsBeforeMove = workers.creations.length;
    rootsGate = gateFirstSessionRootsResolution(workers);

    const statusMessage = inbound({
      ...target,
      messageId: "unknown-move-scan-race-status",
      text: "/status",
    });
    const statusOutputStart = harness.transport.sent.length;
    await awaitBounded(harness.service.receive(statusMessage).ackReady, "racing /status admission");
    await awaitBounded(rootsGate.entered, "racing /status session-root lookup");

    const moveMessageBeforeDispatch = inbound({
      ...target,
      messageId: "unknown-move-scan-race-move",
      text: `/move ${moveCwd}`,
    });
    expect(ingressJob(store, harness, moveMessageBeforeDispatch)).toBeNull();
    const {
      message: moveMessage,
      job: unknownMove,
      ledgerId,
      migrationFile,
    } = await createUnknownMoveWithNativeMigration(
      harness,
      store,
      target,
      original,
      moveCwd,
      moveMessageBeforeDispatch.messageId,
    );
    expect(unknownMove).toMatchObject({ state: "unknown" });
    expect(store.getWorkerLedger(harness.bot.uid, ledgerId)).toMatchObject({ state: "stopped" });
    expect(store.getBinding(harness.bot.uid, target)).toMatchObject(original);
    expect(harness.transport.sent.slice(statusOutputStart).some(message => message.text.includes("session=")))
      .toBe(false);

    rootsGate.release();
    const statusText = await waitForSentText(
      harness,
      target,
      statusOutputStart,
      text => text.includes("session=") && text.includes("cwd="),
      "racing /status response after unknown /move",
    );
    expect(statusText).toContain(`session=${original.sessionId}`);
    expect(statusText).toContain(`cwd=${sourceCwd}`);
    expect(statusText).not.toContain(`cwd=${moveCwd}`);
    expect(store.getBinding(harness.bot.uid, target)).toMatchObject(original);

    const recoveryMessage = inbound({
      ...target,
      messageId: "unknown-move-scan-race-new",
      text: `/new ${moveCwd}`,
    });
    const recoveryOutputStart = harness.transport.sent.length;
    await awaitBounded(harness.service.receive(recoveryMessage).ackReady, "racing recovery /new admission");
    const recoveryReceipt = await waitForSentText(
      harness,
      target,
      recoveryOutputStart,
      text => text.includes("已创建会话"),
      "racing recovery /new receipt",
    );
    await waitUntil(() => {
      const binding = store.getBinding(harness.bot.uid, target);
      return binding !== null
        && binding.sessionId !== original.sessionId
        && binding.sessionFile !== original.sessionFile
        && binding.cwd === moveCwd;
    }, "racing recovery /new binding");
    const recovered = store.getBinding(harness.bot.uid, target);
    if (recovered === null || recovered.sessionId === null || recovered.sessionFile === null) {
      throw new Error("racing recovery /new did not publish a complete session binding");
    }
    expect(recoveryReceipt).toContain(recovered.sessionId);
    expect(recoveryReceipt).toContain(`cwd=${moveCwd}`);
    expect(recoveryReceipt).not.toContain("当前会话绑定已变化");
    expect(ingressJob(store, harness, recoveryMessage)).toMatchObject({ state: "handed-off" });
    expect(ingressJob(store, harness, moveMessage)).toMatchObject({ state: "unknown" });
    expect(workers.creations).toHaveLength(creationsBeforeMove + 2);
    expect(workers.prompts.filter(prompt => prompt.text === `/move ${moveCwd}`)).toHaveLength(1);
    expect(workers.workers.at(-1)).toMatchObject({
      sessionId: recovered.sessionId,
      sessionFile: recovered.sessionFile,
    });
    expect(await loadValidatedSessionState(migrationFile, original.sessionId)).toMatchObject({
      state: { sessionId: original.sessionId, cwd: moveCwd },
    });
  } finally {
    rootsGate?.release();
    store.close();
    await closeCoreHarness(harness);
  }
}, 20_000);
