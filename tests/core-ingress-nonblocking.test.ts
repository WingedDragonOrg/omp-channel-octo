import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdir, realpath, writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { ChannelCommandHandler, CommitWorker, CommitWorkerOptions, GroupMember } from "../src/contracts.ts";
import { recvIngressSourceId } from "../src/inbound/ingress-types.ts";
import { openChannelStore } from "../src/store/index.ts";
import {
  FakeWorkerFactory,
  closeCoreHarness,
  createCoreHarness,
  inbound,
  waitForStatus,
} from "./fixtures/core-fakes.ts";

import {
  FORK_GROUP,
  ForkTestTransport,
  ForkTestWorkerFactory,
  waitForForkBoundary,
  ownerMessage,
} from "./fixtures/core-fork.ts";


async function waitUntil(
  check: () => boolean | Promise<boolean>,
  label: string,
  describeFailure?: () => string,
): Promise<void> {
  const deadline = performance.now() + 4_000;
  while (performance.now() < deadline) {
    if (await check()) return;
    const turn = Promise.withResolvers<void>();
    setImmediate(turn.resolve);
    await turn.promise;
  }
  const details = describeFailure?.();
  throw new Error(`did not observe ${label}${details ? ` (${details})` : ""}`);
}

async function observedState(promise: Promise<unknown>, turns = 4): Promise<"pending" | "fulfilled" | "rejected"> {
  let state: "pending" | "fulfilled" | "rejected" = "pending";
  void promise.then(
    () => { state = "fulfilled"; },
    () => { state = "rejected"; },
  );
  for (let turn = 0; turn < turns; turn += 1) {
    const next = Promise.withResolvers<void>();
    setImmediate(next.resolve);
    await next.promise;
  }
  return state;
}
async function waitForAck(promise: Promise<unknown>, label: string): Promise<void> {
  await waitUntil(async () => {
    const state = await observedState(promise);
    if (state === "rejected") await promise;
    return state === "fulfilled";
  }, label);
}

function sentText(
  messages: readonly { target: { channelId: string; channelType: number }; text: string }[],
  target: { channelId: string; channelType: number },
): string {
  return messages
    .filter(({ target: actual }) =>
      actual.channelId === target.channelId && actual.channelType === target.channelType)
    .map(({ text }) => text)
    .join("\n");
}

test("receive returns before even the permission lookup starts", async () => {
  const harness = await createCoreHarness();
  const lookupStarted = Promise.withResolvers<void>();
  const releaseLookup = Promise.withResolvers<void>();
  let inReceiveCall = false;
  let lookupStartedInline: boolean | undefined;
  harness.transport.getGroupMentionPref = async () => {
    lookupStartedInline = inReceiveCall;
    lookupStarted.resolve();
    await releaseLookup.promise;
    return { effective: true };
  };

  try {
    inReceiveCall = true;
    const receipt = harness.service.receive(inbound({
      channelType: 2,
      channelId: "group-allowed",
      messageId: "ingress-sync-receive",
      text: "permission runs in the owned background operation",
    }));
    inReceiveCall = false;

    expect(receipt.ackReady).toBeInstanceOf(Promise);
    expect(lookupStartedInline).toBeUndefined();
    await lookupStarted.promise;
    expect(lookupStartedInline).toBe(false);

    releaseLookup.resolve();
    await receipt.ackReady;
    await waitForStatus(harness.service, { channelType: 2, channelId: "group-allowed" },
      status => status.state === "completed");
  } finally {
    inReceiveCall = false;
    releaseLookup.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held no-mention lookup does not hold same-chat control or another chat's work", async () => {
  const harness = await createCoreHarness();
  const lookupStarted = Promise.withResolvers<void>();
  const releaseLookup = Promise.withResolvers<void>();
  harness.transport.getGroupMentionPref = async () => {
    lookupStarted.resolve();
    await releaseLookup.promise;
    return { effective: true };
  };
  const group = { channelType: 2 as const, channelId: "group-allowed" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-independent" };

  try {
    const held = harness.service.receive(inbound({
      ...group,
      messageId: "ingress-held-mention-pref",
      text: "held authorization",
    }));
    await lookupStarted.promise;

    const status = harness.service.receive(inbound({
      ...group,
      messageId: "ingress-mentioned-status",
      text: "/status",
      mentionedUserIds: [harness.bot.uid],
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-other-chat-task",
      text: "independent chat work",
    }));

    await Promise.all([status.ackReady, ordinary.ackReady]);
    await waitUntil(
      () => sentText(harness.transport.sent, group).includes("state="),
      "same-chat status receipt",
    );
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts[0]?.text).toBe("independent chat work");
    expect(await observedState(held.ackReady)).toBe("pending");

    releaseLookup.resolve();
    await held.ackReady;
    await waitForStatus(harness.service, other, statusValue => statusValue.state === "completed");
  } finally {
    releaseLookup.resolve();
    await closeCoreHarness(harness);
  }
});

test("cancel durably tombstones a pre-authorization candidate before its delayed permission can revive it", async () => {
  const harness = await createCoreHarness();
  const lookupStarted = Promise.withResolvers<void>();
  const releaseLookup = Promise.withResolvers<void>();
  let mentionLookups = 0;
  harness.transport.getGroupMentionPref = async (_groupId, signal) => {
    mentionLookups += 1;
    lookupStarted.resolve();
    const aborted = Promise.withResolvers<never>();
    const rejectAbort = () => aborted.reject(signal?.reason ?? new Error("candidate authorization cancelled"));
    if (signal?.aborted) rejectAbort();
    else signal?.addEventListener("abort", rejectAbort, { once: true });
    await Promise.race([releaseLookup.promise, aborted.promise]);
    return { effective: true };
  };
  const target = { channelType: 2 as const, channelId: "group-allowed" };
  const candidate = inbound({
    ...target,
    messageId: "ingress-preauth-candidate",
    text: "must not revive after cancel",
  });

  try {
    const first = harness.service.receive(candidate);
    await lookupStarted.promise;
    const cancel = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-preauth-cancel",
      text: "/cancel",
      mentionedUserIds: [harness.bot.uid],
    }));
    await cancel.ackReady;
    await first.ackReady;

    const redelivery = harness.service.receive(candidate);
    await redelivery.ackReady;
    expect(mentionLookups).toBe(1);
    expect(harness.workers.prompts).toHaveLength(0);

    const database = new Database(join(harness.stateDir, "channel.sqlite"), { readonly: true });
    try {
      const row = database.query(`
        SELECT state, payload_json, ack_ready
        FROM ingress_jobs
        WHERE bot_uid = ?1
          AND channel_type = ?2
          AND channel_id = ?3
          AND message_id = ?4
      `).get(harness.bot.uid, candidate.channelType, candidate.channelId, candidate.messageId);
      expect(row).toEqual({ state: "cancelled", payload_json: null, ack_ready: 1 });
    } finally {
      database.close();
    }
  } finally {
    releaseLookup.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held attachment preparation is cancellable without blocking another chat", async () => {
  const harness = await createCoreHarness({
    attachments: { enabled: true, maxBytes: 1024 * 1024 },
  });
  const downloadStarted = Promise.withResolvers<void>();
  const releaseDownload = Promise.withResolvers<void>();
  const originalDownload = harness.transport.downloadAttachment.bind(harness.transport);
  let downloadCount = 0;
  harness.transport.downloadAttachment = async (request) => {
    downloadCount += 1;
    downloadStarted.resolve();
    const aborted = Promise.withResolvers<never>();
    const rejectAbort = () => aborted.reject(new Error("fixture attachment preparation cancelled"));
    if (request.signal?.aborted) rejectAbort();
    else request.signal?.addEventListener("abort", rejectAbort, { once: true });
    await Promise.race([releaseDownload.promise, aborted.promise]);
    return originalDownload(request);
  };
  const target = { channelType: 1 as const, channelId: "dm-ingress-attachment" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-attachment-other" };
  const attachmentMessage = inbound({
    ...target,
    messageId: "ingress-held-attachment",
    text: "inspect the attachment",
    attachments: [{
      kind: "file",
      name: "held.txt",
      size: 4,
      durationSeconds: 0,
      url: "https://cdn.example.test/held.txt",
    }],
  });
  harness.transport.attachmentBodies.set("https://cdn.example.test/held.txt", new TextEncoder().encode("held"));

  try {
    const held = harness.service.receive(attachmentMessage);
    await downloadStarted.promise;
    expect(await observedState(held.ackReady)).toBe("pending");

    const cancel = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-cancel-preparing-attachment",
      text: "/cancel",
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-attachment-other-task",
      text: "unrelated work while media is held",
    }));

    await Promise.all([cancel.ackReady, ordinary.ackReady]);
    await held.ackReady;
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "unrelated work while media is held",
    ]);
    await waitUntil(() => sentText(harness.transport.sent, target).includes("取消"), "cancel result");

    const redelivery = harness.service.receive(attachmentMessage);
    await redelivery.ackReady;
    expect(downloadCount).toBe(1);
    expect(harness.workers.prompts.some(({ text }) => text.includes("inspect the attachment"))).toBe(false);
  } finally {
    releaseDownload.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held new installs a session barrier but not a control or cross-chat barrier", async () => {
  const workers = new FakeWorkerFactory();
  const newCreateStarted = Promise.withResolvers<void>();
  const releaseNewCreate = Promise.withResolvers<void>();
  let createCalls = 0;
  workers.beforeCreate = async () => {
    createCalls += 1;
    if (createCalls !== 1) return;
    newCreateStarted.resolve();
    await releaseNewCreate.promise;
  };
  const harness = await createCoreHarness({ workers });
  const target = { channelType: 1 as const, channelId: "dm-ingress-new" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-new-other" };
  const nextCwd = join(harness.root, "new-session-cwd");
  await mkdir(nextCwd, { recursive: true });

  try {
    const switching = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-new",
      text: `/new ${nextCwd}`,
    }));
    await newCreateStarted.promise;
    await switching.ackReady;

    const status = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-status-during-new",
      text: "/status",
    }));
    const crossChat = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-cross-chat-during-new",
      text: "cross-chat work during new",
    }));
    const afterSwitch = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-after-new",
      text: "must use the replacement session",
    }));

    await Promise.all([status.ackReady, crossChat.ackReady, afterSwitch.ackReady]);
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts[0]?.text).toBe("cross-chat work during new");
    expect(harness.workers.prompts.some(({ text }) => text === "must use the replacement session")).toBe(false);
    await waitUntil(() => sentText(harness.transport.sent, target).includes("state="), "status during new");

    releaseNewCreate.resolve();
    await harness.workers.waitForPromptCount(2);
    const completed = await waitForStatus(harness.service, target,
      statusValue => statusValue.state === "completed" && statusValue.cwd === nextCwd);
    const postSwitchPrompt = harness.workers.prompts.find(({ text }) => text === "must use the replacement session");
    expect(postSwitchPrompt).toMatchObject({ cwd: nextCwd, sessionId: completed.sessionId });
  } finally {
    releaseNewCreate.resolve();
    await closeCoreHarness(harness);
  }
});

test("merge admission blocks later same-chat text before a held worktrunk probe but not control", async () => {
  const harness = await createCoreHarness();
  const mergeSourceId = "ingress-merge-probe-command";
  const thread = { channelType: 5 as const, channelId: "group-allowed____ingress-merge-probe" };
  const workspace = join(harness.root, "merge-probe-workspace");
  await mkdir(workspace, { recursive: true });
  const store = await openChannelStore(harness.stateDir);
  store.ensureBinding({
    botUid: harness.bot.uid,
    ...thread,
    cwd: workspace,
    sessionId: "ingress-merge-probe-session",
    sessionFile: null,
    cwdPinned: true,
  });
  let probeStarted = false;
  const releaseProbe = Promise.withResolvers<void>();
  const port = harness.worktreePort;
  if (!port) throw new Error("expected worktree port");
  port.worktrunk = async (signal) => {
    probeStarted = true;
    const aborted = Promise.withResolvers<never>();
    const rejectAbort = () => aborted.reject(signal?.reason ?? new Error("worktrunk probe aborted"));
    if (signal?.aborted) rejectAbort();
    else signal?.addEventListener("abort", rejectAbort, { once: true });
    await Promise.race([releaseProbe.promise, aborted.promise]);
    return { available: true, command: "wt", version: "fixture" };
  };

  try {
    const merge = harness.service.receive(inbound({
      ...thread,
      messageId: mergeSourceId,
      text: "/thread merge, regression note",
      mentionedUserIds: [harness.bot.uid],
    }));
    await merge.ackReady;
    await waitUntil(() => probeStarted, "held worktrunk probe");

    const later = harness.service.receive(inbound({
      ...thread,
      messageId: "ingress-merge-probe-later",
      text: "must stay behind admitted merge",
      mentionedUserIds: [harness.bot.uid],
    }));
    const status = harness.service.receive(inbound({
      ...thread,
      messageId: "ingress-merge-probe-status",
      text: "/status",
      mentionedUserIds: [harness.bot.uid],
    }));
    await Promise.all([later.ackReady, status.ackReady]);
    const mergeJob = store.getIngressJobBySource({
      botUid: harness.bot.uid,
      sourceKind: "recv",
      sourceId: recvIngressSourceId(thread.channelType, thread.channelId, mergeSourceId),
    });
    expect(mergeJob?.operationCheckpoint).toMatchObject({
      kind: "command",
      phase: "planning",
    });
    await waitUntil(
      () => sentText(harness.transport.sent, thread).includes("state="),
      "control result while worktrunk probe is held",
    );
    for (let turn = 0; turn < 4; turn += 1) {
      const next = Promise.withResolvers<void>();
      setImmediate(next.resolve);
      await next.promise;
    }
    expect(harness.workers.prompts.some(({ text }) => text === "must stay behind admitted merge")).toBe(false);

    releaseProbe.resolve();
    const mergeOutcome = () => store.getHostMergeLeaseBySourceId(
      harness.bot.uid,
      thread,
      mergeSourceId,
    );
    const laterTask = () => store.getTaskByMessageId(harness.bot.uid, thread, "ingress-merge-probe-later");
    // The admitted command owns the session and workspace until the host merge has a durable result.
    // Do not start the queued prompt while the test is still observing that merge transition.
    await waitUntil(
      () => {
        const lease = mergeOutcome();
        return lease?.phase === "exited" && lease.outcome?.kind === "succeeded";
      },
      "merge outcome after the held worktrunk probe",
      () => {
        const lease = mergeOutcome();
        const task = laterTask();
        const job = store.getIngressJobBySource({
          botUid: harness.bot.uid,
          sourceKind: "recv",
          sourceId: recvIngressSourceId(thread.channelType, thread.channelId, mergeSourceId),
        });
        return [
          `worktreeMerges=${harness.worktrees?.merges.length ?? "missing"}`,
          `lease=${lease ? `${lease.phase}/${lease.outcome?.kind ?? "no-outcome"}` : "missing"}`,
          `laterTask=${task?.state ?? "missing"}`,
          `command=${job?.state ?? "missing"}/${job?.operationCheckpoint?.kind === "command" ? job.operationCheckpoint.phase : "no-checkpoint"}`,
          `responses=${JSON.stringify(sentText(harness.transport.sent, thread))}`,
        ].join(", ");
      },
    );
    expect(harness.workers.prompts.some(({ text }) => text === "must stay behind admitted merge")).toBe(false);
    await waitUntil(
      () => harness.workers.prompts.some(({ text }) => text === "must stay behind admitted merge"),
      "later text after merge admission completes",
    );
    // Both same-thread inputs cancel the pending archive generation.
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
  } finally {
    releaseProbe.resolve();
    store.close();
    await closeCoreHarness(harness);
  }
});

test("a running host merge is acknowledged without blocking same-thread status or another chat", async () => {
  const harness = await createCoreHarness();
  const thread = { channelType: 5 as const, channelId: "group-allowed____ingress-merge" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-merge-other" };
  const workspace = join(harness.root, "merge-workspace");
  await mkdir(workspace, { recursive: true });
  const store = await openChannelStore(harness.stateDir);
  store.ensureBinding({
    botUid: harness.bot.uid,
    ...thread,
    cwd: workspace,
    sessionId: "ingress-merge-session",
    sessionFile: null,
    cwdPinned: true,
  });
  let mergeStarted = false;
  const releaseMerge = Promise.withResolvers<void>();
  const port = harness.worktreePort;
  if (!port) throw new Error("expected worktree port");
  port.merge = async (request, signal) => {
    request.lifecycle?.beforeSpawn(request.cwd);
    request.lifecycle?.onSpawn({
      pid: 0x7fff_fffe,
      pgid: 0x7fff_fffe,
      identity: "pid=2147483646;start=ingress-fixture",
      cwd: request.cwd,
    });
    mergeStarted = true;
    await releaseMerge.promise;
    request.lifecycle?.onConfirmedExit();
    if (signal?.aborted) throw signal.reason ?? new Error("merge aborted");
    return {
      branch: "ingress-branch",
      target: request.target ?? "main",
      squashed: false,
      rebased: false,
      committed: true,
      removed: request.remove !== false,
    };
  };

  try {
    const merge = harness.service.receive(inbound({
      ...thread,
      messageId: "ingress-held-merge",
      text: "/thread merge",
      mentionedUserIds: [harness.bot.uid],
    }));
    await merge.ackReady;
    await waitUntil(() => mergeStarted, "held host merge process");

    const status = harness.service.receive(inbound({
      ...thread,
      messageId: "ingress-status-during-merge",
      text: "/status",
      mentionedUserIds: [harness.bot.uid],
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-other-during-merge",
      text: "ordinary work during merge",
    }));

    await Promise.all([status.ackReady, ordinary.ackReady]);
    await waitUntil(
      () => harness.workers.prompts.length >= 1,
      "other-chat worker during held merge",
    );
    expect(harness.workers.prompts[0]?.text).toBe("ordinary work during merge");
    await waitUntil(() => sentText(harness.transport.sent, thread).includes("state="), "status during merge");

    releaseMerge.resolve();
    await waitUntil(() => {
      const lease = store.getHostMergeLeaseBySourceId(
        harness.bot.uid,
        thread,
        "ingress-held-merge",
      );
      return lease?.phase === "exited" && lease.outcome?.kind === "succeeded";
    }, "host merge outcome after release");
    // The same-thread status input cancels archival even though the merge succeeds.
    expect(harness.transport.managementCalls.filter(({ action }) => action === "thread-archive")).toEqual([]);
  } finally {
    releaseMerge.resolve();
    store.close();
    await closeCoreHarness(harness);
  }
});

test("a held group-member lookup keeps ACK, same-chat control, and another chat independent", async () => {
  const harness = await createCoreHarness();
  const group = { channelType: 2 as const, channelId: "group-allowed" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-member-independent" };
  let memberLookupStarted = false;
  const releaseMembers = Promise.withResolvers<GroupMember[]>();
  harness.transport.getGroupMembers = async () => {
    memberLookupStarted = true;
    return await releaseMembers.promise;
  };

  try {
    const held = harness.service.receive(inbound({
      ...group,
      messageId: "ingress-held-member-fetch",
      text: "held member lookup task",
      mentionedUserIds: [harness.bot.uid],
    }));
    await waitUntil(() => memberLookupStarted, "held group-member lookup starts");
    await waitForAck(held.ackReady, "member-fetch message ACK while lookup is held");

    const status = harness.service.receive(inbound({
      ...group,
      messageId: "ingress-member-fetch-status",
      text: "/status",
      mentionedUserIds: [harness.bot.uid],
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-member-fetch-other",
      text: "independent work during member fetch",
    }));
    await Promise.all([
      waitForAck(status.ackReady, "same-chat status ACK during member lookup"),
      waitForAck(ordinary.ackReady, "other-chat task ACK during member lookup"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, group).includes("state="),
      "same-chat status while member lookup is held",
    );
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "independent work during member fetch",
    ]);

    releaseMembers.resolve([]);
    await waitForStatus(harness.service, group, state => state.state === "completed");
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "independent work during member fetch",
      "held member lookup task",
    ]);
  } finally {
    releaseMembers.resolve([]);
    await closeCoreHarness(harness);
  }
});

test("a held /switch model probe allows same-chat control and another chat's task", async () => {
  const harness = await createCoreHarness();
  const same = { channelType: 1 as const, channelId: "dm-ingress-switch-probe" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-switch-other" };
  let probeStarted = false;
  const releaseProbe = Promise.withResolvers<void>();
  let holdFirstCreate = true;
  harness.workers.beforeCreate = async () => {
    if (!holdFirstCreate) return;
    holdFirstCreate = false;
    probeStarted = true;
    await releaseProbe.promise;
  };

  try {
    const probe = harness.service.receive(inbound({
      ...same,
      messageId: "ingress-held-switch-probe",
      text: "/switch",
    }));
    await waitUntil(() => probeStarted, "held /switch model probe starts");
    await waitForAck(probe.ackReady, "/switch message ACK while model probe is held");

    const status = harness.service.receive(inbound({
      ...same,
      messageId: "ingress-switch-probe-status",
      text: "/status",
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-switch-probe-other",
      text: "independent task during switch probe",
    }));
    await Promise.all([
      waitForAck(status.ackReady, "same-chat status ACK during model probe"),
      waitForAck(ordinary.ackReady, "other-chat task ACK during model probe"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, same).includes("state="),
      "same-chat status while model probe is held",
    );
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "independent task during switch probe",
    ]);

    releaseProbe.resolve();
    await waitUntil(
      () => sentText(harness.transport.sent, same).includes("fixture/default"),
      "model catalog after releasing /switch probe",
    );
    await waitForStatus(harness.service, other, state => state.state === "completed");
  } finally {
    releaseProbe.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held intercepting custom handler allows same-chat control and another chat's task", async () => {
  let handlerStarted = false;
  const releaseHandler = Promise.withResolvers<void>();
  let handlerFinished = false;
  const handler: ChannelCommandHandler = {
    name: "slow",
    intercept: true,
    async handle() {
      handlerStarted = true;
      await releaseHandler.promise;
      handlerFinished = true;
    },
  };
  const harness = await createCoreHarness({ commandHandlers: [handler] });
  const same = { channelType: 1 as const, channelId: "dm-ingress-custom-handler" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-custom-handler-other" };

  try {
    const held = harness.service.receive(inbound({
      ...same,
      messageId: "ingress-held-custom-handler",
      text: "/slow wait",
    }));
    await waitUntil(() => handlerStarted, "held custom handler starts");
    await waitForAck(held.ackReady, "custom-handler message ACK while handler is held");

    const status = harness.service.receive(inbound({
      ...same,
      messageId: "ingress-custom-handler-status",
      text: "/status",
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-custom-handler-other",
      text: "independent task during custom handler",
    }));
    await Promise.all([
      waitForAck(status.ackReady, "same-chat status ACK during custom handler"),
      waitForAck(ordinary.ackReady, "other-chat task ACK during custom handler"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, same).includes("state="),
      "same-chat status while custom handler is held",
    );
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual([
      "independent task during custom handler",
    ]);

    releaseHandler.resolve();
    await waitUntil(() => handlerFinished, "custom handler finishes after release");
    await waitForStatus(harness.service, other, state => state.state === "completed");
  } finally {
    releaseHandler.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held native /move keeps its session barrier without blocking control or another chat", async () => {
  const workers = new FakeWorkerFactory();
  const harness = await createCoreHarness({ workers });
  const target = { channelType: 1 as const, channelId: "dm-ingress-held-move" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-held-move-other" };
  const initialCwd = join(harness.root, "move-initial-cwd");
  const movedCwd = join(harness.root, "move-target-cwd");
  await Promise.all([initialCwd, movedCwd].map(path => mkdir(path, { recursive: true })));
  const store = await openChannelStore(harness.stateDir);
  let moveStarted = false;
  const releaseMove = Promise.withResolvers<void>();
  const createWorker = workers.create.bind(workers);
  workers.create = async options => {
    const worker = await createWorker(options);
    const prompt = worker.prompt.bind(worker);
    return new Proxy(worker, {
      get(targetWorker, property) {
        if (property === "prompt") {
          return async (...args: Parameters<typeof worker.prompt>) => {
            if (args[0].startsWith("/move ")) {
              moveStarted = true;
              await releaseMove.promise;
            }
            return await prompt(...args);
          };
        }
        return Reflect.get(targetWorker, property, targetWorker);
      },
    });
  };

  try {
    const initial = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-move-initial",
      text: `/new ${initialCwd}`,
    }));
    await waitForAck(initial.ackReady, "initial /new session setup ACK");
    await waitUntil(
      () => {
        const binding = store.getBinding(harness.bot.uid, target);
        return binding !== null && binding.sessionFile !== null;
      },
      "initial session before native move",
    );

    const move = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-native-move",
      text: `/move ${movedCwd}`,
    }));
    await waitUntil(() => moveStarted, "held native /move prompt starts");
    await waitForAck(move.ackReady, "/move ACK while native move is held");
    const queued = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-move-queued-text",
      text: "same-chat text after native move",
    }));
    const status = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-move-status",
      text: "/status",
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-held-move-other",
      text: "independent work during native move",
    }));
    await Promise.all([
      waitForAck(queued.ackReady, "queued same-chat task ACK during native move"),
      waitForAck(status.ackReady, "same-chat status ACK during native move"),
      waitForAck(ordinary.ackReady, "other-chat task ACK during native move"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, target).includes("state="),
      "same-chat status during native move",
    );
    await waitUntil(
      () => workers.prompts.some(({ text }) => text === "independent work during native move"),
      "independent task during native move",
    );
    expect(workers.prompts.some(({ text }) => text === "same-chat text after native move")).toBe(false);

    releaseMove.resolve();
    await waitUntil(
      () => store.getBinding(harness.bot.uid, target)?.cwd === movedCwd,
      "session binding after native move",
    );
    await waitUntil(
      () => workers.prompts.some(({ text, cwd }) =>
        text === "same-chat text after native move" && cwd === movedCwd,
      ),
      "queued same-chat text after native move",
    );
    await waitForStatus(harness.service, target, state => state.state === "completed");
  } finally {
    releaseMove.resolve();
    store.close();
    await closeCoreHarness(harness);
  }
});

test("untrusted group messages and bot echoes never persist ingress bodies", async () => {
  const harness = await createCoreHarness();
  const rejected = [
    inbound({
      channelType: 2,
      channelId: "group-allowed",
      messageId: "ingress-untrusted-member-body",
      senderId: "untrusted-member",
      text: "must not reach durable ingress storage",
    }),
    inbound({
      channelType: 2,
      channelId: "group-denied",
      messageId: "ingress-unallowed-group-body",
      mentionedUserIds: [harness.bot.uid],
      text: "unallowed group body",
    }),
    inbound({
      channelType: 1,
      channelId: "dm-owner",
      messageId: "ingress-bot-echo-body",
      senderId: harness.bot.uid,
      text: "bot echo body",
    }),
  ];

  try {
    for (const message of rejected) await harness.service.submitInbound(message);

    const database = new Database(join(harness.stateDir, "channel.sqlite"), { readonly: true });
    try {
      const messageIds = rejected.map(message => message.messageId);
      const ingressRows = database.query(`
        SELECT message_id, payload_json
        FROM ingress_jobs
        WHERE bot_uid = ? AND message_id IN (?, ?, ?)
      `).all(harness.bot.uid, ...messageIds) as Array<{ message_id: string; payload_json: string | null }>;
      const tasks = database.query(`
        SELECT message_id
        FROM tasks
        WHERE bot_uid = ? AND message_id IN (?, ?, ?)
      `).all(harness.bot.uid, ...messageIds);
      expect(ingressRows.filter(row => row.payload_json !== null)).toEqual([]);
      expect(tasks).toEqual([]);
      expect(harness.workers.prompts).toEqual([]);
    } finally {
      database.close();
    }
  } finally {
    await closeCoreHarness(harness);
  }
});

test("a held BTW request does not block ingress, same-chat control, or another chat", async () => {
  const harness = await createCoreHarness();
  const target = { channelType: 1 as const, channelId: "dm-ingress-held-btw" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-held-btw-other" };
  const btwStarted = Promise.withResolvers<void>();
  const releaseBtw = Promise.withResolvers<void>();
  let btwFinished = false;
  harness.workers.btwHandler = async () => {
    btwStarted.resolve();
    await releaseBtw.promise;
    btwFinished = true;
    return "held BTW answer";
  };

  try {
    const initial = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-btw-session",
      text: "create a session for BTW",
    }));
    await initial.ackReady;
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, target, state => state.state === "completed");

    const btw = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-btw-request",
      text: "/btw a held side question",
    }));
    await waitForAck(btw.ackReady, "held BTW ingress ACK");
    await btwStarted.promise;

    const status = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-btw-status",
      text: "/status",
    }));
    const ordinary = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-held-btw-independent",
      text: "independent task during BTW",
    }));
    await Promise.all([
      waitForAck(status.ackReady, "same-chat control ACK during held BTW"),
      waitForAck(ordinary.ackReady, "other-chat task ACK during held BTW"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, target).includes("state="),
      "same-chat status during held BTW",
    );
    await harness.workers.waitForPromptCount(2);
    expect(harness.workers.prompts.at(-1)?.text).toBe("independent task during BTW");
    expect(btwFinished).toBe(false);

    releaseBtw.resolve();
    await waitUntil(
      () => sentText(harness.transport.sent, target).includes("held BTW answer"),
      "held BTW answer after release",
    );
    expect(btwFinished).toBe(true);
    await waitForStatus(harness.service, other, state => state.state === "completed");
  } finally {
    releaseBtw.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held fork worker stop does not block ingress, same-chat control, or another chat", async () => {
  const workers = new ForkTestWorkerFactory();
  workers.holdForkStop = true;
  const transport = new ForkTestTransport();
  const harness = await createCoreHarness({
    transport,
    workers,
    allowedGroupIds: [FORK_GROUP.channelId],
  });
  const other = { channelType: 1 as const, channelId: "dm-ingress-held-fork-other" };
  const forkMessage = ownerMessage(harness, FORK_GROUP, "ingress-held-fork-command", "/fork ingress review");

  try {
    const initial = harness.service.receive(ownerMessage(
      harness,
      FORK_GROUP,
      "ingress-held-fork-session",
      "create a source session for fork",
    ));
    await waitForAck(initial.ackReady, "source session ACK before held fork");
    await harness.workers.waitForPromptCount(1);
    await waitForStatus(harness.service, FORK_GROUP, state => state.state === "completed");

    const fork = harness.service.receive(forkMessage);
    await waitForAck(fork.ackReady, "held fork command ACK");
    await waitForForkBoundary(workers.forkStopStarted.promise, "held fork candidate worker stop");
    expect(transport.createAttempts).toBe(0);

    const status = harness.service.receive(ownerMessage(
      harness,
      FORK_GROUP,
      "ingress-held-fork-status",
      "/status",
    ));
    const independent = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-held-fork-independent",
      text: "independent task during fork",
    }));
    await Promise.all([
      waitForAck(status.ackReady, "same-chat control ACK during held fork"),
      waitForAck(independent.ackReady, "other-chat task ACK during held fork"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, FORK_GROUP).includes("state="),
      "same-chat status during held fork",
    );
    await harness.workers.waitForPromptCount(2);
    expect(harness.workers.prompts.at(-1)?.text).toBe("independent task during fork");
    expect(transport.createAttempts).toBe(0);

    workers.releaseForkStop.resolve();
    await waitUntil(
      () => transport.createAttempts === 1,
      "fork thread creation after the held worker stop",
    );
    const store = await openChannelStore(harness.stateDir);
    try {
      await waitUntil(
        () => store.listThreadForks(harness.bot.uid).some(record =>
          record.sourceChannelId === FORK_GROUP.channelId
          && record.name === "ingress review"
          && record.phase === "ready"),
        "durable fork completion after the held worker stop",
      );
    } finally {
      store.close();
    }
    await waitForStatus(harness.service, other, state => state.state === "completed");
  } finally {
    workers.releaseForkStop.resolve();
    await closeCoreHarness(harness);
  }
});

test("a held native commit worker does not block ingress, same-chat control, or another chat", async () => {
  class HeldCommitWorkers extends FakeWorkerFactory {
    runEntered = false;
    runFinished = false;
    runCalls = 0;
    readonly releaseCommit = Promise.withResolvers<void>();

    override async createCommit(options: CommitWorkerOptions): Promise<CommitWorker> {
      options.onSpawn({
        pid: 930_000,
        pgid: 930_000,
        identity: "ingress-held-native-commit",
        cwd: options.cwd,
      });
      return {
        run: async () => {
          this.runEntered = true;
          this.runCalls += 1;
          await this.releaseCommit.promise;
          this.runFinished = true;
          return {
            exitCode: 0,
            headBefore: "a".repeat(40),
            headAfter: "b".repeat(40),
          };
        },
        stop: async () => true,
      };
    }
  }

  const workers = new HeldCommitWorkers();
  const harness = await createCoreHarness({ workers });
  const target = { channelType: 1 as const, channelId: "dm-ingress-held-native-commit" };
  const other = { channelType: 1 as const, channelId: "dm-ingress-held-native-commit-other" };
  const repo = join(harness.root, "native-commit-repo");

  try {
    await mkdir(repo, { recursive: true });
    const runGit = async (...args: string[]): Promise<void> => {
      const child = Bun.spawn(["git", ...args], {
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
      });
      const stderr = await new Response(child.stderr).text();
      const exitCode = await child.exited;
      if (exitCode !== 0) throw new Error(`git ${args.join(" ")} failed: ${stderr}`);
    };
    await runGit("init", "-q", repo);
    await runGit("-C", repo, "config", "user.name", "Ingress Native Commit Fixture");
    await runGit("-C", repo, "config", "user.email", "ingress-commit@example.invalid");
    await writeFile(join(repo, "baseline.txt"), "native commit ingress fixture\n");
    await runGit("-C", repo, "add", "baseline.txt");
    await runGit("-C", repo, "commit", "-q", "-m", "ingress commit baseline");
    const cwd = await realpath(repo);
    const store = await openChannelStore(harness.stateDir);
    try {
      store.ensureBinding({
        botUid: harness.bot.uid,
        ...target,
        sessionId: "ingress-held-native-commit-session",
        cwd,
        sessionFile: null,
        cwdPinned: true,
      });
    } finally {
      store.close();
    }

    const commit = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-native-commit-command",
      text: "/commit",
    }));
    await waitForAck(commit.ackReady, "native commit ACK while its worker is held");
    await waitUntil(() => workers.runEntered, "native commit worker run begins");

    const status = harness.service.receive(inbound({
      ...target,
      messageId: "ingress-held-native-commit-status",
      text: "/status",
    }));
    const independent = harness.service.receive(inbound({
      ...other,
      messageId: "ingress-held-native-commit-independent",
      text: "independent task during native commit",
    }));
    await Promise.all([
      waitForAck(status.ackReady, "same-chat control ACK during native commit"),
      waitForAck(independent.ackReady, "other-chat task ACK during native commit"),
    ]);
    await waitUntil(
      () => sentText(harness.transport.sent, target).includes("state="),
      "same-chat status during native commit",
    );
    await harness.workers.waitForPromptCount(1);
    expect(harness.workers.prompts[0]?.text).toBe("independent task during native commit");
    expect(workers.runFinished).toBe(false);

    workers.releaseCommit.resolve();
    await waitUntil(
      () => workers.runFinished && sentText(harness.transport.sent, target).includes("bbbbbbbb"),
      "native commit result after releasing its worker",
    );
    expect(workers.runCalls).toBe(1);
    await waitForStatus(harness.service, other, state => state.state === "completed");
  } finally {
    workers.releaseCommit.resolve();
    await closeCoreHarness(harness);
  }
});
