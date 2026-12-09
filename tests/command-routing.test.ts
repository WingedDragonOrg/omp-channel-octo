import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import type {
  ChannelCommandContext,
  ChannelCommandHandler,
  ChannelService,
  CoreServiceConfig,
} from "../src/contracts";
import { createChannelService } from "../src/service";
import {
  FakeTransport,
  FakeWorkerFactory,
  inbound,
  readIngressJob,
  submitAndWaitForIngressHandoff,
  waitForIngressJob,
  waitForStatus,
} from "./fixtures/core-fakes";
import { createTestRegistrationGuard } from "./fixtures/test-registration-guard.ts";

interface RoutingFixture {
  root: string;
  config: CoreServiceConfig;
  transport: FakeTransport;
  workers: FakeWorkerFactory;
}

interface RoutingHarness extends RoutingFixture {
  service: ChannelService;
}

async function createRoutingFixture(): Promise<RoutingFixture> {
  const root = await mkdtemp(join(tmpdir(), "omp-channel-octo-command-routing-"));
  await mkdir(join(root, "state"), { recursive: true });
  const bot = {
    uid: `bot-command-routing-${basename(root)}`,
    name: "Fixture Bot",
  };
  const transport = new FakeTransport({ bot });
  const workers = new FakeWorkerFactory();
  const config: CoreServiceConfig = {
    ownerId: "owner-1",
    allowedGroupIds: ["group-allowed"],
    stateDir: join(root, "state"),
    homeDir: root,
  };
  return { root, config, transport, workers };
}

async function openRoutingHarness(
  commandHandlers: readonly ChannelCommandHandler[] = [],
): Promise<RoutingHarness> {
  const fixture = await createRoutingFixture();
  const service = await createChannelService({
    config: fixture.config,
    transport: fixture.transport,
    workerFactory: fixture.workers,
    botRegistration: createTestRegistrationGuard(),
    commandHandlers,
  });
  await service.start();
  return { ...fixture, service };
}

async function closeRoutingHarness(harness: RoutingHarness): Promise<void> {
  await harness.service.stop();
  await rm(harness.root, { recursive: true, force: true });
}

function ingressObserver(harness: RoutingHarness) {
  return {
    service: harness.service,
    stateDir: harness.config.stateDir,
    bot: harness.transport.bot,
  };
}

async function submitAndWaitForHandoff(
  harness: RoutingHarness,
  message: ReturnType<typeof inbound>,
): Promise<void> {
  await submitAndWaitForIngressHandoff(ingressObserver(harness), message);
}

async function submitWithoutIngress(
  harness: RoutingHarness,
  message: ReturnType<typeof inbound>,
): Promise<void> {
  await harness.service.submitInbound(message);
  expect(await readIngressJob(ingressObserver(harness), message)).toBeNull();
}

test("forwards an unknown slash command to the worker without rewriting its text", async () => {
  const harness = await openRoutingHarness();
  try {
    const message = inbound({
      messageId: "routing-unknown-slash",
      text: "  /compact   --from-user  ",
    });

    await submitAndWaitForHandoff(harness, message);
    await harness.workers.waitForPromptCount(1);

    expect(harness.workers.prompts).toHaveLength(1);
    expect(harness.workers.prompts[0]?.text).toBe(message.text);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("an intercepting handler consumes the command without starting an OMP prompt", async () => {
  const contexts: ChannelCommandContext[] = [];
  const handler: ChannelCommandHandler = {
    name: "  CoMpAcT  ",
    intercept: true,
    async handle(context) {
      contexts.push(context);
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const message = inbound({
      messageId: "routing-intercept",
      text: "/COMPACT --dry-run",
    });

    await submitAndWaitForHandoff(harness, message);

    expect(contexts).toHaveLength(1);
    expect(contexts[0]).toMatchObject({
      message,
      name: "compact",
      argument: "--dry-run",
    });
    expect(harness.workers.prompts).toHaveLength(0);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("a non-intercepting handler observes the command while the worker receives the original text", async () => {
  const contexts: ChannelCommandContext[] = [];
  const handler: ChannelCommandHandler = {
    name: "compact",
    intercept: false,
    async handle(context) {
      contexts.push(context);
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const message = inbound({
      messageId: "routing-observe",
      text: "\t/CoMpAcT   --scope local  ",
    });

    await submitAndWaitForHandoff(harness, message);
    await harness.workers.waitForPromptCount(1);

    expect(contexts).toHaveLength(1);
    expect(contexts[0]).toMatchObject({
      message,
      name: "compact",
      argument: "--scope local",
    });
    expect(harness.workers.prompts[0]?.text).toBe(message.text);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("a failing non-intercepting handler does not block the original prompt", async () => {
  let calls = 0;
  const handler: ChannelCommandHandler = {
    name: "compact",
    intercept: false,
    async handle() {
      calls += 1;
      throw new Error("observer failure");
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const message = inbound({
      messageId: "routing-observe-failure",
      text: " /compact   --keep-spaces ",
    });

    await submitAndWaitForHandoff(harness, message);
    await harness.workers.waitForPromptCount(1);

    expect(calls).toBe(1);
    expect(harness.workers.prompts[0]?.text).toBe(message.text);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("duplicate delivery invokes a non-intercepting handler and task only once", async () => {
  const contexts: ChannelCommandContext[] = [];
  const handler: ChannelCommandHandler = {
    name: "compact",
    intercept: false,
    async handle(context) {
      contexts.push(context);
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const message = inbound({
      messageId: "routing-duplicate",
      text: "/compact --once",
    });

    await Promise.all([
      submitAndWaitForHandoff(harness, message),
      submitAndWaitForHandoff(harness, { ...message }),
    ]);
    await harness.workers.waitForPromptCount(1);

    expect(contexts).toHaveLength(1);
    expect(harness.workers.prompts).toHaveLength(1);
    expect(harness.workers.prompts[0]?.text).toBe(message.text);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("an intercepting handler failure remains unknown and cannot replay an uncertain side effect", async () => {
  let calls = 0;
  const handler: ChannelCommandHandler = {
    name: "compact",
    intercept: true,
    async handle() {
      calls += 1;
      if (calls === 1) throw new Error("temporary handler failure");
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const message = inbound({
      messageId: "routing-intercept-retry",
      text: "/compact --retry",
    });

    await harness.service.submitInbound(message).catch(() => undefined);
    await waitForIngressJob(ingressObserver(harness), message, {
      predicate: job => job.state === "unknown",
      rejectStates: [],
      description: "uncertain intercepting-command dispatch",
    });
    expect(harness.workers.prompts).toHaveLength(0);

    await harness.service.submitInbound({ ...message }).catch(() => undefined);

    expect(await readIngressJob(ingressObserver(harness), message)).toMatchObject({ state: "unknown" });
    expect(calls).toBe(1);
    expect(harness.workers.prompts).toHaveLength(0);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("built-in commands remain hard-intercepted and never reach the worker", async () => {
  const harness = await openRoutingHarness();
  try {
    await submitAndWaitForHandoff(
      harness,
      inbound({ messageId: "routing-built-in-status", text: "/STATUS" }),
    );

    expect(harness.workers.prompts).toHaveLength(0);
    await waitForStatus(
      harness.service,
      { channelId: "dm-owner", channelType: 1 },
      (status) => status.state === "none",
    );
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("watch control is a built-in owner command, not an OMP slash task", async () => {
  const harness = await openRoutingHarness();
  try {
    const message = inbound({ messageId: "routing-watch-list", text: "/watch list" });
    await submitAndWaitForHandoff(harness, message);
    await harness.transport.waitForRemoteText(({ text }) => /watch|监控|观察/iu.test(text));

    expect(harness.workers.prompts).toHaveLength(0);
    expect(harness.transport.sent.some(({ text }) => /watch|监控|观察/iu.test(text))).toBe(true);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("custom handlers cannot bypass owner, group, mention, or message-id validation", async () => {
  const contexts: ChannelCommandContext[] = [];
  const handler: ChannelCommandHandler = {
    name: "compact",
    intercept: false,
    async handle(context) {
      contexts.push(context);
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const rejected = [
      inbound({
        messageId: "routing-denied-dm",
        senderId: "other-user",
        text: "/compact denied",
      }),
      inbound({
        messageId: "routing-denied-group-member",
        channelId: "group-allowed",
        channelType: 2,
        senderId: "other-user",
        mentionedUserIds: [harness.transport.bot.uid],
        text: "/compact denied",
      }),
      inbound({
        messageId: "routing-denied-group-id",
        channelId: "group-denied",
        channelType: 2,
        mentionedUserIds: [harness.transport.bot.uid],
        text: "/compact denied",
      }),
      inbound({
        messageId: "routing-denied-group-mention",
        channelId: "group-allowed",
        channelType: 2,
        text: "/compact denied",
      }),
      inbound({
        messageId: " ",
        text: "/compact denied",
      }),
    ];
    for (const message of rejected) {
      await submitWithoutIngress(harness, message);
    }

    expect(contexts).toHaveLength(0);
    expect(harness.workers.prompts).toHaveLength(0);
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("a member's command earns one throttled notice and never reaches a handler, the worker or a task", async () => {
  const contexts: ChannelCommandContext[] = [];
  const handler: ChannelCommandHandler = {
    name: "compact",
    intercept: false,
    async handle(context) {
      contexts.push(context);
    },
  };
  const harness = await openRoutingHarness([handler]);
  try {
    const first = inbound({
      messageId: "routing-member-command-1",
      channelId: "group-allowed",
      channelType: 2,
      senderId: "other-user",
      mentionedUserIds: [harness.transport.bot.uid],
      text: "/compact denied",
    });
    await submitWithoutIngress(harness, first);
    const notice = await harness.transport.waitForRemoteText(({ text }) => text.includes("命令仅 owner 可用"));
    expect(notice.target).toMatchObject({ channelId: "group-allowed", channelType: 2 });

    // The window is open for this chat: a second command and a replay of the first stay silent.
    await submitWithoutIngress(harness, inbound({
      messageId: "routing-member-command-2",
      channelId: "group-allowed",
      channelType: 2,
      senderId: "other-user",
      mentionedUserIds: [harness.transport.bot.uid],
      text: "/status",
    }));
    await submitWithoutIngress(harness, { ...first });

    expect(contexts).toHaveLength(0);
    expect(harness.workers.prompts).toHaveLength(0);
    expect(
      harness.transport.sent.filter(({ text }) => text.includes("命令仅 owner 可用")),
    ).toHaveLength(1);
    expect((await harness.service.status({ channelId: "group-allowed", channelType: 2 })).state).toBe("none");
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("a non-owner ratchet command follows the owner-only slash-command authorization", async () => {
  const harness = await openRoutingHarness();
  try {
    const target = { channelId: "group-allowed", channelType: 2 as const };
    const message = inbound({
      messageId: "routing-ratchet-member-command",
      ...target,
      senderId: "other-user",
      mentionedUserIds: [harness.transport.bot.uid],
      text: "/ratchet eval fixture-flow",
    });
    const noticePromise = harness.transport.waitForRemoteText(({ target: sentTarget, text }) =>
      sentTarget.channelId === target.channelId
      && sentTarget.channelType === target.channelType
      && text.includes("命令仅 owner 可用"));

    await submitWithoutIngress(harness, message);
    expect((await noticePromise).target).toMatchObject(target);
    expect(harness.workers.prompts).toHaveLength(0);
    expect((await harness.service.status(target)).state).toBe("none");
  } finally {
    await closeRoutingHarness(harness);
  }
});

test("handler registration rejects blank names and normalized duplicates", async () => {
  const fixture = await createRoutingFixture();
  try {
    const baseOptions = {
      config: fixture.config,
      transport: fixture.transport,
      workerFactory: fixture.workers,
      botRegistration: createTestRegistrationGuard(),
    };
    await expect(
      createChannelService({
        ...baseOptions,
        commandHandlers: [{ name: "  ", intercept: true, handle: async () => {} }],
      }),
    ).rejects.toThrow();
    await expect(
      createChannelService({
        ...baseOptions,
        commandHandlers: [
          { name: "Compact", intercept: true, handle: async () => {} },
          { name: " compact ", intercept: false, handle: async () => {} },
        ],
      }),
    ).rejects.toThrow();
  } finally {
    await rm(fixture.root, { recursive: true, force: true });
  }
});
