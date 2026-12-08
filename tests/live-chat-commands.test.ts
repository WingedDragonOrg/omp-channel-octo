import { expect, test } from "bun:test";
import type { ChannelService, ChatTarget, ChatCommandsSnapshot } from "../src/contracts.ts";
import { FakeWorkerFactory, inbound } from "./fixtures/core-fakes.ts";
import { createCommandCatalogHarness, createCommandWorkerFactory } from "./command-catalog-test-seam.ts";


async function waitForSettledChatCommands(
  service: ChannelService,
  target: ChatTarget,
): Promise<ChatCommandsSnapshot | null> {
  const deadline = performance.now() + 10_000;
  while (performance.now() < deadline) {
    const snapshot = await service.chatCommandsSnapshot(target, new AbortController().signal);
    if (snapshot?.refreshing !== true) return snapshot;
    await Bun.sleep(10);
  }
  throw new Error("live command catalog refresh did not settle within 10 seconds");
}

test("command requests return channel suggestions immediately and single-flight the exact live worker refresh", async () => {
  const turnStarted = Promise.withResolvers<void>();
  const releaseTurn = Promise.withResolvers<void>();
  const catalogStarted = Promise.withResolvers<void>();
  const releaseCatalog = Promise.withResolvers<void>();
  const workers = new FakeWorkerFactory(async () => {
    turnStarted.resolve();
    await releaseTurn.promise;
  });
  let current = "first-live-command";
  let catalogReads = 0;
  const factory = createCommandWorkerFactory(workers, async () => {
    catalogReads += 1;
    catalogStarted.resolve();
    await releaseCatalog.promise;
    return [{ name: current, source: "file" }];
  });
  const harness = await createCommandCatalogHarness({ workerFactory: factory });
  const target = { channelType: 1, channelId: "owner-1" } as const;
  const service = harness.service as ChannelService;
  try {
    await service.submitInbound(inbound({ ...target, senderId: "owner-1", messageId: "live-catalog", text: "hold" }));
    await turnStarted.promise;
    const first = await service.chatCommandsSnapshot(target, new AbortController().signal);
    await catalogStarted.promise;
    expect(first?.refreshing).toBe(true);
    expect(first?.commands.some(command => command.source === "channel")).toBe(true);

    current = "updated-live-command";
    const second = await service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(second?.refreshing).toBe(true);
    expect(second?.commands.some(command => command.name === "updated-live-command")).toBe(false);
    expect(workers.workers).toHaveLength(1);
    expect(catalogReads).toBe(1);

    releaseCatalog.resolve();
    const settled = await waitForSettledChatCommands(service, target);
    expect(settled?.commands.some(command => command.name === "updated-live-command")).toBe(true);
    expect(settled?.refreshing).toBe(false);
    expect(workers.workers).toHaveLength(1);
    expect(workers.workers[0]?.stopped).toBe(false);

    const cached = await service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(cached?.commands.some(command => command.name === "updated-live-command")).toBe(true);
    expect(cached?.refreshing).toBe(false);
    expect(catalogReads).toBe(1);
  } finally {
    releaseCatalog.resolve();
    releaseTurn.resolve();
    await harness.close();
  }
});
