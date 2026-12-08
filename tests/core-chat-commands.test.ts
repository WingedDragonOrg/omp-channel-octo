import { existsSync } from "node:fs";
import { mkdir, realpath, rm } from "node:fs/promises";
import { join } from "node:path";
import { expect, test } from "bun:test";
import type { ChatTarget } from "../src/contracts.ts";
import type { ChannelStore } from "../src/store/index.ts";
import {
  createCommandCatalogHarness,
  type CommandCatalogHarness,
  type TestChatCommandsSnapshot,
  type TestOmpAvailableCommand,
} from "./command-catalog-test-seam";
async function nextEventLoopTurn(): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setImmediate(resolve);
  await promise;
}


async function waitForSettledChatCommands(
  service: CommandCatalogHarness["service"],
  target: ChatTarget,
  signal: AbortSignal = new AbortController().signal,
): Promise<TestChatCommandsSnapshot | null> {
  const deadline = performance.now() + 10_000;
  while (performance.now() < deadline) {
    const snapshot = await service.chatCommandsSnapshot(target, signal);
    if (snapshot?.refreshing !== true) return snapshot;
    await Bun.sleep(10);
  }
  throw new Error("command catalog refresh did not settle within 10 seconds");
}

function seedBinding(
  store: ChannelStore,
  botUid: string,
  target: ChatTarget,
  cwd: string,
  sessionId = `session-${target.channelId}`,
): void {
  store.ensureBinding({ botUid, ...target, sessionId, sessionFile: null, cwd, cwdPinned: true });
}

test("command suggestions show channel routes immediately and discover the exact enabled chat cwd in the background", async () => {
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["project-chat-a", "project-chat-b"],
    availableCommands: async ({ cwd }) => [{
      name: cwd.endsWith("project-a") ? "project-a-only" : "project-b-only",
      source: "file",
    }],
  });
  const projectA = join(harness.root, "project-a");
  const projectB = join(harness.root, "project-b");
  await mkdir(projectA, { recursive: true });
  await mkdir(projectB, { recursive: true });
  const targetA = { channelType: 2, channelId: "project-chat-a" } as const;
  const targetB = { channelType: 2, channelId: "project-chat-b" } as const;
  seedBinding(harness.store, harness.bot.uid, targetA, projectA);
  seedBinding(harness.store, harness.bot.uid, targetB, projectB);

  try {
    const beforeA = harness.store.getBinding(harness.bot.uid, targetA);
    const beforeB = harness.store.getBinding(harness.bot.uid, targetB);
    const signal = new AbortController().signal;
    const loadingA = await harness.service.chatCommandsSnapshot(targetA, signal);
    const loadingB = await harness.service.chatCommandsSnapshot(targetB, signal);
    expect(loadingA?.refreshing).toBe(true);
    expect(loadingB?.refreshing).toBe(true);
    expect(loadingA?.commands.some(command => command.source === "channel")).toBe(true);

    const snapshotA = await waitForSettledChatCommands(harness.service, targetA, signal);
    const snapshotB = await waitForSettledChatCommands(harness.service, targetB, signal);
    expect(snapshotA?.commands).toContainEqual({ name: "project-a-only", source: "omp" });
    expect(snapshotA?.commands.some(command => command.name === "project-b-only")).toBe(false);
    expect(snapshotB?.commands).toContainEqual({ name: "project-b-only", source: "omp" });
    expect(snapshotB?.commands.some(command => command.name === "project-a-only")).toBe(false);
    expect(snapshotA?.omp).toBe("available");
    expect(snapshotB?.omp).toBe("available");
    expect(harness.store.getBinding(harness.bot.uid, targetA)).toEqual(beforeA);
    expect(harness.store.getBinding(harness.bot.uid, targetB)).toEqual(beforeB);
    expect(harness.workers.prompts).toHaveLength(0);
    expect(harness.workers.workers).toHaveLength(2);
    expect(harness.workers.workers.every(worker => worker.stopped)).toBe(true);
    expect(harness.store.listWorkerLedger(harness.bot.uid).every(ledger => ledger.state === "stopped")).toBe(true);
  } finally {
    await harness.close();
  }
});
test("idle command requests reuse a fresh catalog only for the same chat and binding", async () => {
  let command = "first";
  let failNextCatalog = false;
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a", "group-b"],
    availableCommands: async ({ cwd }) => {
      if (failNextCatalog) {
        failNextCatalog = false;
        throw new Error("temporary catalog failure");
      }
      return [{
        name: `${command}-${cwd.endsWith("project-a") ? "a" : "b"}`,
        source: "file",
      }];
    },
  });
  const targetA = { channelType: 2, channelId: "group-a" } as const;
  const targetB = { channelType: 2, channelId: "group-b" } as const;
  const cwdA = join(harness.root, "project-a");
  const cwdB = join(harness.root, "project-b");
  await mkdir(cwdA);
  await mkdir(cwdB);
  seedBinding(harness.store, harness.bot.uid, targetA, cwdA);
  seedBinding(harness.store, harness.bot.uid, targetB, cwdB);
  try {
    const signal = new AbortController().signal;
    const loading = await harness.service.chatCommandsSnapshot(targetA, signal);
    expect(loading?.refreshing).toBe(true);
    expect(loading?.commands.some(item => item.source === "channel")).toBe(true);
    expect((await waitForSettledChatCommands(harness.service, targetA, signal))?.commands
      .some(item => item.name === "first-a")).toBe(true);

    command = "second";
    const cached = await harness.service.chatCommandsSnapshot(targetA, signal);
    expect(cached?.commands.some(item => item.name === "first-a")).toBe(true);
    expect(cached?.refreshing).toBe(false);
    expect(harness.workers.workers).toHaveLength(1);

    failNextCatalog = true;
    const now = Date.now;
    let staleRequest: Promise<TestChatCommandsSnapshot | null>;
    try {
      Date.now = () => now() + 60_001;
      staleRequest = harness.service.chatCommandsSnapshot(targetA, signal);
    } finally {
      Date.now = now;
    }
    const refreshing = await staleRequest;
    expect(refreshing?.commands.some(item => item.name === "first-a")).toBe(true);
    expect(refreshing?.refreshing).toBe(true);
    const failedRefresh = await waitForSettledChatCommands(harness.service, targetA, signal);
    expect(failedRefresh?.commands.some(item => item.name === "first-a")).toBe(true);
    expect(failedRefresh?.omp).toBe("available");
    expect(failedRefresh?.refreshing).toBe(false);
    expect(harness.workers.workers).toHaveLength(2);
    const terminal = await harness.service.chatCommandsSnapshot(targetA, signal);
    expect(terminal?.commands.some(item => item.name === "first-a")).toBe(true);
    expect(terminal?.refreshing).toBe(false);
    expect(harness.workers.workers).toHaveLength(2);

    const otherLoading = await harness.service.chatCommandsSnapshot(targetB, signal);
    expect(otherLoading?.refreshing).toBe(true);
    const other = await waitForSettledChatCommands(harness.service, targetB, signal);
    expect(other?.commands.some(item => item.name === "second-b")).toBe(true);
    expect(other?.commands.some(item => item.name === "first-a")).toBe(false);

    seedBinding(harness.store, harness.bot.uid, targetA, cwdB, "new-session");
    const changedLoading = await harness.service.chatCommandsSnapshot(targetA, signal);
    expect(changedLoading?.refreshing).toBe(true);
    const changed = await waitForSettledChatCommands(harness.service, targetA, signal);
    expect(changed?.commands.some(item => item.name === "second-b")).toBe(true);
    expect(changed?.commands.some(item => item.name === "first-a")).toBe(false);
    expect(harness.workers.workers).toHaveLength(4);
  } finally {
    await harness.close();
  }
});
test("thread command caches follow parent binding changes for unbound and unpinned threads", async () => {
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async ({ cwd }) => [{
      name: cwd.endsWith("project-a") ? "parent-project-a" : "parent-project-b",
      source: "file",
    }],
  });
  const parent = { channelType: 2, channelId: "group-a" } as const;
  const unboundThread = { channelType: 5, channelId: "group-a____thread-unbound" } as const;
  const unpinnedThread = { channelType: 5, channelId: "group-a____thread-unpinned" } as const;
  const cwdA = join(harness.root, "project-a");
  const cwdB = join(harness.root, "project-b");
  await mkdir(cwdA);
  await mkdir(cwdB);
  seedBinding(harness.store, harness.bot.uid, parent, cwdA, "parent-a");
  harness.store.ensureBinding({
    botUid: harness.bot.uid,
    ...unpinnedThread,
    sessionId: "thread-session",
    sessionFile: null,
    cwd: cwdA,
    cwdPinned: false,
  });

  try {
    const signal = new AbortController().signal;
    for (const target of [unboundThread, unpinnedThread]) {
      const loading = await harness.service.chatCommandsSnapshot(target, signal);
      expect(loading?.refreshing).toBe(true);
      const initial = await waitForSettledChatCommands(harness.service, target, signal);
      expect(initial?.commands.some(item => item.name === "parent-project-a")).toBe(true);
      const threadSuggestion = initial?.commands.find(item => item.name === "thread");
      expect(threadSuggestion?.subcommands).toMatchObject([
        { name: "merge", hint: "[补充说明]", acceptsText: true },
        { name: "remove", options: [{ name: "--force" }] },
      ]);
      const forceDescription = threadSuggestion?.subcommands?.find(item => item.name === "remove")?.options?.[0]?.description;
      expect(forceDescription).toContain("未提交改动");
      expect(forceDescription).toContain("未合并分支");
    }

    seedBinding(harness.store, harness.bot.uid, parent, cwdB, "parent-b");
    for (const target of [unboundThread, unpinnedThread]) {
      const loading = await harness.service.chatCommandsSnapshot(target, signal);
      expect(loading?.refreshing).toBe(true);
      expect(loading?.commands.some(item => item.name === "parent-project-a")).toBe(false);
      expect(loading?.commands.some(item => item.source === "channel")).toBe(true);
      const updated = await waitForSettledChatCommands(harness.service, target, signal);
      expect(updated?.commands.some(item => item.name === "parent-project-b")).toBe(true);
      expect(updated?.commands.some(item => item.name === "parent-project-a")).toBe(false);
    }
    expect(harness.workers.creations.map(creation => creation.cwd)).toEqual([
      await realpath(cwdA),
      await realpath(cwdA),
      await realpath(cwdB),
      await realpath(cwdB),
    ]);
  } finally {
    await harness.close();
  }
});


test("an OMP catalog failure settles to channel suggestions without polling or retaining an uncertain probe directory", async () => {
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async (): Promise<readonly TestOmpAvailableCommand[]> => {
      throw new Error("OMP command catalog RPC failed");
    },
    stopConfirmed: () => false,
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  let probeDirectory: string | undefined;
  try {
    const loading = await harness.service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(loading?.refreshing).toBe(true);
    expect(loading?.commands.some(command => command.source === "channel")).toBe(true);
    const snapshot = await waitForSettledChatCommands(harness.service, target);
    probeDirectory = harness.workers.creations[0]?.sessionDir;

    expect(snapshot?.omp).toBe("unavailable");
    expect(snapshot?.refreshing).toBe(false);
    expect(snapshot?.commands.some(command => command.name === "project-command")).toBe(false);
    expect(harness.workers.workers[0]?.stopped).toBe(false);
    expect(probeDirectory && existsSync(probeDirectory)).toBe(true);
    expect(harness.store.listWorkerLedger(harness.bot.uid).some(ledger => ledger.state !== "stopped")).toBe(true);

    const terminal = await harness.service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(terminal?.omp).toBe("unavailable");
    expect(terminal?.refreshing).toBe(false);
    expect(harness.workers.creations).toHaveLength(1);
  } finally {
    await harness.close();
    if (probeDirectory) await rm(probeDirectory, { recursive: true, force: true });
  }
});

test("a binding change during catalog discovery drops the old result and starts a new isolated probe", async () => {
  const { promise: started, resolve: markStarted } = Promise.withResolvers<void>();
  const { promise: result, resolve: release } = Promise.withResolvers<readonly TestOmpAvailableCommand[]>();
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async ({ cwd }) => {
      if (cwd.endsWith("old-project")) {
        markStarted();
        return await result;
      }
      return [{ name: "new-project-only", source: "file" }];
    },
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  const oldCwd = join(harness.root, "old-project");
  const newCwd = join(harness.root, "new-project");
  await mkdir(oldCwd, { recursive: true });
  await mkdir(newCwd, { recursive: true });
  seedBinding(harness.store, harness.bot.uid, target, oldCwd, "old-session");

  const oldStopped = Promise.withResolvers<void>();
  try {
    const loading = await harness.service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(loading?.refreshing).toBe(true);
    await started;
    const oldSessionId = harness.workers.workers[0]?.sessionId;
    harness.workers.stopHandler = async sessionId => {
      if (sessionId === oldSessionId) oldStopped.resolve();
    };

    seedBinding(harness.store, harness.bot.uid, target, newCwd, "new-session");
    const changedLoading = await harness.service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(changedLoading?.refreshing).toBe(true);
    const changed = await waitForSettledChatCommands(harness.service, target);
    expect(changed?.commands.some(command => command.name === "new-project-only")).toBe(true);
    expect(changed?.commands.some(command => command.name === "old-project-only")).toBe(false);

    release([{ name: "old-project-only", source: "file" }]);
    await oldStopped.promise;
    await nextEventLoopTurn();
    const latest = await harness.service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(latest?.commands.some(command => command.name === "new-project-only")).toBe(true);
    expect(latest?.commands.some(command => command.name === "old-project-only")).toBe(false);
    expect(harness.workers.workers).toHaveLength(2);
    expect(harness.workers.workers.every(worker => worker.stopped)).toBe(true);
  } finally {
    release([]);
    await harness.close();
  }
});

test("cancelling the HTTP request does not cancel its service-owned catalog refresh", async () => {
  const { promise: started, resolve: markStarted } = Promise.withResolvers<void>();
  const { promise: result, resolve: release } = Promise.withResolvers<readonly TestOmpAvailableCommand[]>();
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async () => {
      markStarted();
      return await result;
    },
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  try {
    const controller = new AbortController();
    const loading = await harness.service.chatCommandsSnapshot(target, controller.signal);
    expect(loading?.refreshing).toBe(true);
    await started;
    controller.abort(new Error("HTTP request cancelled"));
    release([{ name: "survives-request-cancellation", source: "file" }]);

    const settled = await waitForSettledChatCommands(harness.service, target);
    expect(settled?.commands.some(command => command.name === "survives-request-cancellation")).toBe(true);
    expect(harness.workers.workers[0]?.stopped).toBe(true);
    expect(harness.store.listWorkerLedger(harness.bot.uid).every(ledger => ledger.state === "stopped")).toBe(true);
  } finally {
    release([]);
    await harness.close();
  }
});

test("only an owner DM identity or an enabled group/thread can request a command catalog", async () => {
  const harness = await createCommandCatalogHarness({ allowedGroupIds: ["group-enabled"] });
  const canonicalRoot = await realpath(harness.root);
  const ownerTarget = { channelType: 1, channelId: "owner-1" } as const;
  const unrelatedDm = { channelType: 1, channelId: "other-user" } as const;
  const unlistedGroup = { channelType: 2, channelId: "group-unlisted" } as const;
  const enabledThread = { channelType: 5, channelId: "group-enabled____thread-3" } as const;
  seedBinding(harness.store, harness.bot.uid, ownerTarget, harness.root);
  seedBinding(harness.store, harness.bot.uid, enabledThread, harness.root);

  try {
    expect(await waitForSettledChatCommands(harness.service, ownerTarget)).not.toBeNull();
    expect(await harness.service.chatCommandsSnapshot(unrelatedDm, new AbortController().signal)).toBeNull();
    expect(await harness.service.chatCommandsSnapshot(unlistedGroup, new AbortController().signal)).toBeNull();
    expect(await waitForSettledChatCommands(harness.service, enabledThread)).not.toBeNull();
    expect(harness.workers.creations.map(creation => creation.cwd)).toEqual([canonicalRoot, canonicalRoot]);
  } finally {
    await harness.close();
  }
});

test("OMP suggestions reserve hidden channel routes in an owner DM", async () => {
  const harness = await createCommandCatalogHarness({
    availableCommands: async () => [
      { name: "thread", source: "skill" },
      { name: "fork", source: "skill" },
      { name: "bind", source: "file" },
      { name: "project-command", source: "file", aliases: ["thread", "fork", "bind"] },
    ],
  });
  const target = { channelType: 1, channelId: "owner-1" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);
  try {
    const snapshot = await waitForSettledChatCommands(harness.service, target);
    expect(snapshot?.commands.some(command => ["thread", "fork", "bind"].includes(command.name))).toBe(false);
    expect(snapshot?.commands.find(command => command.name === "project-command")).toMatchObject({ source: "omp" });
    expect(snapshot?.commands.find(command => command.name === "project-command")?.aliases).toBeUndefined();
  } finally {
    await harness.close();
  }
});
test("OMP skill commands retain plain and namespaced RPC names for slash completion", async () => {
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async () => [
      { name: "skill:plain", source: "skill", description: "Plain skill", hint: "arguments" },
      { name: "skill:agents/alpha", source: "skill", description: "Namespaced skill", hint: "arguments" },
      { name: "file:agents/alpha", source: "file", description: "Invalid slash command" },
      { name: "skill:agents/nested/alpha", source: "skill", description: "Invalid nested namespace" },
    ],
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  try {
    const snapshot = await waitForSettledChatCommands(harness.service, target);
    // OMP RPC already supplies `skill:`; the enhancer adds the leading `/` for display/completion.
    expect(snapshot?.commands).toContainEqual({
      name: "skill:plain",
      source: "omp",
      description: "Plain skill",
      hint: "arguments",
    });
    expect(snapshot?.commands).toContainEqual({
      name: "skill:agents/alpha",
      source: "omp",
      description: "Namespaced skill",
      hint: "arguments",
    });
    expect(snapshot?.commands.some(command => command.name === "/skill:plain")).toBe(false);
    expect(snapshot?.commands.some(command => command.name === "file:agents/alpha")).toBe(false);
    expect(snapshot?.commands.some(command => command.name === "skill:agents/nested/alpha")).toBe(false);
  } finally {
    await harness.close();
  }
});

test("channel commands win over OMP aliases while project and skill suggestions remain visible", async () => {
  const commands: TestOmpAvailableCommand[] = [
    { name: "new", source: "builtin" },
    { name: "reset", source: "skill" },
    { name: "custom", source: "file" },
    { name: "retry", source: "builtin" },
    { name: "file-command", source: "file", description: "Project command" },
    { name: "skill-command", source: "skill", hint: "<topic>" },
    { name: "interactive-extension", source: "extension", description: "Requires a UI" },
    {
      name: "memory",
      source: "skill",
      subcommands: [{ name: "memory mm list", description: "List memories", usage: "memory mm list [limit]" }],
    },
    {
      name: "advisor",
      source: "builtin",
      subcommands: [
        { name: "configure", description: "Open configuration editor (TUI)", usage: "advisor configure" },
        { name: "status", description: "Show status", usage: "advisor status" },
      ],
    },
  ];
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    commandHandlers: [{ name: "custom", intercept: false, handle: async () => undefined }],
    availableCommands: async () => commands,
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  try {
    const snapshot = await waitForSettledChatCommands(harness.service, target);
    const commandNames = snapshot?.commands.map(command => command.name) ?? [];
    expect(snapshot?.commands.find(command => command.name === "new")).toMatchObject({
      source: "channel",
      aliases: ["reset"],
    });
    expect(commandNames.filter(name => name === "new")).toHaveLength(1);
    expect(commandNames.filter(name => name === "custom")).toHaveLength(1);
    expect(commandNames).toContain("tan");
    expect(commandNames.filter(name => name === "reset")).toHaveLength(0);
    expect(snapshot?.commands.find(command => command.name === "retry")?.source).toBe("omp");
    expect(snapshot?.commands.find(command => command.name === "file-command")?.source).toBe("omp");
    expect(snapshot?.commands.find(command => command.name === "skill-command")?.source).toBe("omp");
    const ompSkillSuggestion = snapshot?.commands.find(command => command.name === "skill-command");
    expect(ompSkillSuggestion).not.toHaveProperty("acceptsText");
    expect(ompSkillSuggestion).not.toHaveProperty("options");
    expect(ompSkillSuggestion).not.toHaveProperty("values");
    expect(commandNames).not.toContain("interactive-extension");
    expect(snapshot?.commands.find(command => command.name === "custom")?.source).toBe("channel");
    const subcommands = (name: string) => snapshot?.commands.find(command => command.name === name)?.subcommands ?? [];
    expect(snapshot?.commands.find(command => command.name === "thread")).toMatchObject({
      acceptsText: true,
      subcommands: [{ name: "model", acceptsText: true, values: ["clear"] }],
    });
    expect(subcommands("goal").map(command => command.name)).toEqual(["show", "set", "pause", "resume", "drop", "budget"]);
    const goalSet = subcommands("goal").find(command => command.name === "set");
    expect(goalSet).toMatchObject({
      hint: "[--budget N] <目标>",
      acceptsText: true,
      options: [{ name: "--budget", valueHint: "正整数" }],
    });
    expect(goalSet?.options?.[0]?.description).toContain("正整数");
    expect(subcommands("goal").find(command => command.name === "budget")).toMatchObject({
      acceptsText: true,
      values: ["off"],
    });
    expect(subcommands("mode").map(command => command.name)).toEqual(["steer", "queue"]);
    expect(snapshot?.commands.find(command => command.name === "mode")).toMatchObject({ values: ["steer", "queue"] });
    expect(snapshot?.commands.find(command => command.name === "restart")).toMatchObject({ values: ["now"] });
    expect(subcommands("commit").map(command => command.name)).toEqual(["stop"]);
    expect(subcommands("review").map(command => command.name)).toEqual(["stop"]);
    expect(subcommands("watch").map(command => command.name)).toEqual(["list", "stop"]);
    expect(subcommands("watch").find(command => command.name === "stop")).toMatchObject({
      hint: "<id|all>",
      acceptsText: true,
      values: ["all"],
    });
    expect(subcommands("bind")).toMatchObject([{
      name: "loop",
      hint: "<Loop workspace 名称、slug、ID 或同源 Fleet issue/project 链接>",
      acceptsText: true,
    }]);
    expect(subcommands("thread")).toMatchObject([{
      name: "model",
      hint: "[选择器|clear]",
      acceptsText: true,
      values: ["clear"],
    }]);
    expect(snapshot?.commands.find(command => command.name === "advisor")?.subcommands).toEqual([
      { name: "status", description: "Show status", hint: "advisor status" },
    ]);
    expect(snapshot?.commands.find(command => command.name === "memory")?.subcommands).toEqual([
      { name: "memory mm list", description: "List memories", hint: "memory mm list [limit]" },
    ]);
  } finally {
    await harness.close();
  }
});

test("125-command OMP catalogs fit the HTTP limit without dropping commands or metadata", async () => {
  const commands: TestOmpAvailableCommand[] = Array.from({ length: 125 }, (_, index) => ({
    name: `project-command-${String(index).padStart(3, "0")}`,
    source: index % 2 === 0 ? "file" : "skill",
    description: `Description ${"d".repeat(400)}`,
    hint: `<${"argument".repeat(12)}>`,
    ...(index === 0
      ? {
          aliases: ["project-command-alias"],
          subcommands: [{
            name: "project command subcommand",
            description: "Nested command",
            usage: "project command subcommand <value>",
          }],
        }
      : {}),
  }));
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async () => commands,
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  try {
    const snapshot = await waitForSettledChatCommands(harness.service, target);
    const ompSuggestions = snapshot?.commands.filter(command => command.source === "omp") ?? [];
    const responseBytes = new TextEncoder().encode(JSON.stringify(snapshot)).byteLength;
    expect(ompSuggestions).toHaveLength(125);
    expect(ompSuggestions[0]?.name).toBe("project-command-000");
    expect(ompSuggestions.at(-1)?.name).toBe("project-command-124");
    expect(ompSuggestions.every(command =>
      command.description === `Description ${"d".repeat(400)}` && command.hint === `<${"argument".repeat(12)}>`
    )).toBe(true);
    expect(ompSuggestions[0]).toMatchObject({
      aliases: ["project-command-alias"],
      subcommands: [{
        name: "project command subcommand",
        description: "Nested command",
        hint: "project command subcommand <value>",
      }],
    });
    expect(responseBytes).toBeLessThanOrEqual(512 * 1024);
  } finally {
    await harness.close();
  }
});

test("oversized OMP catalogs are unavailable instead of being partially advertised", async () => {
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async () => [{
      name: "oversized-skill",
      source: "skill",
      description: "d".repeat(512 * 1024),
    }],
  });
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  try {
    const snapshot = await waitForSettledChatCommands(harness.service, target);
    expect(snapshot?.omp).toBe("unavailable");
    expect(snapshot?.commands.some(command => command.source === "omp")).toBe(false);
    expect(snapshot?.commands.some(command => command.name === "status" && command.source === "channel")).toBe(true);
  } finally {
    await harness.close();
  }
});


test("service shutdown aborts and joins its catalog refresh before store closure", async () => {
  const { promise: started, resolve: markStarted } = Promise.withResolvers<void>();
  const { promise: aborted, resolve: markAborted } = Promise.withResolvers<void>();
  const { promise: stopStarted, resolve: markStopStarted } = Promise.withResolvers<void>();
  const { promise: releaseStop, resolve: allowStop } = Promise.withResolvers<void>();
  const harness = await createCommandCatalogHarness({
    allowedGroupIds: ["group-a"],
    availableCommands: async (_options, signal) => {
      markStarted();
      const { promise, reject } = Promise.withResolvers<readonly TestOmpAvailableCommand[]>();
      const fail = (): void => {
        markAborted();
        reject(signal?.reason ?? new Error("service stopped"));
      };
      signal?.addEventListener("abort", fail, { once: true });
      return await promise;
    },
  });
  harness.workers.stopHandler = async () => {
    markStopStarted();
    await releaseStop;
  };
  const target = { channelType: 2, channelId: "group-a" } as const;
  seedBinding(harness.store, harness.bot.uid, target, harness.root);

  let shutdownCompleted = false;
  try {
    const loading = await harness.service.chatCommandsSnapshot(target, new AbortController().signal);
    expect(loading?.refreshing).toBe(true);
    await started;
    const shutdown = harness.stop().then(() => {
      shutdownCompleted = true;
    });
    await aborted;
    await stopStarted;
    expect(shutdownCompleted).toBe(false);

    allowStop();
    await shutdown;
    expect(harness.workers.workers[0]?.stopped).toBe(true);
    expect(harness.store.listWorkerLedger(harness.bot.uid).every(ledger => ledger.state === "stopped")).toBe(true);
  } finally {
    allowStop();
    await harness.close();
  }
});
