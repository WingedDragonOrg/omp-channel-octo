import { expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createOctoTransport } from "../src/octo/index.ts";
import { createChannelService } from "../src/service.ts";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import { createWorktreePort } from "../src/workspace/worktree.ts";
import { FakeWorkerFactory, inbound } from "./fixtures/core-fakes.ts";
import { waitForStatus } from "./fixtures/core-fakes.ts";
import { createOctoProtocolFixture } from "./fixtures/octo-protocol-server.ts";
import { createTestRegistrationGuard } from "./fixtures/test-registration-guard.ts";

async function git(cwd: string, ...args: string[]): Promise<string> {
  const child = Bun.spawn(["git", "-C", cwd, ...args], {
    stdin: "ignore", stdout: "pipe", stderr: "pipe",
    env: { ...process.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited,
  ]);
  if (code !== 0) throw new Error(`git ${args.join(" ")}: ${stderr}`);
  return stdout.trim();
}

test("thread-delete uses the local Octo transport and recorded real Git worktrees", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-delete-transport-")));
  const repo = join(root, "repo");
  const stateDir = join(root, "state");
  await mkdir(repo);
  await mkdir(stateDir);
  const fixture = await createOctoProtocolFixture({ cardProfileBody: { enabled: false }, botEventsStatus: 404 });
  const transport = createOctoTransport({ apiUrl: fixture.apiUrl, botToken: fixture.botToken });
  const results = [Promise.withResolvers<string>(), Promise.withResolvers<string>()];
  let next = 0;
  const workers = new FakeWorkerFactory(async ({ promptContext }) => {
    const result = results[next++]!;
    try {
      const tool = promptContext?.tools?.find(({ name }) => name === "octo_management");
      if (!tool) throw new Error("management tool missing");
      const index = next - 1;
      result.resolve(await tool.execute({ action: "thread-delete", short_id: `thread-${index}`, force: index === 1 }, new AbortController().signal));
    } catch (error) {
      result.reject(error);
    }
  });
  const service = await createChannelService({
    config: { ownerId: fixture.ownerUid, allowedGroupIds: ["delete-group"], stateDir, homeDir: root },
    transport,
    workerFactory: workers,
    botRegistration: createTestRegistrationGuard(),
    worktrees: createWorktreePort({ command: "/no/omp", worktrunkCandidates: [] }),
  });
  let store: ChannelStore | undefined;
  try {
    await git(repo, "init", "-q", "-b", "main");
    await git(repo, "config", "user.name", "Fixture");
    await git(repo, "config", "user.email", "fixture@example.test");
    await writeFile(join(repo, "base"), "base\n");
    await git(repo, "add", ".");
    await git(repo, "commit", "-qm", "base");
    await service.start();
    store = await openChannelStore(stateDir);
    store.ensureBinding({ botUid: fixture.botUid, channelType: 2, channelId: "delete-group", cwd: repo,
      sessionId: "group-session", sessionFile: null, cwdPinned: false });
    for (let index = 0; index < 2; index++) {
      const thread = await transport.createThread("delete-group", `fixture ${index}`);
      expect(thread.shortId).toBe(`thread-${index}`);
      const path = join(root, `worktree-${index}`);
      const branch = `feature-${index}`;
      await git(repo, "worktree", "add", "-qb", branch, path);
      if (index === 1) await writeFile(join(path, "dirty"), "uncommitted\n");
      store.ensureBinding({ botUid: fixture.botUid, channelType: 5, channelId: thread.channelId,
        cwd: path, sessionId: `thread-session-${index}`, sessionFile: null, cwdPinned: true });
      store.saveThreadWorkspace({ botUid: fixture.botUid, channelType: 5, channelId: thread.channelId,
        layout: "single", status: "ready", entryPath: null, error: null,
        projects: [{ name: branch, repo, path, branch, created: true }] });
      await service.submitInbound(inbound({ channelType: 2, channelId: "delete-group", senderId: fixture.ownerUid,
        messageId: `delete-${index}`, text: `delete ${index}`, mentionedUserIds: [fixture.botUid] }));
      expect(await results[index]!.promise).toContain("已删除线程");
      expect(existsSync(path)).toBe(false);
      expect(store.listThreadWorkspaceCleanups(fixture.botUid).find(item => item.channelId === thread.channelId)?.phase).toBe("settled");
    }
    expect(fixture.managementRequests.filter(request => request.method === "DELETE")).toHaveLength(2);
    expect(await transport.listThreads("delete-group")).toEqual([]);
    expect(await git(repo, "rev-parse", "--show-toplevel")).toBe(repo);
  } finally {
    store?.close();
    await service.stop();
    await fixture.close();
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);

test("lost HTTP delete receipt survives restart without blocking an unrelated session", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-delete-lost-")));
  const repo = join(root, "repo");
  const stateDir = join(root, "state");
  const worktree = join(root, "owned");
  await mkdir(repo);
  await mkdir(stateDir);
  const fixture = await createOctoProtocolFixture({ cardProfileBody: { enabled: false }, botEventsStatus: 404 });
  const wire = createOctoTransport({ apiUrl: fixture.apiUrl, botToken: fixture.botToken });
  const transport = new Proxy(wire, {
    get(target, property) {
      if (property === "deleteThread") {
        return async (...args: Parameters<typeof wire.deleteThread>) => {
          await wire.deleteThread(...args);
          throw new Error("fixture lost the response after server deletion");
        };
      }
      const value: unknown = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  const deletion = Promise.withResolvers<string>();
  const firstWorkers = new FakeWorkerFactory(async ({ promptContext }) => {
    const tool = promptContext?.tools?.find(({ name }) => name === "octo_management");
    if (!tool) throw new Error("management tool missing");
    try {
      deletion.resolve(await tool.execute(
        { action: "thread-delete", short_id: "thread-0" }, new AbortController().signal, "delete-call",
      ));
    } catch (error) {
      deletion.resolve(error instanceof Error ? error.message : String(error));
    }
  });
  const config = { ownerId: fixture.ownerUid, allowedGroupIds: ["delete-group", "independent"], stateDir, homeDir: root };
  const worktrees = createWorktreePort({ command: "/no/omp", worktrunkCandidates: [] });
  const first = await createChannelService({ config, transport, workerFactory: firstWorkers, worktrees, botRegistration: createTestRegistrationGuard() });
  let second: typeof first | undefined;
  let store: ChannelStore | undefined;
  try {
    await git(repo, "init", "-q", "-b", "main");
    await git(repo, "config", "user.name", "Fixture");
    await git(repo, "config", "user.email", "fixture@example.test");
    await writeFile(join(repo, "base"), "base\n");
    await git(repo, "add", ".");
    await git(repo, "commit", "-qm", "base");
    await git(repo, "worktree", "add", "-qb", "feature", worktree);
    await first.start();
    store = await openChannelStore(stateDir);
    const thread = await wire.createThread("delete-group", "lost receipt");
    for (const group of ["delete-group", "independent"]) {
      store.ensureBinding({ botUid: fixture.botUid, channelType: 2, channelId: group, cwd: repo,
        sessionId: `${group}-session`, sessionFile: null, cwdPinned: false });
    }
    store.ensureBinding({ botUid: fixture.botUid, channelType: 5, channelId: thread.channelId,
      cwd: repo, sessionId: "detached-session", sessionFile: null, cwdPinned: true });
    store.saveThreadWorkspace({ botUid: fixture.botUid, channelType: 5, channelId: thread.channelId,
      layout: "single", status: "ready", entryPath: null, error: null,
      projects: [{ name: "feature", repo, path: worktree, branch: "feature", created: true }] });
    const originalGroup = { channelType: 2 as const, channelId: "delete-group" };
    await first.submitInbound(inbound({ ...originalGroup, senderId: fixture.ownerUid, messageId: "lost-1",
      text: "delete", mentionedUserIds: [fixture.botUid] }));
    expect(await deletion.promise).toContain("fixture lost the response");
    await waitForStatus(first, originalGroup, status => status.state === "completed");
    await first.stop();

    const independent = Promise.withResolvers<void>();
    const inspection = Promise.withResolvers<string>();
    const repeat = Promise.withResolvers<string>();
    const secondWorkers = new FakeWorkerFactory(async ({ text, promptContext }) => {
      if (text.includes("independent run")) {
        independent.resolve();
        return;
      }
      const tool = promptContext?.tools?.find(({ name }) => name === "octo_management");
      if (!tool) throw new Error("management tool missing");
      if (text.includes("inspect deletion")) {
        inspection.resolve(await tool.execute(
          { action: "thread-delete-reconcile", mode: "inspect", short_id: "thread-0" }, new AbortController().signal,
        ));
      } else {
        try {
          repeat.resolve(await tool.execute(
            { action: "thread-delete", short_id: "thread-0" }, new AbortController().signal, "new-delete-call",
          ));
        } catch (error) {
          repeat.resolve(error instanceof Error ? error.message : String(error));
        }
      }
    });
    const resumedWire = createOctoTransport({ apiUrl: fixture.apiUrl, botToken: fixture.botToken });
    second = await createChannelService({ config, transport: resumedWire, workerFactory: secondWorkers, worktrees, botRegistration: createTestRegistrationGuard() });
    await second.start();
    const independentGroup = { channelType: 2 as const, channelId: "independent" };
    await second.submitInbound(inbound({ ...independentGroup, senderId: fixture.ownerUid, messageId: "lost-2",
      text: "independent run", mentionedUserIds: [fixture.botUid] }));
    await independent.promise;
    await second.submitInbound(inbound({ ...originalGroup, senderId: fixture.ownerUid, messageId: "lost-3",
      text: "inspect deletion", mentionedUserIds: [fixture.botUid] }));
    const localRecord = await inspection.promise;
    expect(localRecord).toContain("unknown");
    await second.submitInbound(inbound({ ...originalGroup, senderId: fixture.ownerUid, messageId: "lost-4",
      text: "repeat deletion", mentionedUserIds: [fixture.botUid] }));
    await repeat.promise;
    expect(fixture.managementRequests.filter(request => request.method === "DELETE")).toHaveLength(1);
    expect(existsSync(worktree)).toBe(true);
    expect(store.listThreadWorkspaceCleanups(fixture.botUid)[0]?.remoteOutcome).toBe("unknown");
  } finally {
    store?.close();
    await second?.stop();
    await first.stop();
    await fixture.close();
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);
