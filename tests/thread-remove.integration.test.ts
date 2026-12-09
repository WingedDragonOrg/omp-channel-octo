import { expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, realpath, rm, symlink, watch, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { openChannelStore, type ChannelStore } from "../src/store/index.ts";
import type { HostRemovalLeaseRecord } from "../src/store/store-records.ts";
import { createWorktreePort } from "../src/workspace/worktree.ts";
import { groupAlive } from "../src/omp/process.ts";
import {
  closeCoreHarness,
  createCoreHarness,
  type CoreHarness,
  FakeTransport,
  inbound,
  submitAndWaitForIngressHandoff,
} from "./fixtures/core-fakes.ts";


class RemovalTransport extends FakeTransport {
  receiptDeliveredBeforeArchive = false;
  readonly events: Array<
    | { kind: "send"; channelId: string; text: string }
    | { kind: "archive"; shortId: string }
  > = [];

  override async sendText(
    ...args: Parameters<FakeTransport["sendText"]>
  ): ReturnType<FakeTransport["sendText"]> {
    const [target, text] = args;
    const receipt = await super.sendText(...args);
    this.events.push({ kind: "send", channelId: target.channelId, text });
    return receipt;
  }

  override async archiveThread(groupId: string, shortId: string, signal?: AbortSignal): Promise<void> {
    this.receiptDeliveredBeforeArchive = this.events.some(event =>
      event.kind === "send"
      && event.channelId === `${groupId}____${shortId}`
      && event.text.includes("归档"),
    );
    this.events.push({ kind: "archive", shortId });
    await super.archiveThread(groupId, shortId, signal);
  }
}

async function git(cwd: string, ...args: string[]): Promise<string> {
  const child = Bun.spawn(["git", "-C", cwd, ...args], {
    stdin: "ignore", stdout: "pipe", stderr: "pipe",
    env: { ...process.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" },
  });
  const [out, err, code] = await Promise.all([
    new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited,
  ]);
  if (code !== 0) throw new Error(`git ${args.join(" ")}: ${err}`);
  return out.trim();
}

async function repository(root: string, name: string): Promise<string> {
  const repo = join(root, name);
  await mkdir(repo);
  await git(repo, "init", "-q", "-b", "main");
  await git(repo, "config", "user.name", "Removal Fixture");
  await git(repo, "config", "user.email", "removal@example.test");
  await writeFile(join(repo, "base.txt"), "base\n");
  await git(repo, "add", ".");
  await git(repo, "commit", "-qm", "base");
  return repo;
}
async function waitForImmediateTurn(): Promise<void> {
  const turn = Promise.withResolvers<void>();
  setImmediate(turn.resolve);
  await turn.promise;
}

async function waitForHostRemovalLease(
  store: ChannelStore,
  botUid: string,
  target: { channelId: string; channelType: 5 },
  sourceId: string,
  predicate: (lease: HostRemovalLeaseRecord) => boolean,
): Promise<HostRemovalLeaseRecord> {
  const deadline = performance.now() + 5_000;
  let observed = store.getHostRemovalLeaseBySourceId(botUid, target, sourceId);
  while (performance.now() < deadline) {
    if (observed !== null && predicate(observed)) return observed;
    await waitForImmediateTurn();
    observed = store.getHostRemovalLeaseBySourceId(botUid, target, sourceId);
  }
  throw new Error(`host removal lease did not reach expected state for ${sourceId}`);
}

async function waitForProcessGroupExit(pgid: number): Promise<void> {
  const deadline = performance.now() + 5_000;
  while (performance.now() < deadline) {
    if (!groupAlive(pgid)) return;
    await waitForImmediateTurn();
  }
  throw new Error(`host removal process group ${pgid} remained alive after cleanup`);
}
interface ControlledWorktrunk {
  readonly command: string;
  readonly startedPath: string;
  readonly removedPath: string;
  readonly releasePath: string;
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

async function createControlledWorktrunk(root: string, repo: string, name: string): Promise<ControlledWorktrunk> {
  const command = join(root, `controlled-wt-${name}`);
  const startedPath = join(root, `remove-${name}-started`);
  const removedPath = join(root, `remove-${name}-removed`);
  const releasePath = join(root, `remove-${name}-release`);
  await writeFile(command, `#!/bin/sh
if [ "$1" = "--version" ]; then printf 'wt v0.80.0\\n'; exit 0; fi
[ "$1" = "remove" ] || exit 64
target=
for argument do target="$argument"; done
[ -n "$target" ] || exit 64
printf '%s\\n' "$$" > ${shellQuote(startedPath)}
git -C ${shellQuote(repo)} worktree remove --force "$target" || exit $?
printf '%s\\n' "$$" > ${shellQuote(removedPath)}
while [ ! -e ${shellQuote(releasePath)} ]; do sleep 0.05; done
printf '[{"branch_outcome":"kept"}]\\n'
`, { mode: 0o700 });
  return { command, startedPath, removedPath, releasePath };
}

async function waitForFile(path: string, description: string): Promise<void> {
  if (existsSync(path)) return;
  const signal = AbortSignal.timeout(5_000);
  const watcher = watch(dirname(path), { signal });
  if (existsSync(path)) return;
  try {
    for await (const event of watcher) {
      if (event.filename?.toString() === basename(path) && existsSync(path)) return;
    }
  } catch (error) {
    if (!signal.aborted) throw error;
  }
  throw new Error(`${description} was not created`);
}

async function waitForProcessMarker(path: string): Promise<number> {
  await waitForFile(path, "controlled removal process marker");
  const pid = Number((await readFile(path, "utf8")).trim());
  if (!Number.isSafeInteger(pid) || pid <= 0) {
    throw new Error("controlled removal process published an invalid PID");
  }
  return pid;
}

function withTimeout<T>(promise: Promise<T>, description: string): Promise<T> {
  const { promise: deadline, reject } = Promise.withResolvers<never>();
  AbortSignal.timeout(5_000).addEventListener(
    "abort",
    () => reject(new Error(`${description} did not finish within 5 seconds`)),
    { once: true },
  );
  return Promise.race([promise, deadline]);
}


async function stopProcessGroup(pgid: number | undefined): Promise<void> {
  if (pgid === undefined || !groupAlive(pgid)) return;
  try {
    await waitForProcessGroupExit(pgid);
  } catch {
    try {
      process.kill(-pgid, "SIGKILL");
    } catch {
      // The service may have reaped the process group during teardown.
    }
    await waitForProcessGroupExit(pgid);
  }
}

async function readProcessMarkerPid(path: string): Promise<number | undefined> {
  if (!existsSync(path)) return undefined;
  const pid = Number((await readFile(path, "utf8")).trim());
  return Number.isSafeInteger(pid) && pid > 0 ? pid : undefined;
}


// A command routed to the agent, or a force path that leaves the branch, breaks this lifecycle.
test("real host remove protects unmerged work, then force deletes its branch without merging", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-integration-")));
  const transport = new RemovalTransport();
  const harness = await createCoreHarness({
    root,
    transport,
    worktreePort: createWorktreePort({ command: "/no/omp", worktrunkCandidates: [] }),
  });
  const store = await openChannelStore(harness.stateDir);
  const thread = { channelType: 5 as const, channelId: "group-allowed____remove-real" };
  try {
    const repo = await repository(root, "source");
    const worktree = join(root, "owned");
    await git(repo, "worktree", "add", "-qb", "feature", worktree);
    const originalHead = await git(repo, "rev-parse", "HEAD");
    await writeFile(join(worktree, "feature.txt"), "unique committed work\n");
    await git(worktree, "add", ".");
    await git(worktree, "commit", "-qm", "unique feature");
    const featureHead = await git(worktree, "rev-parse", "HEAD");
    store.ensureBinding({ botUid: harness.bot.uid, ...thread, cwd: worktree,
      sessionId: "remove-session", sessionFile: null, cwdPinned: true });
    store.saveThreadWorkspace({ botUid: harness.bot.uid, ...thread, layout: "single",
      status: "ready", entryPath: null, error: null,
      projects: [{ name: "feature", repo, path: worktree, branch: "feature", created: true }] });
    const send = (id: string, text: string) => harness.service.submitInbound(inbound({
      ...thread, messageId: id, text, mentionedUserIds: [harness.bot.uid],
    }));
    const protectedReceipt = harness.transport.waitForRemoteText(({ target: sentTarget, text }) =>
      sentTarget.channelId === thread.channelId
      && sentTarget.channelType === thread.channelType
      && text.includes("--force"),
    );
    await send("remove-protected", "/thread remove");
    await protectedReceipt;
    expect(existsSync(worktree)).toBe(true);
    expect(await git(repo, "rev-parse", "refs/heads/feature")).toBe(featureHead);
    expect(harness.transport.managementCalls).toEqual([]);
    expect(harness.workers.prompts).toEqual([]);
    expect(harness.transport.sent.some(({ text }) => text.includes("--force"))).toBe(true);

    await writeFile(join(worktree, "untracked.txt"), "uncommitted work\n");
    const completeReceipt = harness.transport.waitForRemoteText(({ target: sentTarget, text }) =>
      sentTarget.channelId === thread.channelId
      && sentTarget.channelType === thread.channelType
      && text.startsWith("本地隔离工作区与记录分支清理完成"),
    );
    await send("remove-forced", "/thread remove --force");
    expect((await completeReceipt).text).toContain("本地隔离工作区与记录分支清理完成");
    // Filesystem proof before observing the fixture's archive request.
    expect(existsSync(worktree)).toBe(false);
    expect(await git(repo, "branch", "--list", "feature")).toBe("");
    expect(await git(repo, "rev-parse", "HEAD")).toBe(originalHead);
    expect(existsSync(join(repo, "feature.txt"))).toBe(false);
    await harness.transport.waitForManagementCalls(call => call.action === "thread-archive");
    expect(transport.receiptDeliveredBeforeArchive).toBe(true);
    expect(store.getLatestTask(harness.bot.uid, thread)).toBeNull();
    expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
    expect(harness.workers.creations).toEqual([]);
    const duplicateMessage = inbound({
      ...thread,
      messageId: "remove-forced",
      text: "/thread remove --force",
      mentionedUserIds: [harness.bot.uid],
    });
    await submitAndWaitForIngressHandoff(harness, duplicateMessage);
    expect(harness.transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(1);
    expect(harness.transport.managementCalls.some(call => call.action === "thread-delete")).toBe(false);
  } finally {
    store.close();
    await closeCoreHarness(harness);
  }
});

test("real host remove requires force to clean a switched branch and archives only after the itemized receipt is delivered", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-switched-branch-integration-")));
  const transport = new RemovalTransport();
  const harness = await createCoreHarness({
    root,
    transport,
    worktreePort: createWorktreePort({ command: "/no/omp", worktrunkCandidates: [] }),
  });
  const store = await openChannelStore(harness.stateDir);
  const groupId = "group-allowed";
  const shortId = "remove-switched-branch";
  const thread = { channelType: 5 as const, channelId: `${groupId}____${shortId}` };
  try {
    const repo = await repository(root, "source");
    const worktree = join(root, "owned");
    await git(repo, "worktree", "add", "-qb", "registered-feature", worktree);
    const mainHead = await git(repo, "rev-parse", "HEAD");
    await git(worktree, "switch", "-c", "active-feature");
    await writeFile(join(worktree, "active-feature.txt"), "only on the switched branch\n");
    await git(worktree, "add", ".");
    await git(worktree, "commit", "-qm", "switched branch work");
    const activeHead = await git(worktree, "rev-parse", "HEAD");
    expect(activeHead).not.toBe(await git(repo, "rev-parse", "refs/heads/registered-feature"));

    transport.setThreads(groupId, [{
      shortId,
      groupId,
      channelId: thread.channelId,
      name: "Switched branch cleanup",
      creatorUid: harness.bot.uid,
      status: 1,
      memberCount: 1,
      messageCount: 0,
      createdAt: "2026-11-20T00:00:00.000Z",
      updatedAt: "2026-11-20T00:00:00.000Z",
    }]);
    store.ensureBinding({
      botUid: harness.bot.uid,
      ...thread,
      cwd: worktree,
      sessionId: "remove-switched-session",
      sessionFile: null,
      cwdPinned: true,
    });
    store.saveThreadWorkspace({
      botUid: harness.bot.uid,
      ...thread,
      layout: "single",
      status: "ready",
      entryPath: null,
      error: null,
      projects: [{
        name: "feature",
        repo,
        path: worktree,
        branch: "registered-feature",
        created: true,
      }],
    });

    const rejectedReceiptPromise = transport.waitForRemoteText(({ target, text }) =>
      target.channelId === thread.channelId
      && target.channelType === thread.channelType
      && text.includes("registered-feature"),
    );
    await harness.service.submitInbound(inbound({
      ...thread,
      messageId: "remove-switched-without-force",
      text: "/thread remove",
      mentionedUserIds: [harness.bot.uid],
    }));
    const rejectedReceipt = await rejectedReceiptPromise;
    expect(rejectedReceipt.text).not.toContain("本地隔离工作区与记录分支清理完成");
    expect(existsSync(worktree)).toBe(true);
    expect(await git(worktree, "branch", "--show-current")).toBe("active-feature");
    expect(await git(repo, "branch", "--list", "registered-feature")).toBe("registered-feature");
    expect(await git(repo, "branch", "--list", "active-feature")).toBe("+ active-feature");
    expect(transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(0);

    const forceStartEvent = transport.events.length;
    const completeReceiptPromise = transport.waitForRemoteText(({ target, text, messageId }) =>
      target.channelId === thread.channelId
      && target.channelType === thread.channelType
      && messageId !== rejectedReceipt.messageId
      && text.includes("registered-feature"),
    );
    await harness.service.submitInbound(inbound({
      ...thread,
      messageId: "remove-switched-with-force",
      text: "/thread remove --force",
      mentionedUserIds: [harness.bot.uid],
    }));
    const completeReceipt = await completeReceiptPromise;

    expect(existsSync(worktree)).toBe(false);
    expect(await git(repo, "branch", "--list", "registered-feature")).toBe("");
    expect(await git(repo, "branch", "--list", "active-feature")).toBe("");
    expect(await git(repo, "rev-parse", "HEAD")).toBe(mainHead);
    expect(await git(repo, "worktree", "list", "--porcelain")).not.toContain(worktree);
    const receiptLines = completeReceipt.text.split(/\r?\n/);
    expect(receiptLines.find(line => line.includes(worktree))).toContain("工作区已清理");
    for (const branch of ["registered-feature", "active-feature"]) {
      expect(receiptLines.find(line => line.includes(branch))).toContain("已删除");
    }

    await transport.waitForManagementCalls(call =>
      call.action === "thread-archive" && call.shortId === shortId,
    );
    const deliveredReceiptIndex = transport.events.findIndex((event, index) =>
      index >= forceStartEvent
      && event.kind === "send"
      && event.channelId === thread.channelId
      && event.text === completeReceipt.text,
    );
    const archiveIndex = transport.events.findIndex((event, index) =>
      index >= forceStartEvent && event.kind === "archive" && event.shortId === shortId,
    );
    expect(deliveredReceiptIndex).toBeGreaterThanOrEqual(forceStartEvent);
    expect(archiveIndex).toBeGreaterThan(deliveredReceiptIndex);
    expect(transport.receiptDeliveredBeforeArchive).toBe(true);
    expect((await transport.listThreads(groupId)).find(entry => entry.shortId === shortId)?.status).toBe(2);
    expect(transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(1);
    expect(harness.workers.prompts).toEqual([]);
  } finally {
    store.close();
    await closeCoreHarness(harness);
  }
}, 20_000);

// Cleanup releases confirmed worktrees but retains every unknown shared-entry child.
test.each(["/thread remove", "/thread remove --force"])("real shared %s keeps unknown entry contents and does not archive", async (command) => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-shared-integration-")));
  const transport = new RemovalTransport();
  const harness = await createCoreHarness({
    root,
    transport,
    worktreePort: createWorktreePort({ command: "/no/omp", worktrunkCandidates: [] }),
  });
  const store = await openChannelStore(harness.stateDir);
  const remoteThread = await transport.createThread("group-allowed", "Shared workspace");
  const thread = { channelType: 5 as const, channelId: remoteThread.channelId };
  try {
    const repoA = await repository(root, "source-a");
    const repoB = await repository(root, "source-b");
    const headA = await git(repoA, "rev-parse", "HEAD");
    const headB = await git(repoB, "rev-parse", "HEAD");
    const entry = join(root, "entry");
    await mkdir(entry);
    const pathA = join(entry, "a");
    const pathB = join(entry, "b");
    await git(repoA, "worktree", "add", "-qb", "thread-a", pathA);
    await git(repoB, "worktree", "add", "-qb", "thread-b", pathB);
    if (command.endsWith("--force")) await git(pathB, "switch", "-qc", "thread-b-switched");
    await git(repoA, "worktree", "remove", pathA);
    const unknown = join(entry, "nested", "owner-note.txt");
    await mkdir(dirname(unknown));
    await writeFile(unknown, "workspace content\n");
    const detached = join(root, "user-directory");
    await mkdir(detached);
    await writeFile(join(detached, "keep.txt"), "user content\n");
    await symlink(detached, join(entry, "external-link"));
    store.ensureBinding({ botUid: harness.bot.uid, ...thread, cwd: detached,
      sessionId: "moved-session", sessionFile: null, cwdPinned: false });
    store.saveThreadWorkspace({ botUid: harness.bot.uid, ...thread, layout: "shared",
      status: "ready", entryPath: entry, error: null, projects: [
        { name: "a", repo: repoA, path: pathA, branch: "thread-a", created: true },
        { name: "b", repo: repoB, path: pathB, branch: "thread-b", created: true },
      ] });
    const send = (id: string, text: string) => harness.service.submitInbound(inbound({
      ...thread, messageId: id, text, mentionedUserIds: [harness.bot.uid],
    }));
    const incompleteReceipt = harness.transport.waitForRemoteText(({ target: sentTarget, text }) =>
      sentTarget.channelId === thread.channelId
      && sentTarget.channelType === thread.channelType
      && text.startsWith("本地工作区清理未完整完成"),
    );
    await send("shared-incomplete", command);
    const receipt = await incompleteReceipt;
    expect(receipt.text).toContain("共享入口仍含有未登记内容，已保留");
    expect(existsSync(pathB)).toBe(false);
    expect(await git(repoA, "branch", "--list", "thread-a")).toBe("");
    expect(await git(repoB, "branch", "--list", "thread-b")).toBe("");
    if (command.endsWith("--force")) expect(await git(repoB, "branch", "--list", "thread-b-switched")).toBe("");
    expect(existsSync(join(detached, "keep.txt"))).toBe(true);
    expect(await readFile(unknown, "utf8")).toBe("workspace content\n");
    expect(existsSync(join(entry, "external-link"))).toBe(true);
    expect(store.getThreadWorkspace(harness.bot.uid, thread)).toMatchObject({
      status: "failed",
      entryPath: entry,
    });
    expect(existsSync(entry)).toBe(true);
    expect(transport.managementCalls.filter(call => call.action === "thread-archive")).toHaveLength(0);
    expect((await transport.listThreads("group-allowed")).find(item => item.channelId === thread.channelId)?.status).toBe(1);
    expect(await git(repoA, "rev-parse", "HEAD")).toBe(headA);
    expect(await git(repoB, "rev-parse", "HEAD")).toBe(headB);
    expect(harness.workers.prompts).toEqual([]);
    expect(store.getLatestTask(harness.bot.uid, thread)).toBeNull();
    expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);

  } finally {
    store.close();
    await closeCoreHarness(harness);
  }
});

// Cancellation must own the entire external removal process, not just abandon its promise.
test("cancel stops a real host removal process group before releasing the worktree", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-cancel-integration-")));
  const marker = join(root, "removal-started");
  const wt = join(root, "blocking-wt");
  await writeFile(wt, `#!/bin/sh
if [ "$1" = "--version" ]; then printf 'wt v0.80.0\\n'; exit 0; fi
[ "$1" = "remove" ] || exit 64
printf '%s\\n' "$$" > '${marker}'
sleep 60 &
wait
`, { mode: 0o700 });
  const harness = await createCoreHarness({
    root,
    worktreePort: createWorktreePort({ command: "/no/omp", worktrunkCandidates: [wt] }),
  });
  const store = await openChannelStore(harness.stateDir);
  const thread = { channelType: 5 as const, channelId: "group-allowed____remove-cancel-real" };
  let pgid: number | undefined;
  try {
    const repo = await repository(root, "source");
    const worktree = join(root, "owned");
    await git(repo, "worktree", "add", "-qb", "feature", worktree);
    const mainHead = await git(repo, "rev-parse", "HEAD");
    store.ensureBinding({ botUid: harness.bot.uid, ...thread, cwd: worktree,
      sessionId: "cancel-session", sessionFile: null, cwdPinned: true });
    store.saveThreadWorkspace({ botUid: harness.bot.uid, ...thread, layout: "single",
      status: "ready", entryPath: null, error: null,
      projects: [{ name: "feature", repo, path: worktree, branch: "feature", created: true }] });
    // The marker comes from a real child process; await filesystem events rather than advancing time.
    const started = (async (): Promise<number> => {
      for await (const event of watch(root, { signal: AbortSignal.timeout(5_000) })) {
        if (event.filename !== "removal-started" || !existsSync(marker)) continue;
        const pid = Number((await readFile(marker, "utf8")).trim());
        if (pid > 0) return pid;
      }
      throw new Error("Removal process did not publish its PID");
    })();
    const removalMessage = inbound({
      ...thread,
      messageId: "remove-blocking",
      text: "/thread remove",
      mentionedUserIds: [harness.bot.uid],
    });
    await harness.service.submitInbound(removalMessage);
    const removalPgid = await started;
    pgid = removalPgid;
    const runningLease = await waitForHostRemovalLease(
      store,
      harness.bot.uid,
      thread,
      removalMessage.messageId,
      lease => lease.phase === "running",
    );
    expect(runningLease.pgid).toBe(removalPgid);
    expect(groupAlive(removalPgid)).toBe(true);
    await harness.service.submitInbound(inbound({
      ...thread, messageId: "cancel-removal", text: "/cancel", mentionedUserIds: [harness.bot.uid],
    }));
    await waitForProcessGroupExit(removalPgid);
    await waitForHostRemovalLease(
      store,
      harness.bot.uid,
      thread,
      removalMessage.messageId,
      lease => lease.phase === "unknown" || lease.outcome !== null,
    );
    expect(existsSync(worktree)).toBe(true);
    expect(await git(repo, "rev-parse", "refs/heads/feature")).toBe(mainHead);
    expect(await git(repo, "rev-parse", "HEAD")).toBe(mainHead);
    expect(harness.transport.managementCalls).toEqual([]);
    expect(harness.workers.creations).toEqual([]);
    expect(store.getThreadWorkspace(harness.bot.uid, thread)?.projects[0]).toMatchObject({
      path: worktree, branch: "feature",
    });
  } finally {
    store.close();
    await closeCoreHarness(harness);
    if (pgid !== undefined && groupAlive(pgid)) {
      try {
        process.kill(-pgid, "SIGKILL");
      } catch {
        // The service may have reaped the process group during teardown.
      }
    }
  }
}, 15_000);
test("real host remove succeeds while another chat runs in a sibling worktree", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-concurrent-integration-")));
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  let controlledWt: ControlledWorktrunk | undefined;
  let removalPgid: number | undefined;
  const workerStarted = Promise.withResolvers<void>();
  const releaseWorker = Promise.withResolvers<void>();
  const thread = { channelType: 5 as const, channelId: "group-allowed____remove-concurrent" };
  const otherChat = { channelType: 5 as const, channelId: "group-allowed____remove-active-sibling" };
  const removalMessageId = "remove-with-sibling-active";
  try {
    const repo = await repository(root, "source");
    const ownedWorktree = join(root, "owned");
    const activeWorktree = join(root, "active-chat");
    await git(repo, "worktree", "add", "-qb", "feature", ownedWorktree);
    await git(repo, "worktree", "add", "-qb", "active-chat", activeWorktree);
    controlledWt = await createControlledWorktrunk(root, repo, "concurrent");
    harness = await createCoreHarness({
      root,
      prompt: async ({ text }) => {
        if (text === "hold sibling checkout") {
          workerStarted.resolve();
          await releaseWorker.promise;
        }
      },
      worktreePort: createWorktreePort({
        command: "/no/omp",
        worktrunkCandidates: [controlledWt.command],
      }),
    });
    store = await openChannelStore(harness.stateDir);
    store.ensureBinding({ botUid: harness.bot.uid, ...thread, cwd: ownedWorktree,
      sessionId: "remove-concurrent-session", sessionFile: null, cwdPinned: true });
    store.saveThreadWorkspace({ botUid: harness.bot.uid, ...thread, layout: "single",
      status: "ready", entryPath: null, error: null,
      projects: [{ name: "feature", repo, path: ownedWorktree, branch: "feature", created: true }] });
    store.ensureBinding({ botUid: harness.bot.uid, ...otherChat, cwd: activeWorktree,
      sessionId: "remove-active-sibling-session", sessionFile: null, cwdPinned: true });

    await harness.service.submitInbound(inbound({
      ...otherChat,
      messageId: "hold-sibling-worker",
      text: "hold sibling checkout",
      mentionedUserIds: [harness.bot.uid],
    }));
    await withTimeout(workerStarted.promise, "sibling worker start");
    expect((await harness.service.status(otherChat)).state).toBe("running");

    const completeReceipt = withTimeout(
      harness.transport.waitForRemoteText(({ target, text }) =>
        target.channelId === thread.channelId
        && target.channelType === thread.channelType
        && text.startsWith("本地隔离工作区与记录分支清理完成"),
      ),
      "successful remove receipt",
    );
    await harness.service.submitInbound(inbound({
      ...thread,
      messageId: removalMessageId,
      text: "/thread remove --force",
      mentionedUserIds: [harness.bot.uid],
    }));
    removalPgid = await waitForProcessMarker(controlledWt.startedPath);
    const runningLease = await waitForHostRemovalLease(
      store,
      harness.bot.uid,
      thread,
      removalMessageId,
      lease => lease.phase === "running",
    );
    expect(runningLease.pgid).toBe(removalPgid);
    await waitForFile(controlledWt.removedPath, "real Git worktree removal");
    expect(existsSync(ownedWorktree)).toBe(false);
    expect(groupAlive(removalPgid)).toBe(true);
    expect((await harness.service.status(otherChat)).state).toBe("running");

    await writeFile(controlledWt.releasePath, "release\n");
    const receipt = await completeReceipt;
    expect(receipt.text).toContain("本地隔离工作区与记录分支清理完成");
    expect(await git(repo, "branch", "--list", "feature")).toBe("");
    expect((await harness.service.status(otherChat)).state).toBe("running");
    await waitForProcessGroupExit(removalPgid);
    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["hold sibling checkout"]);
  } finally {
    releaseWorker.resolve();
    if (controlledWt !== undefined) {
      await writeFile(controlledWt.releasePath, "release\n");
      removalPgid ??= await readProcessMarkerPid(controlledWt.startedPath);
    }
    await stopProcessGroup(removalPgid);
    store?.close();
    if (harness !== undefined) await closeCoreHarness(harness);
    else await rm(root, { recursive: true, force: true });
  }
}, 20_000);

test("real host remove preserves ownership and reports a Git branch checkout conflict after partial cleanup", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-git-conflict-integration-")));
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  let controlledWt: ControlledWorktrunk | undefined;
  let removalPgid: number | undefined;
  const thread = { channelType: 5 as const, channelId: "group-allowed____remove-git-conflict" };
  const removalMessageId = "remove-with-residual-branch";
  try {
    const repo = await repository(root, "source");
    const ownedWorktree = join(root, "owned");
    const competingWorktree = join(root, "competing-checkout");
    await git(repo, "worktree", "add", "-qb", "feature", ownedWorktree);
    const featureHead = await git(repo, "rev-parse", "refs/heads/feature");
    controlledWt = await createControlledWorktrunk(root, repo, "git-conflict");
    harness = await createCoreHarness({
      root,
      worktreePort: createWorktreePort({
        command: "/no/omp",
        worktrunkCandidates: [controlledWt.command],
      }),
    });
    store = await openChannelStore(harness.stateDir);
    store.ensureBinding({ botUid: harness.bot.uid, ...thread, cwd: ownedWorktree,
      sessionId: "remove-git-conflict-session", sessionFile: null, cwdPinned: true });
    store.saveThreadWorkspace({ botUid: harness.bot.uid, ...thread, layout: "single",
      status: "ready", entryPath: null, error: null,
      projects: [{ name: "feature", repo, path: ownedWorktree, branch: "feature", created: true }] });

    const partialReceipt = withTimeout(
      harness.transport.waitForRemoteText(({ target, text }) =>
        target.channelId === thread.channelId
        && target.channelType === thread.channelType
        && text.startsWith("本地工作区清理未完整完成"),
      ),
      "partial remove receipt",
    );
    await harness.service.submitInbound(inbound({
      ...thread,
      messageId: removalMessageId,
      text: "/thread remove --force",
      mentionedUserIds: [harness.bot.uid],
    }));
    removalPgid = await waitForProcessMarker(controlledWt.startedPath);
    const runningLease = await waitForHostRemovalLease(
      store,
      harness.bot.uid,
      thread,
      removalMessageId,
      lease => lease.phase === "running",
    );
    expect(runningLease.pgid).toBe(removalPgid);
    await waitForFile(controlledWt.removedPath, "real Git worktree removal before conflict");
    expect(existsSync(ownedWorktree)).toBe(false);

    // Claim the now-free branch while the real removal subprocess is held before its post-removal Git check.
    await git(repo, "worktree", "add", competingWorktree, "feature");
    expect(await git(competingWorktree, "rev-parse", "HEAD")).toBe(featureHead);
    expect(await git(competingWorktree, "branch", "--show-current")).toBe("feature");
    await writeFile(controlledWt.releasePath, "release\n");

    const receipt = await partialReceipt;
    expect(receipt.text).toContain("本地工作区清理未完整完成");
    expect(receipt.text).toContain("本次不归档");
    expect(receipt.text).toContain("工作区已清理");
    expect(receipt.text).toContain("分支保留");
    expect(existsSync(ownedWorktree)).toBe(false);
    expect(existsSync(competingWorktree)).toBe(true);
    expect(await git(repo, "rev-parse", "refs/heads/feature")).toBe(featureHead);
    const retained = store.getThreadWorkspace(harness.bot.uid, thread);
    expect(retained).toMatchObject({
      status: "failed",
      projects: [{ name: "feature", created: true, path: ownedWorktree, branch: "feature" }],
    });
    expect(harness.transport.managementCalls).toEqual([]);
    expect(harness.workers.prompts).toEqual([]);
    await waitForProcessGroupExit(removalPgid);
  } finally {
    if (controlledWt !== undefined) {
      await writeFile(controlledWt.releasePath, "release\n");
      removalPgid ??= await readProcessMarkerPid(controlledWt.startedPath);
    }
    await stopProcessGroup(removalPgid);
    store?.close();
    if (harness !== undefined) await closeCoreHarness(harness);
    else await rm(root, { recursive: true, force: true });
  }
}, 20_000);

interface RoundTripSharedWorkspace {
  short_id: string;
  channel_id: string;
  layout: "shared";
  ready: boolean;
  cwd: string | null;
  projects: Array<{
    name: string;
    repo: string;
    path: string | null;
    branch: string | null;
    created: boolean;
  }>;
}

async function roundTripWorktreePort(root: string) {
  const command = join(root, "roundtrip-worktree-command");
  if (process.env.OCTO_THREAD_REMOVE_USE_REAL_WT === "1") {
    const wt = Bun.which("wt");
    if (!wt) throw new Error("OCTO_THREAD_REMOVE_USE_REAL_WT=1 requires wt on PATH");
    const isolatedHome = join(root, "wt-home");
    await mkdir(isolatedHome, { recursive: true });
    await writeFile(command, `#!/bin/sh
export HOME=${shellQuote(isolatedHome)}
export XDG_CONFIG_HOME=${shellQuote(join(isolatedHome, "config"))}
export XDG_CACHE_HOME=${shellQuote(join(isolatedHome, "cache"))}
export XDG_DATA_HOME=${shellQuote(join(isolatedHome, "data"))}
export XDG_STATE_HOME=${shellQuote(join(isolatedHome, "state"))}
export TMPDIR=${shellQuote(join(root, "tmp"))}
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_NOSYSTEM=1
exec ${shellQuote(wt)} "$@"
`, { mode: 0o700 });
    return createWorktreePort({
      command: "/no/omp",
      worktrunkCandidates: [command],
      createTimeoutMs: 20_000,
      removeTimeoutMs: 20_000,
    });
  }

  await writeFile(command, `#!/bin/sh
set -eu
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_NOSYSTEM=1
[ "$1" = "worktree" ] && [ "$2" = "add" ] || exit 64
if [ "$4" = "-b" ] && [ "$6" = "-C" ]; then
  exec git -C "$7" worktree add "$3" -b "$5" -q
fi
if [ "$5" = "-b" ] && [ "$7" = "-C" ]; then
  exec git -C "$8" worktree add "$3" "$4" -b "$6" -q
fi
exit 64
`, { mode: 0o700 });
  return createWorktreePort({
    command,
    worktrunkCandidates: [join(root, "missing-wt")],
    createTimeoutMs: 20_000,
    removeTimeoutMs: 20_000,
  });
}

async function assertRoundTripSharedWorkspace(
  harness: CoreHarness,
  store: ChannelStore,
  result: RoundTripSharedWorkspace,
  scopeName: string,
  repositories: readonly [string, string],
): Promise<void> {
  expect(result.layout).toBe("shared");
  expect(result.ready).toBe(true);
  expect(result.channel_id).toBe(`${"group-allowed"}____${result.short_id}`);
  if (!result.cwd) throw new Error("shared creation omitted its entry path");
  expect(dirname(dirname(result.cwd))).toBe(join(harness.stateDir, "thread-workspaces"));
  expect(basename(result.cwd)).toBe(scopeName);
  expect(await realpath(result.cwd)).toBe(result.cwd);

  let entryIsGitRepository = false;
  try {
    await git(result.cwd, "rev-parse", "--show-toplevel");
    entryIsGitRepository = true;
  } catch {
    // The owned shared entry groups worktrees; it is intentionally not itself a repository.
  }
  expect(entryIsGitRepository).toBe(false);

  expect(result.projects.map(({ name, repo }) => [name, repo])).toEqual([
    ["service-a", repositories[0]],
    ["service-b", repositories[1]],
  ]);
  const persisted = store.getThreadWorkspace(harness.bot.uid, {
    channelId: result.channel_id,
    channelType: 5,
  });
  expect(persisted?.layout).toBe("shared");
  expect(persisted?.status).toBe("ready");
  expect(persisted?.workspaceRoot).toBe(dirname(result.cwd));
  expect(persisted?.entryPath).toBe(result.cwd);
  expect(persisted?.projects.map(({ name, repo, path, branch, created }) =>
    ({ name, repo, path, branch, created }))).toEqual(
    result.projects.map(({ name, repo, path, branch, created }) =>
      ({ name, repo, path, branch, created })),
  );
  expect(store.getBinding(harness.bot.uid, {
    channelId: result.channel_id,
    channelType: 5,
  })?.cwd).toBe(result.cwd);

  for (const project of result.projects) {
    if (!project.path || !project.branch) {
      throw new Error(`shared project ${project.name} omitted its real worktree or branch`);
    }
    expect(project.created).toBe(true);
    expect(project.path).toBe(join(result.cwd, project.name));
    expect(await realpath(project.path)).toBe(project.path);
    expect(await git(project.path, "rev-parse", "--show-toplevel")).toBe(project.path);
    expect(await git(project.path, "show", "HEAD:base.txt")).toBe("base");
    expect(await git(project.repo, "worktree", "list", "--porcelain"))
      .toContain(`worktree ${project.path}`);
  }
}

test("real primary-group shared workspace can be removed and recreated from its Git scope", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-recreate-shared-")));
  const groupId = "group-allowed";
  const firstPromptText = "create the first round-trip shared workspace";
  const secondPromptText = "recreate the round-trip shared workspace";
  const firstPromptDone = Promise.withResolvers<void>();
  const secondPromptDone = Promise.withResolvers<void>();
  const created = new Map<string, RoundTripSharedWorkspace>();
  const createErrors = new Map<string, string>();
  const groupPromptCwds: string[] = [];
  const transport = new RemovalTransport();
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  try {
    const primaryRepo = await repository(root, "PrimaryScope");
    const secondRepo = await repository(root, "SecondarySource");
    const sourceHeads = [
      await git(primaryRepo, "rev-parse", "HEAD"),
      await git(secondRepo, "rev-parse", "HEAD"),
    ] as const;
    harness = await createCoreHarness({
      root,
      allowedGroupIds: [groupId],
      transport,
      worktreePort: await roundTripWorktreePort(root),
      prompt: async ({ cwd, promptContext, text }) => {
        if (text !== firstPromptText && text !== secondPromptText) return;
        groupPromptCwds.push(cwd);
        try {
          const management = promptContext?.tools?.find(({ name }) => name === "octo_management");
          if (!management) throw new Error("octo_management host tool missing");
          const result = await management.execute({
            action: "create-thread",
            name: "Round-trip shared workspace",
            layout: "shared",
            worktree_name: "roundtrip-shared",
            projects: [
              { name: "service-a", repo: primaryRepo },
              { name: "service-b", repo: secondRepo },
            ],
          }, new AbortController().signal);
          created.set(text, JSON.parse(result) as RoundTripSharedWorkspace);
        } catch (error) {
          createErrors.set(text, error instanceof Error ? error.message : String(error));
        } finally {
          (text === firstPromptText ? firstPromptDone : secondPromptDone).resolve();
        }
      },
    });
    store = await openChannelStore(harness.stateDir);
    store.ensureBinding({
      botUid: harness.bot.uid,
      channelId: groupId,
      channelType: 2,
      cwd: primaryRepo,
      sessionId: "roundtrip-primary-session",
      sessionFile: null,
      cwdPinned: true,
    });

    const sendPrimaryPrompt = async (messageId: string, text: string): Promise<void> => {
      await harness!.service.submitInbound(inbound({
        channelId: groupId,
        channelType: 2,
        messageId,
        text,
        mentionedUserIds: [harness!.bot.uid],
      }));
    };
    await sendPrimaryPrompt("roundtrip-shared-create-first", firstPromptText);
    await firstPromptDone.promise;
    await waitForImmediateTurn();
    expect(createErrors.get(firstPromptText)).toBeUndefined();
    const first = created.get(firstPromptText);
    if (!first?.cwd) throw new Error("first shared workspace was not captured");
    const scopeName = basename(primaryRepo).toLowerCase();
    expect(groupPromptCwds.at(-1)).toBe(primaryRepo);
    expect(store.getBinding(harness.bot.uid, { channelId: groupId, channelType: 2 })?.cwd)
      .toBe(primaryRepo);
    await assertRoundTripSharedWorkspace(harness, store, first, scopeName, [primaryRepo, secondRepo]);

    const removalReceiptPromise = transport.waitForRemoteText(({ target, text }) =>
      target.channelId === first.channel_id
      && target.channelType === 5
      && text.startsWith("本地隔离工作区与记录分支清理完成"),
    );
    await harness.service.submitInbound(inbound({
      channelId: first.channel_id,
      channelType: 5,
      messageId: "roundtrip-remove-first",
      text: "/thread remove",
      mentionedUserIds: [harness.bot.uid],
    }));
    const removalReceipt = await removalReceiptPromise;
    expect(removalReceipt.text).toContain("本地隔离工作区与记录分支清理完成");
    expect(existsSync(first.cwd)).toBe(false);
    expect(store.getThreadWorkspace(harness.bot.uid, {
      channelId: first.channel_id,
      channelType: 5,
    })?.entryPath).toBeNull();
    for (const project of first.projects) {
      if (!project.path || !project.branch) throw new Error("first shared worktree metadata is incomplete");
      expect(existsSync(project.path)).toBe(false);
      expect(await git(project.repo, "branch", "--list", project.branch)).toBe("");
      const worktrees = await git(project.repo, "worktree", "list", "--porcelain");
      expect(worktrees).not.toContain(`worktree ${project.path}`);
      expect(worktrees).toContain(`worktree ${project.repo}`);
    }
    expect(await git(primaryRepo, "rev-parse", "HEAD")).toBe(sourceHeads[0]);
    expect(await git(secondRepo, "rev-parse", "HEAD")).toBe(sourceHeads[1]);
    expect(await readFile(join(primaryRepo, "base.txt"), "utf8")).toBe("base\n");
    expect(await readFile(join(secondRepo, "base.txt"), "utf8")).toBe("base\n");

    await harness.transport.waitForManagementCalls(call =>
      call.action === "thread-archive" && call.shortId === first.short_id,
    );
    const firstReceiptIndex = transport.events.findIndex(event =>
      event.kind === "send"
      && event.channelId === first.channel_id
      && event.text === removalReceipt.text,
    );
    const firstArchiveIndex = transport.events.findIndex(event =>
      event.kind === "archive" && event.shortId === first.short_id,
    );
    expect(firstReceiptIndex).toBeGreaterThanOrEqual(0);
    expect(firstArchiveIndex).toBeGreaterThan(firstReceiptIndex);
    expect(transport.receiptDeliveredBeforeArchive).toBe(true);
    expect((await harness.transport.listThreads(groupId))
      .find(thread => thread.shortId === first.short_id)?.status).toBe(2);
    expect(transport.events.filter(event =>
      event.kind === "archive" && event.shortId === first.short_id,
    )).toHaveLength(1);

    await sendPrimaryPrompt("roundtrip-shared-create-second", secondPromptText);
    await secondPromptDone.promise;
    await waitForImmediateTurn();
    expect(createErrors.get(secondPromptText)).toBeUndefined();
    const second = created.get(secondPromptText);
    if (!second?.cwd) throw new Error("recreated shared workspace was not captured");
    expect(groupPromptCwds.at(-1)).toBe(primaryRepo);
    expect(store.getBinding(harness.bot.uid, { channelId: groupId, channelType: 2 })?.cwd)
      .toBe(primaryRepo);
    expect(second.channel_id).not.toBe(first.channel_id);
    await assertRoundTripSharedWorkspace(harness, store, second, scopeName, [primaryRepo, secondRepo]);

    const remoteThreads = await harness.transport.listThreads(groupId);
    expect(remoteThreads).toHaveLength(2);
    expect(remoteThreads.find(thread => thread.shortId === first.short_id)?.status).toBe(2);
    expect(remoteThreads.find(thread => thread.shortId === second.short_id)?.status).toBe(1);
    expect(transport.managementCalls.filter(call => call.action === "thread-archive"))
      .toMatchObject([{ shortId: first.short_id }]);
    expect(harness.workers.prompts.map(prompt => prompt.text))
      .toEqual([firstPromptText, secondPromptText]);
    expect(store.getLatestTask(harness.bot.uid, { channelId: first.channel_id, channelType: 5 })).toBeNull();
    expect(store.getLatestTask(harness.bot.uid, { channelId: second.channel_id, channelType: 5 })).toBeNull();
    expect(store.listThreadMergeEvents(harness.bot.uid)).toEqual([]);
    expect(await git(primaryRepo, "rev-parse", "HEAD")).toBe(sourceHeads[0]);
    expect(await git(secondRepo, "rev-parse", "HEAD")).toBe(sourceHeads[1]);
  } finally {
    store?.close();
    if (harness) await closeCoreHarness(harness);
    else await rm(root, { recursive: true, force: true });
  }
}, 60_000);

test("corrupt primary-group Git metadata refuses shared allocation with an actionable error", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-corrupt-shared-scope-")));
  const groupId = "group-allowed";
  const promptText = "try shared creation with corrupt primary metadata";
  const promptDone = Promise.withResolvers<void>();
  let creationError: string | undefined;
  let harness: CoreHarness | undefined;
  let store: ChannelStore | undefined;
  try {
    const primaryRepo = await repository(root, "CorruptPrimaryScope");
    const sourceA = await repository(root, "SourceA");
    const sourceB = await repository(root, "SourceB");
    let validPrimaryGitMetadata = false;
    let gitRejectedCorruptMetadata = false;

    const transport = new RemovalTransport();
    harness = await createCoreHarness({
      root,
      allowedGroupIds: [groupId],
      transport,
      worktreePort: createWorktreePort({
        command: "/no/omp",
        worktrunkCandidates: [],
      }),
      prompt: async ({ promptContext, text }) => {
        if (text !== promptText) return;
        try {
          const management = promptContext?.tools?.find(({ name }) => name === "octo_management");
          if (!management) throw new Error("octo_management host tool missing");
          validPrimaryGitMetadata =
            await git(primaryRepo, "rev-parse", "--show-toplevel") === primaryRepo;
          if (!validPrimaryGitMetadata) {
            throw new Error("fixture primary scope was not a valid repository before corruption");
          }
          await rm(join(primaryRepo, ".git"), { recursive: true, force: true });
          await writeFile(join(primaryRepo, ".git"), `gitdir: ${join(root, "missing-primary-gitdir")}\n`);
          try {
            await git(primaryRepo, "worktree", "list", "--porcelain", "-z");
          } catch {
            gitRejectedCorruptMetadata = true;
          }
          await management.execute({
            action: "create-thread",
            name: "Must not allocate on corrupt scope",
            layout: "shared",
            worktree_name: "corrupt-scope",
            projects: [
              { name: "source-a", repo: sourceA },
              { name: "source-b", repo: sourceB },
            ],
          }, new AbortController().signal);
        } catch (error) {
          creationError = error instanceof Error ? error.message : String(error);
        } finally {
          promptDone.resolve();
        }
      },
    });
    store = await openChannelStore(harness.stateDir);
    store.ensureBinding({
      botUid: harness.bot.uid,
      channelId: groupId,
      channelType: 2,
      cwd: primaryRepo,
      sessionId: "corrupt-primary-session",
      sessionFile: null,
      cwdPinned: true,
    });

    await harness.service.submitInbound(inbound({
      channelId: groupId,
      channelType: 2,
      messageId: "corrupt-primary-scope-create",
      text: promptText,
      mentionedUserIds: [harness.bot.uid],
    }));
    await withTimeout(promptDone.promise, "corrupt-scope create prompt");
    await waitForImmediateTurn();
    expect(validPrimaryGitMetadata).toBe(true);
    expect(gitRejectedCorruptMetadata).toBe(true);

    expect(creationError).toContain("无法确认主群 Git 作用域");
    expect(creationError).toMatch(/Git 退出码 \d+/u);
    expect(creationError).toContain("请先用 /status 确认主群绑定");
    expect(creationError).toContain("git rev-parse --show-toplevel");
    expect(creationError).toContain("git worktree list --porcelain");
    expect(creationError).toContain("不要自动修改 Git 元数据");
    expect(creationError).not.toContain(primaryRepo);
    expect(creationError).not.toContain("fatal:");
    expect(await harness.transport.listThreads(groupId)).toEqual([]);
    expect(store.listThreadWorkspaceIntents(harness.bot.uid, groupId)).toEqual([]);
    expect(existsSync(join(harness.stateDir, "thread-workspaces"))).toBe(false);
    for (const repo of [sourceA, sourceB]) {
      expect((await git(repo, "worktree", "list", "--porcelain"))
        .split("\n")
        .filter(line => line.startsWith("worktree "))).toEqual([`worktree ${repo}`]);
    }
    expect(transport.events.filter(event => event.kind === "archive")).toEqual([]);
    expect(store.getBinding(harness.bot.uid, { channelId: groupId, channelType: 2 })?.cwd)
      .toBe(primaryRepo);
  } finally {
    store?.close();
    if (harness) await closeCoreHarness(harness);
    else await rm(root, { recursive: true, force: true });
  }
}, 20_000);
