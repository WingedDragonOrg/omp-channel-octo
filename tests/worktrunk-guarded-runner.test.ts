import { expect, test } from "bun:test";
import { existsSync, watch } from "node:fs";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { lstat, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import type {
  HostMergeExecutionBinding,
  WorktreeMergeLifecycle,
  WorktreeMergeProcessIdentity,
} from "../src/contracts.ts";
import { groupAlive } from "../src/omp/process.ts";
import { runCommand, worktrunkMerge } from "../src/workspace/worktrunk.ts";
import {
  readHostMergeRunEvidence,
  verifiedHostMergeRunOutcome,
} from "../src/workspace/worktrunk-merge-evidence.ts";
import { openChannelStore } from "../src/store/index.ts";


test("registers the verified process identity before the watchdog can fail", async () => {
  const directory = await mkdtemp(join(tmpdir(), "octo-worktrunk-guard-"));
  try {
    const marker = join(directory, "must-not-run");
    const events: string[] = [];
    let registeredPgid = 0;
    const lifecycle: WorktreeMergeLifecycle = {
      beforeSpawn: () => { events.push("reserved"); },
      onSpawn: (identity) => {
        registeredPgid = identity.pgid;
        events.push("spawned");
      },
      onConfirmedExit: () => { events.push("exited"); },
      complete: () => {},
      settle: () => {},
      onNotSpawned: () => { events.push("not-spawned"); },
      onUnknown: () => { events.push("unknown"); },
    };

    const failure = await runCommand(
      [process.execPath, "-e", `require("node:fs").writeFileSync(${JSON.stringify(marker)}, "ran")`],
      {
        cwd: directory,
        timeoutMs: 5_000,
        parentDeathWatchdog: true,
        operation: "Watch check",
        watchdogSpawn: () => {
          throw new Error("watchdog spawn rejected");
        },
        lifecycle,
      },
    ).then(
      () => undefined,
      (error: unknown) => error,
    );

    expect(failure).toBeInstanceOf(Error);
    expect(events).toEqual(["reserved", "spawned", "not-spawned"]);
    expect(registeredPgid).toBeGreaterThan(1);
    expect(groupAlive(registeredPgid)).toBe(false);
    expect(existsSync(marker)).toBe(false);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}, 10_000);

test("the independent merge supervisor journals the exact wt result before channel confirmation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "octo-worktrunk-supervisor-"));
  const repo = join(directory, "repo");
  const marker = join(directory, "wt-started");
  const wt = join(directory, "wt");
  const journalPath = join(directory, "host-merge-results", "lease.json");
  const target = { channelType: 5 as const, channelId: "group-supervisor____thread" };
  try {
    await mkdir(repo);
    execFileSync("git", ["init", "-b", "main", repo], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "config", "user.name", "Supervisor Test"], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "config", "user.email", "supervisor@example.invalid"], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "commit", "--allow-empty", "-m", "initial"], { stdio: "ignore" });
    const cwd = await realpath(repo);
    const commonDir = await realpath(join(repo, ".git"));
    const sourceStat = await lstat(cwd);
    await writeFile(wt, [
      "#!/bin/sh",
      `printf '%s\\n' 'started' >> '${marker}'`,
      `printf '%s\\n' '{"branch":"main","target":"main","squashed":false,"rebased":false,"committed":false,"removed":false}'`,
      "",
    ].join("\n"), { mode: 0o700 });
    const binding: HostMergeExecutionBinding = {
      leaseId: "lease",
      botUid: "bot-supervisor",
      target,
      sourceId: "command-supervisor",
      cwd,
      resourceCwds: [cwd],
      plan: {
        target: "main",
        cwds: [cwd],
        commonDir,
        sourceIdentity: { path: cwd, device: String(sourceStat.dev), inode: String(sourceStat.ino) },
      },
      request: { cwd, repo: cwd, branch: "main", target: "main" },
      journalPath,
    };
    let processIdentity: WorktreeMergeProcessIdentity | null = null;
    const lifecycle: WorktreeMergeLifecycle = {
      bindExecution() {},
      getRunBinding: () => binding,
      beforeSpawn() {},
      onSpawn(identity) {
        processIdentity = identity;
        expect(existsSync(marker)).toBe(false);
      },
      onConfirmedExit() {
        throw new Error("simulated lost channel receipt");
      },
      complete() {},
      settle() {},
      onNotSpawned() {},
      onUnknown() {},
    };
    const failure = await worktrunkMerge({
      command: wt,
      cwd,
      timeoutMs: 20_000,
      request: { cwd, repo: cwd, branch: "main", target: "main", lifecycle },
      waitForRemovedWorktree: async () => {},
    }).then(() => null, error => error);

    expect(failure).toBeInstanceOf(Error);
    expect(await readFile(marker, "utf8")).toBe("started\n");
    expect(processIdentity).not.toBeNull();
    const evidence = await readHostMergeRunEvidence(journalPath);
    const verified = verifiedHostMergeRunOutcome(evidence, binding, processIdentity!);
    expect(verified).toMatchObject({
      kind: "succeeded",
      summary: { branch: "main", target: "main" },
    });
    expect(verified?.kind === "succeeded" && "commit" in verified.summary).toBe(false);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}, 30_000);

test("restart recovers one exact merge after its owner is SIGKILLed", async () => {
  const directory = await mkdtemp(join(tmpdir(), "octo-worktrunk-owner-crash-"));
  const stateDir = join(directory, "state");
  const repo = join(directory, "target");
  const source = join(directory, "source");
  const wt = join(directory, "wt");
  const started = join(directory, "wt-started");
  const begin = join(directory, "wt-begin");
  const mergeFinished = join(directory, "wt-merge-finished");
  const allowReturn = join(directory, "wt-allow-return");
  const spawnedIdentityPath = join(directory, "spawned-identity.json");
  const activity = join(directory, "merge-activity");
  const concurrentCommitPath = join(directory, "concurrent-commit");
  const id = "owner-crash-lease";
  const botUid = "bot-owner-crash";
  const sourceId = "owner-crash-command";
  const target = { channelType: 5 as const, channelId: "group-owner-crash____thread" };
  let journalSettled = false;

  const waitForAnyFile = async (paths: readonly string[]): Promise<string> => {
    const watchers = paths.map(path => watch(dirname(path)));
    try {
      for (;;) {
        const existing = paths.find(existsSync);
        if (existing !== undefined) return existing;
        await Promise.race(watchers.map(watcher => once(watcher, "change")));
      }
    } finally {
      watchers.forEach(watcher => watcher.close());
    }
  };
  const waitForFile = async (path: string): Promise<void> => {
    await waitForAnyFile([path]);
  };
  const waitForEvidence = async (
    path: string,
  ): Promise<NonNullable<Awaited<ReturnType<typeof readHostMergeRunEvidence>>>> => {
    await waitForFile(path);
    const evidence = await readHostMergeRunEvidence(path);
    if (evidence === null) throw new Error("merge journal commit was not readable");
    return evidence;
  };

  try {
    await mkdir(repo);
    execFileSync("git", ["init", "-b", "main", repo], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "config", "user.name", "Merge Crash Test"], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "config", "user.email", "merge-crash@example.invalid"], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "commit", "--allow-empty", "-m", "initial"], { stdio: "ignore" });
    execFileSync("git", ["-C", repo, "worktree", "add", "-b", "thread-branch", source], { stdio: "ignore" });
    await writeFile(join(source, "thread-change.txt"), "merge me\n");
    execFileSync("git", ["-C", source, "add", "thread-change.txt"], { stdio: "ignore" });
    execFileSync("git", ["-C", source, "commit", "-m", "thread change"], { stdio: "ignore" });
    const cwd = await realpath(source);
    const sourceStat = await lstat(cwd);
    const commonDir = await realpath(join(repo, ".git"));
    // The shell gates coordinate live processes across SIGKILL; fake timers cannot advance that boundary.
    const wtScript = [
      "#!/bin/sh",
      `printf '%s\\n' started > '${started}'`,
      `while [ ! -f '${begin}' ]; do sleep 1; done`,
      `printf '%s\\n' merged >> '${activity}'`,
      `git -C '${repo}' merge --no-ff thread-branch -m exact-thread-merge >/dev/null 2>&1 || exit 31`,
      `git -C '${repo}' worktree remove --force '${source}' >/dev/null 2>&1 || exit 32`,
      `printf '%s\\n' ready > '${mergeFinished}'`,
      `while [ ! -f '${allowReturn}' ]; do sleep 1; done`,
      `printf '%s\\n' '{"branch":"thread-branch","target":"main","squashed":false,"rebased":false,"committed":true,"removed":true}'`,
      "",
    ].join("\n");
    await writeFile(wt, wtScript, { mode: 0o700 });

    const setupStore = await openChannelStore(stateDir);
    let binding!: HostMergeExecutionBinding;
    try {
      binding = {
        leaseId: id,
        botUid,
        target,
        sourceId,
        cwd,
        resourceCwds: [cwd, repo],
        plan: {
          target: "main",
          cwds: [cwd, repo],
          commonDir,
          sourceIdentity: { path: cwd, device: String(sourceStat.dev), inode: String(sourceStat.ino) },
        },
        request: { cwd, repo, branch: "thread-branch", target: "main" },
        journalPath: setupStore.getHostMergeRunEvidencePath(id),
      };
      setupStore.reserveHostMergeLease({
        id,
        botUid,
        target,
        sourceId,
        cwd,
        resourceCwds: binding.resourceCwds,
        executionBinding: binding,
      });
    } finally {
      setupStore.close();
    }
    await mkdir(dirname(binding.journalPath), { recursive: true, mode: 0o700 });

    const storeUrl = new URL("../src/store/index.ts", import.meta.url).href;
    const worktrunkUrl = new URL("../src/workspace/worktrunk.ts", import.meta.url).href;
    const parentScript = [
      "void (async () => {",
      `  const { openChannelStore } = await import(${JSON.stringify(storeUrl)});`,
      `  const { worktrunkMerge } = await import(${JSON.stringify(worktrunkUrl)});`,
      `  const { writeFileSync } = await import("node:fs");`,
      "  const config = JSON.parse(process.env.OMP_TEST_OWNER_CRASH_CONFIG);",
      "  const store = await openChannelStore(config.stateDir);",
      "  const lifecycle = {",
      "    bindExecution() {},",
      "    getRunBinding: () => config.binding,",
      "    beforeSpawn() {},",
      "    onSpawn(identity) {",
      "      store.recordHostMergeProcess(config.binding.leaseId, { pid: identity.pid, pgid: identity.pgid, identity: identity.identity });",
      "      writeFileSync(config.spawnedIdentityPath, JSON.stringify(identity));",
      "    },",
      "    onConfirmedExit() { store.markHostMergeProcessExited(config.binding.leaseId); },",
      "    complete() {}, settle() {},",
      "    onNotSpawned() { store.markHostMergeLeaseUnknown(config.binding.leaseId); },",
      "    onUnknown() { store.markHostMergeLeaseUnknown(config.binding.leaseId); },",
      "  };",
      "  await worktrunkMerge({ command: config.wt, cwd: config.binding.cwd, timeoutMs: 30000, request: { ...config.binding.request, lifecycle }, waitForRemovedWorktree: async () => {} });",
      "  store.close();",
      "})().catch(error => { process.stderr.write(String(error) + '\\n'); process.exitCode = 1; });",
    ].join("\n");

    const childConfig = { stateDir, binding, wt, spawnedIdentityPath };
    const child = spawn(process.execPath, ["-e", parentScript], {
      cwd: process.cwd(),
      env: { ...process.env, OMP_TEST_OWNER_CRASH_CONFIG: JSON.stringify(childConfig) },
      stdio: "ignore",
    });
    const childExited = once(child, "exit");
    await once(child, "spawn");
    try {
      const failOnOwnerExit = childExited.then(() => {
        throw new Error("merge owner exited before persisting its process identity");
      });
      await Promise.race([waitForFile(spawnedIdentityPath), failOnOwnerExit]);
      await Promise.race([waitForFile(started), failOnOwnerExit]);
      expect(child.exitCode).toBeNull();
      if (child.pid === undefined) throw new Error("merge owner process did not expose a pid");
      process.kill(child.pid, "SIGKILL");
      const [, ownerExitSignal] = await childExited;
      expect(ownerExitSignal).toBe("SIGKILL");

      // The wt marker proves onSpawn was durably recorded, the supervisor acknowledged it, and wt started.
      await writeFile(begin, "go\n");
      const mergeProgress = await waitForAnyFile([mergeFinished, binding.journalPath]);
      if (mergeProgress !== mergeFinished) throw new Error("merge supervisor exited before the real worktree merge finished");
      expect(existsSync(cwd)).toBe(false);
      execFileSync("git", [
        "-C", repo,
        "-c", "user.name=Concurrent Writer",
        "-c", "user.email=concurrent@example.invalid",
        "commit", "--allow-empty", "-m", "concurrent target ref update",
      ], { stdio: "ignore" });
      const concurrentCommit = execFileSync("git", ["-C", repo, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
      expect(concurrentCommit).toMatch(/^[0-9a-f]{40,64}$/u);
      await writeFile(concurrentCommitPath, `${concurrentCommit}\n`);
      await writeFile(allowReturn, "go\n");

      const evidence = await waitForEvidence(binding.journalPath);
      expect(await readFile(activity, "utf8")).toBe("merged\n");
      expect(evidence.version).toBe(2);
      expect(evidence.result).toMatchObject({ exitCode: 0, executionStarted: true, processGroupExited: true });
      expect(evidence.result).not.toHaveProperty("targetCommit");
      expect(await readFile(concurrentCommitPath, "utf8")).toBe(`${concurrentCommit}\n`);
      expect(execFileSync("git", ["-C", repo, "rev-parse", "HEAD"], { encoding: "utf8" }).trim()).toBe(concurrentCommit);

      const restarted = await openChannelStore(stateDir);
      try {
        const lease = restarted.getHostMergeLeaseBySourceId(botUid, target, sourceId);
        expect(lease).toMatchObject({ phase: "running", outcome: null, executionBinding: binding });
        expect(() => restarted.settleHostMergeLease(id)).toThrow();
        const processIdentity = JSON.parse(await readFile(spawnedIdentityPath, "utf8")) as WorktreeMergeProcessIdentity;
        const outcome = verifiedHostMergeRunOutcome(evidence, binding, processIdentity);
        expect(outcome).toMatchObject({
          kind: "succeeded",
          summary: { branch: "thread-branch", target: "main", committed: true, removed: true },
        });
        expect(outcome?.kind === "succeeded" && "commit" in outcome.summary).toBe(false);
        expect(restarted.persistHostMergeRunEvidence(id, evidence)).toBe(true);
        expect(restarted.persistHostMergeRunEvidence(id, evidence)).toBe(true);
        expect(restarted.getHostMergeLeaseBySourceId(botUid, target, sourceId)?.outcome).toEqual(outcome);
        expect(() => restarted.reserveHostMergeLease({
          id,
          botUid,
          target,
          sourceId,
          cwd,
          resourceCwds: binding.resourceCwds,
          executionBinding: binding,
        })).toThrow();
        expect(await readFile(activity, "utf8")).toBe("merged\n");
        restarted.settleHostMergeLease(id);
        journalSettled = true;
        expect(restarted.listHostMergeLeases(botUid)).toEqual([]);
        expect(existsSync(binding.journalPath)).toBe(false);
      } finally {
        restarted.close();
      }
    } finally {
      if (child.exitCode === null && child.pid !== undefined) {
        try { process.kill(child.pid, "SIGKILL"); } catch { /* The owner may have exited concurrently. */ }
        await childExited;
      }
      await writeFile(begin, "release\n").catch(() => {});
      await writeFile(allowReturn, "release\n").catch(() => {});
      if (existsSync(started) && !journalSettled && !existsSync(binding.journalPath)) {
        await waitForEvidence(binding.journalPath).catch(() => {});
      }
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}, 60_000);
