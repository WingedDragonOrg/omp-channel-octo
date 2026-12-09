import { expect, test } from "bun:test";
import type { WorktreeRemovalPlan } from "../src/contracts.ts";
import { lstat, mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { HostRemovalLeaseRecord, ThreadWorkspaceRecord } from "../src/store/store-records.ts";
import { recoverExitedThreadRemoval, type ThreadRemovalRecoveryProbe } from "../src/threads/thread-removal-recovery.ts";

const worktreePath = "/task-root/thread-one";
const repoPath = "/repo-one";
const taskRoot = "/task-root";
const originalOid = "a".repeat(40);

function createPlan(
  worktree: WorktreeRemovalPlan["worktree"] = "pending",
  refState: WorktreeRemovalPlan["refs"][number]["state"] = "pending",
): WorktreeRemovalPlan {
  return {
    path: worktreePath,
    repoRoot: repoPath,
    commonDir: `${repoPath}/.git`,
    pathDevice: "1",
    pathInode: "2",
    registeredBranch: "feature/thread-one",
    actualBranch: "feature/thread-one",
    headOid: originalOid,
    worktree,
    refs: [{ branch: "feature/thread-one", oid: originalOid, state: refState }],
  };
}

function createOwnership(plan = createPlan()): ThreadWorkspaceRecord {
  return {
    botUid: "bot-one",
    channelType: 5,
    channelId: "group____thread-one",
    layout: "single",
    workspaceRoot: taskRoot,
    status: "failed",
    entryPath: null,
    projects: [{
      name: "project-one",
      repo: repoPath,
      path: worktreePath,
      branch: "feature/thread-one",
      created: true,
      removal: plan,
    }],
    error: "cleanup interrupted",
  };
}

function createLease(
  step: "worktree" | "branch" = "worktree",
  phase: HostRemovalLeaseRecord["phase"] = "exited",
): HostRemovalLeaseRecord {
  return {
    id: "remove-lease-one",
    botUid: "bot-one",
    channelType: 5,
    channelId: "group____thread-one",
    sourceId: "remove-message-one",
    cwd: step === "worktree" ? worktreePath : repoPath,
    phase,
    pid: 101,
    pgid: 101,
    processIdentity: "proc-identity-one",
    step,
    resourcePaths: [worktreePath, repoPath, taskRoot],
    commandText: "/thread remove",
    senderId: "owner-one",
    messageSeq: 1,
    receiptOutboxId: "remove-receipt-one",
    archiveGeneration: null,
    outcome: null,
    createdAt: 1,
    updatedAt: 2,
  };
}

function probeWith(
  options: {
    worktree?: "present" | "missing" | "conflict";
    branch?: { kind: "present"; oid: string } | { kind: "missing" } | { kind: "conflict" };
    unplanned?: {
      worktree: "present" | "missing" | "conflict";
      branch: { kind: "present"; oid: string } | { kind: "missing" } | { kind: "conflict" };
    };
  } = {},
): ThreadRemovalRecoveryProbe {
  return {
    inspectWorktree: async () => ({ kind: options.worktree ?? "missing" }),
    inspectUnplannedWorkspace: async () => ({
      worktree: { kind: options.unplanned?.worktree ?? "missing" },
      branch: options.unplanned?.branch ?? { kind: "missing" },
    }),
    inspectBranch: async () => options.branch ?? { kind: "missing" },
    inspectDirectory: async () => ({ kind: "present" }),
    inspectAccessLink: async () => ({ kind: "present" }),
  };
}

test("exited removal reports current absence without attributing pending steps to the command", async () => {
  const result = await recoverExitedThreadRemoval(
    createLease(),
    createOwnership(),
    probeWith({ worktree: "missing", branch: { kind: "missing" } }),
  );

  expect(result?.kind).toBe("partial");
  expect(result?.receiptText).toContain("worktree /task-root/thread-one：当前不存在，但步骤结果未持久化，无法确认是否由本次命令移除");
  expect(result?.receiptText).toContain("分支 feature/thread-one：当前不存在，但步骤结果未持久化，无法确认是否由本次命令删除");
  expect(result?.receiptText).toContain("任务目录 /task-root：当前存在。");
  expect(result?.receiptText).toContain("不归档");
  expect(result?.receiptText).not.toContain("本次删除步骤已持久化确认");
});

test("only persisted removal progress can attribute a worktree or branch result to the old command", async () => {
  const result = await recoverExitedThreadRemoval(
    createLease("branch"),
    createOwnership(createPlan("removed", "deleted")),
    probeWith({ worktree: "missing", branch: { kind: "missing" } }),
  );

  expect(result?.kind).toBe("partial");
  expect(result?.receiptText).toContain("本次步骤结果已持久化为已移除");
  expect(result?.receiptText).toContain("本次删除步骤已持久化确认");
  expect(result?.receiptText).toContain("不归档");
});

test("recovery leaves conflicting identities and unconfirmed processes unknown", async () => {
  let probes = 0;
  const conflictProbe: ThreadRemovalRecoveryProbe = {
    inspectWorktree: async () => {
      probes += 1;
      return { kind: "missing" };
    },
    inspectUnplannedWorkspace: async () => {
      probes += 1;
      return { worktree: { kind: "conflict" }, branch: { kind: "conflict" } };
    },
    inspectBranch: async () => {
      probes += 1;
      return { kind: "present", oid: "b".repeat(40) };
    },
    inspectDirectory: async () => {
      probes += 1;
      return { kind: "present" };
    },
    inspectAccessLink: async () => {
      probes += 1;
      return { kind: "present" };
    },
  };
  const conflict = await recoverExitedThreadRemoval(createLease(), createOwnership(), conflictProbe);
  expect(conflict).toBeNull();

  const unresolved = await recoverExitedThreadRemoval(
    createLease("worktree", "running"),
    createOwnership(),
    conflictProbe,
  );
  expect(unresolved).toBeNull();
  expect(probes).toBe(2);
});

test("changed persisted ownership cannot be reconciled against the old lease", async () => {
  const current = createOwnership();
  current.projects[0]!.path = "/task-root/replaced-worktree";
  const result = await recoverExitedThreadRemoval(createLease(), current, probeWith());
  expect(result).toBeNull();
});

test("a cleared project row reports only its present persisted ownership state", async () => {
  const ownership = createOwnership();
  ownership.projects.unshift({
    name: "previous-project",
    repo: "/repo-previous",
    path: null,
    branch: null,
    created: false,
  });
  const baseLease = createLease();
  const lease = {
    ...baseLease,
    resourcePaths: [...baseLease.resourcePaths, "/repo-previous", "/task-root/old-worktree"],
  };
  const result = await recoverExitedThreadRemoval(lease, ownership, probeWith());

  expect(result?.kind).toBe("partial");
  expect(result?.receiptText).toContain(
    "previous-project：持久记录为 created=false，且 path/branch/removal 未登记；原路径与分支不可恢复，不推断由本次命令释放。",
  );
  expect(result?.receiptText).not.toContain("/task-root/old-worktree");
});

test("an owned later project without a removal plan is observed without being removed", async () => {
  const ownership = createOwnership();
  ownership.projects.push({
    name: "later-project",
    repo: "/repo-later",
    path: "/task-root/later-worktree",
    branch: "feature/later",
    created: true,
  });
  const baseLease = createLease();
  const lease = {
    ...baseLease,
    resourcePaths: [...baseLease.resourcePaths, "/repo-later", "/task-root/later-worktree"],
  };
  const result = await recoverExitedThreadRemoval(
    lease,
    ownership,
    probeWith({
      worktree: "present",
      branch: { kind: "present", oid: originalOid },
      unplanned: { worktree: "present", branch: { kind: "present", oid: "b".repeat(40) } },
    }),
  );

  expect(result?.kind).toBe("partial");
  expect(result?.receiptText).toContain("later-project：持久记录 path /task-root/later-worktree、分支 feature/later，但未记录 removal 计划/步骤");
  expect(result?.receiptText).toContain("当前工作区路径属于登记仓库且检出的分支匹配");
  expect(result?.receiptText).toContain("当前分支引用存在（OID");
  expect(result?.receiptText).toContain("现态不归因于本次命令");
});

test("offline Git recovery identifies an absent branch ref and still reports its existing worktree", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-remove-recovery-git-")));
  try {
    const repo = join(root, "source");
    const workspaceRoot = join(root, "tasks");
    const worktree = join(workspaceRoot, "thread-one");
    await mkdir(repo);
    await mkdir(workspaceRoot);
    const git = async (cwd: string, ...args: string[]): Promise<string> => {
      const child = Bun.spawn(["git", "-C", cwd, ...args], {
        stdout: "pipe",
        stderr: "pipe",
        stdin: "ignore",
      });
      const [stdout, stderr, code] = await Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
        child.exited,
      ]);
      if (code !== 0) throw new Error(stderr);
      return stdout.trim();
    };
    await git(repo, "init", "-qb", "main");
    await writeFile(join(repo, "base"), "base\\n");
    await git(repo, "add", ".");
    await git(repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-qm", "base");
    const actualBranch = "feature/actual";
    const registeredBranch = "feature/registered-missing";
    await git(repo, "worktree", "add", "-qb", actualBranch, worktree);

    const canonicalRepo = await realpath(repo);
    const canonicalRoot = await realpath(workspaceRoot);
    const canonicalWorktree = await realpath(worktree);
    const commonDir = await realpath(join(repo, ".git"));
    const info = await lstat(canonicalWorktree);
    const oid = await git(repo, "rev-parse", "HEAD");
    const plan: WorktreeRemovalPlan = {
      path: canonicalWorktree,
      repoRoot: canonicalRepo,
      commonDir,
      pathDevice: String(info.dev),
      pathInode: String(info.ino),
      registeredBranch,
      actualBranch,
      headOid: oid,
      worktree: "pending",
      refs: [
        { branch: registeredBranch, oid: null, state: "pending" },
        { branch: actualBranch, oid, state: "pending" },
      ],
    };
    const ownership: ThreadWorkspaceRecord = {
      botUid: "bot-one",
      channelType: 5,
      channelId: "group____thread-one",
      layout: "single",
      workspaceRoot: canonicalRoot,
      status: "failed",
      entryPath: null,
      projects: [{
        name: "project-one",
        repo: canonicalRepo,
        path: canonicalWorktree,
        branch: registeredBranch,
        created: true,
        removal: plan,
      }],
      error: "cleanup interrupted",
    };
    const baseLease = createLease();
    const lease = {
      ...baseLease,
      cwd: canonicalWorktree,
      resourcePaths: [canonicalWorktree, canonicalRepo, canonicalRoot],
    };
    const result = await recoverExitedThreadRemoval(lease, ownership);

    expect(result?.kind).toBe("partial");
    expect(result?.receiptText).toContain(`worktree ${canonicalWorktree}：当前仍存在`);
    expect(result?.receiptText).toContain(
      `分支 ${registeredBranch}：持久计划未保存原 OID；当前引用不存在`,
    );
    expect(result?.receiptText).toContain(`分支 ${actualBranch}：当前仍存在且 OID 与原计划一致`);
    expect(await git(canonicalWorktree, "branch", "--show-current")).toBe(actualBranch);
    expect(await git(canonicalRepo, "branch", "--list", registeredBranch)).toBe("");
    expect(await git(canonicalRepo, "rev-parse", `refs/heads/${actualBranch}`)).toBe(oid);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("unplanned project absence is reported separately from missing persisted identity", async () => {
  const ownership = createOwnership();
  ownership.projects.push(
    {
      name: "later-missing",
      repo: "/repo-later-missing",
      path: "/task-root/later-missing",
      branch: "feature/later-missing",
      created: true,
    },
    {
      name: "later-incomplete",
      repo: "/repo-later-incomplete",
      path: null,
      branch: null,
      created: true,
    },
  );
  const baseLease = createLease();
  const lease = {
    ...baseLease,
    resourcePaths: [
      ...baseLease.resourcePaths,
      "/repo-later-missing",
      "/task-root/later-missing",
      "/repo-later-incomplete",
    ],
  };
  const result = await recoverExitedThreadRemoval(
    lease,
    ownership,
    probeWith({
      worktree: "present",
      branch: { kind: "present", oid: originalOid },
      unplanned: { worktree: "missing", branch: { kind: "missing" } },
    }),
  );

  expect(result?.kind).toBe("partial");
  expect(result?.receiptText).toContain("later-missing：持久记录 path /task-root/later-missing、分支 feature/later-missing，但未记录 removal 计划/步骤");
  expect(result?.receiptText).toContain("当前工作区路径不存在，当前分支引用不存在");
  expect(result?.receiptText).toContain("later-incomplete：持久归属缺少完整 path/repo/branch，当前 worktree 与分支状态未知");
});
