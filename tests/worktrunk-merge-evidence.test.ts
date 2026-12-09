import { expect, test } from "bun:test";
import { lstat, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { HostMergeExecutionBinding, HostMergeRunEvidence, WorktreeMergeProcessIdentity } from "../src/contracts.ts";
import { readHostMergeRunEvidence, verifiedHostMergeRunOutcome, writeHostMergeRunEvidence } from "../src/workspace/worktrunk-merge-evidence.ts";

test("merge run journal is private, atomic, binding-checked, and never overwrites a prior result", async () => {
  const root = await mkdtemp(join(tmpdir(), "omp-merge-run-evidence-"));
  const directory = join(root, "host-merge-results");
  const path = join(directory, "stable-lease.json");
  const cwd = join(root, "source");
  const binding: HostMergeExecutionBinding = {
    leaseId: "stable-lease",
    botUid: "bot-evidence-test",
    target: { channelType: 5, channelId: "group-evidence-test____thread" },
    sourceId: "stable-source",
    cwd,
    resourceCwds: [cwd],
    plan: {
      target: "main",
      cwds: [cwd],
      commonDir: join(root, "repository", ".git"),
      sourceIdentity: { path: cwd, device: "1", inode: "2" },
    },
    request: { cwd, target: "main" },
    journalPath: path,
  };
  const processIdentity: WorktreeMergeProcessIdentity = {
    pid: 53001,
    pgid: 53001,
    identity: "pid=53001;start=Wed Jun 10 12:20:00 2026",
    cwd,
  };
  const summary = {
    branch: "thread-branch",
    target: "main",
    squashed: true,
    rebased: false,
    committed: true,
    removed: true,
  };
  const payload: Omit<HostMergeRunEvidence, "digest"> = {
    version: 2,
    binding,
    process: processIdentity,
    result: {
      exitCode: 0,
      stdout: JSON.stringify({
        branch: summary.branch,
        target: summary.target,
        squashed: summary.squashed,
        rebased: summary.rebased,
        committed: summary.committed,
        removed: summary.removed,
      }),
      stderr: "",
      timedOut: false,
      aborted: false,
      executionStarted: true,
      outputExceeded: false,
      processGroupExited: true,
      completedAt: Date.now(),
    },
    outcome: { kind: "succeeded", summary },
  };
  try {
    const written = await writeHostMergeRunEvidence(path, payload);
    const [fileInfo, directoryInfo] = await Promise.all([lstat(path), lstat(directory)]);
    expect(fileInfo.mode & 0o777).toBe(0o600);
    expect(directoryInfo.mode & 0o777).toBe(0o700);
    expect(await readdir(directory)).toEqual(["stable-lease.json"]);

    const read = await readHostMergeRunEvidence(path);
    expect(read).toEqual(written);
    expect(verifiedHostMergeRunOutcome(read, binding, processIdentity)).toEqual(payload.outcome);
    expect(verifiedHostMergeRunOutcome(read, binding, { ...processIdentity, pid: processIdentity.pid + 1 })).toBeNull();

    await expect(writeHostMergeRunEvidence(path, {
      ...payload,
      result: { ...payload.result, stderr: "competing-result" },
    })).rejects.toThrow();
    expect(await readHostMergeRunEvidence(path)).toEqual(written);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
