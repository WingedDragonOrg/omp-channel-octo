import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { chmod, link, lstat, mkdir, open, readFile, rm } from "node:fs/promises";
import { dirname } from "node:path";
import type { FileHandle } from "node:fs/promises";
import type {
  HostMergeExecutionBinding,
  HostMergeRunEvidence,
  WorktreeMergeOutcome,
  WorktreeMergeProcessIdentity,
} from "../contracts.ts";

type HostMergeRunEvidencePayload = Omit<HostMergeRunEvidence, "digest"> & { digest?: never };

function evidenceDigest(payload: HostMergeRunEvidencePayload): string {
  return createHash("sha256").update(JSON.stringify(payload)).digest("hex");
}

export function sealHostMergeRunEvidence(payload: HostMergeRunEvidencePayload): HostMergeRunEvidence {
  return { ...payload, digest: evidenceDigest(payload) };
}

function validEvidenceShape(value: unknown): value is HostMergeRunEvidence {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const evidence = value as Record<string, unknown>;
  if (evidence.version !== 2 || typeof evidence.digest !== "string" || !/^[0-9a-f]{64}$/u.test(evidence.digest)) {
    return false;
  }
  const binding = evidence.binding;
  const process = evidence.process;
  const result = evidence.result;
  if (
    typeof binding !== "object" || binding === null || Array.isArray(binding)
    || typeof process !== "object" || process === null || Array.isArray(process)
    || typeof result !== "object" || result === null || Array.isArray(result)
  ) return false;
  const bound = binding as Record<string, unknown>;
  const identity = process as Record<string, unknown>;
  const run = result as Record<string, unknown>;
  if (
    typeof bound.leaseId !== "string" || bound.leaseId.length === 0
    || typeof bound.botUid !== "string" || bound.botUid.length === 0
    || typeof bound.sourceId !== "string" || bound.sourceId.length === 0
    || typeof bound.cwd !== "string" || bound.cwd.length === 0
    || typeof bound.journalPath !== "string" || bound.journalPath.length === 0
    || !Array.isArray(bound.resourceCwds)
    || typeof identity.pid !== "number" || !Number.isSafeInteger(identity.pid) || identity.pid <= 0
    || typeof identity.pgid !== "number" || !Number.isSafeInteger(identity.pgid) || identity.pgid <= 0
    || typeof identity.identity !== "string" || identity.identity.length === 0
    || typeof identity.cwd !== "string" || identity.cwd.length === 0
    || !Number.isSafeInteger(run.exitCode)
    || typeof run.stdout !== "string"
    || typeof run.stderr !== "string"
    || typeof run.timedOut !== "boolean"
    || typeof run.aborted !== "boolean"
    || typeof run.executionStarted !== "boolean"
    || typeof run.outputExceeded !== "boolean"
    || typeof run.processGroupExited !== "boolean"
    || !Number.isSafeInteger(run.completedAt)
    || "targetCommit" in run
    || !(evidence.outcome === null || (typeof evidence.outcome === "object" && evidence.outcome !== null))
  ) return false;
  if (evidence.outcome !== null) {
    const terminal = evidence.outcome as Record<string, unknown>;
    if (terminal.kind === "execution-failed") {
      if (!Number.isSafeInteger(terminal.exitCode) || typeof terminal.diagnostic !== "string") return false;
    } else if (terminal.kind === "succeeded") {
      const summary = terminal.summary;
      if (
        typeof summary !== "object" || summary === null || Array.isArray(summary)
        || typeof (summary as Record<string, unknown>).branch !== "string"
        || typeof (summary as Record<string, unknown>).target !== "string"
        || typeof (summary as Record<string, unknown>).squashed !== "boolean"
        || typeof (summary as Record<string, unknown>).rebased !== "boolean"
        || typeof (summary as Record<string, unknown>).committed !== "boolean"
        || typeof (summary as Record<string, unknown>).removed !== "boolean"
        || "commit" in summary
      ) return false;
    } else {
      return false;
    }
  }
  const { digest, ...payload } = evidence as unknown as HostMergeRunEvidence;
  return evidenceDigest(payload) === digest;
}

/** Return a terminal wt outcome only when the journal proves the exact binding and process. */
export function verifiedHostMergeRunOutcome(
  evidence: HostMergeRunEvidence | null,
  expectedBinding: HostMergeExecutionBinding,
  expectedProcess: WorktreeMergeProcessIdentity,
): WorktreeMergeOutcome | null {
  if (
    evidence === null
    || !validEvidenceShape(evidence)
    || !isDeepStrictEqual(evidence.binding, expectedBinding)
    || !isDeepStrictEqual(evidence.process, expectedProcess)
    || evidence.binding.plan.commonDir === undefined
    || evidence.binding.plan.sourceIdentity?.path !== evidence.binding.cwd
    || evidence.process.cwd !== evidence.binding.cwd
  ) return null;
  const { result, outcome } = evidence;
  if (
    !result.processGroupExited || !result.executionStarted || result.timedOut || result.aborted
    || result.completedAt <= 0
  ) return null;
  if (outcome?.kind === "execution-failed") {
    return result.exitCode !== 0
      && outcome.exitCode === result.exitCode && outcome.diagnostic.trim().length > 0
      ? outcome
      : null;
  }
  if (
    outcome?.kind !== "succeeded"
    || result.exitCode !== 0
    || result.outputExceeded
  ) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(result.stdout.trim());
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
  const wt = parsed as Record<string, unknown>;
  const summary = outcome.summary;
  const plannedTarget = expectedBinding.plan.target.startsWith("refs/heads/")
    ? expectedBinding.plan.target.slice("refs/heads/".length)
    : expectedBinding.plan.target;
  const requestedTarget = expectedBinding.request.target;
  const normalizedRequestTarget = typeof requestedTarget === "string" && requestedTarget.startsWith("refs/heads/")
    ? requestedTarget.slice("refs/heads/".length)
    : requestedTarget;
  const reportedTarget = typeof wt.target === "string" && wt.target.startsWith("refs/heads/")
    ? wt.target.slice("refs/heads/".length)
    : wt.target;
  if (
    typeof wt.branch !== "string"
    || typeof wt.target !== "string"
    || plannedTarget !== reportedTarget
    || (normalizedRequestTarget !== undefined && normalizedRequestTarget !== plannedTarget)
    || (expectedBinding.request.branch !== undefined && wt.branch !== expectedBinding.request.branch)
    || summary.branch !== wt.branch
    || summary.target !== wt.target
    || summary.squashed !== ("squashed" in wt && wt.squashed === true)
    || summary.rebased !== ("rebased" in wt && wt.rebased === true)
    || summary.committed !== ("committed" in wt && wt.committed === true)
    || summary.removed !== ("removed" in wt && wt.removed === true)
    || (expectedBinding.request.squash === false && summary.squashed)
    || (expectedBinding.request.rebase === false && summary.rebased)
    || (expectedBinding.request.commit === false && summary.committed)
    || (expectedBinding.request.remove === false && summary.removed)
    || summary.commit !== undefined
  ) return null;
  return outcome;
}

export async function readHostMergeRunEvidence(path: string): Promise<HostMergeRunEvidence | null> {
  try {
    const info = await lstat(path);
    if (!info.isFile() || info.isSymbolicLink()) return null;
    const value: unknown = JSON.parse(await readFile(path, "utf8"));
    return validEvidenceShape(value) ? value : null;
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") return null;
    return null;
  }
}

/** Write one result only after the supervisor has drained the exact process group and output. */
export async function writeHostMergeRunEvidence(
  path: string,
  payload: HostMergeRunEvidencePayload,
): Promise<HostMergeRunEvidence> {
  const evidence = sealHostMergeRunEvidence(payload);
  const directory = dirname(path);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const directoryInfo = await lstat(directory);
  if (!directoryInfo.isDirectory() || directoryInfo.isSymbolicLink()) {
    throw new Error("host merge result journal directory is not a real directory");
  }
  await chmod(directory, 0o700);
  const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`;
  let file: FileHandle | undefined;
  try {
    file = await open(temporary, "wx", 0o600);
    await file.writeFile(`${JSON.stringify(evidence)}\n`, "utf8");
    await file.sync();
    await file.close();
    file = undefined;
    await link(temporary, path);
    await rm(temporary, { force: true });
    const parent = await open(directory, "r");
    try {
      await parent.sync();
    } finally {
      await parent.close();
    }
    return evidence;
  } catch (error) {
    await file?.close().catch(() => {});
    await rm(temporary, { force: true }).catch(() => {});
    throw error;
  }
}
