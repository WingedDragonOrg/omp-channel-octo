import { createInterface } from "node:readline";
import { lstat } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { queryProcess } from "../omp/process.ts";
import type {
  HostMergeExecutionBinding,
  HostMergeRunEvidence,
  WorktreeMergeProcessIdentity,
} from "../contracts.ts";
import { WorktreeMergeExecutionError, runCommand, type CommandResult, type WorktrunkCleanupWaitContext } from "./worktrunk.ts";
import {
  sealHostMergeRunEvidence,
  verifiedHostMergeRunOutcome,
  writeHostMergeRunEvidence,
} from "./worktrunk-merge-evidence.ts";

const HANDSHAKE_TIMEOUT_MS = 30_000;
const OUTPUT_LIMIT_BYTES = 16_384;

type SupervisorConfig = {
  binding: HostMergeExecutionBinding;
  argv: string[];
  timeoutMs: number;
  parentPid: number;
  parentIdentity: string;
};

type SupervisorMessage =
  | { type: "spawn"; identity: WorktreeMergeProcessIdentity }
  | { type: "not-started" }
  | { type: "unknown" };

type InputProtocol = {
  nextLine(): Promise<string | null>;
  watchAbort(): Promise<void>;
  close(): void;
  signal: AbortSignal;
};

function decodeConfig(encoded: string): SupervisorConfig | null {
  try {
    const value: unknown = JSON.parse(encoded);
    if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
    const config = value as Partial<SupervisorConfig>;
    const binding = config.binding;
    if (typeof binding !== "object" || binding === null) return null;
    if (
      typeof binding.leaseId !== "string" || binding.leaseId.length === 0
      || typeof binding.journalPath !== "string" || !isAbsolute(binding.journalPath)
      || typeof binding.cwd !== "string" || !isAbsolute(binding.cwd)
      || binding.plan?.commonDir === undefined
      || binding.plan.sourceIdentity?.path !== binding.cwd
      || binding.request?.cwd !== binding.cwd
      || !Array.isArray(config.argv) || config.argv.length < 2
      || config.argv.some(argument => typeof argument !== "string")
      || typeof config.timeoutMs !== "number" || !Number.isSafeInteger(config.timeoutMs) || config.timeoutMs <= 0
      || typeof config.parentPid !== "number" || !Number.isSafeInteger(config.parentPid) || config.parentPid <= 0
      || typeof config.parentIdentity !== "string" || config.parentIdentity.length === 0
    ) return null;
    return config as SupervisorConfig;
  } catch {
    return null;
  }
}

function send(message: SupervisorMessage): void {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}


function createInputProtocol(): InputProtocol {
  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const iterator = input[Symbol.asyncIterator]();
  const controller = new AbortController();
  let ended = false;
  const nextLine = async (): Promise<string | null> => {
    if (ended) return null;
    const value = await iterator.next();
    if (value.done) {
      ended = true;
      return null;
    }
    return value.value;
  };
  return {
    nextLine,
    signal: controller.signal,
    close: () => input.close(),
    async watchAbort() {
      for (;;) {
        const line = await nextLine();
        if (line === null) return;
        if (line === "abort") controller.abort();
      }
    },
  };
}

async function waitForHandshake(
  config: SupervisorConfig,
  nextLine: () => Promise<string | null>,
): Promise<void> {
  const deadline = Date.now() + HANDSHAKE_TIMEOUT_MS;
  const linePromise = nextLine();
  for (;;) {
    const result = await Promise.race([
      linePromise.then(line => ({ kind: "line" as const, line }), () => ({ kind: "closed" as const })),
      Bun.sleep(100).then(() => ({ kind: "tick" as const })),
    ]);
    if (result.kind === "line") {
      if (result.line !== `run:${config.binding.leaseId}`) throw new Error("merge supervisor received a mismatched run acknowledgement");
      return;
    }
    if (result.kind === "closed") throw new Error("merge supervisor handshake closed before execution");
    if (Date.now() >= deadline) throw new Error("merge supervisor handshake timed out");
    const parent = await queryProcess(config.parentPid);
    if (!parent || parent.identity !== config.parentIdentity) {
      throw new Error("merge request owner disappeared before the worktrunk run was authorized");
    }
  }
}

async function waitForSourceCleanup(
  identity: NonNullable<HostMergeExecutionBinding["plan"]["sourceIdentity"]>,
  context: WorktrunkCleanupWaitContext,
): Promise<void> {
  for (;;) {
    if (context.interrupted()) throw new Error("worktree cleanup interrupted");
    let info;
    try {
      info = await lstat(identity.path);
    } catch (error) {
      if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") return;
      throw error;
    }
    if (info.isSymbolicLink() || !info.isDirectory()) throw new Error("worktree cleanup path was replaced by an unexpected entry");
    if (String(info.dev) !== identity.device || String(info.ino) !== identity.inode) return;
    if (context.remainingMs() <= 0) throw new Error("worktree cleanup timed out");
    await Bun.sleep(Math.min(100, Math.max(1, context.remainingMs())));
  }
}

function wtSummary(result: CommandResult): HostMergeRunEvidence["outcome"] {
  if (result.exitCode !== 0) {
    const failure = new WorktreeMergeExecutionError(result.exitCode, `${result.stderr}\n${result.stdout}`);
    return { kind: "execution-failed", exitCode: failure.exitCode, diagnostic: failure.diagnostic };
  }
  if (result.outputExceeded === true) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(result.stdout.trim());
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
  const run = parsed as Record<string, unknown>;
  if (typeof run.branch !== "string" || typeof run.target !== "string") return null;
  return {
    kind: "succeeded",
    summary: {
      branch: run.branch,
      target: run.target,
      squashed: run.squashed === true,
      rebased: run.rebased === true,
      committed: run.committed === true,
      removed: run.removed === true,
    },
  };
}


async function captureResult(
  config: SupervisorConfig,
  result: CommandResult,
  processIdentity: WorktreeMergeProcessIdentity,
  processGroupExited: boolean,
): Promise<Omit<HostMergeRunEvidence, "digest"> & { digest?: never }> {
  const outcome = result.executionStarted && processGroupExited && !result.timedOut && !result.aborted
    ? wtSummary(result)
    : null;
  const payload = {
    version: 2 as const,
    binding: config.binding,
    process: processIdentity,
    result: {
      exitCode: result.exitCode,
      stdout: result.stdout,
      stderr: result.stderr,
      timedOut: result.timedOut,
      aborted: result.aborted,
      executionStarted: result.executionStarted,
      outputExceeded: result.outputExceeded === true,
      processGroupExited,
      completedAt: Date.now(),
    },
    outcome,
  };
  const evidence = sealHostMergeRunEvidence(payload);
  return evidence.outcome === null || verifiedHostMergeRunOutcome(evidence, config.binding, processIdentity) !== null
    ? payload
    : { ...payload, outcome: null };
}

export async function runHostMergeSupervisor(encodedConfig: string): Promise<void> {
  const config = decodeConfig(encodedConfig);
  if (!config) {
    send({ type: "unknown" });
    process.exitCode = 1;
    return;
  }
  const input = createInputProtocol();
  let identity: WorktreeMergeProcessIdentity | null = null;
  let processGroupExited = false;
  let notStarted = false;
  try {
    const result = await runCommand(config.argv, {
      cwd: config.binding.cwd,
      timeoutMs: config.timeoutMs,
      operation: "Worktrunk merge",
      maxOutputBytes: { stdout: OUTPUT_LIMIT_BYTES, stderr: OUTPUT_LIMIT_BYTES },
      signal: input.signal,
      parentDeathWatchdog: true,
      lifecycle: {
        beforeSpawn() {},
        async onSpawn(value) {
          identity = value;
          send({ type: "spawn", identity: value });
          await waitForHandshake(config, input.nextLine);
          void input.watchAbort();
        },
        onConfirmedExit() { processGroupExited = true; },
        onNotSpawned() { notStarted = true; },
        onUnknown() {},
      },
      waitForBackgroundCleanup: {
        shouldWait: value => {
          let parsed: unknown;
          try { parsed = JSON.parse(value.stdout.trim()); } catch { parsed = null; }
          return value.exitCode === 0
            && typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)
            && (parsed as Record<string, unknown>).removed === true;
        },
        waitForResources: context => {
          const sourceIdentity = config.binding.plan.sourceIdentity;
          if (!sourceIdentity) throw new Error("merge plan lacks a source worktree identity");
          return waitForSourceCleanup(sourceIdentity, context);
        },
      },
    });
    if (result === null || notStarted || !result.executionStarted) {
      send({ type: "not-started" });
      return;
    }
    const confirmedIdentity = identity as WorktreeMergeProcessIdentity | null;
    if (confirmedIdentity === null || !processGroupExited) {
      send({ type: "unknown" });
      process.exitCode = 1;
      return;
    }
    const evidencePayload = await captureResult(config, result, confirmedIdentity, processGroupExited);
    await writeHostMergeRunEvidence(config.binding.journalPath, evidencePayload);
  } catch {
    send({ type: "unknown" });
    process.exitCode = 1;
  } finally {
    input.close();
  }
}
