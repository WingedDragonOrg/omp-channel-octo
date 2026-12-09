import { sourceCliCommand } from "../fixtures/cli-process.ts";
import assert from "node:assert/strict";
import { Database } from "bun:sqlite";
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, relative, resolve } from "node:path";
import { ChannelStore } from "../../src/store/index.ts";
import type { SourceWatchEventRecord, SourceWatchRecord } from "../../src/watch/source-types.ts";
import { threadChannelId } from "../../src/threads/thread-target.ts";
import {
  createOctoProtocolFixture,
  waitForFixture,
  type FixtureConnection,
  type FixtureSentMessage,
  type OctoProtocolFixture,
} from "../fixtures/octo-protocol-server.ts";
import {
  createPrReviewApiFixture,
  type PrReviewApiFixture,
  type PrReviewComment,
  type PrReviewReview,
} from "../fixtures/pr-review-api.ts";

// Opt-in CLI-level acceptance: real OMP RPC child, encrypted loopback Octo, local GitHub and
// Decisions APIs, a bounded localhost model fixture, and a disposable SQLite/temp Git repository.
// GitHub's production origin is retained in the adapter; the CLI-only Bun preload redirects only
// https://api.github.com to loopback and rejects any other non-loopback fetch. No resident bot,
// real provider/model, real PR, remote Git, or business repository is used.
const MAX_MODEL_REQUESTS = 100;
const POLL_TIMEOUT_MS = 120_000;
const GROUP_ID = "pr-review-fixture-group";
const THREAD_ID = "pr-review-atomic-area";
const TARGET = { channelType: 5 as const, channelId: threadChannelId(GROUP_ID, THREAD_ID) };
const DECISION_KEY = "local-pr-review-decisions-key";
const GITHUB_TOKEN = "local-pr-review-github-token";
const MODEL_KEY = "local-pr-review-model-key";
const TASK_SCOPE = "Change review.txt from review: pending to exactly review: completed, run review.test.ts in the temporary worktree, report the real test output, and do not submit or push anything.";
const REVIEW_TEST_SOURCE = [
  'import { expect, test } from "bun:test";',
  'import { readFile } from "node:fs/promises";',
  "",
  'test("the requested PR review status is applied", async () => {',
  '  const review = await readFile(new URL("./review.txt", import.meta.url), "utf8");',
  '  expect(review).toBe("review: completed\\n");',
  "});",
].join("\n");
const OBSERVE_MARKERS = [
  "PR_REVIEW_OBSERVE_RELEVANT",
  "PR_REVIEW_UNRELATED_OBSERVE",
  "PR_REVIEW_LOW_CONFIDENCE_OBSERVE",
  "PR_REVIEW_LOW_CONFIDENCE_NEGATIVE_OBSERVE",
  "PR_REVIEW_INSUFFICIENT_OBSERVE",
  "PR_REVIEW_DECISION_FAILURE_OBSERVE",
] as const;
const AUTO_MARKERS = [
  "PR_REVIEW_AUTO_RELEVANT",
  "PR_REVIEW_UNRELATED_AUTO",
  "PR_REVIEW_LOW_CONFIDENCE_AUTO",
  "PR_REVIEW_LOW_CONFIDENCE_NEGATIVE_AUTO",
  "PR_REVIEW_INSUFFICIENT_AUTO",
  "PR_REVIEW_DECISION_FAILURE_AUTO",
] as const;
const DECISION_RETRY_CALLS = 2;
const OBSERVE_DECISION_CALLS = OBSERVE_MARKERS.length + DECISION_RETRY_CALLS;
const AUTO_DECISION_CALLS = AUTO_MARKERS.length + DECISION_RETRY_CALLS;
type AcceptanceStage = "full" | "observe" | "auto" | "terminal";
let prReviewCancellationRequested = false;
const prReviewSubprocesses: Bun.Subprocess[] = [];

function parseAcceptanceStage(args: string[]): AcceptanceStage {
  if (args.length === 0) return "full";
  if (args.length !== 2 || args[0] !== "--stage") {
    throw new Error("Usage: bun tests/benchmarks/pr-review.ts [--stage full|observe|auto|terminal]");
  }
  const stage = args[1];
  if (stage !== "full" && stage !== "observe" && stage !== "auto" && stage !== "terminal") {
    throw new Error(`Unknown PR review acceptance stage: ${stage}`);
  }
  return stage;
}

type ReviewMode = "observe" | "auto";
type PrReviewRecord = SourceWatchRecord & {
  spec: SourceWatchRecord["spec"] & { purpose?: string; mode?: ReviewMode };
};
interface TaskRow { id: string; state: string; result_text: string | null; error_text: string | null }
interface WakeTaskRow { id: string; message_id: string; state: string }
interface ToolCall { id: string; name: string; args: Record<string, unknown> }
interface OaiTool { type?: string; function?: { name?: string; parameters?: Record<string, unknown> } }

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function responseText(content: unknown): string {
  if (typeof content === "string") return content;
  if (Array.isArray(content)) return content.map(responseText).join("\n");
  if (!record(content)) return "";
  if ("stdout" in content || "stderr" in content) {
    return [responseText(content.stdout), responseText(content.stderr)].filter(Boolean).join("\n");
  }
  if ("content" in content) return responseText(content.content);
  if ("text" in content) return responseText(content.text);
  if ("output_text" in content) return responseText(content.output_text);
  if ("output" in content) return responseText(content.output);
  return "";
}

type PromptSource = "messages" | "input" | "none";

interface UserPromptSelection {
  text: string;
  source: PromptSource;
  userFrameLengths: number[];
  userFrameKinds: Array<"input" | "context">;
  excludedContextFrames: number;
}

const SHARED_CONTEXT_FRAME_PREFIX = "以下是当前群/线程共享说明";

function frameText(frame: Record<string, unknown>): string {
  return responseText(frame.content ?? frame.text ?? frame.input);
}

function isInjectedContextFrame(frame: Record<string, unknown>): boolean {
  return frame.customType === "omp-channel-octo-context"
    || frameText(frame).trimStart().startsWith(SHARED_CONTEXT_FRAME_PREFIX);
}

function selectUserFrames(frames: unknown[], source: "messages" | "input"): UserPromptSelection {
  const userFrames = frames.filter((frame): frame is Record<string, unknown> => record(frame) && frame.role === "user");
  const actualInputs = userFrames.filter(frame => !isInjectedContextFrame(frame));
  const selected = actualInputs.at(-1);
  return {
    text: selected === undefined ? "" : frameText(selected),
    source,
    userFrameLengths: userFrames.map(frame => frameText(frame).length),
    userFrameKinds: userFrames.map(frame => isInjectedContextFrame(frame) ? "context" : "input"),
    excludedContextFrames: userFrames.length - actualInputs.length,
  };
}

function selectUserPrompt(body: Record<string, unknown>): UserPromptSelection {
  if (Array.isArray(body.messages)) {
    const selection = selectUserFrames(body.messages, "messages");
    if (selection.userFrameLengths.length > 0) return selection;
  }
  if (Array.isArray(body.input)) {
    const selection = selectUserFrames(body.input, "input");
    if (selection.userFrameLengths.length > 0) return selection;
  }
  if (record(body.input) && body.input.role === "user") {
    const text = frameText(body.input);
    const isContext = isInjectedContextFrame(body.input);
    return {
      text: isContext ? "" : text,
      source: "input",
      userFrameLengths: [text.length],
      userFrameKinds: [isContext ? "context" : "input"],
      excludedContextFrames: Number(isContext),
    };
  }
  return { text: "", source: "none", userFrameLengths: [], userFrameKinds: [], excludedContextFrames: 0 };
}

function toolResultTexts(body: Record<string, unknown>): string[] {
  const results: string[] = [];
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const item of value) visit(item);
    } else if (record(value)) {
      const isToolResult = value.role === "tool" || value.role === "function"
        || value.type === "function_call_output" || value.type === "tool_result";
      if (isToolResult) {
        const result = value.content ?? value.output ?? value.result ?? value.text;
        if (result !== undefined) results.push(responseText(result));
        return;
      }
      for (const item of Object.values(value)) visit(item);
    }
  };
  visit(body);
  return results;
}
function namedToolResultTexts(body: Record<string, unknown>, toolName: string): string[] {
  const messages = Array.isArray(body.messages) ? body.messages : [];
  const callIds = new Set<string>();
  for (const message of messages) {
    if (!record(message) || message.role !== "assistant" || !Array.isArray(message.tool_calls)) continue;
    for (const call of message.tool_calls) {
      if (!record(call) || typeof call.id !== "string" || !record(call.function) || call.function.name !== toolName) continue;
      callIds.add(call.id);
    }
  }
  return messages.flatMap(message => {
    if (!record(message)) return [];
    const isMatchingToolMessage = message.role === "tool"
      && typeof message.tool_call_id === "string"
      && callIds.has(message.tool_call_id);
    const isMatchingFunctionMessage = message.role === "function" && message.name === toolName;
    if (!isMatchingToolMessage && !isMatchingFunctionMessage) return [];
    const result = message.content ?? message.output ?? message.result ?? message.text;
    return result === undefined ? [] : [responseText(result)];
  });
}

function toolNames(body: Record<string, unknown>): string[] {
  const tools = Array.isArray(body.tools) ? body.tools : [];
  const functions = Array.isArray(body.functions) ? body.functions : [];
  return [...tools, ...functions].flatMap(value => {
    if (!record(value)) return [];
    const name = record(value.function) ? value.function.name : value.name;
    return typeof name === "string" ? [name] : [];
  });
}

function hasTool(body: Record<string, unknown>, name: string): boolean {
  return toolNames(body).includes(name);
}

function completion(reply: { text?: string; tool?: ToolCall }): Response {
  const id = `pr-review-${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const delta = reply.tool
    ? { tool_calls: [{
      index: 0,
      id: reply.tool.id,
      type: "function",
      function: { name: reply.tool.name, arguments: JSON.stringify(reply.tool.args) },
    }] }
    : { content: reply.text ?? "PR_REVIEW_FIXTURE_ACK" };
  const chunks = [
    { id, object: "chat.completion.chunk", created: 0, model: "pr-review-fixture", choices: [{ index: 0, delta, finish_reason: null }] },
    {
      id,
      object: "chat.completion.chunk",
      created: 0,
      model: "pr-review-fixture",
      choices: [{ index: 0, delta: {}, finish_reason: reply.tool ? "tool_calls" : "stop" }],
      usage: { prompt_tokens: 32, completion_tokens: 12, total_tokens: 44 },
    },
  ];
  return new Response(chunks.map(chunk => `data: ${JSON.stringify(chunk)}\n\n`).join("") + "data: [DONE]\n\n", {
    headers: { "content-type": "text/event-stream" },
  });
}

function ghComment(id: number, body: string, time: number): PrReviewComment {
  const timestamp = new Date(time).toISOString();
  return { id, body, created_at: timestamp, updated_at: timestamp, user: { login: "fixture-reviewer" } };
}

function ghReview(id: number, body: string, time: number): PrReviewReview {
  return {
    id,
    body,
    submitted_at: new Date(time).toISOString(),
    state: "COMMENTED",
    user: { login: "fixture-reviewer" },
  };
}

function eventText(event: SourceWatchEventRecord): string {
  return typeof event.body.text === "string" ? event.body.text : "";
}
const RETRYABLE_DECISION_STATES = new Set<SourceWatchEventRecord["consumeState"]>([
  "pending",
  "failure",
  "insufficient_evidence",
]);

function assertDecisionCoverageAndRetries(
  requests: readonly { body: Record<string, unknown> }[],
  markers: readonly string[],
  events: readonly SourceWatchEventRecord[],
  expectedCalls: number,
  label: string,
): Map<string, number> {
  const counts = new Map<string, number>(markers.map(marker => [marker, 0]));
  for (const request of requests) {
    const serialized = JSON.stringify(request.body);
    const marker = markers.find(candidate => serialized.includes(candidate));
    assert.ok(marker, `${label} Decisions request did not identify a fixture event`);
    counts.set(marker, counts.get(marker)! + 1);
  }
  assert.equal(requests.length, expectedCalls, `${label} Decisions request count differs from the authorized budget`);
  for (const marker of markers) {
    const count = counts.get(marker) ?? 0;
    const event = events.find(candidate => eventText(candidate).includes(marker));
    assert.ok(event, `${label} observation result missing for ${marker}`);
    assert.ok(count >= 1, `${label} never judged ${marker}`);
    if (count > 1) {
      assert.ok(
        RETRYABLE_DECISION_STATES.has(event.consumeState),
        `${label} retried non-retryable ${event.consumeState} event ${marker}`,
      );
    }
    if (!RETRYABLE_DECISION_STATES.has(event.consumeState)) {
      assert.equal(count, 1, `${label} repeated non-retryable event ${marker}`);
    }
  }
  const actualRetryCalls = [...counts.values()].reduce((sum, count) => sum + count, 0) - markers.length;
  assert.equal(actualRetryCalls, expectedCalls - markers.length, `${label} retry calls differ from the actual decision budget`);
  return counts;
}


function messageText(message: FixtureSentMessage): string {
  const payload = message.body.payload as { content?: unknown } | undefined;
  return typeof payload?.content === "string" ? payload.content : "";
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

async function runCommand(command: string[], cwd: string, env: Record<string, string>): Promise<string>;
async function runCommand(command: string[], cwd: string, env: Record<string, string>, rawBytes: true): Promise<Buffer>;
async function runCommand(
  command: string[],
  cwd: string,
  env: Record<string, string>,
  rawBytes = false,
): Promise<string | Buffer> {
  if (prReviewCancellationRequested) throw new Error("PR review acceptance was interrupted before a subprocess started");
  const child = Bun.spawn(command, { cwd, env, stdin: "ignore", stdout: "pipe", stderr: "pipe" });
  prReviewSubprocesses.push(child);
  const output = Promise.all([
    new Response(child.stdout).arrayBuffer(),
    new Response(child.stderr).text(),
  ]);
  let status: number;
  try {
    status = await exit(child, 10_000);
  } catch (error) {
    const [, stderr] = await Promise.race([
      output,
      Bun.sleep(1_000).then(() => [new ArrayBuffer(0), ""] as [ArrayBuffer, string]),
    ]);
    throw new Error(`${command[0]} ${command.slice(1).join(" ")} did not finish within 10000ms: ${stderr}`, { cause: error });
  }
  const [stdout, stderr] = await output;
  assert.equal(status, 0, `${command[0]} ${command.slice(1).join(" ")} failed: ${stderr}`);
  const stdoutBytes = Buffer.from(stdout);
  return rawBytes ? stdoutBytes : stdoutBytes.toString("utf8").trim();
}

async function exit(child: Bun.Subprocess, timeoutMs = 15_000): Promise<number> {
  let rejectTimeout!: (reason: Error) => void;
  let timedOut = false;
  const timeout = new Promise<never>((_, reject) => {
    rejectTimeout = reject;
  });
  const timer = setTimeout(() => {
    timedOut = true;
    rejectTimeout(new Error("PR review subprocess exit deadline exceeded"));
  }, timeoutMs);
  try {
    return await Promise.race([child.exited, timeout]);
  } catch (error) {
    if (timedOut && child.exitCode === null) {
      try { child.kill("SIGTERM"); } catch {}
      const exitedGracefully = await Promise.race([
        child.exited.then(() => true, () => true),
        Bun.sleep(500).then(() => false),
      ]);
      if (!exitedGracefully) {
        try { child.kill("SIGKILL"); } catch {}
        await Promise.race([child.exited.then(() => undefined, () => undefined), Bun.sleep(500)]);
      }
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

async function createCertificate(root: string): Promise<{ keyPath: string; certificatePath: string }> {
  const keyPath = join(root, "key.pem");
  const certificatePath = join(root, "certificate.pem");
  const configPath = join(root, "tls.conf");
  await writeFile(configPath, "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=v3\n[dn]\nCN=localhost\n[v3]\nsubjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign,digitalSignature,keyEncipherment\n");
  if (prReviewCancellationRequested) throw new Error("PR review acceptance was interrupted before certificate generation");
  const openssl = Bun.spawn([
    "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-x509", "-days", "1",
    "-keyout", keyPath, "-out", certificatePath, "-config", configPath,
  ], { cwd: root, stdout: "ignore", stderr: "pipe" });
  prReviewSubprocesses.push(openssl);
  const [error, status] = await Promise.all([new Response(openssl.stderr).text(), exit(openssl, 10_000)]);
  assert.equal(status, 0, `could not create the local Decisions certificate: ${error}`);
  return { keyPath, certificatePath };
}

export async function runPrReviewAcceptance(selectedStage: AcceptanceStage = parseAcceptanceStage(process.argv.slice(2))): Promise<void> {
  prReviewCancellationRequested = false;
  prReviewSubprocesses.length = 0;
  const requestedOmp = process.env.OMP_REAL_COMMAND ?? Bun.which("omp");
  assert.ok(requestedOmp, "Install OMP or set OMP_REAL_COMMAND to its executable");
  const realOmp = resolve(requestedOmp);
  const checkout = resolve(import.meta.dir, "../..");
  const root = await realpath(await mkdtemp(join(tmpdir(), "oco-pr-review-acceptance-")));
  const binPath = join(root, "bin");
  const agentPath = join(root, "agent");
  const stateDir = join(root, "state");
  const sessionDir = join(root, "sessions");
  const tempDir = join(root, "tmp");
  const seedRepoPath = join(root, "pr-review-seed");
  const repoPath = join(root, "isolated-pr-worktree");
  const reviewPath = join(repoPath, "review.txt");
  const configPath = join(root, "config.json");
  const networkPreload = join(checkout, "tests/fixtures/pr-review-network.ts");
  const startedAt = Date.now();
  let stage = "initializing";
  let terminationStarted = false;
  let shutdownPromise: Promise<{ remainingProcesses: string[]; errors: string[] }> | undefined;
  let resourceClosePromise: Promise<void> | undefined;
  const setStage = (next: string) => {
    stage = next;
    console.error(`[PR_REVIEW_STAGE] stage=${stage} elapsedMs=${Date.now() - startedAt} root=${root}`);
  };
  const children: Bun.Subprocess[] = [];
  const outputs: Promise<string[]>[] = [];
  let fixture: OctoProtocolFixture | undefined;
  let api: PrReviewApiFixture | undefined;
  let modelServer: Bun.Server<undefined> | undefined;
  let store: ChannelStore | undefined;
  let db: Database | undefined;
  let successful = false;
  let modelError: string | undefined;
  let modelRequests = 0;
  let observeCreateIssued = false;
  let observeGetIssued = false;
  let observeStopIssued = false;
  let autoCreateIssued = false;
  let askIssued = false;
  let listIssued = false;
  let autoGetIssued = false;
  let autoStopIssued = false;
  let legacyCreateIssued = false;
  let legacyStopIssued = false;
  let closedCreateIssued = false;
  let mergedCreateIssued = false;
  let autoEditIssued = false;
  let actualTestOutput: string | undefined;
  const queryResults: Record<string, string> = {};
  const toolCalls: ToolCall[] = [];
  const autoWakePrompts: string[] = [];
  const modelObservations: Array<{
    request: number;
    bodyKeys: string[];
    messageRoles: string[];
    inputTypes: string[];
    selectedUserLength: number;
    promptSource: PromptSource;
    userFrameLengths: number[];
    userFrameKinds: Array<"input" | "context">;
    excludedContextFrames: number;
    promptMarkers: string[];
    tools: string[];
  }> = [];
  const redact = (text: string) => [GITHUB_TOKEN, DECISION_KEY, MODEL_KEY, fixture?.botToken]
    .filter((secret): secret is string => typeof secret === "string" && secret.length > 0)
    .reduce((result, secret) => result.replaceAll(secret, "[fixture-secret]"), text);
  let diagnosticSnapshot: (() => Record<string, unknown>) | undefined;
  let autoSourceAccountingSample: {
    state: string;
    reserved: number;
    received: number;
    unreceivedReservations: number;
  } | null = null;

  async function processInfo(pid: number, field: "lstart" | "command"): Promise<string | undefined> {
    const child = Bun.spawn(["/bin/ps", "-p", String(pid), "-o", `${field}=`], {
      stdout: "pipe",
      stderr: "ignore",
      env: { ...process.env, TZ: "UTC" },
    });
    const [output, status] = await Promise.all([new Response(child.stdout).text(), exit(child, 1_000)]);
    const value = output.trim();
    return status === 0 && value.length > 0 ? value : undefined;
  }
  async function processIdentity(pid: number): Promise<string | undefined> {
    const started = await processInfo(pid, "lstart");
    return started === undefined ? undefined : `pid=${pid};start=${started}`;
  }

  async function processRows(): Promise<Array<{ pid: number; command: string }>> {
    const child = Bun.spawn(["/bin/ps", "-axo", "pid=,command="], { stdout: "pipe", stderr: "ignore" });
    const [output, status] = await Promise.all([new Response(child.stdout).text(), exit(child, 1_000)]);
    if (status !== 0) throw new Error("could not inspect the isolated benchmark process tree");
    return output.split("\n").flatMap(line => {
      const match = /^\s*(\d+)\s+(.*)$/.exec(line);
      return match ? [{ pid: Number(match[1]), command: match[2]! }] : [];
    });
  }
  async function processSnapshots(pids: number[]): Promise<Array<{ pid: number; exitCode: number | null; output: string; error?: string }>> {
    const selected = [...new Set(pids.filter(pid => Number.isSafeInteger(pid) && pid > 0))].slice(0, 16);
    return Promise.all(selected.map(async pid => {
      try {
        const child = Bun.spawn(
          ["/bin/ps", "-p", String(pid), "-o", "pid=,ppid=,pgid=,stat=,lstart=,command="],
          { stdout: "pipe", stderr: "ignore", env: { ...process.env, TZ: "UTC" } },
        );
        const [output, exitCode] = await Promise.all([new Response(child.stdout).text(), exit(child, 1_000)]);
        return { pid, exitCode, output: output.trim().slice(0, 500) };
      } catch (error) {
        return { pid, exitCode: null, output: "", error: error instanceof Error ? error.message : String(error) };
      }
    }));
  }

  async function runtimeManifests(): Promise<Array<{
    path: string;
    botUid: string;
    runtimeId: string;
    pid: number;
    processIdentity: string;
  }>> {
    const runtimeRoot = join(stateDir, "agent-runtime");
    let entries;
    try {
      entries = await readdir(runtimeRoot, { withFileTypes: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw error;
    }
    const manifests = [];
    for (const entry of entries.filter(item => item.isDirectory())) {
      const path = join(runtimeRoot, entry.name, "runtime.json");
      try {
        const value: unknown = JSON.parse(await readFile(path, "utf8"));
        if (!record(value) || typeof value.botUid !== "string" || typeof value.runtimeId !== "string"
          || typeof value.pid !== "number" || !Number.isSafeInteger(value.pid)
          || typeof value.processIdentity !== "string") continue;
        if (fixture && value.botUid !== fixture.botUid) continue;
        manifests.push({
          path,
          botUid: value.botUid,
          runtimeId: value.runtimeId,
          pid: value.pid,
          processIdentity: value.processIdentity,
        });
      } catch {}
    }
    return manifests;
  }

  async function waitForIdentityExit(pid: number, identity: string, timeoutMs: number): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (await processIdentity(pid) !== identity) return true;
      await Bun.sleep(50);
    }
    return await processIdentity(pid) !== identity;
  }

  async function signalOwnedProcess(pid: number, expectedIdentity?: string): Promise<void> {
    const identity = await processIdentity(pid);
    if (!identity || (expectedIdentity !== undefined && identity !== expectedIdentity)) return;
    const command = await processInfo(pid, "command");
    if (!command?.includes(root) || await processIdentity(pid) !== identity) return;
    try { process.kill(pid, "SIGTERM"); } catch {}
    if (await waitForIdentityExit(pid, identity, 2_000)) return;
    if ((await processInfo(pid, "command"))?.includes(root) && await processIdentity(pid) === identity) {
      try { process.kill(pid, "SIGKILL"); } catch {}
      await waitForIdentityExit(pid, identity, 1_000);
    }
  }

  async function stopChildren(): Promise<{ remainingProcesses: string[]; errors: string[] }> {
    if (shutdownPromise) return shutdownPromise;
    shutdownPromise = (async () => {
      const errors: string[] = [];
      const waitForSubprocessHandle = async (child: Bun.Subprocess): Promise<void> => {
        await Promise.race([
          child.exited.then(() => undefined, () => undefined),
          Bun.sleep(1_000),
        ]);
      };
      const signalIfRunning = async (child: Bun.Subprocess, signal: "SIGTERM" | "SIGKILL"): Promise<void> => {
        if (await processIdentity(child.pid) === undefined) {
          await waitForSubprocessHandle(child);
          return;
        }
        try { child.kill(signal); } catch {}
      };
      const active = [...children, ...prReviewSubprocesses].filter(child => child.exitCode === null);
      for (const child of active) await signalIfRunning(child, "SIGTERM");
      if (active.length > 0) {
        await Promise.race([
          Promise.all(active.map(child => child.exited.then(() => undefined, () => undefined))),
          Bun.sleep(3_000),
        ]);
      }
      for (const child of [...children, ...prReviewSubprocesses].filter(item => item.exitCode === null)) {
        await signalIfRunning(child, "SIGKILL");
      }
      await Promise.race([
        Promise.all([...children, ...prReviewSubprocesses].map(child => child.exited.then(() => undefined, () => undefined))),
        Bun.sleep(1_000),
      ]);

      let manifests: Awaited<ReturnType<typeof runtimeManifests>> = [];
      try { manifests = await runtimeManifests(); }
      catch (error) { errors.push(`runtime manifest: ${error instanceof Error ? error.message : String(error)}`); }
      for (const manifest of manifests) {
        try {
          const identity = await processIdentity(manifest.pid);
          const command = await processInfo(manifest.pid, "command");
          if (identity === manifest.processIdentity && command?.includes(join(stateDir, "agent-runtime"))) {
            await signalOwnedProcess(manifest.pid, manifest.processIdentity);
          }
        } catch (error) {
          errors.push(`runtime pid ${manifest.pid}: ${error instanceof Error ? error.message : String(error)}`);
        }
      }

      try {
        const owned = (await processRows()).filter(item => item.pid !== process.pid && item.command.includes(root));
        await Promise.all(owned.map(item => signalOwnedProcess(item.pid)));
      } catch (error) {
        errors.push(`process scan: ${error instanceof Error ? error.message : String(error)}`);
      }
      let remainingProcesses: string[] = [];
      try {
        remainingProcesses = (await processRows())
          .filter(item => item.pid !== process.pid && item.command.includes(root))
          .map(item => `pid=${item.pid} command=${item.command.slice(0, 240)}`);
      } catch (error) {
        errors.push(`final process scan: ${error instanceof Error ? error.message : String(error)}`);
      }
      for (const child of [...children, ...prReviewSubprocesses].filter(item => item.exitCode === null)) {
        if (await processIdentity(child.pid) === undefined) {
          await waitForSubprocessHandle(child);
          if (await processIdentity(child.pid) === undefined) continue;
        }
        remainingProcesses.push(`pid=${child.pid} subprocess process still exists`);
      }
      return { remainingProcesses, errors };
    })();
    return shutdownPromise;
  }

  async function closeResources(): Promise<void> {
    if (resourceClosePromise) return resourceClosePromise;
    resourceClosePromise = (async () => {
      store?.close();
      store = undefined;
      db?.close();
      db = undefined;
      modelServer?.stop(true);
      modelServer = undefined;
      api?.close();
      api = undefined;
      await fixture?.close();
      fixture = undefined;
    })();
    return resourceClosePromise;
  }

  const signalHandler = () => {
    if (terminationStarted) return;
    terminationStarted = true;
    prReviewCancellationRequested = true;
    void (async () => {
      let state: Record<string, unknown> | null = null;
      let runtime: Array<{ path: string; botUid: string; runtimeId: string; pid: number }> = [];
      try { runtime = (await runtimeManifests()).map(({ path, botUid, runtimeId, pid }) => ({ path, botUid, runtimeId, pid })); }
      catch (error) { runtime = [{ path: "unavailable", botUid: "unknown", runtimeId: error instanceof Error ? error.message : String(error), pid: -1 }]; }
      try { state = diagnosticSnapshot?.() ?? null; }
      catch (error) { state = { diagnosticError: error instanceof Error ? error.message : String(error) }; }
      console.error(`[PR_REVIEW_ACCEPTANCE_INTERRUPTED] ${redact(JSON.stringify({
        signal: "SIGTERM",
        stage,
        elapsedMs: Date.now() - startedAt,
        selectedStage,
        root,
        runtime,
        state: state ?? { childProcesses: children.map(child => ({ pid: child.pid, exitCode: child.exitCode })) },
      }))}`);
      const cleanup = await stopChildren();
      try { await Promise.race([closeResources(), Bun.sleep(1_000)]); }
      catch (error) { cleanup.errors.push(`resource close: ${error instanceof Error ? error.message : String(error)}`); }
      const logs = await Promise.race([
        Promise.all(outputs).then(parts => parts.flat().join("\n")),
        Bun.sleep(1_000).then(() => ""),
      ]);
      if (logs.length > 0) console.error(redact(logs.slice(-20_000)));
      console.error(`[PR_REVIEW_ACCEPTANCE_CLEANUP] ${redact(JSON.stringify(cleanup))}`);
      process.exit(143);
    })().catch(error => {
      console.error(`[PR_REVIEW_ACCEPTANCE_SHUTDOWN_ERROR] stage=${stage} error=${redact(error instanceof Error ? error.message : String(error))}`);
      process.exit(143);
    });
  };
  process.on("SIGTERM", signalHandler);
  const overallDeadlineMs = 5 * 60_000;
  const deadlineTimer = setTimeout(() => {
    console.error(`[PR_REVIEW_ACCEPTANCE_DEADLINE] exceeded ${overallDeadlineMs}ms at stage=${stage}`);
    try { process.kill(process.pid, "SIGTERM"); } catch {}
  }, overallDeadlineMs);
  try {
    setStage(`stage ${selectedStage}: creating isolated directories`);
    await Promise.all([mkdir(binPath), mkdir(agentPath), mkdir(sessionDir), mkdir(tempDir), mkdir(seedRepoPath)]);
    setStage("generating local Decisions TLS certificate");
    const { keyPath, certificatePath } = await createCertificate(root);
    setStage("starting isolated GitHub and Decisions API fixture");
    api = await createPrReviewApiFixture({ keyPath, certificatePath, decisionKey: DECISION_KEY, githubToken: GITHUB_TOKEN });
    assert.equal(new URL(api.githubUrl).hostname, "127.0.0.1");
    assert.equal(new URL(api.decisionsUrl).hostname, "127.0.0.1");

    const historicalStart = Date.now() - 10 * 60_000;
    for (let index = 0; index < 101; index += 1) {
      api.publishComment(ghComment(1000 + index, `historical fixture comment ${index}`, historicalStart + index * 500), 7);
    }
    api.publishReview(ghReview(1900, "historical fixture review", historicalStart - 5_000), 7);
    if (selectedStage === "full" || selectedStage === "observe") {
      api.scheduleCommentOnNextPullRead(ghComment(2001, `${OBSERVE_MARKERS[0]} please add the specifically requested line to review.txt`, Date.now() + 10_000), 7);
      api.scheduleCommentOnNextPullRead(ghComment(2002, `${OBSERVE_MARKERS[1]} a general update with no requested work`, Date.now() + 10_001), 7);
      api.scheduleCommentOnNextPullRead(ghComment(2003, `${OBSERVE_MARKERS[2]} low-confidence affirmative request`, Date.now() + 10_002), 7);
      api.scheduleCommentOnNextPullRead(ghComment(2004, `${OBSERVE_MARKERS[3]} low-confidence negative request`, Date.now() + 10_003), 7);
      api.scheduleCommentOnNextPullRead(ghComment(2005, `${OBSERVE_MARKERS[4]} unclear request`, Date.now() + 10_004), 7);
      api.scheduleReviewOnNextPullRead(ghReview(2901, OBSERVE_MARKERS[5], Date.now() + 10_005), 7);
    }
    api.setPullRequest(8, { state: "closed", merged: false, title: "Closed fixture PR", headSha: "closed-fixture-sha" });
    api.setPullRequest(9, { state: "closed", merged: true, title: "Merged fixture PR", headSha: "merged-fixture-sha" });
    api.setPullRequest(10, { state: "open", merged: false, title: "Legacy watch fixture PR", headSha: "legacy-fixture-sha" });

    setStage("starting encrypted loopback Octo fixture");
    fixture = await createOctoProtocolFixture({
      cardProfileBody: { enabled: false },
      botEventsStatus: 404,
      groupContexts: {
        [TARGET.channelId]: {
          content: "Isolated PR review atomic area.",
          version: 1,
          updatedAt: null,
          updatedBy: "owner-user-uid",
        },
      },
      managementBodies: {
        [`GET /v1/bot/groups/${GROUP_ID}/threads`]: [{
          short_id: THREAD_ID,
          group_no: GROUP_ID,
          channel_id: TARGET.channelId,
          channel_type: 5,
          name: "PR Review Atomic Area",
          creator_uid: "owner-user-uid",
          status: 1,
          member_count: 2,
          message_count: 0,
          created_at: "2026-12-03T00:00:00.000Z",
          updated_at: "2026-12-03T00:00:00.000Z",
        }],
        [`GET /v1/bot/groups/${GROUP_ID}/threads/${THREAD_ID}`]: {
          short_id: THREAD_ID,
          group_no: GROUP_ID,
          channel_id: TARGET.channelId,
          channel_type: 5,
          name: "PR Review Atomic Area",
          creator_uid: "owner-user-uid",
          status: 1,
          member_count: 2,
          message_count: 0,
          created_at: "2026-12-03T00:00:00.000Z",
          updated_at: "2026-12-03T00:00:00.000Z",
        },
      },
    });

    const modelKey = MODEL_KEY;
    setStage("starting bounded localhost model fixture");
    modelServer = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(request) {
        try {
          const url = new URL(request.url);
          assert.equal(url.hostname, "127.0.0.1", "model request escaped loopback");
          if (url.pathname === "/v1/models" && request.method === "GET") {
            return Response.json({ object: "list", data: [{ id: "fixture", object: "model" }] });
          }
          if (request.method === "GET") return new Response("not found", { status: 404 });
          assert.equal(url.pathname, "/v1/chat/completions");
          assert.equal(request.method, "POST");
          assert.equal(request.headers.get("authorization"), `Bearer ${modelKey}`);
          const body = await request.json() as Record<string, unknown>;
          modelRequests += 1;
          if (modelRequests > MAX_MODEL_REQUESTS) throw new Error("localhost model request budget exceeded");
          const selection = selectUserPrompt(body);
          const userText = selection.text;
          modelObservations.push({
            request: modelRequests,
            bodyKeys: Object.keys(body).slice(0, 20),
            messageRoles: Array.isArray(body.messages)
              ? body.messages.flatMap(value => record(value) && typeof value.role === "string" ? [value.role] : [])
              : [],
            inputTypes: Array.isArray(body.input)
              ? body.input.flatMap(value => record(value) && typeof value.type === "string" ? [value.type] : [])
              : [],
            selectedUserLength: userText.length,
            promptSource: selection.source,
            userFrameLengths: selection.userFrameLengths,
            excludedContextFrames: selection.excludedContextFrames,
            userFrameKinds: selection.userFrameKinds,
            promptMarkers: [...new Set(userText.match(/PR_REVIEW_[A-Z0-9_]+/g) ?? [])].slice(0, 30),
            tools: toolNames(body),
          });

          if (userText.includes("PR_REVIEW_CREATE_OBSERVE") && !observeCreateIssued) {
            assert.ok(hasTool(body, "watch"), "OMP did not advertise the watch host tool in the target subarea");
            observeCreateIssued = true;
            const tool: ToolCall = {
              id: "pr-review-create-observe",
              name: "watch",
              args: {
                action: "create",
                purpose: "pr-review",
                mode: "observe",
                resource: "github://pr-review-fixture/isolated-repo/pull/7",
                taskScope: TASK_SCOPE,
                eventTypes: ["comment", "review"],
                decisionConsent: true,
                timeout: 600,
                sourceBudget: 40,
                decisionBudget: 8,
              },
            };
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_GET_OBSERVE")) {
            if (!observeGetIssued) {
              observeGetIssued = true;
              const watch = requireWatch("observe", 7);
              const tool: ToolCall = { id: "pr-review-get-observe", name: "watch", args: { action: "get", id: watch.id } };
              toolCalls.push(tool);
              return completion({ tool });
            }
            queryResults.observe = toolResultTexts(body).at(-1) ?? "";
            return completion({ text: "PR_REVIEW_OBSERVE_QUERY_RETURNED" });
          }
          if (userText.includes("PR_REVIEW_STOP_OBSERVE") && !observeStopIssued) {
            observeStopIssued = true;
            const watch = requireWatch("observe", 7);
            const tool: ToolCall = { id: "pr-review-stop-observe", name: "watch", args: { action: "stop", id: watch.id } };
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_CREATE_AUTO_AND_ASK")) {
            if (!autoCreateIssued) {
              assert.ok(hasTool(body, "watch"), "OMP did not advertise watch for automatic PR follow-up");
              autoCreateIssued = true;
              const tool: ToolCall = {
                id: "pr-review-create-auto",
                name: "watch",
                args: {
                  action: "create",
                  purpose: "pr-review",
                  mode: "auto",
                  resource: "github://pr-review-fixture/isolated-repo/pull/7",
                  taskScope: TASK_SCOPE,
                  eventTypes: ["comment", "review"],
                  decisionConsent: true,
                  timeout: 600,
                  sourceBudget: 50,
                  decisionBudget: 8,
                  wakeBudget: 1,
                },
              };
              toolCalls.push(tool);
              return completion({ tool });
            }
            if (!askIssued) {
              assert.ok(hasTool(body, "ask"), "OMP did not advertise the native ask tool");
              askIssued = true;
              const tool: ToolCall = {
                id: "pr-review-pending-ask",
                name: "ask",
                args: { questions: [{ id: "pr-review-pending-ask", question: "Confirm the exact requested review.txt change." }] },
              };
              toolCalls.push(tool);
              return completion({ tool });
            }
            return completion({ text: "PR_REVIEW_ASK_ANSWER_RECEIVED" });
          }
          if (userText.includes("PR_REVIEW_LIST") && !listIssued) {
            listIssued = true;
            const tool: ToolCall = { id: "pr-review-list", name: "watch", args: { action: "list", limit: 20, offset: 0 } };
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_LIST") && listIssued) {
            queryResults.list = toolResultTexts(body).at(-1) ?? "";
            return completion({ text: "PR_REVIEW_LIST_RETURNED" });
          }
          if (userText.includes("PR_REVIEW_GET_AUTO")) {
            if (!autoGetIssued) {
              autoGetIssued = true;
              const watch = requireWatch("auto", 7);
              const tool: ToolCall = { id: "pr-review-get-auto", name: "watch", args: { action: "get", id: watch.id } };
              toolCalls.push(tool);
              return completion({ tool });
            }
            const result = toolResultTexts(body).at(-1) ?? "";
            const spill = /recover: (local:\/\/\d+\.log) \(region (\d+)\)/u.exec(result);
            if (spill) {
              const tool: ToolCall = {
                id: "pr-review-read-auto-artifact",
                name: "bash",
                args: {
                  command: `awk '/^### region ${spill[2]} \\(watch, / { getline; getline; print; exit }' ${spill[1]} | jq -c '{events: [.events[] | select(.taskResult != null) | {body: .body.text, taskResult}]}'`,
                },
              };
              toolCalls.push(tool);
              return completion({ tool });
            }
            queryResults.auto = result;
            return completion({ text: "PR_REVIEW_AUTO_RESULT_RETURNED" });
          }
          if (userText.includes("PR_REVIEW_STOP_AUTO") && !autoStopIssued) {
            autoStopIssued = true;
            const watch = requireWatch("auto", 7);
            const tool: ToolCall = { id: "pr-review-stop-auto", name: "watch", args: { action: "stop", id: watch.id } };
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_CREATE_LEGACY") && !legacyCreateIssued) {
            assert.ok(hasTool(body, "watch"), "OMP did not advertise the legacy watch host tool");
            legacyCreateIssued = true;
            const tool: ToolCall = {
              id: "pr-review-create-legacy",
              name: "watch",
              args: {
                action: "create",
                resource: "github://pr-review-fixture/isolated-repo/pull/10",
                eventTypes: ["comment"],
                consumeCondition: "Determine whether this low-confidence negative comment is related to the legacy watch task.",
                decisionConsent: true,
                taskScope: "Record the legacy watch judgment without changing files.",
                timeout: 600,
                sourceBudget: 12,
                decisionBudget: 2,
                wakeBudget: 1,
              },
            };
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_STOP_LEGACY") && !legacyStopIssued) {
            legacyStopIssued = true;
            const watch = legacyWatch();
            const tool: ToolCall = { id: "pr-review-stop-legacy", name: "watch", args: { action: "stop", id: watch.id } };
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_CREATE_CLOSED") && !closedCreateIssued) {
            closedCreateIssued = true;
            const tool = createWatchCall(8, "pr-review-create-closed");
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes("PR_REVIEW_CREATE_MERGED") && !mergedCreateIssued) {
            mergedCreateIssued = true;
            const tool = createWatchCall(9, "pr-review-create-merged");
            toolCalls.push(tool);
            return completion({ tool });
          }
          if (userText.includes(AUTO_MARKERS[0])) {
            autoWakePrompts.push(userText);
            if (!autoEditIssued) {
              const bash = (Array.isArray(body.tools) ? body.tools : [])
                .find(value => record(value) && record(value.function) && value.function.name === "bash") as OaiTool | undefined;
              if (!bash?.function?.parameters) throw new Error("OMP did not advertise the bash tool for the automatic follow-up");
              const parameters = bash.function.parameters;
              if (!record(parameters.properties) || !Object.hasOwn(parameters.properties, "command")) {
                throw new Error("OMP bash tool has no command input");
              }
              autoEditIssued = true;
              const command = `printf '%s\\n' ${shellQuote("review: completed")} > review.txt && ${shellQuote(process.execPath)} test review.test.ts && printf '%s\\n' PR_REVIEW_TEST_EXIT=0`;
              const tool: ToolCall = { id: "pr-review-apply-and-test", name: "bash", args: { command } };
              toolCalls.push(tool);
              return completion({ tool });
            }
            const bashResults = namedToolResultTexts(body, "bash");
            const testOutput = bashResults.at(-1) ?? "";
            const genericToolResults = toolResultTexts(body);
            const requiredEvidence = [
              "PR_REVIEW_TEST_EXIT=0",
              "1 pass",
              "0 fail",
              "Ran 1 test across 1 file",
            ];
            const missingEvidence = requiredEvidence.filter(evidence => !testOutput.includes(evidence));
            if (missingEvidence.length > 0) {
              const bashTail = redact(testOutput.slice(-2_000));
              const latestToolTail = redact((genericToolResults.at(-1) ?? "").slice(-2_000));
              throw new Error(
                `focused worktree test did not complete successfully or return its actual result `
                + `(bashResults=${bashResults.length}; genericToolResults=${genericToolResults.length}; `
                + `missing=${missingEvidence.join(",")}; bashTail=${JSON.stringify(bashTail)}; `
                + `latestToolTail=${JSON.stringify(latestToolTail)})`,
              );
            }
            const [testedSource, testedReview] = await Promise.all([
              readFile(join(repoPath, "review.test.ts"), "utf8"),
              readFile(reviewPath, "utf8"),
            ]);
            assert.equal(testedSource, REVIEW_TEST_SOURCE, "Bash did not run the intended focused test file");
            assert.equal(testedReview, "review: completed\n", "Bash did not leave the intended worktree file result");
            actualTestOutput = testOutput;
            return completion({ text: `PR_REVIEW_TASK_RESULT_CONFIRMED\nActual focused test output:\n${testOutput}` });
          }
          return completion({ text: "PR_REVIEW_FIXTURE_ACK" });
        } catch (caught) {
          modelError = caught instanceof Error ? caught.message : String(caught);
          return new Response(modelError, { status: 400 });
        }
      },
    });
    assert.ok(modelServer.port, "localhost model fixture did not bind");

    setStage("creating isolated temporary Git repository and worktree");
    const gitEnv = {
      HOME: root,
      PATH: "/usr/bin:/bin",
      TMPDIR: tempDir,
      LANG: "C",
      TZ: "UTC",
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_CONFIG_GLOBAL: "/dev/null",
      GIT_TERMINAL_PROMPT: "0",
    };
    await runCommand(["git", "init", "--quiet", "--initial-branch=main"], seedRepoPath, gitEnv);
    await runCommand(["git", "config", "user.name", "PR Review Fixture"], seedRepoPath, gitEnv);
    await runCommand(["git", "config", "user.email", "pr-review-fixture@localhost"], seedRepoPath, gitEnv);
    await writeFile(join(seedRepoPath, "review.txt"), "review: pending\n");
    await writeFile(join(seedRepoPath, "review.test.ts"), REVIEW_TEST_SOURCE);
    await runCommand(["git", "add", "review.txt", "review.test.ts"], seedRepoPath, gitEnv);
    await runCommand(["git", "commit", "--quiet", "-m", "isolated fixture baseline"], seedRepoPath, gitEnv);
    await runCommand(["git", "worktree", "add", "--detach", repoPath, "HEAD"], seedRepoPath, gitEnv);
    assert.equal(await runCommand(["git", "remote", "-v"], repoPath, gitEnv), "", "temporary Git worktree must have no remote");
    assert.ok((await runCommand(["git", "worktree", "list", "--porcelain"], seedRepoPath, gitEnv)).includes(repoPath));
    assert.equal(await runCommand(["git", "rev-parse", "--show-toplevel"], repoPath, gitEnv), repoPath);
    assert.equal(relative(repoPath, reviewPath), "review.txt");

    await writeFile(join(binPath, "gh"), `#!/bin/sh
if [ "$1" = "auth" ] && [ "$2" = "token" ] && [ "$3" = "--hostname" ] && [ "$4" = "github.com" ]; then
  printf '%s\\n' '${GITHUB_TOKEN}'
  exit 0
fi
exit 2
`, { mode: 0o755 });
    await writeFile(join(root, "native.yml"), "autoRetry:\n  enabled: false\nasync:\n  enabled: false\n");
    await writeFile(join(agentPath, "models.yml"), JSON.stringify({ providers: {
      "local-pr-review": {
        baseUrl: `http://127.0.0.1:${modelServer.port}/v1`,
        apiKey: MODEL_KEY,
        api: "openai-completions",
        models: [{ id: "fixture", name: "PR Review Local Fixture", reasoning: false, input: ["text"], contextWindow: 32_768, maxTokens: 2_048, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 } }],
      },
    } }));
    const nativeConfigPath = join(root, "native.yml");
    await writeFile(configPath, JSON.stringify({
      apiUrl: fixture.apiUrl,
      botToken: fixture.botToken,
      ownerId: fixture.ownerUid,
      allowedGroupIds: [GROUP_ID],
      stateDir,
      sessionsDir: sessionDir,
      ompCommand: realOmp,
      ompExtraArgs: ["--model", "local-pr-review/fixture", "--no-skills", "--no-rules", "--no-context-files", "--no-lsp", "--config", nativeConfigPath],
      startupTimeoutMs: 30_000,
      cancelTimeoutMs: 3_000,
      ask: { timeoutMs: 1_800_000 },
      groupHistory: { enabled: false, maxMessages: 50 },
      decisions: { enabled: true, protocol: "openai-decisions", baseUrl: api.decisionsUrl, model: "local-fixture", apiKeyEnv: "OMP_CHANNEL_OCTO_DECISION_KEY" },
    }), { mode: 0o600 });

    const childEnv = {
      HOME: root,
      PATH: `${binPath}:/usr/bin:/bin`,
      TMPDIR: tempDir,
      PI_CODING_AGENT_DIR: agentPath,
      PI_NO_TITLE: "1",
      NODE_EXTRA_CA_CERTS: certificatePath,
      OMP_CHANNEL_OCTO_DECISION_KEY: DECISION_KEY,
      GH_CONFIG_DIR: join(root, "gh-config"),
      PR_REVIEW_GITHUB_FIXTURE_URL: api.githubUrl,
      PR_REVIEW_FAST_POLL: "1",
      LANG: "C",
      TZ: "UTC",
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_CONFIG_GLOBAL: "/dev/null",
      GIT_TERMINAL_PROMPT: "0",
    };

    async function launch(): Promise<{ child: Bun.Subprocess; connection: FixtureConnection }> {
      if (prReviewCancellationRequested) throw new Error("PR review acceptance was interrupted before the OCO CLI launch");
      setStage(`launching real OCO CLI instance ${children.length + 1}`);
      const child = Bun.spawn(
        sourceCliCommand(
          root,
          ["run", "--config", configPath],
          ["--preload", networkPreload],
        ),
        {
          cwd: root,
          env: childEnv,
          stdin: "ignore",
          stdout: "pipe",
          stderr: "pipe",
        },
      );
      children.push(child);
      outputs.push(Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text()]));
      setStage(`waiting up to 20000ms for OCO CLI instance ${children.length} WebSocket connection`);
      const connection = await fixture!.waitForConnection(children.length, 20_000);
      setStage(`waiting up to 15000ms for OCO CLI instance ${children.length} encrypted Octo authentication`);
      await waitForFixture(() => connection.ready ? true : undefined, 15_000, "PR review OCO CLI did not authenticate to encrypted loopback Octo");
      return { child, connection };
    }

    const inboundMessageIds = new Map<string, string>();
    let nextInboundMessageId = 9_007_199_254_741_000n;

    function send(connection: FixtureConnection, text: string, messageKey: string): void {
      let messageId = inboundMessageIds.get(messageKey);
      if (messageId === undefined) {
        messageId = (nextInboundMessageId++).toString();
        inboundMessageIds.set(messageKey, messageId);
      }
      fixture!.sendInbound(connection, {
        fromUid: fixture!.ownerUid,
        channelId: TARGET.channelId,
        channelType: 5,
        text,
        messageId,
        mention: { uids: [fixture!.botUid] },
      });
    }

    function taskForMessage(messageKey: string): TaskRow | null {
      const messageId = inboundMessageIds.get(messageKey) ?? messageKey;
      return db!.query<TaskRow, [string]>("SELECT id, state, result_text, error_text FROM tasks WHERE message_id = ?")
        .get(messageId) ?? null;
    }
    function inboundForMessage(messageKey: string): {
      message_id: string;
      text: string;
      kind: string;
      command_state: string | null;
      task_id: string | null;
    } | null {
      const messageId = inboundMessageIds.get(messageKey);
      if (messageId === undefined || db === undefined) return null;
      return db.query<{
        message_id: string;
        text: string;
        kind: string;
        command_state: string | null;
        task_id: string | null;
      }, [string]>(
        "SELECT message_id, text, kind, command_state, task_id FROM inbound WHERE message_id = ?",
      ).get(messageId) ?? null;
    }

    function worktreeBindingReceipts(binding: { sessionId: string; cwd: string }): FixtureSentMessage[] {
      return (fixture?.sentMessages ?? []).filter(message => {
        const text = messageText(message);
        return message.body.channel_id === TARGET.channelId
          && message.body.channel_type === TARGET.channelType
          && text.includes(`已创建会话 ${binding.sessionId}`)
          && text.includes(`cwd=${binding.cwd}`);
      });
    }

    function wakeTasks(): WakeTaskRow[] {
      return db!.query<WakeTaskRow, []>("SELECT id, message_id, state FROM tasks WHERE message_id LIKE 'watch:event:%'").all();
    }

    function allWatches(): SourceWatchRecord[] {
      return store!.listSourceWatches(fixture!.botUid);
    }

    function prWatches(): PrReviewRecord[] {
      return allWatches().map(watch => watch as PrReviewRecord).filter(watch => watch.spec.purpose === "pr-review");
    }

    function legacyWatch(): SourceWatchRecord {
      const watch = allWatches().find(record => record.spec.purpose === undefined && record.spec.resource.endsWith("/pull/10"));
      if (!watch) throw new Error("missing legacy source watch for pull request 10");
      return watch;
    }

    function requireWatch(mode: ReviewMode, pullNumber: number): PrReviewRecord {
      const resource = `/pull/${pullNumber}`;
      const watch = prWatches().find(record => record.spec.mode === mode && record.spec.resource.endsWith(resource));
      if (!watch) throw new Error(`missing ${mode} PR review subscription for pull ${pullNumber}`);
      return watch;
    }

    function sourceEvents(watch: SourceWatchRecord): SourceWatchEventRecord[] {
      return store!.listSourceWatchEvents(watch.id, Number.POSITIVE_INFINITY);
    }

    function eventFor(watch: PrReviewRecord, marker: string): SourceWatchEventRecord | undefined {
      return sourceEvents(watch).find(event => eventText(event).includes(marker));
    }
    function decisionCount(marker: string): number {
      return api!.decisions.filter(request => JSON.stringify(request.body).includes(marker)).length;
    }
    diagnosticSnapshot = () => {
      const markers = [...OBSERVE_MARKERS, ...AUTO_MARKERS, "PR_REVIEW_LOW_CONFIDENCE_NEGATIVE_LEGACY"];
      const fixtureState = fixture;
      const apiState = api;
      const storeState = store;
      const databaseState = db;
      const watches = storeState && fixtureState ? storeState.listSourceWatches(fixtureState.botUid) : [];
      const targetBinding = storeState && fixtureState ? storeState.getBinding(fixtureState.botUid, TARGET) : null;
      const targetWorkerLedger = storeState && fixtureState
        ? storeState.listWorkerLedger(fixtureState.botUid)
          .filter(worker => worker.cwd === repoPath || (targetBinding !== null && (
            worker.sessionId === targetBinding.sessionId
            || (targetBinding.sessionFile !== null && worker.sessionFile === targetBinding.sessionFile)
          )))
          .map(worker => ({
            id: worker.id,
            botUid: worker.botUid,
            runtimeId: worker.runtimeId,
            pid: worker.pid,
            pgid: worker.pgid,
            identity: worker.identity,
            state: worker.state,
            cwd: worker.cwd,
            moveTargetCwd: worker.moveTargetCwd,
            sessionId: worker.sessionId,
            sessionFile: worker.sessionFile,
          }))
        : [];
      const sessionClaimKeys = new Set<string>();
      const addSessionClaimKeys = (sessionId: string | null | undefined, sessionFile: string | null | undefined) => {
        if (sessionId) sessionClaimKeys.add(JSON.stringify(["session", sessionId]));
        if (sessionFile) sessionClaimKeys.add(JSON.stringify(["file", resolve(sessionFile)]));
      };
      addSessionClaimKeys(targetBinding?.sessionId, targetBinding?.sessionFile);
      for (const worker of targetWorkerLedger) addSessionClaimKeys(worker.sessionId, worker.sessionFile);
      const runtimeSessionClaims = (() => {
        const path = join(stateDir, "agent-runtime", "fleet.sqlite");
        const keys = [...sessionClaimKeys].slice(0, 20);
        if (keys.length === 0) return { path, sessionKeys: keys, rows: [] };
        let runtimeDatabase: Database | undefined;
        try {
          runtimeDatabase = new Database(path, { readonly: true });
          const placeholders = keys.map(() => "?").join(",");
          const rows = runtimeDatabase.query(`
            SELECT c.session_key, c.build_identity, c.task_id, c.run_id,
                   r.runtime_id, r.stage, r.settled, r.updated_at,
                   d.status AS domain_status, d.runtime_id AS domain_runtime_id, d.runtime_pid, d.process_identity
            FROM fleet_session_claims c
            LEFT JOIN fleet_runs r
              ON r.build_identity = c.build_identity AND r.task_id = c.task_id AND r.run_id = c.run_id
            LEFT JOIN fleet_domains d ON d.build_identity = c.build_identity
            WHERE c.session_key IN (${placeholders})
            ORDER BY c.session_key
            LIMIT 20
          `).all(...keys);
          return { path, sessionKeys: keys, rows };
        } catch (error) {
          return { path, sessionKeys: keys, error: error instanceof Error ? error.message : String(error) };
        } finally {
          runtimeDatabase?.close(false);
        }
      })();
      const sourceWatches = watches.map(watch => {
        const spec = watch.spec as PrReviewRecord["spec"];
        return {
          id: watch.id,
          purpose: spec.purpose ?? null,
          mode: spec.mode ?? null,
          resource: spec.resource,
          state: watch.state,
          budgets: {
            source: { used: watch.sourceUsed, limit: spec.sourceBudget },
            decisions: { used: watch.decisionUsed, limit: spec.decisionBudget },
            wake: { used: watch.wakeUsed, limit: spec.wakeBudget ?? null },
          },
          events: storeState!.listSourceWatchEvents(watch.id, Number.POSITIVE_INFINITY).map(event => ({
            id: event.id,
            markers: markers.filter(marker => eventText(event).includes(marker)),
            state: event.state,
            consumeState: event.consumeState,
            decision: event.consumeDecision ? {
              choice: event.consumeDecision.choice,
              probability: event.consumeDecision.probability,
            } : null,
            wakeStatus: event.wakeStatus,
            wakeTaskId: event.wakeTaskId,
            error: event.error ?? null,
          })),
        };
      });
      const tableNames = ["allowed_chats", "chats", "inbound", "ingress_jobs", "questions", "source_watch_events", "source_watches", "tasks"];
      const database = databaseState === undefined ? null : {
        counts: Object.fromEntries(tableNames.map(tableName => [
          tableName,
          databaseState.query<{ count: number }, []>(`SELECT COUNT(*) AS count FROM ${tableName}`).get()?.count ?? 0,
        ])),
        inbound: databaseState.query<{
          channel_id: string;
          message_id: string;
          sender_id: string;
          text: string;
          kind: string;
          command_state: string;
          task_id: string | null;
        }, []>("SELECT channel_id, message_id, sender_id, text, kind, command_state, task_id FROM inbound LIMIT 12").all(),
        tasks: databaseState.query<{
          id: string;
          message_id: string;
          state: string;
          error_text: string | null;
        }, []>("SELECT id, message_id, state, error_text FROM tasks LIMIT 12").all(),
      };
      return {
        stage,
        selectedStage,
        elapsedMs: Date.now() - startedAt,
        root,
        childProcesses: children.map(child => ({ pid: child.pid, exitCode: child.exitCode })),
        setupSubprocesses: prReviewSubprocesses.map(child => ({ pid: child.pid, exitCode: child.exitCode })),
        inboundMessageIds: [...inboundMessageIds.entries()].map(([key, messageId]) => ({ key, messageId })),
        octo: {
          connections: fixtureState?.connections.map(connection => ({
            wsPath: connection.wsPath,
            ready: connection.ready,
            closed: connection.closed,
            recvAcks: connection.recvAcks,
          })) ?? [],
          managementRequestCount: fixtureState?.managementRequests.length ?? 0,
          managementRequests: fixtureState?.managementRequests.slice(-20).map(request => ({
            method: request.method,
            path: request.path,
          })) ?? [],
          sentMessages: fixtureState?.sentMessages.length ?? 0,
        },
        model: {
          requests: modelRequests,
          error: modelError ?? null,
          toolCalls: toolCalls.map(call => ({ id: call.id, name: call.name })),
          observations: modelObservations,
        },
        github: {
          error: apiState?.error ?? null,
          requestCount: apiState?.githubRequests.length ?? 0,
          requests: apiState?.githubRequests.slice(-20).map(request => ({ method: request.method, path: request.path })) ?? [],
          decisions: apiState ? {
            count: apiState.decisions.length,
            byMarker: markers.map(marker => ({
              marker,
              count: apiState.decisions.filter(request => JSON.stringify(request.body).includes(marker)).length,
            })),
          } : null,
          networkRejectionCount: apiState?.networkRejections.length ?? 0,
          networkRejections: apiState?.networkRejections.map(url => {
            try { return new URL(url).origin; }
            catch { return "invalid URL"; }
          }) ?? [],
        },
        sourceAccounting: autoSourceAccountingSample,
        runtimeSessionClaims,
        worktreeBinding: {
          expectedCwd: repoPath,
          command: inboundForMessage("pr-review-bind-worktree"),
          binding: targetBinding,
          workerLedger: targetWorkerLedger,
          exactSuccessReceipts: targetBinding === null ? [] : worktreeBindingReceipts(targetBinding)
            .map(message => redact(messageText(message)).slice(0, 800)),
          recentVisibleReceipts: fixtureState?.sentMessages
            .filter(message =>
              message.body.channel_id === TARGET.channelId &&
              message.body.channel_type === TARGET.channelType)
            .slice(-12)
            .map(message => redact(messageText(message)).slice(0, 800)) ?? [],
        },
        database,
        sourceWatches,
      };
    };

    function createWatchCall(pullNumber: number, id: string): ToolCall {
      return {
        id,
        name: "watch",
        args: {
          action: "create",
          purpose: "pr-review",
          mode: "observe",
          resource: `github://pr-review-fixture/isolated-repo/pull/${pullNumber}`,
          taskScope: TASK_SCOPE,
          eventTypes: ["comment", "review"],
          decisionConsent: true,
          timeout: 600,
          sourceBudget: 20,
          decisionBudget: 5,
        },
      };
    }

    async function wait(description: string, predicate: () => boolean, timeoutMs = 90_000): Promise<void> {
      const stageTimeoutMs = selectedStage === "full" ? timeoutMs : Math.min(timeoutMs, 30_000);
      setStage(`waiting up to ${stageTimeoutMs}ms: ${description}`);
      await waitForFixture(() => {
        assert.equal(modelError, undefined, `localhost model fixture failed: ${modelError}`);
        assert.equal(api!.error, undefined, `local PR review API fixture failed: ${api!.error}`);
        const child = children.at(-1);
        assert.ok(child && child.exitCode === null, `isolated OCO CLI exited while waiting for ${description}`);
        return predicate() ? true : undefined;
      }, stageTimeoutMs, description);
    }

    async function finishStage(result: Record<string, unknown>): Promise<void> {
      setStage(`stage ${selectedStage}: stopping isolated CLI, OMP and runtime processes`);
      const active = children.at(-1);
      if (active && active.exitCode === null) {
        active.kill("SIGTERM");
        assert.equal(await exit(active), 0, "stage CLI did not shut down gracefully");
      }
      const cleanup = await stopChildren();
      assert.deepEqual(cleanup.errors, [], "isolated process cleanup reported an error");
      assert.deepEqual(cleanup.remainingProcesses, [], "isolated CLI/OMP/runtime processes remained after stage cleanup");
      assert.equal(api!.networkRejections.length, 0, "CLI attempted a non-loopback fetch");
      assert.equal(allWatches().reduce((sum, watch) => sum + watch.sourceUsed, 0), api!.githubRequests.length);
      assert.equal(allWatches().reduce((sum, watch) => sum + watch.decisionUsed, 0), api!.decisions.length);
      assert.ok(api!.githubRequests.every(request =>
        request.method === "GET" && request.authorization === `Bearer ${GITHUB_TOKEN}` && request.apiVersion === "2022-11-28",
      ), "GitHub fixture did not receive the source adapter's read-only credential path");
      assert.ok(api!.decisions.every(request => request.authorization === `Bearer ${DECISION_KEY}`));
      const combinedOutput = (await Promise.all(outputs)).flat().join("\n");
      for (const secret of [GITHUB_TOKEN, DECISION_KEY, MODEL_KEY, fixture!.botToken]) {
        assert.equal(combinedOutput.includes(secret), false, "fixture credential reached CLI output");
      }
      successful = true;
      console.log(JSON.stringify({ result: "passed", stage: selectedStage, ...result }));
    }

    async function runTerminalCases(connection: FixtureConnection) {
      const wakeCountBeforeLegacy = wakeTasks().length;
      const legacyDecisionStart = api!.decisions.length;
      const legacyMarker = "PR_REVIEW_LOW_CONFIDENCE_NEGATIVE_LEGACY";
      // The initialization scan sees one event; Retry-After holds the next poll until stop is exercised.
      api!.setRetryAfterForPull(10, 300);
      api!.scheduleCommentOnNextPullRead(
        ghComment(4001, `${legacyMarker} a low-confidence negative judgment for the legacy watch`, Date.now()),
        10,
      );
      send(connection, "PR_REVIEW_CREATE_LEGACY", "pr-review-create-legacy");
      await wait("legacy source watch baseline", () => {
        const watch = allWatches().find(record => record.spec.purpose === undefined && record.spec.resource.endsWith("/pull/10"));
        return taskForMessage("pr-review-create-legacy")?.state === "completed" && watch?.state === "watching";
      });
      await wait("legacy low-confidence negative keeps the historical classification", () => {
        const watch = legacyWatch();
        const event = sourceEvents(watch).find(candidate => eventText(candidate).includes(legacyMarker));
        return event?.state === "ready" && event.consumeState === "not_satisfied";
      });
      const legacy = legacyWatch();
      const legacyEvent = sourceEvents(legacy).find(candidate => eventText(candidate).includes(legacyMarker));
      if (!legacyEvent) throw new Error("legacy low-confidence negative event disappeared");
      assert.equal(legacy.spec.purpose, undefined);
      assert.equal(legacyEvent.consumeState, "not_satisfied");
      assert.equal(legacyEvent.consumeDecision?.choice, "not_satisfied");
      assert.equal(legacyEvent.consumeDecision?.probability, 0.4);
      assert.equal(legacyEvent.state, "ready");
      assert.equal(legacyEvent.wakeTaskId, null);
      assert.equal(legacy.decisionUsed, 1);
      assert.equal(decisionCount(legacyMarker), 1, "legacy low-confidence negative must not be retried");
      assert.equal(api!.decisions.length - legacyDecisionStart, 1);
      assert.equal(wakeTasks().length, wakeCountBeforeLegacy, "legacy low-confidence negative must not dispatch work");
      assert.equal(legacy.state, "watching", "legacy watch must still be stoppable after its low-confidence judgment");
      assert.ok(legacy.sourceUsed < legacy.spec.sourceBudget, "legacy fixture polling exhausted its source budget before stop");
      send(connection, "PR_REVIEW_STOP_LEGACY", "pr-review-stop-legacy");
      await wait("stop legacy comparison watch", () =>
        taskForMessage("pr-review-stop-legacy")?.state === "completed" && legacyWatch().state === "stopped");
      const legacyAfterStop = legacyWatch();
      assert.equal(legacyAfterStop.state, "stopped");

      const decisionsBeforeEndCases = api!.decisions.length;
      send(connection, "PR_REVIEW_CREATE_CLOSED", "pr-review-closed-create");
      await wait("closed PR baseline end", () => {
        const watch = prWatches().find(item => item.spec.resource.endsWith("/pull/8"));
        return taskForMessage("pr-review-closed-create")?.state === "completed" && watch?.state === "ended";
      });
      const closedWatch = prWatches().find(item => item.spec.resource.endsWith("/pull/8"));
      if (!closedWatch) throw new Error("closed PR watch disappeared");
      assert.ok(sourceEvents(closedWatch).some(event => event.endState === "satisfied" && event.endDecision === null));
      send(connection, "PR_REVIEW_CREATE_MERGED", "pr-review-merged-create");
      await wait("merged PR baseline end", () => {
        const watch = prWatches().find(item => item.spec.resource.endsWith("/pull/9"));
        return taskForMessage("pr-review-merged-create")?.state === "completed" && watch?.state === "ended";
      });
      const mergedWatch = prWatches().find(item => item.spec.resource.endsWith("/pull/9"));
      if (!mergedWatch) throw new Error("merged PR watch disappeared");
      assert.ok(sourceEvents(mergedWatch).some(event => event.endState === "satisfied" && event.endDecision === null));
      assert.equal(api!.decisions.length, decisionsBeforeEndCases, "closed/merged snapshot termination unexpectedly called Decisions");
      assert.equal(wakeTasks().length, wakeCountBeforeLegacy, "closed/merged baseline created follow-up work");
      return { legacyAfterStop, legacyEvent, closedWatch, mergedWatch, decisionsBeforeEndCases };
    }

    store = await ChannelStore.open(join(stateDir, "channel.sqlite"));
    db = new Database(join(stateDir, "channel.sqlite"), { readonly: true });
    const first = await launch();
    let observe: PrReviewRecord | undefined;
    let second = first;
    if (selectedStage !== "auto" && selectedStage !== "terminal") {
      const observeApiRequestStart = api.githubRequests.length;
      const observeDecisionStart = api.decisions.length;
      send(first.connection, "PR_REVIEW_CREATE_OBSERVE", "pr-review-observe-create");
      await wait("observe subscription and baseline", () => {
        const watch = prWatches().find(item => item.spec.mode === "observe" && item.spec.resource.endsWith("/pull/7"));
        if (taskForMessage("pr-review-observe-create")?.state !== "completed" || !watch || watch.state !== "budget-exhausted") return false;
        const settledStates = ["satisfied", "not_satisfied", "insufficient_evidence", "insufficient_evidence", "insufficient_evidence", "failure"];
        return OBSERVE_MARKERS.every((marker, index) => {
          const event = eventFor(watch, marker);
          return event !== undefined && event.consumeState === settledStates[index] && (index < 2 || event.state === "pending");
        });
      });
      const observeRecord = requireWatch("observe", 7);
      observe = observeRecord;
      assert.equal(observeRecord.channelType, TARGET.channelType);
      assert.equal(observeRecord.channelId, TARGET.channelId);
      assert.equal(observeRecord.sourceUsed, api.githubRequests.length - observeApiRequestStart, "persisted source budget must count each isolated GitHub API request");
      assert.ok(observeRecord.sourceUsed > 0 && observeRecord.sourceUsed <= observeRecord.spec.sourceBudget);
      assert.equal(observeRecord.decisionUsed, OBSERVE_DECISION_CALLS);
      assert.equal(observeRecord.wakeUsed, 0, "observe mode must not consume follow-up budget");
      assert.equal(wakeTasks().length, 0, "observe mode must not create independent task inputs");
      assert.equal(sourceEvents(observeRecord).filter(event => OBSERVE_MARKERS.some(marker => eventText(event).includes(marker))).length, OBSERVE_MARKERS.length);
      assertDecisionCoverageAndRetries(
        api.decisions.slice(observeDecisionStart),
        OBSERVE_MARKERS,
        sourceEvents(observeRecord),
        OBSERVE_DECISION_CALLS,
        "observe",
      );
      for (const [marker, state] of [
        [OBSERVE_MARKERS[0], "satisfied"],
        [OBSERVE_MARKERS[1], "not_satisfied"],
        [OBSERVE_MARKERS[2], "insufficient_evidence"],
        [OBSERVE_MARKERS[3], "insufficient_evidence"],
        [OBSERVE_MARKERS[4], "insufficient_evidence"],
        [OBSERVE_MARKERS[5], "failure"],
      ] as const) {
        const event = eventFor(observeRecord, marker);
        assert.ok(event, `observation result missing for ${marker}`);
        assert.equal(event!.consumeState, state, `${marker} was classified incorrectly`);
        assert.equal(event!.wakeTaskId, null, `${marker} must remain observation-only`);
        assert.equal(event!.wakeStatus, "none", `${marker} must not be dispatched`);
        if (state === "insufficient_evidence" || state === "failure") {
          assert.equal(event!.state, "pending", `${marker} should remain pending after a retryable judgment`);
        }
      }
      const lowConfidence = eventFor(observeRecord, OBSERVE_MARKERS[2])!;
      assert.equal(lowConfidence.consumeDecision?.choice, "satisfied");
      assert.equal(lowConfidence.consumeDecision?.probability, 0.4);
      const lowConfidenceNegative = eventFor(observeRecord, OBSERVE_MARKERS[3])!;
      assert.equal(lowConfidenceNegative.consumeState, "insufficient_evidence");
      assert.equal(lowConfidenceNegative.consumeDecision?.choice, "not_satisfied");
      assert.equal(lowConfidenceNegative.consumeDecision?.probability, 0.4);
      assert.equal(lowConfidence.state, "pending");
      assert.equal(lowConfidenceNegative.state, "pending");
      const explicitInsufficient = eventFor(observeRecord, OBSERVE_MARKERS[4])!;
      assert.equal(explicitInsufficient.consumeDecision?.choice, "insufficient_evidence");
      assert.equal(explicitInsufficient.consumeDecision?.probability, 0.4);
      assert.equal(explicitInsufficient.state, "pending");
      const decisionFailure = eventFor(observeRecord, OBSERVE_MARKERS[5])!;
      assert.equal(decisionFailure.state, "pending");
      assert.equal(eventFor(observeRecord, OBSERVE_MARKERS[5])?.consumeDecision, null);
      assert.ok(eventFor(observeRecord, OBSERVE_MARKERS[5])?.error, "provider failure must retain its actual error");
      assert.ok(api.githubRequests.filter(request => request.path.includes("/issues/7/comments")).some(request => request.path.includes("page=2")), "GitHub fixture never served the overlapping second comment page");
      assert.equal(fixture.sentMessages.filter(message => OBSERVE_MARKERS.some(marker => messageText(message).includes(marker))).length, 0, "observe mode must not notify about review events");
      console.log("CASE observe: baseline/paginated comment+review judgments persisted; no event task or event notification");

      first.child.kill("SIGTERM");
      assert.equal(await exit(first.child), 0, "observe CLI did not shut down gracefully");
      second = await launch();
      await wait("observe subscription recovery", () => requireWatch("observe", 7).state === "budget-exhausted");
      assert.equal(wakeTasks().length, 0, "recovered observation must never dispatch an event");
      assert.equal(api.decisions.length, OBSERVE_DECISION_CALLS, "recovery repeated a completed or unresolved observation judgment");
      send(second.connection, "PR_REVIEW_GET_OBSERVE", "pr-review-observe-get");
      await wait("observe get result", () => taskForMessage("pr-review-observe-get")?.state === "completed" && queryResults.observe !== undefined);
      const observeQuery = queryResults.observe;
      if (observeQuery === undefined) throw new Error("watch get did not return an observation result");
      for (const marker of OBSERVE_MARKERS) assert.ok(observeQuery.includes(marker), `watch get omitted event ${marker}`);
      assert.ok(observeQuery.includes("insufficient_evidence"), "watch get must expose insufficient evidence instead of converting it to a negative");
      assert.ok(observeQuery.includes("taskResult") && observeQuery.includes("null"), "observation get should expose the null task result");
      const beforeObserveStop = api.githubRequests.length;
      send(second.connection, "PR_REVIEW_STOP_OBSERVE", "pr-review-observe-stop");
      await wait("observe stop", () => taskForMessage("pr-review-observe-stop")?.state === "completed" && requireWatch("observe", 7).state === "stopped");
      assert.equal(api.githubRequests.length, beforeObserveStop, "stopped observation fetched another source page");
      api.agePublishedObjects(7);
      if (selectedStage === "observe") {
        const stopped = requireWatch("observe", 7);
        await finishStage({
          observe: {
            state: stopped.state,
            eventResults: OBSERVE_MARKERS.length,
            sourceBudget: { used: stopped.sourceUsed, limit: stopped.spec.sourceBudget },
            decisionBudget: { used: stopped.decisionUsed, limit: stopped.spec.decisionBudget },
            retryCalls: stopped.decisionUsed - OBSERVE_MARKERS.length,
            wakeTasks: wakeTasks().length,
            recoveredAfterSigterm: true,
          },
          githubRequests: api.githubRequests.length,
          decisionsRequests: api.decisions.length,
          localModelRequests: modelRequests,
        });
        return;
      }
    }

    if (selectedStage === "terminal") {
      const terminal = await runTerminalCases(first.connection);
      await finishStage({
        legacyLowConfidence: {
          state: terminal.legacyAfterStop.state,
          choice: terminal.legacyEvent.consumeDecision?.choice,
          probability: terminal.legacyEvent.consumeDecision?.probability,
          consumeState: terminal.legacyEvent.consumeState,
          sourceBudget: { used: terminal.legacyAfterStop.sourceUsed, limit: terminal.legacyAfterStop.spec.sourceBudget },
          decisionBudget: { used: terminal.legacyAfterStop.decisionUsed, limit: terminal.legacyAfterStop.spec.decisionBudget },
          wakeTasks: wakeTasks().length,
          decisionRequests: 1,
        },
        closedPr: { state: terminal.closedWatch.state, deterministicEnd: true },
        mergedPr: { state: terminal.mergedWatch.state, deterministicEnd: true },
        githubRequests: api.githubRequests.length,
        decisionsRequests: api.decisions.length,
        localModelRequests: modelRequests,
      });
      return;
    }

    setStage("binding target atomic subarea to isolated worktree through real /new command");
    send(second.connection, `/new ${repoPath}`, "pr-review-bind-worktree");
    await wait("real /new command completion", () => {
      const command = inboundForMessage("pr-review-bind-worktree");
      return command?.kind === "command" && command.command_state === "completed";
    }, 30_000);
    const bindingCommand = inboundForMessage("pr-review-bind-worktree");
    if (!bindingCommand) throw new Error("real /new command inbound record disappeared");
    assert.equal(bindingCommand.kind, "command");
    assert.equal(bindingCommand.command_state, "completed");
    assert.equal(bindingCommand.task_id, null, "built-in /new should complete as a command, not a model task");
    const worktreeBinding = store!.getBinding(fixture!.botUid, TARGET);
    if (!worktreeBinding) throw new Error("real /new command did not persist the target subarea binding");
    assert.equal(worktreeBinding.cwd, repoPath);
    assert.equal(worktreeBinding.channelType, TARGET.channelType);
    assert.equal(worktreeBinding.channelId, TARGET.channelId);
    if (!worktreeBinding.sessionFile) throw new Error("real /new command did not persist its native session_file");
    await wait("visible /new worktree binding receipt", () => worktreeBindingReceipts(worktreeBinding).length > 0, 15_000);
    const bindingReceipts = worktreeBindingReceipts(worktreeBinding);
    assert.equal(bindingReceipts.length, 1, "real /new worktree receipt was missing or duplicated");
    const bindingReceiptText = messageText(bindingReceipts[0]!);
    assert.ok(bindingReceiptText.includes(`已创建会话 ${worktreeBinding.sessionId}`));
    assert.ok(bindingReceiptText.includes(`cwd=${repoPath}`));
    const autoApiRequestStart = api.githubRequests.length;
    const autoDecisionStart = api.decisions.length;
    send(second.connection, "PR_REVIEW_CREATE_AUTO_AND_ASK", "pr-review-auto-create-and-ask");
    await wait("automatic subscription and pending ask", () => {
      const watch = prWatches().find(item => item.spec.mode === "auto" && item.spec.resource.endsWith("/pull/7"));
      return taskForMessage("pr-review-auto-create-and-ask")?.state === "started" && watch?.state === "watching" &&
        store!.listPendingQuestions(fixture!.botUid, TARGET).length === 1;
    }, 30_000);
    const autoBaselineAccounting: { value?: { watch: PrReviewRecord; fixtureRequests: number } } = {};
    await wait("automatic baseline source reservations reach the local fixture", () => {
      const watch = requireWatch("auto", 7);
      const fixtureRequests = api!.githubRequests.length - autoApiRequestStart;
      const unreceivedReservations = watch.sourceUsed - fixtureRequests;
      autoSourceAccountingSample = {
        state: watch.state,
        reserved: watch.sourceUsed,
        received: fixtureRequests,
        unreceivedReservations,
      };
      if (watch.state !== "watching" || unreceivedReservations !== 0) return false;
      autoBaselineAccounting.value = { watch, fixtureRequests };
      return true;
    }, 30_000);
    const automatic = autoBaselineAccounting.value!.watch;
    assert.equal(automatic.channelType, TARGET.channelType);
    assert.equal(automatic.channelId, TARGET.channelId);
    const autoCreateTask = taskForMessage("pr-review-auto-create-and-ask");
    if (!autoCreateTask) throw new Error("automatic watch creation task was not persisted");
    const autoCreateRecord = store!.getTask(autoCreateTask.id);
    if (!autoCreateRecord) throw new Error("automatic watch creation task record disappeared");
    assert.equal(autoCreateRecord.cwd, repoPath, "watch creation task did not use the target subarea worktree");
    assert.equal(autoCreateRecord.sessionId, worktreeBinding.sessionId, "watch creation task did not use the target subarea session");
    assert.equal(
      automatic.sourceUsed,
      autoBaselineAccounting.value!.fixtureRequests,
      "auto baseline source budget must exactly match requests received by the fixture after all reserved requests arrive",
    );
    assert.equal(automatic.decisionUsed, 0, "historical comments from the stopped observe subscription must not be replayed");
    assert.equal(automatic.wakeUsed, 0);
    assert.equal(sourceEvents(automatic).some(event => AUTO_MARKERS.some(marker => eventText(event).includes(marker))), false);
    assert.equal(api.decisions.length, autoDecisionStart, "new auto baseline rejudged old comments instead of establishing a fresh baseline");

    const eventTime = Date.now() + 5_000;
    api.publishComment(ghComment(3001, `${AUTO_MARKERS[0]} please change review.txt from review: pending to review: completed, run bun test review.test.ts, and include the actual test output in chat`, eventTime), 7);
    api.publishComment(ghComment(3002, `${AUTO_MARKERS[1]} a general comment with no requested work`, eventTime + 1), 7);
    api.publishComment(ghComment(3003, `${AUTO_MARKERS[2]} low-confidence affirmative request`, eventTime + 2), 7);
    api.publishComment(ghComment(3004, `${AUTO_MARKERS[3]} low-confidence negative request`, eventTime + 3), 7);
    api.publishComment(ghComment(3005, `${AUTO_MARKERS[4]} unclear request`, eventTime + 4), 7);
    api.publishReview(ghReview(3901, AUTO_MARKERS[5], eventTime + 5), 7);
    const originalFile = await readFile(reviewPath, "utf8");
    await wait("auto event judgments queue behind the pending ask", () => {
      const live = requireWatch("auto", 7);
      const relevant = eventFor(live as PrReviewRecord, AUTO_MARKERS[0]);
      const wakeTask = relevant?.wakeTaskId ? store!.getTask(relevant.wakeTaskId) : null;
      const settledStates = ["satisfied", "not_satisfied", "insufficient_evidence", "insufficient_evidence", "insufficient_evidence", "failure"];
      return live.state === "budget-exhausted" &&
        AUTO_MARKERS.every((marker, index) => eventFor(live as PrReviewRecord, marker)?.consumeState === settledStates[index]) &&
        live.decisionUsed === AUTO_DECISION_CALLS &&
        AUTO_MARKERS.slice(2).every(marker => eventFor(live as PrReviewRecord, marker)?.state === "pending") &&
        !!relevant?.wakeTaskId && wakeTask?.state === "queued";
    }, POLL_TIMEOUT_MS);
    const automaticAfterEvents = requireWatch("auto", 7);
    const autoEvents = AUTO_MARKERS.map(marker => eventFor(automaticAfterEvents, marker));
    assert.equal(
      sourceEvents(automaticAfterEvents).filter(event => AUTO_MARKERS.some(marker => eventText(event).includes(marker))).length,
      AUTO_MARKERS.length,
      "retries or overlapping pages duplicated automatic source events",
    );
    assert.deepEqual(autoEvents.map(event => event!.consumeState), [
      "satisfied",
      "not_satisfied",
      "insufficient_evidence",
      "insufficient_evidence",
      "insufficient_evidence",
      "failure",
    ]);
    const autoExplicitInsufficient = autoEvents[4]!;
    assert.equal(autoExplicitInsufficient.consumeDecision?.choice, "insufficient_evidence");
    assert.equal(autoExplicitInsufficient.consumeDecision?.probability, 0.4);
    assert.equal(autoExplicitInsufficient.state, "pending");
    const autoDecisionFailure = autoEvents[5]!;
    assert.equal(autoDecisionFailure.consumeDecision, null);
    assert.ok(autoDecisionFailure.error);
    assert.equal(autoDecisionFailure.state, "pending");
    assert.equal(automaticAfterEvents.decisionUsed, AUTO_DECISION_CALLS);
    assert.equal(automaticAfterEvents.state, "budget-exhausted", "automatic follow-up budget should terminate the source watch deterministically");
    assert.equal(automaticAfterEvents.sourceUsed, api.githubRequests.length - autoApiRequestStart);
    assert.equal(automaticAfterEvents.wakeUsed, 1, "only the one confident relevant event may consume follow-up budget");
    assert.equal(wakeTasks().length, 1, "duplicate or non-relevant events created extra tasks");
    const relevantEvent = eventFor(automaticAfterEvents, AUTO_MARKERS[0])!;
    const wakeMessageId = `watch:event:${automaticAfterEvents.id}:${relevantEvent.id}`;
    const queuedWake = taskForMessage(wakeMessageId);
    if (!queuedWake || relevantEvent.wakeTaskId !== queuedWake.id) throw new Error("relevant automatic event did not persist its queued task");
    assert.ok(["accepted", "queued"].includes(relevantEvent.wakeStatus), `wake should remain queued behind the ask, got ${relevantEvent.wakeStatus}`);
    assert.equal(queuedWake.state, "queued", "automatic review work should be an independent queued task, not session steering");
    assert.equal(store!.listPendingQuestions(fixture!.botUid, TARGET).length, 1, "PR review event answered the user question");
    assert.equal(autoCreateRecord.sessionId, store!.getTask(queuedWake.id)?.sessionId, "follow-up did not retain the target subarea session");
    assert.equal(store!.getTask(queuedWake.id)?.channelType, TARGET.channelType);
    assert.equal(store!.getTask(queuedWake.id)?.channelId, TARGET.channelId);
    assert.equal(autoWakePrompts.length, 0, "queued follow-up steered the OMP turn while the user question was pending");
    assert.equal(await readFile(reviewPath, "utf8"), originalFile, "queued follow-up ran before the pending ask was answered");
    assert.equal(api.decisions.length, autoDecisionStart + AUTO_DECISION_CALLS, "Decisions request count differs from the actual auto judgments and retries");
    assertDecisionCoverageAndRetries(
      api.decisions.slice(autoDecisionStart),
      AUTO_MARKERS,
      autoEvents.filter((event): event is SourceWatchEventRecord => event !== undefined),
      AUTO_DECISION_CALLS,
      "auto",
    );

    send(second.connection, "The exact requested update is approved.", "pr-review-ask-answer");
    await wait("explicit answer releases the ask and follow-up task", () => {
      const task = taskForMessage(wakeMessageId);
      const persistedRelevantEvent = sourceEvents(automaticAfterEvents).find(event => event.id === relevantEvent.id);
      return store!.listPendingQuestions(fixture!.botUid, TARGET).length === 0 &&
        taskForMessage("pr-review-auto-create-and-ask")?.state === "completed" &&
        task?.state === "completed" && persistedRelevantEvent?.wakeStatus === "dispatched" &&
        fixture!.sentMessages.some(message =>
          message.body.channel_id === TARGET.channelId &&
          message.body.channel_type === TARGET.channelType &&
          messageText(message).includes("PR_REVIEW_TEST_EXIT=0"));
    }, 90_000);
    assert.equal(taskForMessage("pr-review-ask-answer"), null, "the explicit answer should settle the ask, not become a new task");
    const autoTask = store!.getTask(queuedWake.id);
    if (!autoTask) throw new Error("automatic follow-up task record disappeared");
    assert.equal(autoTask.sessionId, autoCreateRecord.sessionId);
    assert.equal(autoTask.channelType, TARGET.channelType);
    assert.equal(autoTask.channelId, TARGET.channelId);
    assert.equal(autoTask.state, "completed");
    assert.equal(autoTask.cwd, repoPath, "automatic wake task did not use the target subarea worktree");
    assert.equal(autoTask.sessionId, worktreeBinding.sessionId, "automatic wake task did not use the target subarea session");
    assert.equal(autoTask.messageId, wakeMessageId, "wake task message id did not retain the source event identity");
    const persistedWakeTasks = wakeTasks();
    assert.equal(persistedWakeTasks.length, 1, "duplicate or unrelated source wake tasks were dispatched");
    assert.equal(persistedWakeTasks[0]?.id, autoTask.id, "the source event resolved to a different wake task");
    assert.equal(persistedWakeTasks[0]?.message_id, wakeMessageId, "wake task lost its source event message id");
    const persistedRelevantEvent = sourceEvents(automaticAfterEvents).find(event => event.id === relevantEvent.id);
    if (!persistedRelevantEvent) throw new Error("dispatched source event disappeared from the native store");
    assert.equal(persistedRelevantEvent.wakeStatus, "dispatched");
    assert.equal(persistedRelevantEvent.wakeTaskId, autoTask.id, "source event no longer points at its unique wake task");
    const persistedBinding = store!.getBinding(fixture!.botUid, TARGET);
    if (!persistedBinding?.sessionFile) throw new Error("target subarea binding lost its persisted native session_file");
    assert.equal(persistedBinding.cwd, repoPath);
    assert.equal(persistedBinding.sessionId, autoTask.sessionId);
    assert.equal(persistedBinding.sessionFile, worktreeBinding.sessionFile);
    const nativeJournalEntries = (await readFile(persistedBinding.sessionFile, "utf8"))
      .split(/\r?\n/u)
      .filter(line => line.trim().length > 0)
      .map(line => JSON.parse(line) as unknown);
    const nativeSessionHeader = nativeJournalEntries.find(entry => record(entry) && entry.type === "session");
    if (!record(nativeSessionHeader)) throw new Error("native session journal has no session header");
    assert.equal(nativeSessionHeader.id, autoTask.sessionId, "native session header did not match the wake task session id");
    if (typeof nativeSessionHeader.cwd !== "string") throw new Error("native session header did not include cwd");
    const [nativeSessionRealCwd, worktreeRealPath] = await Promise.all([
      realpath(nativeSessionHeader.cwd),
      realpath(repoPath),
    ]);
    assert.equal(nativeSessionRealCwd, worktreeRealPath, "native session header cwd did not resolve to the isolated worktree");
    const nativeEventInputs = nativeJournalEntries.filter(entry => {
      if (!record(entry) || entry.type !== "message" || !record(entry.message) || entry.message.role !== "user") return false;
      return responseText(entry.message.content ?? entry.message.text).includes(AUTO_MARKERS[0]);
    });
    assert.equal(nativeEventInputs.length, 1, "watch:event user input must occur exactly once in its native session journal");
    assert.ok(autoTask.resultText?.includes("PR_REVIEW_TASK_RESULT_CONFIRMED"), "task result was not persisted");
    if (!actualTestOutput?.includes("PR_REVIEW_TEST_EXIT=0")) throw new Error("actual focused test output was not captured");
    assert.ok(autoTask.resultText?.includes("PR_REVIEW_TEST_EXIT=0"), "task result omitted actual test output");
    assert.ok(toolCalls.some(call => {
      const command = call.args.command;
      return call.name === "bash" && typeof command === "string" && command.includes("test review.test.ts");
    }), "OMP did not execute the related test in the automatic follow-up");
    const chatResult = fixture!.sentMessages.find(message =>
      message.body.channel_id === TARGET.channelId &&
      message.body.channel_type === TARGET.channelType &&
      messageText(message).includes("PR_REVIEW_TEST_EXIT=0"));
    if (!chatResult) throw new Error("actual test output was not delivered through the original target chat");
    const chatText = messageText(chatResult);
    if (!actualTestOutput) throw new Error("focused test output was not captured");
    for (const evidence of ["PR_REVIEW_TEST_EXIT=0", "1 pass", "0 fail", "Ran 1 test across 1 file"]) {
      assert.ok(chatText.includes(evidence), `original target chat omitted actual test evidence: ${evidence}`);
    }
    assert.ok(chatText.includes(actualTestOutput), "original target chat omitted the complete actual focused-test output");
    assert.ok(autoTask.resultText?.includes(actualTestOutput), "persisted task result omitted the complete actual focused-test output");
    assert.equal(await readFile(reviewPath, "utf8"), "review: completed\n");
    const gitStatusBytes = await runCommand(["git", "status", "--porcelain=v1", "-z"], repoPath, gitEnv, true);
    assert.deepEqual(
      gitStatusBytes,
      Buffer.from(" M review.txt\0"),
      "temporary worktree must have only an unstaged review.txt modification and no staged changes",
    );
    const gitStatus = {
      format: "porcelain-v1 -z",
      bytesHex: gitStatusBytes.toString("hex"),
      text: gitStatusBytes.toString("utf8"),
    };
    console.log("CASE auto: six Decisions outcomes plus two retries of unresolved judgments, one relevant task, exact child session, pending ask preserved, actual worktree test passed and output delivered to chat");

    const decisionCountBeforeCrash = api.decisions.length;
    const wakeCountBeforeCrash = wakeTasks().length;
    const autoWakePromptCountBeforeCrash = autoWakePrompts.length;
    second.child.kill("SIGKILL");
    assert.notEqual(await exit(second.child), 0, "SIGKILL restart fixture did not terminate the CLI");
    const third = await launch();
    await wait("auto subscription and completed task recovery", () => {
      const recovered = requireWatch("auto", 7);
      const event = eventFor(recovered, AUTO_MARKERS[0]);
      return recovered.wakeUsed === 1 && event?.wakeStatus === "dispatched" &&
        taskForMessage(wakeMessageId)?.state === "completed";
    });
    assert.equal(wakeTasks().length, wakeCountBeforeCrash, "SIGKILL recovery created a duplicate automatic task");
    assert.equal(api.decisions.length, decisionCountBeforeCrash, "SIGKILL recovery repeated a completed source judgment");
    assert.equal(autoWakePrompts.length, autoWakePromptCountBeforeCrash, "SIGKILL recovery replayed the completed wake prompt");
    assert.ok(store!.getTask(queuedWake.id)?.resultText?.includes("PR_REVIEW_TASK_RESULT_CONFIRMED"));

    if (selectedStage !== "auto") {
      send(third.connection, "PR_REVIEW_LIST", "pr-review-list");
      await wait("watch list after restart", () => taskForMessage("pr-review-list")?.state === "completed" && queryResults.list !== undefined);
      const listQuery = queryResults.list;
      if (listQuery === undefined) throw new Error("watch list did not return a result");
      assert.ok(listQuery.includes(observe!.id) && listQuery.includes(automatic.id), "watch list omitted a stopped or active PR subscription");
      assert.ok(listQuery.includes("observe") && listQuery.includes("auto"), "watch list omitted PR review modes");
    }
    send(third.connection, "PR_REVIEW_GET_AUTO", "pr-review-auto-get");
    await wait("automatic task result query after restart", () => taskForMessage("pr-review-auto-get")?.state === "completed" && queryResults.auto !== undefined);
    const autoQuery = queryResults.auto;
    if (autoQuery === undefined) throw new Error("automatic watch get did not return a result");
    assert.ok(autoQuery.includes(AUTO_MARKERS[0]));
    assert.ok(autoQuery.includes("taskResult"), "watch get omitted its linked automatic task result");
    assert.ok(autoQuery.includes("PR_REVIEW_TASK_RESULT_CONFIRMED"), "watch get omitted the actual completed task result");
    assert.ok(autoQuery.includes("PR_REVIEW_TEST_EXIT=0"), "watch get omitted the actual focused-test result");
    assert.ok(autoQuery.includes("1 pass"), "watch get omitted the actual test pass count");
    assert.ok(autoQuery.includes("0 fail"), "watch get omitted the actual test failure count");
    assert.ok(autoQuery.includes("Ran 1 test across 1 file"), "watch get omitted the actual focused-test run summary");
    assert.ok(autoQuery.includes(queuedWake.id));
    for (const marker of [AUTO_MARKERS[2], AUTO_MARKERS[3]]) {
      const event = eventFor(automaticAfterEvents, marker);
      assert.equal(event?.consumeState, "insufficient_evidence");
      assert.equal(event?.consumeDecision?.choice, marker === AUTO_MARKERS[2] ? "satisfied" : "not_satisfied");
      assert.equal(event?.consumeDecision?.probability, 0.4);
      assert.equal(event?.state, "pending", "low-confidence PR review judgments must remain pending");
      assert.equal(event?.wakeTaskId, null);
    }
    send(third.connection, "PR_REVIEW_STOP_AUTO", "pr-review-auto-stop");
    await wait("stop automatic watch with unresolved low-confidence events", () =>
      taskForMessage("pr-review-auto-stop")?.state === "completed" && requireWatch("auto", 7).state === "stopped");
    if (selectedStage === "auto") {
      const stopped = requireWatch("auto", 7);
      await finishStage({
        auto: {
          state: stopped.state,
          budgetStateBeforeStop: automaticAfterEvents.state,
          eventResults: AUTO_MARKERS.length,
          sourceBudget: { used: stopped.sourceUsed, limit: stopped.spec.sourceBudget },
          decisionBudget: { used: stopped.decisionUsed, limit: stopped.spec.decisionBudget },
          wakeBudget: { used: stopped.wakeUsed, limit: stopped.spec.wakeBudget },
          retryCalls: stopped.decisionUsed - AUTO_MARKERS.length,
          lowConfidencePending: 2,
          taskState: autoTask.state,
          taskId: autoTask.id,
          targetSessionId: autoTask.sessionId,
          gitStatus,
          taskResult: autoTask.resultText,
          relatedTestOutput: actualTestOutput,
          postRestartResultQuery: autoQuery,
          recoveredQueryArtifact: toolCalls.some(call => call.id === "pr-review-read-auto-artifact"),
        },
        githubRequests: api.githubRequests.length,
        decisionsRequests: api.decisions.length,
        localModelRequests: modelRequests,
        recoveredAfterSigkill: true,
      });
      return;
    }
    const terminalCases = await runTerminalCases(third.connection);
    const legacyAfterStop = terminalCases.legacyAfterStop;
    const legacyEvent = terminalCases.legacyEvent;
    const closedWatch = terminalCases.closedWatch;
    const mergedWatch = terminalCases.mergedWatch;
    assert.equal(api.decisions.length, OBSERVE_DECISION_CALLS + AUTO_DECISION_CALLS + 1);
    assert.equal(wakeTasks().length, 1);

    const autoRecords = prWatches();
    assert.equal(autoRecords.find(watch => watch.id === observe!.id)?.state, "stopped");
    assert.equal(autoRecords.find(watch => watch.id === automatic.id)?.state, "stopped");
    assert.equal(autoRecords.find(watch => watch.id === closedWatch.id)?.state, "ended");
    assert.equal(autoRecords.find(watch => watch.id === mergedWatch.id)?.state, "ended");
    assert.equal(allWatches().reduce((sum, watch) => sum + watch.sourceUsed, 0), api.githubRequests.length, "persisted source budget differs from fixture HTTP request count");
    assert.equal(allWatches().reduce((sum, watch) => sum + watch.decisionUsed, 0), api.decisions.length, "persisted Decisions budget differs from fixture request count");
    assert.equal(api.networkRejections.length, 0, "CLI attempted a non-loopback fetch");
    assert.ok(api.githubRequests.every(request =>
      request.method === "GET" && request.authorization === `Bearer ${GITHUB_TOKEN}` && request.apiVersion === "2022-11-28",
    ), "GitHub fixture did not receive the source adapter's read-only credential path");
    assert.ok(api.decisions.every(request => request.authorization === `Bearer ${DECISION_KEY}`));
    setStage("verifying full-path network isolation and terminating CLI/OMP/runtime processes");
    third.child.kill("SIGTERM");
    assert.equal(await exit(third.child), 0, "recovered CLI did not shut down cleanly");
    const cleanup = await stopChildren();
    assert.deepEqual(cleanup.errors, [], "isolated process cleanup reported an error");
    assert.deepEqual(cleanup.remainingProcesses, [], "isolated CLI/OMP/runtime processes remained after full-path cleanup");
    const combinedOutput = (await Promise.all(outputs)).flat().join("\n");
    const virtualSourceSleeps = [...combinedOutput.matchAll(/PR_REVIEW_VIRTUAL_SOURCE_SLEEP_MS=(\d+)/g)]
      .map(match => Number(match[1]));
    assert.ok(virtualSourceSleeps.length > 0, "the isolated CLI did not advance its explicit source-watch virtual clock");
    assert.ok(virtualSourceSleeps.every(delay => delay >= 1_000 && delay <= 60_000));
    for (const secret of [GITHUB_TOKEN, DECISION_KEY, MODEL_KEY, fixture.botToken]) {
      assert.equal(combinedOutput.includes(secret), false, "fixture credential reached CLI output");
    }

    successful = true;
    console.log(JSON.stringify({
      result: "passed",
      target: TARGET,
      observe: {
        state: "stopped",
        eventResults: OBSERVE_MARKERS.length,
        sourceBudget: { used: observe!.sourceUsed, limit: observe!.spec.sourceBudget },
        decisionBudget: { used: observe!.decisionUsed, limit: observe!.spec.decisionBudget },
        wakeTasks: 0,
        retryCalls: observe!.decisionUsed - OBSERVE_MARKERS.length,
        recoveredAfterSigterm: true,
      },
      auto: {
        state: "stopped",
        budgetStateBeforeStop: automaticAfterEvents.state,
        eventResults: AUTO_MARKERS.length,
        sourceBudget: { used: automaticAfterEvents.sourceUsed, limit: automaticAfterEvents.spec.sourceBudget },
        decisionBudget: { used: automaticAfterEvents.decisionUsed, limit: automaticAfterEvents.spec.decisionBudget },
        wakeBudget: { used: automaticAfterEvents.wakeUsed, limit: automaticAfterEvents.spec.wakeBudget },
        retryCalls: automaticAfterEvents.decisionUsed - AUTO_MARKERS.length,
        lowConfidencePending: 2,
        wakeTasks: wakeTasks().length,
        taskState: autoTask.state,
        taskId: autoTask.id,
        targetSessionId: autoTask.sessionId,
        gitStatus,
      },
      legacyLowConfidence: {
        state: legacyAfterStop.state,
        choice: legacyEvent.consumeDecision?.choice,
        probability: legacyEvent.consumeDecision?.probability,
        consumeState: legacyEvent.consumeState,
        sourceBudget: { used: legacyAfterStop.sourceUsed, limit: legacyAfterStop.spec.sourceBudget },
        decisionBudget: { used: legacyAfterStop.decisionUsed, limit: legacyAfterStop.spec.decisionBudget },
        decisionRequests: 1,
        wakeTasks: 0,
      },
      relatedTestOutput: actualTestOutput,
      closedPr: { state: closedWatch.state, deterministicEnd: true },
      mergedPr: { state: mergedWatch.state, deterministicEnd: true },
      githubRequests: api.githubRequests.length,
      decisionsRequests: api.decisions.length,
      localModelRequests: modelRequests,
      virtualSourceSleepsMs: virtualSourceSleeps,
      rejectedExternalFetches: api.networkRejections.length,
      recoveredAfterSigkill: true,
      realOmpCommand: realOmp,
    }));
  } catch (caught) {
    let state: Record<string, unknown> | null = null;
    let runtime: Awaited<ReturnType<typeof runtimeManifests>> = [];
    try { runtime = await runtimeManifests(); }
    catch (error) {
      runtime = [{ path: "unavailable", botUid: "unknown", runtimeId: error instanceof Error ? error.message : String(error), pid: -1, processIdentity: "unavailable" }];
    }
    try {
      state = diagnosticSnapshot?.() ?? null;
    } catch (diagnosticError) {
      state = { diagnosticError: diagnosticError instanceof Error ? diagnosticError.message : String(diagnosticError) };
    }
    const bindingEvidence: Record<string, unknown> = state && record(state.worktreeBinding) ? state.worktreeBinding : {};
    const ledgerEvidence = bindingEvidence.workerLedger;
    const workerPids = Array.isArray(ledgerEvidence)
      ? ledgerEvidence.flatMap(worker => record(worker) && typeof worker.pid === "number" ? [worker.pid] : [])
      : [];
    const processState = await processSnapshots([
      ...workerPids,
      ...runtime.map(manifest => manifest.pid),
      ...children.map(child => child.pid),
    ]);
    const cleanup = await stopChildren();
    console.error(`[PR_REVIEW_ACCEPTANCE_DIAGNOSTIC] ${redact(JSON.stringify({
      error: caught instanceof Error ? caught.message : String(caught),
      stage,
      selectedStage,
      elapsedMs: Date.now() - startedAt,
      root,
      runtime,
      processState,
      cleanup,
      state,
    }))}`);
    const logs = await Promise.race([
      Promise.all(outputs).then(parts => parts.flat().join("\n")),
      Bun.sleep(1_000).then(() => ""),
    ]);
    if (logs.length > 0) console.error(redact(logs.slice(-20_000)));
    throw caught;
  } finally {
    clearTimeout(deadlineTimer);
    process.off("SIGTERM", signalHandler);
    await stopChildren();
    await closeResources();
    if (successful) await rm(root, { recursive: true, force: true });
  }

}

if (import.meta.main) await runPrReviewAcceptance();
