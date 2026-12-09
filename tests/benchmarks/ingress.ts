import { sourceCliCommand } from "../fixtures/cli-process.ts";
import assert from "node:assert/strict";
import { Database } from "bun:sqlite";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  agentRuntimeDomainPaths,
  connectAgentRuntime,
  inspectAgentRuntimeManifest,
  readAgentRuntimeWorkerSnapshots,
} from "../../src/runtime/agent-runtime.ts";
import { recvIngressSourceId } from "../../src/inbound/ingress-types.ts";
import {
  createOctoProtocolFixture,
  waitForFixture,
  type FixtureConnection,
  type FixtureSentMessage,
  type OctoProtocolFixture,
} from "../fixtures/octo-protocol-server.ts";

// Offline black-box acceptance: real CLI + encrypted Octo WebSocket + real OMP RPC child + real
// linked Git worktrees. The wt executable below is an explicit local wt-compatible runner (real
// `git merge`, controlled pre-merge gate), NOT the installed Worktrunk CLI. No provider, bot
// registration, resident daemon, or live Octo service is reachable from the CLI's isolated env.
const checkout = resolve(import.meta.dir, "../..");
const ompCommand = process.env.OMP_REAL_COMMAND ?? Bun.which("omp");
assert.ok(ompCommand, "Install OMP or set OMP_REAL_COMMAND to its executable");

const benchmarkTimeZone = "UTC";
assert.equal(
  process.env.TZ,
  benchmarkTimeZone,
  "Run as `TZ=UTC bun tests/benchmarks/ingress.ts` so the benchmark parent and CLI format process identities consistently",
);
const selectableScenarios = [
  "same-target-concurrent-git-conflict",
  "graceful-same-chat-merge-ingress-recovery",
  "sigkill-same-chat-merge-ingress-recovery",
  "media-ack-and-spool-recovery",
  "cancel-spawned-merge-with-concurrent-sibling",
  "merge-runs-beside-unknown-outcome",
  "unknown-new-explicit-recovery",
  "unknown-new-live-worker-refusal",
  "card-send-held",
  "card-redraw-held",
  "merge-receipt-http-held",
  "merge-receipt-http-held-new-input-cancels-archive",
] as const;
type IngressScenario = (typeof selectableScenarios)[number];

const scenarioArguments = process.argv.slice(2);
let selectedScenario: IngressScenario | undefined;
if (scenarioArguments.length > 0) {
  assert.equal(scenarioArguments.length, 2, "Usage: bun tests/benchmarks/ingress.ts [--scenario CASE]");
  assert.equal(scenarioArguments[0], "--scenario", "Usage: bun tests/benchmarks/ingress.ts [--scenario CASE]");
  const candidate = scenarioArguments[1]!;
  assert.ok(
    (selectableScenarios as readonly string[]).includes(candidate),
    `Unknown ingress scenario ${JSON.stringify(candidate)}. Choose: ${selectableScenarios.join(", ")}`,
  );
  selectedScenario = candidate as IngressScenario;
}

function shouldRunScenario(scenario: IngressScenario): boolean {
  return selectedScenario === undefined || selectedScenario === scenario;
}

const scenarioBranches: Record<IngressScenario, readonly string[]> = {
  "same-target-concurrent-git-conflict": ["ingress-waiting-first", "ingress-waiting-second"],
  "graceful-same-chat-merge-ingress-recovery": ["ingress-graceful-wait"],
  "sigkill-same-chat-merge-ingress-recovery": ["ingress-sigkill-wait"],
  "media-ack-and-spool-recovery": [],
  "cancel-spawned-merge-with-concurrent-sibling": ["ingress-cancel-spawned", "ingress-cancel-waiter"],
  "merge-runs-beside-unknown-outcome": ["ingress-unknown-holder", "ingress-unknown-candidate"],
  "unknown-new-explicit-recovery": [],
  "unknown-new-live-worker-refusal": [],
  "card-send-held": [],
  "card-redraw-held": [],
  "merge-receipt-http-held": ["ingress-receipt-held"],
  "merge-receipt-http-held-new-input-cancels-archive": ["ingress-receipt-cancel"],
};
const acceptanceCardProfileBody: Record<string, unknown> = {
  enabled: true,
  profiles: ["octo/v1", "octo/v2"],
  card_version: "1.5",
  elements: ["TextBlock", "RichTextBlock", "Image", "ImageSet", "Container", "ColumnSet", "FactSet", "Table", "ActionSet"],
  actions: ["Action.OpenUrl", "Action.ToggleVisibility", "Action.CopyToClipboard", "Action.Submit"],
  config: {
    card_enabled: true,
    display_enabled: true,
    interaction_enabled: true,
    reasoning_enabled: true,
    reasoning_template_ref: { id: "progress", version: "1" },
  },
};
const botEventBatches: unknown[][] = [];

const root = await realpath(await mkdtemp(join(tmpdir(), "oco-ingress-acceptance-")));
const bin = join(root, "bin");
const stateDir = join(root, "state");
const sessionsDir = join(root, "sessions");
const repo = join(root, "repo");
const mainWorktree = repo;
const worktreesDir = join(root, "worktrees");
const gateDir = join(root, "gates");
const auditPath = join(root, "wt-audit.tsv");
const configPath = join(root, "config.json");
const localAgentDir = join(root, "agent");
const nativeConfig = join(root, "native.yml");
const ompWrapperPath = join(bin, "omp-controlled");
const ompStartGate = join(root, "omp-start-gate");
const stateDbPath = join(stateDir, "channel.sqlite");
const ownerGroup = "ingress-fixture-group";
const children: Bun.Subprocess[] = [];
const outputPromises: Promise<string[]>[] = [];
const deliveries: Array<{ connection: FixtureConnection; messageId: string; label: string }> = [];
const modelRequests: ModelRequest[] = [];
const modelGates = new Map<string, Deferred>();
let modelError: string | undefined;
let mediaRequests = 0;
let mediaGate = deferred();
let database: Database | undefined;
let fixture: OctoProtocolFixture | undefined;
let localServer: ReturnType<typeof Bun.serve> | undefined;
let active: CliRun | undefined;
let messageSequence = 5_000;
let succeeded = false;

interface Deferred {
  promise: Promise<void>;
  resolve(): void;
}
interface ModelRequest {
  label: string;
  path: string;
  body: string;
  call: number;
}
interface ChatTarget {
  channelType: 1 | 2 | 5;
  channelId: string;
}
interface HeldApiGate {
  label: string;
  matches(path: string, body: Record<string, unknown>): boolean;
  release: Deferred;
  claimed: boolean;
  releaseRequested: boolean;
  responseReleased: boolean;
}
interface ProxiedSendReceipt {
  channelId: string;
  channelType: number;
  profile: string | undefined;
  messageId: string | undefined;
  clientMsgNo: string | undefined;
}
interface StatusOutputEvidence {
  kind: "text" | "card";
  messageId: string;
  clientMsgNo: string;
  content: string;
  profile?: "octo/v1";
}
interface ThreadMergeEventObservation {
  id: string;
  archive: "scheduled" | "not-scheduled";
  delivery_state: string;
}
const heldApiGates: HeldApiGate[] = [];
const proxiedSendReceipts: ProxiedSendReceipt[] = [];
interface CliRun {
  child: Bun.Subprocess;
  connection: FixtureConnection;
  logs: CliLogTail;
}
interface CliLogTail {
  stdoutTail: string;
  stderrTail: string;
}
interface BindingRow {
  session_id: string;
  cwd: string;
  session_file: string | null;
  cwd_pinned: number;
}
interface IngressJobRow {
  source_id: string;
  source_kind: string;
  ack_ready: number;
  state: string;
  lane: string;
  operation_checkpoint_json: string | null;
  prepared_text: string | null;
  spool_paths_json: string | null;
  consumer_kind: string | null;
  consumer_id: string | null;
}
interface InboundProgressRow {
  supported: number;
  kind: string;
  command_state: string;
  task_id: string | null;
  accepted_at: number;
}
interface HostMergeRow {
  id: string;
  source_id: string;
  phase: string;
  pid: number | null;
  pgid: number | null;
  outcome_kind: string | null;
  resource_cwds: string | null;
}
interface TaskRow {
  session_id: string | null;
  state: string;
  result_text: string | null;
}
interface GateProcess {
  branch: string;
  attempt: number;
  runnerPid: number;
  hookPid: number;
  sleeperPid: number;
  pgid: number;
}
interface RunnerEvent {
  kind: "START" | "MERGED";
  branch: string;
  attempt: number;
  pid: number;
  detail: string;
}
interface ProcessRow {
  pid: number;
  ppid: number;
  pgid: number;
  command: string;
}

function deferred(): Deferred {
  const pending = Promise.withResolvers<void>();
  return { promise: pending.promise, resolve: () => pending.resolve() };
}
function holdApiGate(
  label: string,
  matches: (path: string, body: Record<string, unknown>) => boolean,
): HeldApiGate {
  const gate: HeldApiGate = {
    label,
    matches,
    release: deferred(),
    claimed: false,
    releaseRequested: false,
    responseReleased: false,
  };
  heldApiGates.push(gate);
  return gate;
}

function releaseApiGate(gate: HeldApiGate): void {
  if (gate.releaseRequested) return;
  gate.releaseRequested = true;
  gate.release.resolve();
}

function queueBotEvent(event: Record<string, unknown>): void {
  const nextBatch = fixture!.botEventRequests.length;
  botEventBatches[nextBatch] = [event];
  botEventBatches[nextBatch + 1] = [];
}

async function waitUntil(label: string, predicate: () => boolean, timeoutMs = 20_000): Promise<void> {
  await waitForFixture(() => {
    if (modelError !== undefined) throw new Error(`Local fixture failed: ${modelError}`);
    return predicate() ? true : undefined;
  }, timeoutMs, label);
}

async function waitValue<T>(label: string, read: () => T | null | undefined, timeoutMs = 20_000): Promise<T> {
  return await waitForFixture(() => {
    if (modelError !== undefined) throw new Error(`Local fixture failed: ${modelError}`);
    const value = read();
    return value === null || value === undefined ? undefined : value;
  }, timeoutMs, label);
}
async function waitUntilAsync(label: string, predicate: () => Promise<boolean>, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (modelError !== undefined) throw new Error(`Local fixture failed: ${modelError}`);
    if (await predicate()) return;
    const tick = Promise.withResolvers<void>();
    setTimeout(() => tick.resolve(undefined), 5);
    await tick.promise;
  }
  throw new Error(`${label} timed out after ${timeoutMs}ms`);
}

async function waitValueAsync<T>(
  label: string,
  read: () => Promise<T | null | undefined>,
  timeoutMs = 20_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (modelError !== undefined) throw new Error(`Local fixture failed: ${modelError}`);
    const value = await read();
    if (value !== null && value !== undefined) return value;
    const tick = Promise.withResolvers<void>();
    setTimeout(() => tick.resolve(undefined), 5);
    await tick.promise;
  }
  throw new Error(`${label} timed out after ${timeoutMs}ms`);
}

async function run(argv: string[], cwd = root, env: NodeJS.ProcessEnv = setupEnv): Promise<string> {
  const child = Bun.spawn(argv, {
    cwd,
    env,
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  assert.equal(code, 0, `${argv.join(" ")} failed (cwd=${cwd}): ${stderr}`);
  return stdout.trim();
}

function messageText(message: FixtureSentMessage): string {
  const payload = message.body.payload as { content?: unknown } | undefined;
  return typeof payload?.content === "string" ? payload.content : "";
}
function jsonRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function cardBodyTexts(message: FixtureSentMessage): string[] {
  const card = jsonRecord(jsonRecord(message.body.payload)?.card);
  if (!Array.isArray(card?.body)) return [];
  return card.body.flatMap(node => {
    const text = jsonRecord(node)?.text;
    return typeof text === "string" ? [text] : [];
  });
}

function statusPlainMatches(plain: string, sessionId: string, cwd: string): boolean {
  const lines = plain.split(/\r?\n/u);
  return lines.includes(`session=${sessionId}`)
    && lines.includes(`cwd=${cwd}`)
    && lines.some(line => line.startsWith("state="));
}

function statusCardPlain(
  message: FixtureSentMessage,
  target: ChatTarget,
  sessionId: string,
  cwd: string,
): string | undefined {
  if (!targetMessage(message, target)) return undefined;
  const payload = jsonRecord(message.body.payload);
  const card = jsonRecord(payload?.card);
  if (payload?.profile !== "octo/v1" || card?.type !== "AdaptiveCard" || typeof payload.plain !== "string") return undefined;
  const bodyTexts = cardBodyTexts(message);
  if (
    !statusPlainMatches(payload.plain, sessionId, cwd)
    || !bodyTexts.includes("会话与任务")
    || !bodyTexts.some(text => text.startsWith("状态 "))
  ) return undefined;
  return payload.plain;
}

function sendReceiptForMessage(
  message: FixtureSentMessage,
  target: ChatTarget,
  profile: string | undefined,
  after: number,
): ProxiedSendReceipt | undefined {
  const clientMsgNo = message.body.client_msg_no;
  if (typeof clientMsgNo !== "string") return undefined;
  return proxiedSendReceipts.slice(after).find(receipt =>
    receipt.channelId === target.channelId
    && receipt.channelType === target.channelType
    && receipt.profile === profile
    && receipt.clientMsgNo === clientMsgNo
    && typeof receipt.messageId === "string",
  );
}
async function waitStatusOutput(
  target: ChatTarget,
  before: number,
  receiptStart: number,
  expectedBinding: BindingRow,
  description: string,
): Promise<StatusOutputEvidence> {
  return waitValue(description, () => {
    const messages = fixture!.sentMessages.slice(before);
    const textMessage = messages.find(message => {
      if (!targetMessage(message, target)) return false;
      if (!statusPlainMatches(messageText(message), expectedBinding.session_id, expectedBinding.cwd)) return false;
      const receipt = sendReceiptForMessage(message, target, undefined, receiptStart);
      return typeof receipt?.messageId === "string" && typeof receipt.clientMsgNo === "string";
    });
    if (textMessage) {
      const receipt = sendReceiptForMessage(textMessage, target, undefined, receiptStart);
      if (receipt?.messageId && receipt.clientMsgNo) {
        return {
          kind: "text",
          clientMsgNo: receipt.clientMsgNo,
          messageId: receipt.messageId,
          content: boundedDiagnosticText(messageText(textMessage)) ?? "",
        };
      }
    }
    const cardMessage = messages.find(message => {
      const plain = statusCardPlain(message, target, expectedBinding.session_id, expectedBinding.cwd);
      if (plain === undefined) return false;
      const receipt = sendReceiptForMessage(message, target, "octo/v1", receiptStart);
      return typeof receipt?.messageId === "string" && typeof receipt.clientMsgNo === "string";
    });
    if (cardMessage) {
      const plain = statusCardPlain(cardMessage, target, expectedBinding.session_id, expectedBinding.cwd);
      const receipt = sendReceiptForMessage(cardMessage, target, "octo/v1", receiptStart);
      if (plain !== undefined && receipt?.messageId && receipt.clientMsgNo) {
        return {
          kind: "card",
          profile: "octo/v1",
          clientMsgNo: receipt.clientMsgNo,
          messageId: receipt.messageId,
          content: boundedDiagnosticText(plain) ?? "",
        };
      }
    }
    return undefined;
  });
}


function visibleCardSummaries(target: ChatTarget, after: number): Array<Record<string, unknown>> {
  return fixture!.sentMessages.slice(after)
    .filter(message => targetMessage(message, target) && jsonRecord(message.body.payload)?.card !== undefined)
    .slice(-8)
    .map(message => {
      const payload = jsonRecord(message.body.payload);
      const card = jsonRecord(payload?.card);
      const clientMsgNo = typeof message.body.client_msg_no === "string" ? message.body.client_msg_no : undefined;
      const receipt = clientMsgNo === undefined ? undefined : proxiedSendReceipts.find(item =>
        item.channelId === target.channelId
        && item.channelType === target.channelType
        && item.clientMsgNo === clientMsgNo,
      );
      return {
        profile: payload?.profile ?? null,
        cardType: card?.type ?? null,
        clientMsgNo: clientMsgNo ?? null,
        receiptMessageId: receipt?.messageId ?? null,
        plain: typeof payload?.plain === "string" ? boundedDiagnosticText(payload.plain) : null,
        bodyTexts: cardBodyTexts(message).slice(0, 12).map(text => boundedDiagnosticText(text)),
      };
    });
}

function targetMessage(message: FixtureSentMessage, target: ChatTarget): boolean {
  return Number(message.body.channel_type) === target.channelType && message.body.channel_id === target.channelId;
}

function sentText(target: ChatTarget, after = 0): string[] {
  return fixture!.sentMessages.slice(after)
    .filter((message) => targetMessage(message, target) && messageText(message).length > 0)
    .map(messageText);
}

async function waitReply(
  target: ChatTarget,
  after: number,
  label: string,
  predicate: (text: string) => boolean,
  timeoutMs = 20_000,
): Promise<string> {
  return await waitValue(label, () => sentText(target, after).find(predicate), timeoutMs);
}
async function proxyOctoApi(request: Request, url: URL): Promise<Response> {
  const requestBytes = request.method === "GET" || request.method === "HEAD"
    ? undefined
    : await request.arrayBuffer();
  let requestBody: Record<string, unknown> = {};
  if (requestBytes !== undefined) {
    try {
      const parsed = JSON.parse(new TextDecoder().decode(requestBytes)) as unknown;
      if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
        requestBody = parsed as Record<string, unknown>;
      }
    } catch {
      // The fixture remains the authority for malformed request bodies.
    }
  }
  const headers = new Headers();
  const authorization = request.headers.get("authorization");
  const contentType = request.headers.get("content-type");
  if (authorization !== null) headers.set("authorization", authorization);
  if (contentType !== null) headers.set("content-type", contentType);
  const upstream = await fetch(new URL(`${url.pathname}${url.search}`, fixture!.apiUrl), {
    method: request.method,
    headers,
    ...(requestBytes === undefined ? {} : { body: new Uint8Array(requestBytes) }),
  });
  const responseBytes = await upstream.arrayBuffer();
  const responseText = new TextDecoder().decode(responseBytes);
  if (url.pathname === "/v1/bot/sendMessage") {
    const payload = requestBody.payload !== null && typeof requestBody.payload === "object"
      ? requestBody.payload as Record<string, unknown>
      : {};
    const messageId = /"message_id"\s*:\s*(?:"([^"]+)"|(-?\d+))/u.exec(responseText);
    proxiedSendReceipts.push({
      channelId: typeof requestBody.channel_id === "string" ? requestBody.channel_id : "",
      channelType: Number(requestBody.channel_type),
      profile: typeof payload.profile === "string" ? payload.profile : undefined,
      clientMsgNo: typeof requestBody.client_msg_no === "string" ? requestBody.client_msg_no : undefined,
      messageId: messageId?.[1] ?? messageId?.[2],
    });
  }
  for (const gate of heldApiGates) {
    if (gate.claimed || !gate.matches(url.pathname, requestBody)) continue;
    gate.claimed = true;
    await gate.release.promise;
    gate.responseReleased = true;
  }
  const responseHeaders = new Headers();
  const upstreamContentType = upstream.headers.get("content-type");
  if (upstreamContentType !== null) responseHeaders.set("content-type", upstreamContentType);
  return new Response(
    [204, 205, 304].includes(upstream.status) ? null : new Uint8Array(responseBytes),
    { status: upstream.status, headers: responseHeaders },
  );
}

function dbQuery<T>(sql: string, ...values: (string | number | null)[]): T | null {
  assert.ok(database, "SQLite observation connection is not open");
  return database.query(sql).get(...values) as T | null;
}

function ingressJob(target: ChatTarget, messageId: string): IngressJobRow | null {
  return dbQuery<IngressJobRow>(
    "SELECT source_id, source_kind, ack_ready, state, lane, operation_checkpoint_json, prepared_text, spool_paths_json, consumer_kind, consumer_id FROM ingress_jobs WHERE bot_uid = ? AND source_kind = 'recv' AND source_id = ?",
    fixture!.botUid,
    recvIngressSourceId(target.channelType, target.channelId, messageId),
  );
}

function hostMerge(messageId: string): HostMergeRow | null {
  return dbQuery<HostMergeRow>(
    "SELECT id, source_id, phase, pid, pgid, outcome_kind, resource_cwds FROM host_merge_leases WHERE bot_uid = ? AND channel_type = 5 AND source_id = ? ORDER BY created_at DESC LIMIT 1",
    fixture!.botUid,
    messageId,
  );
}

function hostMergeCount(messageId: string): number {
  return Number(dbQuery<{ count: number }>(
    "SELECT COUNT(*) AS count FROM host_merge_leases WHERE bot_uid = ? AND channel_type = 5 AND source_id = ?",
    fixture!.botUid,
    messageId,
  )?.count ?? 0);
}
function latestThreadMergeEvent(target: ChatTarget): ThreadMergeEventObservation | null {
  return dbQuery<ThreadMergeEventObservation>(
    "SELECT id, archive, delivery_state FROM thread_merge_events WHERE bot_uid = ? AND channel_id = ? ORDER BY rowid DESC LIMIT 1",
    fixture!.botUid,
    target.channelId,
  );
}
function threadArchiveGeneration(target: ChatTarget): number {
  if (target.channelType !== 5) throw new Error("thread archive generations require a thread target");
  return dbQuery<{ generation: number }>(
    "SELECT generation FROM thread_archive_generations WHERE bot_uid = ? AND channel_type = 5 AND channel_id = ?",
    fixture!.botUid,
    target.channelId,
  )?.generation ?? 0;
}

function inboundProgress(target: ChatTarget, messageId: string): InboundProgressRow | null {
  return dbQuery<InboundProgressRow>(
    "SELECT supported, kind, command_state, task_id, accepted_at FROM inbound WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ?",
    fixture!.botUid,
    target.channelType,
    target.channelId,
    messageId,
  );
}

function outboxObservations(target: ChatTarget): Array<Record<string, unknown>> {
  return dbQueryAll<{
    id: string;
    task_id: string | null;
    kind: string;
    state: string;
    attempts: number;
    last_error: string | null;
    remote_message_id: string | null;
    created_at: number;
    sent_at: number | null;
  }>(
    `SELECT id, task_id, kind, state, attempts, last_error, remote_message_id, created_at, sent_at
     FROM outbox WHERE bot_uid = ? AND channel_type = ? AND channel_id = ?
     ORDER BY created_at DESC, rowid DESC LIMIT 8`,
    fixture!.botUid,
    target.channelType,
    target.channelId,
  ).map(row => ({ ...row, last_error: boundedDiagnosticText(row.last_error) }));
}

function archiveCancellationEvidence(
  target: ChatTarget,
  inboundMessageId: string,
  mergeMessageId: string,
  generationBeforeInput: number,
  receiptGate: HeldApiGate,
): Record<string, unknown> {
  const job = ingressJob(target, inboundMessageId);
  return {
    target,
    inboundMessageId,
    archiveGeneration: {
      beforeInput: generationBeforeInput,
      afterInput: threadArchiveGeneration(target),
    },
    inbound: inboundProgress(target, inboundMessageId),
    ingress: job === null ? null : {
      sourceId: job.source_id,
      sourceKind: job.source_kind,
      ackReady: job.ack_ready,
      state: job.state,
      lane: job.lane,
      operationCheckpoint: boundedDiagnosticText(job.operation_checkpoint_json),
      preparedTextLength: job.prepared_text?.length ?? null,
      spoolPaths: job.spool_paths_json,
      consumerKind: job.consumer_kind,
      consumerId: job.consumer_id,
    },
    mergeLease: hostMerge(mergeMessageId),
    mergeEvent: latestThreadMergeEvent(target),
    receiptGate: {
      label: receiptGate.label,
      claimed: receiptGate.claimed,
      releaseRequested: receiptGate.releaseRequested,
      responseReleased: receiptGate.responseReleased,
    },
    receiptOutbox: outboxObservations(target),
    archiveCalls: archiveCalls(target),
  };
}


function archiveCalls(target: ChatTarget): Array<{ method: string; path: string }> {
  const shortId = target.channelId.split("____").at(-1) ?? "";
  return fixture!.managementRequests.filter(request =>
    request.method === "POST" && request.path.endsWith(`/threads/${shortId}/archive`),
  );
}

function taskRow(messageId: string): TaskRow | null {
  return dbQuery<TaskRow>("SELECT session_id, state, result_text FROM tasks WHERE message_id = ?", messageId);
}

function ackCount(connection: FixtureConnection, messageId: string): number {
  return connection.recvAcks.filter((ack) => ack.messageId === messageId).length;
}
function dbQueryAll<T>(sql: string, ...values: (string | number | null)[]): T[] {
  assert.ok(database, "SQLite observation connection is not open");
  return database.query(sql).all(...values) as T[];
}

function boundedDiagnosticText(text: string | null): string | null {
  if (text === null) return null;
  const redacted = fixture?.botToken ? text.replaceAll(fixture.botToken, "[fixture-token]") : text;
  return redacted.slice(0, 500);
}

async function waitAck(connection: FixtureConnection, messageId: string, label: string): Promise<void> {
  await waitUntil(`${label}: RECVACK`, () => ackCount(connection, messageId) >= 1, 15_000);
  assert.equal(ackCount(connection, messageId), 1, `${label} must receive exactly one message-specific ACK`);
}

function nextMessageId(): string {
  messageSequence += 1;
  return String(messageSequence);
}

function send(
  connection: FixtureConnection,
  target: ChatTarget,
  text: string,
  label: string,
  payload?: Record<string, unknown>,
): string {
  const messageId = nextMessageId();
  fixture!.sendInbound(connection, {
    fromUid: fixture!.ownerUid,
    channelId: target.channelId,
    channelType: target.channelType,
    text,
    messageId,
    ...(target.channelType === 1 ? {} : { mention: { uids: [fixture!.botUid] } }),
    ...(payload === undefined ? {} : { payload }),
  });
  deliveries.push({ connection, messageId, label });
  return messageId;
}

function replay(
  connection: FixtureConnection,
  target: ChatTarget,
  text: string,
  messageId: string,
): void {
  fixture!.sendInbound(connection, {
    fromUid: fixture!.ownerUid,
    channelId: target.channelId,
    channelType: target.channelType,
    text,
    messageId,
    ...(target.channelType === 1 ? {} : { mention: { uids: [fixture!.botUid] } }),
  });
}

async function waitReplayAck(connection: FixtureConnection, messageId: string, label: string): Promise<void> {
  const before = ackCount(connection, messageId);
  await waitUntil(`${label}: replay RECVACK`, () => ackCount(connection, messageId) > before, 15_000);
  assert.equal(ackCount(connection, messageId), before + 1, `${label} replay must receive exactly one message-specific ACK`);
}

function binding(target: ChatTarget): BindingRow | null {
  return dbQuery<BindingRow>(
    "SELECT session_id, cwd, session_file, cwd_pinned FROM chats WHERE bot_uid = ? AND channel_type = ? AND channel_id = ?",
    fixture!.botUid,
    target.channelType,
    target.channelId,
  );
}

function bindSessionFailureDiagnostic(
  connection: FixtureConnection,
  target: ChatTarget,
  cwd: string,
  expectedCwd: string,
  label: string,
  messageId: string,
  before: number,
): Record<string, unknown> {
  const run = active?.connection === connection ? active : undefined;
  const workerLedger = database?.query(
    "SELECT id, pid, pgid, identity, session_id, session_file, cwd, state FROM worker_ledger WHERE bot_uid = ?",
  ).all(fixture!.botUid) ?? [];
  const redact = (text: string): string =>
    fixture?.botToken ? text.replaceAll(fixture.botToken, "[fixture-token]") : text;
  return {
    label,
    target,
    cwd,
    expectedCwd,
    messageId,
    recvAckCount: ackCount(connection, messageId),
    recentRecvAcks: connection.recvAcks.slice(-12),
    ingressJob: ingressJob(target, messageId),
    task: taskRow(messageId),
    binding: binding(target),
    workerLedger,
    visibleReplies: sentText(target, before),
    recentManagementRequests: fixture!.managementRequests.slice(-20).map(({ method, path }) => ({ method, path })),
    modelError,
    recentModelCalls: modelRequests.slice(-8).map(({ label: callLabel, path, call }) => ({
      label: callLabel,
      path,
      call,
    })),
    cli: run === undefined ? null : {
      pid: run.child.pid,
      exitCode: run.child.exitCode,
      stdoutTail: redact(run.logs.stdoutTail),
      stderrTail: redact(run.logs.stderrTail),
      encryptedConnectionReady: run.connection.ready && Boolean(run.connection.aesKey && run.connection.aesIv),
    },
  };
}

async function bindSession(connection: FixtureConnection, target: ChatTarget, cwd: string, label: string): Promise<void> {
  const before = fixture!.sentMessages.length;
  const id = send(connection, target, `/new ${cwd}`, `bind-${label}`);
  const expectedCwd = await realpath(cwd);
  let row: BindingRow;
  try {
    await waitAck(connection, id, `bind-${label}`);
    row = await waitValue(`persisted ${label} binding`, () => {
      const current = binding(target);
      return current?.cwd === expectedCwd ? current : undefined;
    });
  } catch (error) {
    const detail = bindSessionFailureDiagnostic(connection, target, cwd, expectedCwd, label, id, before);
    throw new Error(
      `${error instanceof Error ? error.message : String(error)}\nBIND_SESSION_DIAGNOSTIC ${JSON.stringify(detail)}`,
    );
  }
  assert.ok(row.session_file, `${label} must persist its session file`);
  assert.ok(await Bun.file(row.session_file).exists(), `${label} session must exist on disk`);
  const reply = await waitReply(target, before, `visible /new receipt ${label}`, (text) => text.startsWith("已创建会话 "), 10_000);
  if (target.channelType === 5) {
    const writable = new Database(stateDbPath);
    try {
      assert.equal(writable.query(
        "UPDATE chats SET cwd_pinned = 1 WHERE bot_uid = ? AND channel_type = ? AND channel_id = ?",
      ).run(fixture!.botUid, target.channelType, target.channelId).changes, 1);
    } finally {
      writable.close();
    }
  }
  console.log(`BIND ${label} ${JSON.stringify({ cwd: row.cwd, sessionFileExists: true, ackCount: ackCount(connection, id), reply })}`);
}

async function captureCliStream(
  stream: ReadableStream<Uint8Array>,
  observe: (text: string) => void,
): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  const chunks: string[] = [];
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    const text = decoder.decode(value, { stream: true });
    if (text.length === 0) continue;
    chunks.push(text);
    observe(text);
  }
  const remainder = decoder.decode();
  if (remainder.length > 0) {
    chunks.push(remainder);
    observe(remainder);
  }
  return chunks.join("");
}

function appendLogTail(previous: string, chunk: string): string {
  const combined = previous + chunk;
  return combined.length <= 16_000 ? combined : combined.slice(-16_000);
}

async function launch(): Promise<CliRun> {
  const child = Bun.spawn(sourceCliCommand(root, ["start", "--config", configPath]), {
    cwd: root,
    env: setupEnv,
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  children.push(child);
  const logs: CliLogTail = { stdoutTail: "", stderrTail: "" };
  outputPromises.push(Promise.all([
    captureCliStream(child.stdout, text => { logs.stdoutTail = appendLogTail(logs.stdoutTail, text); }),
    captureCliStream(child.stderr, text => { logs.stderrTail = appendLogTail(logs.stderrTail, text); }),
  ]));
  const connection = await fixture!.waitForConnection(fixture!.connections.length + 1, 20_000);
  await waitForFixture(() => connection.ready ? true : undefined, 10_000, "CLI did not authenticate its encrypted Octo connection");
  assert.equal(connection.connect?.uid, fixture!.botUid, "CLI authenticated the wrong fixture Bot");
  if (!database) database = new Database(stateDbPath, { readonly: true });
  const running = { child, connection, logs };
  active = running;
  console.log(`CLI_READY ${JSON.stringify({ pid: child.pid, connection: fixture!.connections.indexOf(connection) + 1, encrypted: Boolean(connection.aesKey && connection.aesIv) })}`);
  return running;
}

async function childExit(child: Bun.Subprocess, timeoutMs = 30_000): Promise<number> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      child.exited,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`CLI process ${child.pid} did not exit within ${timeoutMs}ms`)), timeoutMs);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function stopActive(mode: "SIGTERM" | "SIGKILL"): Promise<number> {
  assert.ok(active, "No active CLI to stop");
  const run = active;
  if (run.child.exitCode === null) run.child.kill(mode);
  const code = await childExit(run.child, mode === "SIGTERM" ? 30_000 : 15_000);
  if (mode === "SIGTERM") assert.equal(code, 0, "graceful CLI SIGTERM must exit cleanly");
  active = undefined;
  console.log(`CLI_STOP ${JSON.stringify({ pid: run.child.pid, mode, exitCode: code })}`);
  return code;
}

function modelFrameText(value: unknown): string {
  if (typeof value === "string") return value;
  if (Array.isArray(value)) return value.map(modelFrameText).join("\n");
  const row = jsonRecord(value);
  if (!row) return "";
  if ("stdout" in row || "stderr" in row) {
    return [modelFrameText(row.stdout), modelFrameText(row.stderr)].filter(Boolean).join("\n");
  }
  for (const key of ["content", "text", "output_text", "output"]) {
    if (key in row) return modelFrameText(row[key]);
  }
  return "";
}

function isInjectedModelContext(frame: Record<string, unknown>): boolean {
  return frame.customType === "omp-channel-octo-context"
    || modelFrameText(frame).trimStart().startsWith("以下是当前群/线程共享说明");
}

function selectLatestUserFrame(frames: unknown[]): { hasUserFrame: boolean; text: string } {
  const userFrames = frames.flatMap((frame) => {
    const row = jsonRecord(frame);
    return row?.role === "user" ? [row] : [];
  });
  const actualInputs = userFrames.filter((frame) => !isInjectedModelContext(frame));
  const selected = actualInputs.at(-1);
  return {
    hasUserFrame: userFrames.length > 0,
    text: selected === undefined ? "" : modelFrameText(selected),
  };
}

function latestModelUserInput(body: Record<string, unknown>): string {
  if (Array.isArray(body.messages)) {
    const selection = selectLatestUserFrame(body.messages);
    if (selection.hasUserFrame) return selection.text;
  }
  if (Array.isArray(body.input)) {
    const selection = selectLatestUserFrame(body.input);
    if (selection.hasUserFrame) return selection.text;
  }
  const input = jsonRecord(body.input);
  if (input?.role === "user") {
    return isInjectedModelContext(input) ? "" : modelFrameText(input);
  }
  return "";
}

function modelLabel(body: Record<string, unknown>): string {
  const markers = [...latestModelUserInput(body).matchAll(/INGRESS_(?:HOLD|QUERY|MEDIA|REPLY):([A-Za-z0-9_-]+)/gu)];
  return markers.at(-1)?.[1] ?? "unlabelled";
}

function localModelResponse(label: string, call: number): Response {
  const id = `ingress-${label}-${call}`;
  const chunks = [
    {
      id,
      object: "chat.completion.chunk",
      created: 0,
      model: "probe",
      choices: [{ index: 0, delta: { role: "assistant", content: `INGRESS_REPLY:${label}` }, finish_reason: null }],
    },
    {
      id,
      object: "chat.completion.chunk",
      created: 0,
      model: "probe",
      choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
      usage: { prompt_tokens: 9, completion_tokens: 3, total_tokens: 12 },
    },
  ];
  return new Response(chunks.map((chunk) => `data: ${JSON.stringify(chunk)}\n\n`).join("") + "data: [DONE]\n\n", {
    headers: { "content-type": "text/event-stream" },
  });
}

function holdModel(label: string): void {
  assert.ok(!modelGates.has(label), `model gate ${label} already exists`);
  modelGates.set(label, deferred());
}

function releaseModel(label: string): void {
  modelGates.get(label)?.resolve();
}

function modelCallCount(label: string): number {
  return modelRequests.filter((request) => request.label === label).length;
}

async function waitModel(label: string, call = 1): Promise<ModelRequest> {
  return await waitValue(`local model request ${label} #${call}`, () => modelRequests.filter((request) => request.label === label)[call - 1]);
}

async function prepareRepo(branches: readonly string[]): Promise<Map<string, string>> {
  await mkdir(worktreesDir, { recursive: true });
  await mkdir(join(root, "git-hooks"), { recursive: true });
  await run(["git", "init", "-q", "--initial-branch=main", repo]);
  await run(["git", "-C", repo, "config", "user.name", "Ingress Acceptance"]);
  await run(["git", "-C", repo, "config", "user.email", "ingress@example.invalid"]);
  await run(["git", "-C", repo, "config", "core.hooksPath", join(root, "git-hooks")]);
  await writeFile(join(repo, "baseline.txt"), "offline ingress acceptance baseline\n");
  await writeFile(join(repo, "concurrent-merge.txt"), "base merge content\n");
  await run(["git", "-C", repo, "add", "baseline.txt", "concurrent-merge.txt"]);
  await run(["git", "-C", repo, "commit", "-q", "-m", "ingress fixture baseline"]);

  const paths = new Map<string, string>();
  for (const branch of branches) {
    const path = join(worktreesDir, branch);
    await run(["git", "-C", repo, "worktree", "add", "-q", "-b", branch, path, "main"]);
    const conflictingBranch = branch === "ingress-waiting-first" || branch === "ingress-waiting-second";
    const sourceFile = conflictingBranch ? "concurrent-merge.txt" : `${branch}.txt`;
    const sourceText = conflictingBranch ? `change from ${branch}\n` : `source commit for ${branch}\n`;
    await writeFile(join(path, sourceFile), sourceText);
    await run(["git", "-C", path, "add", sourceFile]);
    await run(["git", "-C", path, "commit", "-q", "-m", "ingress fixture source " + branch]);
    paths.set(branch, await realpath(path));
  }
  return paths;
}

async function installWorktrunkCompatibleRunner(): Promise<string> {
  const hookPath = join(root, "controlled-pre-merge-hook.sh");
  const runnerPath = join(bin, "wt");
  await writeFile(hookPath, [
    "#!/bin/sh",
    "set -eu",
    "branch=$1",
    "attempt=$2",
    "prefix=$INGRESS_GATE_DIR/$branch.$attempt",
    "sleep 3600 &",
    "sleeper=$!",
    "printf '%s\\n' \"$$\" > \"$prefix.hook.pid\"",
    "printf '%s\\n' \"$sleeper\" > \"$prefix.sleep.pid\"",
    "wait \"$sleeper\" || true",
  ].join("\n"), { mode: 0o700 });
  await writeFile(runnerPath, [
    "#!/bin/sh",
    "set -eu",
    'if [ "${1:-}" = "--version" ]; then printf "wt-compatible ingress fixture (not Worktrunk)\\n"; exit 0; fi',
    'if [ "${1:-}" = "config" ] && [ "${2:-}" = "state" ] && [ "${3:-}" = "default-branch" ]; then printf "main\\n"; exit 0; fi',
    'if [ "${1:-}" != "merge" ]; then printf "unsupported wt-compatible command\\n" >&2; exit 64; fi',
    "shift",
    "target=",
    'while [ "$#" -gt 0 ]; do',
    '  case "$1" in',
    '    --format|--stage) shift 2 ;;',
    '    --*) shift ;;',
    '    *) target=$1; shift ;;',
    "  esac",
    "done",
    '[ -z "$target" ] || [ "$target" = "main" ] || { printf "unexpected merge target\\n" >&2; exit 65; }',
    "branch=$(git branch --show-current)",
    "source=$(pwd -P)",
    'count_path="$INGRESS_GATE_DIR/$branch.count"',
    'if [ -f "$count_path" ]; then attempt=$(($(cat "$count_path") + 1)); else attempt=1; fi',
    'printf "%s\\n" "$attempt" > "$count_path"',
    'printf "START\\t%s\\t%s\\t%s\\t%s\\n" "$branch" "$attempt" "$$" "$source" >> "$INGRESS_AUDIT"',
    'prefix="$INGRESS_GATE_DIR/$branch.$attempt"',
    'printf "%s\\n" "$$" > "$prefix.runner.pid"',
    ': > "$prefix.started"',
    'if [ -f "$prefix.hold" ]; then',
    '  sh "$INGRESS_HOOK_SCRIPT" "$branch" "$attempt" &',
    '  hook=$!',
    '  printf "%s\\n" "$hook" > "$prefix.runner-child.pid"',
    '  wait "$hook"',
    "fi",
    'git -C "$INGRESS_MAIN_WORKTREE" merge --no-ff --no-edit -m "ingress fixture merge $branch" "$branch" >/dev/null',
    'commit=$(git -C "$INGRESS_MAIN_WORKTREE" rev-parse HEAD)',
    'git -C "$INGRESS_MAIN_WORKTREE" worktree remove --force "$source" >/dev/null 2>&1',
    'git -C "$INGRESS_MAIN_WORKTREE" branch -d "$branch" >/dev/null 2>&1',
    'printf "MERGED\\t%s\\t%s\\t%s\\t%s\\n" "$branch" "$attempt" "$$" "$commit" >> "$INGRESS_AUDIT"',
    'printf "{\\"branch\\":\\"%s\\",\\"target\\":\\"main\\",\\"squashed\\":false,\\"rebased\\":false,\\"committed\\":true,\\"removed\\":true}\\n" "$branch"',
  ].join("\n"), { mode: 0o700 });
  return hookPath;
}

async function installLocalFilesAndEnvironment(): Promise<void> {
  await mkdir(bin, { recursive: true });
  await mkdir(gateDir, { recursive: true });
  await mkdir(localAgentDir, { recursive: true });
  await mkdir(join(root, "xdg-config"), { recursive: true });
  await writeFile(join(root, "real-omp-command"), `${ompCommand}\n`);
  await writeFile(ompWrapperPath, [
    "#!/bin/sh",
    "set -eu",
    'root=$(CDPATH= cd "$(dirname "$0")/.." && pwd -P)',
    'gate="$root/omp-start-gate"',
    'if [ -f "$gate.armed" ] && mv "$gate.armed" "$gate.started" 2>/dev/null; then',
    '  printf "%s\\n" "$$" > "$gate.pid"',
    '  while [ ! -e "$gate.release" ]; do',
    '    [ ! -e "$gate.abort" ] || exit 97',
    "    /bin/sleep 0.05",
    "  done",
    "fi",
    'real_command=$(/bin/cat "$root/real-omp-command")',
    'exec "$real_command" "$@"',
  ].join("\n"), { mode: 0o700 });
  await mkdir(join(root, "xdg-cache"), { recursive: true });
  await mkdir(join(root, "xdg-data"), { recursive: true });
  await mkdir(join(root, "worktrunk-config"), { recursive: true });
  for (const command of ["octo-cli", "super"]) {
    await writeFile(join(bin, command), "#!/bin/sh\nexit 127\n", { mode: 0o700 });
  }
  const provider = {
    baseUrl: `http://127.0.0.1:${localServer!.port}/v1`,
    apiKey: "local-only-placeholder",
    api: "openai-completions",
    models: [{
      id: "probe",
      name: "Ingress Offline Probe",
      reasoning: false,
      input: ["text"],
      contextWindow: 32768,
      maxTokens: 1024,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    }],
  };
  await writeFile(join(localAgentDir, "models.yml"), JSON.stringify({ providers: { "local-ingress": provider } }));
  await writeFile(nativeConfig, "autoRetry:\n  enabled: false\n");
  const hookPath = await installWorktrunkCompatibleRunner();

  const path = `${bin}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin`;
  setupEnv = {
    HOME: root,
    TMPDIR: root,
    PATH: path,
    LANG: "C",
    TZ: benchmarkTimeZone,
    XDG_CONFIG_HOME: join(root, "xdg-config"),
    XDG_CACHE_HOME: join(root, "xdg-cache"),
    XDG_DATA_HOME: join(root, "xdg-data"),
    WORKTRUNK_CONFIG_DIR: join(root, "worktrunk-config"),
    WORKTRUNK_CONFIG: join(root, "worktrunk-config", "config.toml"),
    PI_CODING_AGENT_DIR: localAgentDir,
    PI_NO_TITLE: "1",
    GIT_CONFIG_GLOBAL: "/dev/null",
    GIT_CONFIG_NOSYSTEM: "1",
    GIT_TERMINAL_PROMPT: "0",
    INGRESS_GATE_DIR: gateDir,
    INGRESS_AUDIT: auditPath,
    INGRESS_HOOK_SCRIPT: hookPath,
    INGRESS_MAIN_WORKTREE: mainWorktree,
  };
  await writeFile(configPath, JSON.stringify({
    apiUrl: `http://127.0.0.1:${localServer!.port}`,
    botToken: fixture!.botToken,
    ownerId: fixture!.ownerUid,
    allowedGroupIds: [ownerGroup],
    stateDir,
    sessionsDir,
    ompCommand: ompWrapperPath,
    ompExtraArgs: [
      "--model", "local-ingress/probe",
      "--no-skills", "--no-rules", "--no-context-files", "--no-lsp",
      "--config", nativeConfig,
    ],
    startupTimeoutMs: 30_000,
    cancelTimeoutMs: 3_000,
    groupHistory: { enabled: false, maxMessages: 50 },
    attachments: { enabled: true, maxBytes: 1_048_576 },
  }), { mode: 0o600 });
}

let setupEnv: NodeJS.ProcessEnv = {};

async function makeGate(branch: string, attempt = 1): Promise<void> {
  const prefix = join(gateDir, `${branch}.${attempt}`);
  await writeFile(`${prefix}.hold`, "held\n");
}

async function gateProcess(branch: string, attempt = 1): Promise<GateProcess> {
  const prefix = join(gateDir, `${branch}.${attempt}`);
  await waitUntil(`${branch} pre-merge gate started`, () =>
    existsSync(`${prefix}.started`)
    && existsSync(`${prefix}.runner.pid`)
    && existsSync(`${prefix}.hook.pid`)
    && existsSync(`${prefix}.sleep.pid`), 30_000);
  const runnerPid = Number((await readFile(`${prefix}.runner.pid`, "utf8")).trim());
  const hookPid = Number((await readFile(`${prefix}.hook.pid`, "utf8")).trim());
  const sleeperPid = Number((await readFile(`${prefix}.sleep.pid`, "utf8")).trim());
  assert.ok([runnerPid, hookPid, sleeperPid].every((pid) => Number.isSafeInteger(pid) && pid > 0), `${branch} gate must record its owned PIDs`);
  const pgid = await processGroupId(runnerPid);
  assert.equal(await processGroupId(hookPid), pgid, `${branch} hook must share the guarded process group`);
  assert.equal(await processGroupId(sleeperPid), pgid, `${branch} hook descendant must share the guarded process group`);
  return { branch, attempt, runnerPid, hookPid, sleeperPid, pgid };
}

async function releaseGate(gate: GateProcess): Promise<void> {
  assert.ok(isAlive(gate.sleeperPid), `${gate.branch} explicit gate process is already gone`);
  process.kill(gate.sleeperPid, "SIGTERM");
}

function runnerEvents(): RunnerEvent[] {
  if (!existsSync(auditPath)) return [];
  return readFileSync(auditPath, "utf8").split("\n").filter(Boolean).map((line) => {
    const [kind, branch, attempt, pid, detail] = line.split("\t");
    return { kind: kind as RunnerEvent["kind"], branch: branch!, attempt: Number(attempt), pid: Number(pid), detail: detail ?? "" };
  });
}

function runnerCount(branch: string, kind: RunnerEvent["kind"]): number {
  return runnerEvents().filter((event) => event.branch === branch && event.kind === kind).length;
}

async function waitRunnerGate(branch: string, attempt = 1): Promise<GateProcess> {
  await waitUntil(`${branch} runner invocation`, () => runnerCount(branch, "START") >= attempt, 30_000);
  return await gateProcess(branch, attempt);
}

async function processGroupId(pid: number): Promise<number> {
  const value = await run(["/bin/ps", "-p", String(pid), "-o", "pgid="]);
  const pgid = Number(value);
  assert.ok(Number.isSafeInteger(pgid) && pgid > 0, `could not read process group for owned PID ${pid}`);
  return pgid;
}

async function processGroupMembers(pgid: number): Promise<number[]> {
  const output = await run(["/bin/ps", "-axo", "pid=,pgid="]);
  return output.split("\n").flatMap((line) => {
    const [pidText, pgidText] = line.trim().split(/\s+/u);
    const pid = Number(pidText);
    return Number(pgidText) === pgid && Number.isSafeInteger(pid) ? [pid] : [];
  });
}

async function waitGroupGone(gate: GateProcess): Promise<void> {
  await waitUntilAsync(
    `${gate.branch} entire pre-merge process group exited`,
    async () => (await processGroupMembers(gate.pgid)).length === 0,
    15_000,
  );
  assert.deepEqual(await processGroupMembers(gate.pgid), [], `${gate.branch} guarded hook descendants must all exit`);
}

function isAlive(pid: number): boolean {
  assert.ok(Number.isSafeInteger(pid) && pid > 0, `refusing to signal invalid PID ${pid}`);
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ESRCH") return false;
    throw error;
  }
}

async function waitPidsGone(gate: GateProcess): Promise<void> {
  await waitUntilAsync(`${gate.branch} tracked hook PIDs exited`, async () =>
    !isAlive(gate.runnerPid)
    && !isAlive(gate.hookPid)
    && !isAlive(gate.sleeperPid)
    && (await processGroupMembers(gate.pgid)).length === 0, 15_000);
  await waitGroupGone(gate);
}
async function waitTaskStarted(messageId: string, label: string): Promise<void> {
  await waitUntil(`${label} task starts`, () => taskRow(messageId)?.state === "started", 20_000);
}

async function waitTaskCompleted(messageId: string, label: string): Promise<void> {
  await waitUntil(`${label} task completes`, () => {
    const task = taskRow(messageId);
    if (task && ["failed", "cancelled", "interrupted"].includes(task.state)) {
      throw new Error(`${label} task ended as ${task.state}: ${task.result_text ?? ""}`);
    }
    return task?.state === "completed";
  }, 45_000);
}

async function mainHead(): Promise<string> {
  return await run(["git", "-C", mainWorktree, "rev-parse", "HEAD"]);
}

async function mainCommitCount(): Promise<number> {
  return Number(await run(["git", "-C", mainWorktree, "rev-list", "--count", "main"]));
}

async function assertWaitingIngress(target: ChatTarget, messageId: string, label: string): Promise<IngressJobRow> {
  const row = await waitValue(`${label} durable ACKed ingress job`, () => {
    const current = ingressJob(target, messageId);
    return current && Number(current.ack_ready) === 1 ? current : undefined;
  });
  assert.ok(row.operation_checkpoint_json, `${label} waiting operation must keep its ingress checkpoint`);
  return row;
}

async function createUnknownLease(holder: ChatTarget, holderCwd: string): Promise<void> {
  assert.ok(database);
  database.close();
  database = undefined;
  const writer = new Database(stateDbPath);
  const now = Date.now();
  writer.query(`
    INSERT INTO host_merge_leases (
      id, bot_uid, channel_type, channel_id, source_id, operation_kind, cwd, resource_cwds,
      phase, pid, pgid, process_identity, source_text, operator_note, sender_id, message_seq,
      receipt_outbox_id, outcome_kind, outcome_json, created_at, updated_at
    ) VALUES (?, ?, 5, ?, ?, 'merge', ?, ?, 'unknown', NULL, NULL, NULL, ?, '', ?, 1, NULL, NULL, NULL, ?, ?)
  `).run(
    "ingress-benchmark-injected-unknown",
    fixture!.botUid,
    holder.channelId,
    "injected-unknown-operation",
    holderCwd,
    JSON.stringify([holderCwd, mainWorktree]),
    "/thread merge",
    fixture!.ownerUid,
    now,
    now,
  );
  writer.close();
  database = new Database(stateDbPath, { readonly: true });
  const row = dbQuery<HostMergeRow>("SELECT id, source_id, phase, pid, pgid, outcome_kind, resource_cwds FROM host_merge_leases WHERE id = ?", "ingress-benchmark-injected-unknown");
  assert.equal(row?.phase, "unknown", "test must inject a durable merge outcome whose execution result is unknown");
  console.log(`UNKNOWN_INJECTION ${JSON.stringify({ channel: holder.channelId, resources: JSON.parse(row!.resource_cwds!) })}`);
}

function safeSegment(value: string): string {
  const cleaned = value.replace(/[^A-Za-z0-9._-]/gu, "_").replace(/^\.+/u, "");
  return (cleaned.length === 0 ? "unknown" : cleaned).slice(0, 120);
}

async function filesUnder(directory: string): Promise<string[]> {
  if (!existsSync(directory)) return [];
  const files: string[] = [];
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) files.push(...await filesUnder(path));
    else if (entry.isFile()) files.push(path);
  }
  return files;
}


async function setupAndRun(): Promise<void> {
  const branches = selectedScenario === undefined
    ? [
        "ingress-waiting-first", "ingress-waiting-second", "ingress-cancel-spawned", "ingress-cancel-waiter",
        "ingress-graceful-wait", "ingress-sigkill-wait", "ingress-unknown-holder", "ingress-unknown-candidate",
      ]
    : [...scenarioBranches[selectedScenario]];
  const paths = await prepareRepo(branches);
  const groupTarget = (shortId: string): ChatTarget => ({ channelType: 5, channelId: `${ownerGroup}____${shortId}` });
  const mainChat: ChatTarget = { channelType: 1, channelId: fixture!.ownerUid };
  const waitingFirstChat = groupTarget("waiting-first");
  const waitingSecondChat = groupTarget("waiting-second");
  const cancelSpawnedChat = groupTarget("cancel-spawned");
  const cancelWaiterChat = groupTarget("cancel-waiter");
  const gracefulChat = groupTarget("graceful-wait");
  const sigkillChat = groupTarget("sigkill-wait");
  const mediaChat = groupTarget("media-spool");
  const queryChat = groupTarget("independent-query");
  const unknownHolderChat = groupTarget("unknown-holder");
  const unknownNewChat = groupTarget("unknown-new-recovery");
  const unknownCandidateChat = groupTarget("unknown-candidate");
  const cardSourceChat: ChatTarget = { channelType: 2, channelId: ownerGroup };
  const cardHeldChat = groupTarget("card-held");
  const receiptHeldChat = groupTarget("receipt-held");
  const receiptCancelChat = groupTarget("receipt-cancel");

  const queryCwd = join(root, "query-cwd");
  const mediaCwd = join(root, "media-cwd");
  await mkdir(queryCwd, { recursive: true });
  await mkdir(mediaCwd, { recursive: true });
  const unknownNewCwd = join(root, "unknown-new-recovery-cwd");
  await mkdir(unknownNewCwd, { recursive: true });
  const cardSourceCwd = join(root, "card-source-cwd");
  const cardHeldCwd = join(root, "card-held-cwd");
  await Promise.all([cardSourceCwd, cardHeldCwd].map(path => mkdir(path, { recursive: true })));

  const initialCommitCount = await mainCommitCount();
  assert.equal(initialCommitCount, 1, "fixture main starts with exactly its baseline commit");
  for (const branch of branches.filter(branch =>
    branch !== "ingress-unknown-holder"
    && branch !== "ingress-receipt-held"
    && branch !== "ingress-receipt-cancel",
  )) {
    await makeGate(branch);
  }

  const first = await launch();
  if (shouldRunScenario("same-target-concurrent-git-conflict")) {
    await bindSession(first.connection, mainChat, mainWorktree, "main-resource");
    await bindSession(first.connection, waitingFirstChat, paths.get("ingress-waiting-first")!, "waiting-first");
    await bindSession(first.connection, waitingSecondChat, paths.get("ingress-waiting-second")!, "waiting-second");
  }
  if (shouldRunScenario("cancel-spawned-merge-with-concurrent-sibling")) {
    await bindSession(first.connection, cancelSpawnedChat, paths.get("ingress-cancel-spawned")!, "cancel-spawned");
    await bindSession(first.connection, cancelWaiterChat, paths.get("ingress-cancel-waiter")!, "cancel-waiter");
  }
  if (shouldRunScenario("graceful-same-chat-merge-ingress-recovery")) {
    await bindSession(first.connection, gracefulChat, paths.get("ingress-graceful-wait")!, "graceful-wait");
  }
  if (shouldRunScenario("sigkill-same-chat-merge-ingress-recovery")) {
    await bindSession(first.connection, sigkillChat, paths.get("ingress-sigkill-wait")!, "sigkill-wait");
  }
  if (shouldRunScenario("media-ack-and-spool-recovery")) {
    await bindSession(first.connection, mediaChat, mediaCwd, "media-spool");
  }
  if (
    shouldRunScenario("same-target-concurrent-git-conflict")
    || shouldRunScenario("media-ack-and-spool-recovery")
    || shouldRunScenario("cancel-spawned-merge-with-concurrent-sibling")
    || selectedScenario === "card-send-held"
    || selectedScenario === "card-redraw-held"
    || selectedScenario === "merge-receipt-http-held"
    || selectedScenario === "merge-receipt-http-held-new-input-cancels-archive"
  ) await bindSession(first.connection, queryChat, queryCwd, "independent-query");
  if (shouldRunScenario("merge-runs-beside-unknown-outcome")) {
    await bindSession(first.connection, unknownCandidateChat, paths.get("ingress-unknown-candidate")!, "unknown-candidate");
  }
  if (selectedScenario === "card-send-held") {
    await bindSession(first.connection, cardSourceChat, cardSourceCwd, "card-source");
  }
  if (selectedScenario === "card-send-held" || selectedScenario === "card-redraw-held") {
    await bindSession(first.connection, cardHeldChat, cardHeldCwd, "card-held");
  }
  if (selectedScenario === "merge-receipt-http-held") {
    await bindSession(first.connection, receiptHeldChat, paths.get("ingress-receipt-held")!, "receipt-held");
  }
  if (selectedScenario === "merge-receipt-http-held-new-input-cancels-archive") {
    await bindSession(first.connection, receiptCancelChat, paths.get("ingress-receipt-cancel")!, "receipt-cancel");
  }
  if (shouldRunScenario("same-target-concurrent-git-conflict")) {
    await concurrentMergeOutcomeFlow(first, waitingFirstChat, waitingSecondChat, queryChat, paths);
  }
  if (shouldRunScenario("graceful-same-chat-merge-ingress-recovery")) {
    await waitingMergeRecoveryFlow("graceful", gracefulChat, gracefulChat, paths.get("ingress-graceful-wait")!);
  }
  if (shouldRunScenario("sigkill-same-chat-merge-ingress-recovery")) {
    await waitingMergeRecoveryFlow("sigkill", sigkillChat, sigkillChat, paths.get("ingress-sigkill-wait")!);
  }
  if (shouldRunScenario("media-ack-and-spool-recovery")) {
    await mediaSpoolRecoveryFlow(mediaChat, queryChat);
  }
  if (shouldRunScenario("cancel-spawned-merge-with-concurrent-sibling")) {
    await cancelSpawnedMergeFlow(active!, cancelSpawnedChat, cancelWaiterChat, queryChat, paths);
  }
  if (shouldRunScenario("merge-runs-beside-unknown-outcome")) {
    await unknownMergeOutcomeFlow(unknownHolderChat, unknownCandidateChat, paths.get("ingress-unknown-holder")!);
  }
  if (selectedScenario === "card-send-held") {
    await cardSendHeldFlow(active!, cardSourceChat, cardHeldChat, queryChat);
  }
  if (selectedScenario === "card-redraw-held") {
    await cardRedrawHeldFlow(active!, cardHeldChat, queryChat);
  }
  if (selectedScenario === "merge-receipt-http-held") {
    await mergeReceiptHttpFlow(active!, receiptHeldChat, "ingress-receipt-held", queryChat, false);
  }
  if (selectedScenario === "merge-receipt-http-held-new-input-cancels-archive") {
    await mergeReceiptHttpFlow(active!, receiptCancelChat, "ingress-receipt-cancel", queryChat, true);
  }
  if (
    shouldRunScenario("unknown-new-explicit-recovery")
    || selectedScenario === "unknown-new-live-worker-refusal"
  ) {
    await unknownNewRecoveryFlow(
      unknownNewChat,
      unknownNewCwd,
      selectedScenario === "unknown-new-live-worker-refusal",
    );
  }

  if (selectedScenario === undefined) {
    assert.equal(
      await mainCommitCount(),
      initialCommitCount + 10,
      "five successful merges add exactly one source commit and one merge commit each; the deterministic conflict adds none",
    );
    assert.equal(
      runnerEvents().filter((event) => event.kind === "MERGED").length,
      5,
      "the original successful merge flows produce exactly five Git effects",
    );
  }
}

async function concurrentMergeOutcomeFlow(
  current: CliRun,
  firstTarget: ChatTarget,
  secondTarget: ChatTarget,
  queryTarget: ChatTarget,
  paths: Map<string, string>,
): Promise<void> {
  const firstBranch = "ingress-waiting-first";
  const secondBranch = "ingress-waiting-second";
  const firstCwd = paths.get(firstBranch)!;
  const secondCwd = paths.get(secondBranch)!;
  const firstHead = await mainHead();
  const firstCount = await mainCommitCount();
  const mergeBefore = fixture!.sentMessages.length;
  const firstMergeId = send(current.connection, firstTarget, "/thread merge", "merge-held-first-concurrent");
  await waitAck(current.connection, firstMergeId, "first held concurrent merge");
  const firstGate = await waitRunnerGate(firstBranch);
  const firstLease = await waitValue("first concurrent merge process ledger", () => {
    const row = hostMerge(firstMergeId);
    return row?.phase === "running" && row.pid && row.pgid ? row : undefined;
  });
  assert.equal(firstLease.pid, firstLease.pgid, "first merge ledger must identify its owned process group");
  assert.equal(firstGate.pgid, firstLease.pgid, "first controlled hook must share the host-owned process group");
  assert.equal(firstGate.runnerPid, firstLease.pid, "first merge ledger must own the wt-compatible runner PID");
  assert.deepEqual(
    new Set(JSON.parse(firstLease.resource_cwds!) as string[]),
    new Set([firstCwd, mainWorktree]),
    "first merge ledger records its source and checked-out target paths",
  );
  assert.equal(await mainHead(), firstHead, "the held first pre-merge hook must not change Git HEAD");

  const secondMergeId = send(current.connection, secondTarget, "/thread merge", "merge-same-target-concurrent");
  await waitAck(current.connection, secondMergeId, "second concurrent same-target merge");
  const secondGate = await waitRunnerGate(secondBranch);
  const secondLease = await waitValue("second concurrent merge process ledger", () => {
    const row = hostMerge(secondMergeId);
    return row?.phase === "running" && row.pid && row.pgid ? row : undefined;
  });
  assert.equal(secondLease.pid, secondGate.runnerPid);
  assert.equal(secondLease.pgid, secondGate.pgid);
  assert.notEqual(secondLease.pgid, firstLease.pgid, "independent merge runners must own separate process groups");
  assert.notEqual(secondLease.pid, firstLease.pid, "same-target merges must be dispatched as independent processes");
  assert.deepEqual(
    new Set(JSON.parse(secondLease.resource_cwds!) as string[]),
    new Set([secondCwd, mainWorktree]),
    "second merge ledger records its source and checked-out target without reserving them",
  );
  const firstIngress = ingressJob(firstTarget, firstMergeId);
  const secondIngress = ingressJob(secondTarget, secondMergeId);
  assert.equal(Number(firstIngress?.ack_ready), 1, "first merge is durably ACKed");
  assert.equal(Number(secondIngress?.ack_ready), 1, "second merge is durably ACKed while the first is still running");
  assert.ok(isAlive(firstGate.sleeperPid), "first pre-merge hook remains held after the second runner starts");
  assert.ok(isAlive(secondGate.sleeperPid), "both same-target merge process groups overlap before either Git effect");

  const statusBefore = fixture!.sentMessages.length;
  const statusBinding = binding(firstTarget);
  assert.ok(statusBinding, "same-chat status output must have a bound session");
  const statusReceiptStart = proxiedSendReceipts.length;
  const statusId = send(current.connection, firstTarget, "/status", "same-chat-status-during-concurrent-merges");
  await waitAck(current.connection, statusId, "same-chat status during overlapping merge runners");
  const statusReply = await waitStatusOutput(
    firstTarget,
    statusBefore,
    statusReceiptStart,
    statusBinding,
    "same-chat status during overlapping merge runners",
  );
  assert.ok(isAlive(firstGate.sleeperPid), "same-chat status completes before either merge hook is released");
  assert.ok(isAlive(secondGate.sleeperPid), "same-chat status does not cancel the concurrent merge");

  const queryBefore = fixture!.sentMessages.length;
  const queryId = send(current.connection, queryTarget, "INGRESS_QUERY:other-chat-live", "independent-chat-query-during-concurrent-merges");
  await waitAck(current.connection, queryId, "independent ordinary query during overlapping merge runners");
  const queryReply = await waitReply(queryTarget, queryBefore, "independent model reply during overlapping merge runners", (text) => text.includes("INGRESS_REPLY:other-chat-live"));
  assert.ok(isAlive(firstGate.sleeperPid), "unrelated ordinary query completes while both merge hooks remain held");
  assert.ok(isAlive(secondGate.sleeperPid), "unrelated ordinary query leaves both merge process groups alive");
  assert.equal(await mainHead(), firstHead, "neither held runner may mutate Git before its hook is released");
  assert.equal(await mainCommitCount(), firstCount, "overlapping runners have not changed the target commit count");

  await releaseGate(firstGate);
  await waitPidsGone(firstGate);
  await waitReply(firstTarget, mergeBefore, "first concurrent merge completion receipt", (text) => text.includes("子区合并成功"));
  await waitUntil("first concurrent merge Git effect recorded", () => runnerCount(firstBranch, "MERGED") === 1);
  assert.equal(await mainCommitCount(), firstCount + 2, "first merge adds exactly its source and merge commits");
  assert.ok(isAlive(secondGate.sleeperPid), "second accepted merge remains independently held after first settles");
  const firstCompletionLease = hostMerge(firstMergeId);
  assert.ok(
    firstCompletionLease === null || firstCompletionLease.outcome_kind === "succeeded",
    "first merge must persist its normal outcome",
  );

  await releaseGate(secondGate);
  await waitPidsGone(secondGate);
  assert.equal(runnerCount(firstBranch, "START"), 1);
  assert.equal(runnerCount(firstBranch, "MERGED"), 1);
  assert.equal(runnerCount(secondBranch, "START"), 1, "the second same-target merge is not held behind a host resource lock");
  assert.equal(runnerCount(secondBranch, "MERGED"), 0, "Git's real content conflict must not be reported as a successful merge");
  assert.equal(await mainCommitCount(), firstCount + 2, "failed conflicting merge must not add a target commit");
  assert.ok(existsSync(secondCwd), "the actual conflict must preserve the source worktree for repair");
  const repairMessageId = `thread-merge-repair:${secondMergeId}`;
  const repairTask = await waitValue("one durable repair task for the actual Git conflict", () => taskRow(repairMessageId));
  await waitTaskCompleted(repairMessageId, "merge-conflict repair handoff");
  const mergeOutcome = hostMerge(secondMergeId);
  assert.ok(
    mergeOutcome === null || mergeOutcome.outcome_kind === "execution-failed",
    "the host merge outcome is either still recorded as failed or already settled after durable repair handoff",
  );
  const conflictFile = await readFile(join(mainWorktree, "concurrent-merge.txt"), "utf8");
  assert.match(conflictFile, /^<<<<<<< /mu, "real Git must leave a content-conflict marker before cleanup");
  assert.ok(
    !sentText(secondTarget, mergeBefore).some((text) => text.includes("子区合并成功")),
    "the failed merge must never emit a success receipt",
  );
  await run(["git", "-C", mainWorktree, "merge", "--abort"]);
  const finalHead = await mainHead();
  assert.notEqual(finalHead, firstHead, "the first successful merge remains committed after aborting the conflict");
  assert.equal(await mainCommitCount(), firstCount + 2);
  console.log(`CASE same-target-concurrent-git-conflict ${JSON.stringify({
    overlappingRunners: {
      first: { runnerPid: firstGate.runnerPid, pgid: firstGate.pgid, resourceCwds: JSON.parse(firstLease.resource_cwds!) },
      second: { runnerPid: secondGate.runnerPid, pgid: secondGate.pgid, resourceCwds: JSON.parse(secondLease.resource_cwds!) },
    },
    ackCounts: {
      firstMerge: ackCount(current.connection, firstMergeId),
      secondMerge: ackCount(current.connection, secondMergeId),
      status: ackCount(current.connection, statusId),
      query: ackCount(current.connection, queryId),
    },
    statusReply,
    queryReply,
    outcome: {
      gitConflict: true,
      durableRepairTask: taskRow(repairMessageId)?.state ?? repairTask.state,
      mergeLease: mergeOutcome?.outcome_kind ?? "settled",
      sourceWorktreePreserved: existsSync(secondCwd),
    },
    git: {
      headBefore: firstHead,
      headAfterConflictAbort: finalHead,
      commitsBefore: firstCount,
      commitsAfter: await mainCommitCount(),
      firstMergeEffects: runnerCount(firstBranch, "MERGED"),
      conflictingMergeEffects: runnerCount(secondBranch, "MERGED"),
      conflictMarkerObserved: true,
    },
  })}`);
}

async function cancelSpawnedMergeFlow(
  current: CliRun,
  firstTarget: ChatTarget,
  siblingTarget: ChatTarget,
  queryTarget: ChatTarget,
  paths: Map<string, string>,
): Promise<void> {
  const firstBranch = "ingress-cancel-spawned";
  const siblingBranch = "ingress-cancel-waiter";
  const firstCwd = paths.get(firstBranch)!;
  const siblingCwd = paths.get(siblingBranch)!;
  const firstHead = await mainHead();
  const firstCount = await mainCommitCount();
  const mergeBefore = fixture!.sentMessages.length;
  const firstMergeId = send(current.connection, firstTarget, "/thread merge", "merge-cancel-spawned");
  await waitAck(current.connection, firstMergeId, "spawned merge before cancellation");
  const firstGate = await waitRunnerGate(firstBranch);
  const firstLease = await waitValue("canceled merge process ledger", () => {
    const row = hostMerge(firstMergeId);
    return row?.phase === "running" && row.pid && row.pgid ? row : undefined;
  });
  assert.equal(firstLease.pid, firstLease.pgid, "canceled merge ledger must own its process group");
  assert.equal(firstGate.pgid, firstLease.pgid, "canceled hook must share the merge process group");
  assert.equal(firstGate.runnerPid, firstLease.pid, "canceled merge ledger must own the wt-compatible runner PID");

  const siblingMergeId = send(current.connection, siblingTarget, "/thread merge", "merge-sibling-during-cancel");
  await waitAck(current.connection, siblingMergeId, "same-target sibling merge while first is held");
  const siblingGate = await waitRunnerGate(siblingBranch);
  const siblingLease = await waitValue("sibling merge process ledger", () => {
    const row = hostMerge(siblingMergeId);
    return row?.phase === "running" && row.pid && row.pgid ? row : undefined;
  });
  assert.equal(siblingLease.pid, siblingGate.runnerPid);
  assert.equal(siblingLease.pgid, siblingGate.pgid);
  assert.notEqual(siblingLease.pgid, firstLease.pgid, "sibling merge must own an independent process group");
  assert.deepEqual(new Set(JSON.parse(firstLease.resource_cwds!) as string[]), new Set([firstCwd, mainWorktree]));
  assert.deepEqual(new Set(JSON.parse(siblingLease.resource_cwds!) as string[]), new Set([siblingCwd, mainWorktree]));
  assert.equal(Number(ingressJob(firstTarget, firstMergeId)?.ack_ready), 1);
  assert.equal(Number(ingressJob(siblingTarget, siblingMergeId)?.ack_ready), 1);
  assert.ok(isAlive(firstGate.sleeperPid), "first merge hook remains held after sibling runner starts");
  assert.ok(isAlive(siblingGate.sleeperPid), "both same-target merge process groups are simultaneously active");
  assert.equal(await mainHead(), firstHead, "neither held merge may mutate Git before cancellation or gate release");

  const statusBefore = fixture!.sentMessages.length;
  const statusBinding = binding(firstTarget);
  assert.ok(statusBinding, "same-chat status output must have a bound session");
  const statusReceiptStart = proxiedSendReceipts.length;
  const statusId = send(current.connection, firstTarget, "/status", "same-chat-status-during-cancel-hook");
  await waitAck(current.connection, statusId, "same-chat status during cancellable held hook");
  const statusReply = await waitStatusOutput(
    firstTarget,
    statusBefore,
    statusReceiptStart,
    statusBinding,
    "same-chat status during cancellable held hook",
  );
  assert.ok(isAlive(firstGate.sleeperPid), "same-chat status completes while the canceled merge hook remains held");
  assert.ok(isAlive(siblingGate.sleeperPid), "status leaves the sibling merge running");

  const queryBefore = fixture!.sentMessages.length;
  const queryId = send(current.connection, queryTarget, "INGRESS_QUERY:cancel-hook-independent", "independent-query-during-concurrent-cancel-hooks");
  await waitAck(current.connection, queryId, "independent query during concurrent merge hooks");
  const queryReply = await waitReply(queryTarget, queryBefore, "independent query reply during concurrent merge hooks", (text) => text.includes("INGRESS_REPLY:cancel-hook-independent"));
  assert.ok(isAlive(firstGate.sleeperPid), "unrelated query completes before the first merge is canceled");
  assert.ok(isAlive(siblingGate.sleeperPid), "unrelated query leaves the sibling process group active");
  assert.equal(await mainHead(), firstHead, "held hooks have not produced a target-side Git effect");

  const cancelBefore = fixture!.sentMessages.length;
  const cancelId = send(current.connection, firstTarget, "/cancel", "cancel-spawned-merge");
  await waitAck(current.connection, cancelId, "/cancel during spawned merge hook");
  const cancelReply = await waitReply(
    firstTarget,
    cancelBefore,
    "/cancel receipt for spawned merge",
    (text) => text.includes("取消") || text.includes("无法确认"),
  );
  await waitPidsGone(firstGate);
  assert.deepEqual(await processGroupMembers(firstGate.pgid), [], "cancel must terminate every process in its owned merge group");
  assert.ok(isAlive(siblingGate.sleeperPid), "cancel must not terminate another admitted merge's process group");

  const unknownLease = await waitValue("canceled spawned merge becomes unknown", () => {
    const row = hostMerge(firstMergeId);
    return row?.phase === "unknown" ? row : undefined;
  });
  assert.equal(unknownLease.source_id, firstMergeId, "unknown cancellation must retain the original merge source identity");
  assert.ok(unknownLease.resource_cwds, "unknown cancellation must retain the source/target process provenance");
  assert.deepEqual(
    new Set(JSON.parse(unknownLease.resource_cwds) as string[]),
    new Set([firstCwd, mainWorktree]),
    "unknown cancellation preserves the original source and target paths as outcome metadata",
  );
  assert.equal(await mainHead(), firstHead, "canceling the held hook must not change the target branch");
  assert.equal(await mainCommitCount(), firstCount, "canceling the first operation must not produce a target commit");
  assert.equal(runnerCount(firstBranch, "START"), 1, "the canceled merge must not be retried");
  assert.equal(runnerCount(firstBranch, "MERGED"), 0, "the canceled merge must not report a Git effect");
  assert.equal(siblingLease.phase, "running", "the sibling operation remains independently dispatched");
  assert.equal(siblingLease.source_id, siblingMergeId);
  assert.ok(existsSync(firstCwd), "the unknown canceled merge must preserve its original source worktree");
  assert.ok(existsSync(siblingCwd), "the independently running sibling source worktree remains present");

  const siblingStatusBefore = fixture!.sentMessages.length;
  const siblingStatusBinding = binding(siblingTarget);
  assert.ok(siblingStatusBinding, "sibling status output must have a bound session");
  const siblingStatusReceiptStart = proxiedSendReceipts.length;
  const siblingStatusId = send(current.connection, siblingTarget, "/status", "status-while-unknown-sibling-runs");
  await waitAck(current.connection, siblingStatusId, "status while canceled sibling outcome is unknown");
  const siblingStatusReply = await waitStatusOutput(
    siblingTarget,
    siblingStatusBefore,
    siblingStatusReceiptStart,
    siblingStatusBinding,
    "status remains responsive while the other merge outcome is unknown",
  );
  assert.ok(isAlive(siblingGate.sleeperPid), "control query must not interrupt the independently running merge");

  await releaseGate(siblingGate);
  await waitPidsGone(siblingGate);
  await waitReply(siblingTarget, mergeBefore, "sibling merge completion receipt", (text) => text.includes("子区合并成功"));
  const siblingOutcome = hostMerge(siblingMergeId);
  assert.ok(
    siblingOutcome === null || siblingOutcome.outcome_kind === "succeeded",
    "a separate admitted merge can settle successfully while the canceled sibling remains unknown",
  );
  assert.equal(runnerCount(siblingBranch, "START"), 1);
  assert.equal(runnerCount(siblingBranch, "MERGED"), 1);
  assert.equal(await mainCommitCount(), firstCount + 2, "only the surviving sibling merge adds target commits");
  assert.notEqual(await mainHead(), firstHead);
  const unresolvedAfterSibling = hostMerge(firstMergeId);
  assert.equal(unresolvedAfterSibling?.phase, "unknown", "the sibling success must not rewrite the canceled merge outcome");
  console.log(`CASE cancel-spawned-merge-with-concurrent-sibling ${JSON.stringify({
    heldGroups: {
      canceled: { runnerPid: firstGate.runnerPid, hookPid: firstGate.hookPid, descendantPid: firstGate.sleeperPid, pgid: firstGate.pgid },
      sibling: { runnerPid: siblingGate.runnerPid, hookPid: siblingGate.hookPid, descendantPid: siblingGate.sleeperPid, pgid: siblingGate.pgid },
    },
    unknownLease: { phase: unresolvedAfterSibling?.phase, sourceId: unresolvedAfterSibling?.source_id, resources: JSON.parse(unresolvedAfterSibling!.resource_cwds!) },
    ackCounts: {
      merge: ackCount(current.connection, firstMergeId),
      sibling: ackCount(current.connection, siblingMergeId),
      status: ackCount(current.connection, statusId),
      query: ackCount(current.connection, queryId),
      cancel: ackCount(current.connection, cancelId),
      siblingStatus: ackCount(current.connection, siblingStatusId),
    },
    statusReply,
    queryReply,
    cancelReply,
    siblingStatusReply,
    canceledProcessGroupGone: true,
    siblingSurvivedCancellation: true,
    git: {
      headBefore: firstHead,
      headAfter: await mainHead(),
      commitsBefore: firstCount,
      commitsAfter: await mainCommitCount(),
      canceledMergeEffects: runnerCount(firstBranch, "MERGED"),
      siblingMergeEffects: runnerCount(siblingBranch, "MERGED"),
    },
  })}`);
}


async function waitingMergeRecoveryFlow(
  mode: "graceful" | "sigkill",
  target: ChatTarget,
  orderedChat: ChatTarget,
  sourceCwd: string,
): Promise<void> {
  assert.deepEqual(target, orderedChat, "recovery scenario queues merge behind prior work in the exact same chat");
  const current = active!;
  const modelGateLabel = mode === "graceful" ? "graceful-predecessor" : "sigkill-predecessor";
  const branch = mode === "graceful" ? "ingress-graceful-wait" : "ingress-sigkill-wait";
  holdModel(modelGateLabel);
  const taskId = send(current.connection, orderedChat, `INGRESS_HOLD:${modelGateLabel}`, `${mode}-same-chat-predecessor`);
  await waitAck(current.connection, taskId, `${mode} held same-chat predecessor task`);
  await waitModel(modelGateLabel);
  await waitTaskStarted(taskId, `${mode} same-chat predecessor`);
  assert.equal(binding(orderedChat)?.cwd, await realpath(sourceCwd), `${mode} predecessor must use the exact thread binding`);

  const headBefore = await mainHead();
  const commitsBefore = await mainCommitCount();
  const mergeId = send(current.connection, target, "/thread merge", `${mode}-same-chat-waiting-merge`);
  await waitAck(current.connection, mergeId, `${mode} same-chat queued merge`);
  const waiting = await assertWaitingIngress(target, mergeId, `${mode} same-chat merge`);
  assert.equal(hostMergeCount(mergeId), 0, `${mode} merge must not install its host process before its chat/session turn`);
  assert.equal(runnerCount(branch, "START"), 0, `${mode} merge must respect exact-chat ordering, not resource locking`);
  assert.equal(taskRow(taskId)?.state, "started", `${mode} predecessor remains active when the merge is durably queued`);

  const statusBefore = fixture!.sentMessages.length;
  const statusBinding = binding(target);
  assert.ok(statusBinding, `${mode} status output must have a bound session`);
  const statusReceiptStart = proxiedSendReceipts.length;
  const statusId = send(current.connection, target, "/status", `${mode}-status-beside-queued-merge`);
  await waitAck(current.connection, statusId, `${mode} status beside queued merge`);
  const statusReply = await waitStatusOutput(
    target,
    statusBefore,
    statusReceiptStart,
    statusBinding,
    `${mode} status beside queued merge`,
  );
  assert.equal(runnerCount(branch, "START"), 0, `${mode} control handling must not bypass the queued merge's session order`);
  assert.equal(await mainHead(), headBefore, `${mode} queued merge cannot mutate the target before its ordered turn`);

  const stopCode = await stopActive(mode === "graceful" ? "SIGTERM" : "SIGKILL");
  if (mode === "sigkill") assert.notEqual(stopCode, 0, "SIGKILL must not look like graceful service completion");
  releaseModel(modelGateLabel);
  const restarted = await launch();
  await waitTaskCompleted(taskId, `${mode} recovered predecessor`);
  const gate = await waitRunnerGate(branch);
  await releaseGate(gate);
  await waitPidsGone(gate);
  await waitReply(target, 0, `${mode} recovered merge receipt`, (text) => text.includes("子区合并成功"));
  assert.equal(runnerCount(branch, "START"), 1, `${mode} recovered queued merge must start exactly once`);
  assert.equal(runnerCount(branch, "MERGED"), 1, `${mode} recovery must create one Git effect only`);
  assert.equal(await mainCommitCount(), commitsBefore + 2, `${mode} recovery must publish one source commit and one merge commit`);
  assert.notEqual(await mainHead(), headBefore, `${mode} recovery must complete the ordered merge`);
  assert.equal(ackCount(current.connection, mergeId), 1, `${mode} merge ACK must have been emitted exactly once before shutdown`);
  assert.equal(taskRow(taskId)?.state, "completed", `${mode} accepted predecessor resumes before the queued merge`);
  const completionLease = hostMerge(mergeId);
  assert.ok(completionLease === null || completionLease.outcome_kind === "succeeded", `${mode} merge must persist success before settling its lease`);
  console.log(`CASE ${mode}-same-chat-merge-ingress-recovery ${JSON.stringify({
    waitingIngress: { state: waiting.state, lane: waiting.lane, ackReady: waiting.ack_ready, checkpoint: Boolean(waiting.operation_checkpoint_json), hostMergeLedgerBeforeRestart: 0 },
    predecessor: { messageId: taskId, stateAfterRestart: taskRow(taskId)?.state, modelCalls: modelCallCount(modelGateLabel) },
    statusReply,
    shutdown: mode === "graceful" ? "SIGTERM" : "SIGKILL",
    stopExitCode: stopCode,
    recoveredRunnerPid: gate.runnerPid,
    ackCount: ackCount(current.connection, mergeId),
    git: { headBefore, headAfter: await mainHead(), commitsBefore, commitsAfter: await mainCommitCount(), runnerStarts: runnerCount(branch, "START"), mergeEffects: runnerCount(branch, "MERGED") },
    restartedPid: restarted.child.pid,
    sourceCwd,
  })}`);
}

async function mediaRuntimeEvidence(taskId: string): Promise<Record<string, unknown>> {
  const botUid = fixture!.botUid;
  const runtimeRoot = agentRuntimeDomainPaths(stateDir, botUid, "legacy").runtimeRoot;
  const manifestPaths = [join(runtimeRoot, "runtime.json")];
  const domainsDir = join(runtimeRoot, "domains");
  let discoveryError: string | null = null;
  if (existsSync(domainsDir)) {
    try {
      for (const entry of await readdir(domainsDir, { withFileTypes: true })) {
        if (entry.isDirectory()) manifestPaths.push(join(domainsDir, entry.name, "runtime.json"));
      }
    } catch (error) {
      discoveryError = boundedDiagnosticText(error instanceof Error ? error.message : String(error));
    }
  }
  const runtimes: Array<Record<string, unknown>> = [];
  for (const manifestPath of [...new Set(manifestPaths)].slice(0, 16)) {
    let manifest;
    try {
      manifest = await inspectAgentRuntimeManifest(manifestPath);
    } catch (error) {
      runtimes.push({
        manifestPath,
        inspectError: boundedDiagnosticText(error instanceof Error ? error.message : String(error)),
      });
      continue;
    }
    if (manifest === undefined) continue;
    const domain = agentRuntimeDomainPaths(stateDir, botUid, manifest.runtimeBuildIdentity ?? "legacy");
    let snapshots: Awaited<ReturnType<typeof readAgentRuntimeWorkerSnapshots>> = [];
    let ledgerError: string | null = null;
    try {
      snapshots = await readAgentRuntimeWorkerSnapshots(domain.ledgerPath, botUid);
    } catch (error) {
      ledgerError = boundedDiagnosticText(error instanceof Error ? error.message : String(error));
    }
    runtimes.push({
      manifest: {
        runtimeId: manifest.runtimeId,
        pid: manifest.pid,
        running: manifest.running,
        processIdentity: manifest.processIdentity,
        protocolVersion: manifest.protocolVersion,
        runtimeBuildIdentity: manifest.runtimeBuildIdentity ?? null,
      },
      workerLedgerPath: domain.ledgerPath,
      workerLedgerError: ledgerError,
      workers: snapshots.filter(snapshot => snapshot.taskId === taskId).slice(0, 4).map(snapshot => ({
        taskId: snapshot.taskId,
        runId: snapshot.runId,
        runtimeId: snapshot.runtimeId,
        sessionId: snapshot.sessionId,
        sessionFile: snapshot.sessionFile,
        stage: snapshot.stage,
        activeDispatchId: snapshot.activeDispatchId,
        dispatches: snapshot.dispatches.slice(-4).map(dispatch => ({
          dispatchId: dispatch.dispatchId,
          kind: dispatch.kind,
          state: dispatch.state,
          nextSeq: dispatch.nextSeq,
          resultPresent: dispatch.result !== undefined,
          error: boundedDiagnosticText(dispatch.error ?? null),
        })),
        process: snapshot.process === null ? null : {
          pid: snapshot.process.pid,
          pgid: snapshot.process.pgid,
          identity: snapshot.process.identity,
          cwd: snapshot.process.cwd,
          alive: isAlive(snapshot.process.pid),
        },
      })),
    });
  }
  return { runtimeRoot, discoveryError, runtimes };
}

async function mediaRecoveryDiagnostic(
  target: ChatTarget,
  messageId: string,
  label: string,
  spoolDirectory: string,
  spoolFile: string,
  bindingBeforeCrash: BindingRow,
  current: CliRun,
  restarted: CliRun,
  modelCallsBeforeCrash: number,
  modelCallsAfterKill: number,
  modelCallsAtRestartReady: number,
): Promise<Record<string, unknown>> {
  const job = ingressJob(target, messageId);
  const taskId = dbQuery<{ id: string }>("SELECT id FROM tasks WHERE message_id = ?", messageId)?.id
    ?? job?.consumer_id
    ?? null;
  const task = taskRow(messageId);
  const taskAcceptance = dbQuery<{ prompt_started: number; prompt_accepted: number }>(
    "SELECT prompt_started, prompt_accepted FROM tasks WHERE message_id = ?",
    messageId,
  );
  const currentBinding = binding(target);
  const workerLedger = taskId === null ? [] : dbQueryAll<{
    id: string;
    session_id: string;
    session_file: string | null;
    pid: number;
    pgid: number;
    identity: string;
    cwd: string;
    runtime_id: string | null;
    state: string;
    updated_at: number;
  }>(
    `SELECT id, session_id, session_file, pid, pgid, identity, cwd, runtime_id, state, updated_at
     FROM worker_ledger WHERE id = ?`,
    taskId,
  ).map(row => ({ ...row, processAlive: isAlive(row.pid) }));
  let spoolDirectoryFiles: string[] = [];
  let spoolReadError: string | null = null;
  try {
    spoolDirectoryFiles = await filesUnder(spoolDirectory);
  } catch (error) {
    spoolReadError = boundedDiagnosticText(error instanceof Error ? error.message : String(error));
  }
  let spoolFileBytes: number | null = null;
  if (existsSync(spoolFile)) {
    try {
      spoolFileBytes = (await readFile(spoolFile)).byteLength;
    } catch (error) {
      spoolReadError = boundedDiagnosticText(error instanceof Error ? error.message : String(error));
    }
  }
  return {
    messageId,
    taskId,
    target,
    inbound: inboundProgress(target, messageId),
    ingress: job === null ? null : {
      sourceId: job.source_id,
      sourceKind: job.source_kind,
      ackReady: job.ack_ready,
      state: job.state,
      lane: job.lane,
      operationCheckpoint: boundedDiagnosticText(job.operation_checkpoint_json),
      preparedTextLength: job.prepared_text?.length ?? null,
      spoolPaths: job.spool_paths_json,
      consumerKind: job.consumer_kind,
      consumerId: job.consumer_id,
    },
    task: task === null ? null : {
      sessionId: task.session_id,
      state: task.state,
      resultText: boundedDiagnosticText(task.result_text),
    },
    promptAcceptance: taskAcceptance === null ? null : {
      promptStarted: taskAcceptance.prompt_started,
      promptAccepted: taskAcceptance.prompt_accepted,
    },
    session: {
      beforeCrash: bindingBeforeCrash,
      afterRestart: currentBinding,
      taskSessionId: task?.session_id ?? null,
      beforeCrashSessionFileExists: bindingBeforeCrash.session_file
        ? existsSync(bindingBeforeCrash.session_file)
        : false,
      afterRestartSessionFileExists: currentBinding?.session_file
        ? existsSync(currentBinding.session_file)
        : false,
    },
    spool: {
      directory: spoolDirectory,
      files: spoolDirectoryFiles.slice(0, 8),
      readError: spoolReadError,
      expectedFile: spoolFile,
      expectedFileExists: existsSync(spoolFile),
      expectedFileBytes: spoolFileBytes,
      ingressSpoolPaths: job?.spool_paths_json ?? null,
      mediaRequests,
    },
    process: {
      oldCli: { pid: current.child.pid, exitCode: current.child.exitCode },
      restartedCli: { pid: restarted.child.pid, exitCode: restarted.child.exitCode },
    },
    workerLedger,
    runtime: taskId === null ? null : await mediaRuntimeEvidence(taskId),
    model: {
      label,
      calls: {
        beforeCrash: modelCallsBeforeCrash,
        afterKill: modelCallsAfterKill,
        atRestartReady: modelCallsAtRestartReady,
        atFailure: modelCallCount(label),
      },
      requests: modelRequests.filter(request => request.label === label).slice(-8).map(({ label: callLabel, path, call }) => ({
        label: callLabel,
        path,
        call,
      })),
      error: boundedDiagnosticText(modelError ?? null),
    },
    ackCount: ackCount(current.connection, messageId),
  };
}

async function mediaSpoolRecoveryFlow(mediaTarget: ChatTarget, queryTarget: ChatTarget): Promise<void> {
  const current = active!;
  const label = "media-spool";
  holdModel(label);
  const messageId = nextMessageId();
  const beforeMedia = fixture!.sentMessages.length;
  fixture!.sendInbound(current.connection, {
    fromUid: fixture!.ownerUid,
    channelId: mediaTarget.channelId,
    channelType: mediaTarget.channelType,
    messageId,
    text: `INGRESS_MEDIA:${label}`,
    mention: { uids: [fixture!.botUid] },
    payload: {
      type: 8,
      url: `http://127.0.0.1:${localServer!.port}/media/spool-proof`,
      name: "ingress-spool-proof.bin",
      size: 38,
      caption: `INGRESS_MEDIA:${label}`,
    },
  });
  deliveries.push({ connection: current.connection, messageId, label: "gated-media" });
  await waitUntil("attachment request reached the local HTTP gate", () => mediaRequests >= 1);
  assert.equal(ackCount(current.connection, messageId), 0, "media URL still held by local HTTP gate must not be ACKed");
  const spoolDirectory = join(stateDir, "attachments", `5-${safeSegment(mediaTarget.channelId)}`, messageId);
  assert.deepEqual(await filesUnder(spoolDirectory), [], "unfetched media must not be persisted before the HTTP gate opens");

  const queryBefore = fixture!.sentMessages.length;
  const queryId = send(current.connection, queryTarget, "INGRESS_QUERY:media-download-independent", "query-during-media-download");
  await waitAck(current.connection, queryId, "independent query while media HTTP is held");
  const queryReply = await waitReply(queryTarget, queryBefore, "independent query reply while media is held", (text) => text.includes("INGRESS_REPLY:media-download-independent"));
  assert.equal(ackCount(current.connection, messageId), 0, "unrelated completed work must not make held media ACK early");
  assert.equal(mediaRequests, 1, "one message must issue only one local attachment download");

  mediaGate.resolve();
  await waitAck(current.connection, messageId, "media after local spool persistence");
  const spoolFile = await waitValueAsync<string>("persisted media spool file", async () => {
    const files = await filesUnder(spoolDirectory);
    return files.length === 1 ? files[0]! : undefined;
  });
  const spoolBytes = await readFile(spoolFile);
  assert.equal(spoolBytes.toString("utf8"), "INGRESS_MEDIA_SPOOL_BYTES:000000000000", "ACKed attachment must already be completely written");
  const persisted = await assertWaitingOrHandedOffMedia(mediaTarget, messageId);
  await waitModel(label);
  await waitTaskStarted(messageId, "media spool task before crash");
  const bindingBeforeCrash = binding(mediaTarget);
  assert.ok(bindingBeforeCrash, "media task must have a bound session before the crash");
  assert.ok(bindingBeforeCrash.session_file, "media task session must have an exact session file before the crash");
  assert.equal(taskRow(messageId)?.session_id, bindingBeforeCrash.session_id,
    "media task must use its exact bound session before the crash");
  const modelCallsBeforeCrash = modelCallCount(label);
  assert.equal(modelCallsBeforeCrash, 1, "the original media turn must start one local model call before crashing");

  const stopCode = await stopActive("SIGKILL");
  assert.notEqual(stopCode, 0, "media recovery scenario must kill the original CLI process");
  releaseModel(label);
  mediaGate = deferred();
  const modelCallsAfterKill = modelCallCount(label);
  const restarted = await launch();
  const modelCallsAtRestartReady = modelCallCount(label);
  const bindingAfterRestart = binding(mediaTarget);
  assert.ok(bindingAfterRestart, "media recovery must preserve its bound session after restart");
  assert.equal(bindingAfterRestart.session_id, bindingBeforeCrash.session_id,
    "media recovery must preserve the exact session ID");
  assert.equal(bindingAfterRestart.session_file, bindingBeforeCrash.session_file,
    "media recovery must preserve the exact session file");
  assert.equal(bindingAfterRestart.cwd, bindingBeforeCrash.cwd,
    "media recovery must preserve the exact session working directory");
  try {
    await waitTaskCompleted(messageId, "ACKed media recovery");
  } catch (error) {
    const diagnostic = await mediaRecoveryDiagnostic(
      mediaTarget,
      messageId,
      label,
      spoolDirectory,
      spoolFile,
      bindingBeforeCrash,
      current,
      restarted,
      modelCallsBeforeCrash,
      modelCallsAfterKill,
      modelCallsAtRestartReady,
    );
    throw new Error(
      `${error instanceof Error ? error.message : String(error)}\nMEDIA_RECOVERY_DIAGNOSTIC ${JSON.stringify(diagnostic)}`,
    );
  }
  await waitReply(mediaTarget, beforeMedia, "recovered media task reply", (text) => text.includes("INGRESS_REPLY:media-spool"));
  assert.equal(taskRow(messageId)?.session_id, bindingBeforeCrash.session_id,
    "recovered media task must retain the exact session ID");
  assert.equal(mediaRequests, 1, "recovery after ACK must use the saved local spool and never fetch the original URL again");
  assert.equal(modelCallCount(label), 1, "hot recovery must observe the existing runtime dispatch without replaying the prompt");
  assert.equal(modelError, undefined);
  const after = ingressJob(mediaTarget, messageId);
  assert.equal(Number(after?.ack_ready), 1, "media ingress ACK readiness must remain durable after recovery");
  console.log(`CASE media-ack-and-spool-recovery ${JSON.stringify({
    messageId,
    downloadRequests: mediaRequests,
    ackBeforeHttpRelease: 0,
    ackAfterDiskWrite: ackCount(current.connection, messageId),
    spoolFile,
    spoolBytes: spoolBytes.byteLength,
    ingressAfterDispatch: { state: after?.state, ackReady: after?.ack_ready, consumerKind: after?.consumer_kind },
    initialDurableRecord: { state: persisted.state, ackReady: persisted.ack_ready, preparedText: Boolean(persisted.prepared_text), spoolPaths: persisted.spool_paths_json },
    independentReply: queryReply,
    recoveredTask: taskRow(messageId)?.state,
    session: {
      id: bindingAfterRestart.session_id,
      file: bindingAfterRestart.session_file,
      cwd: bindingAfterRestart.cwd,
    },
    modelCalls: {
      beforeCrash: modelCallsBeforeCrash,
      afterKill: modelCallsAfterKill,
      atRestartReady: modelCallsAtRestartReady,
      afterRecovery: modelCallCount(label),
    },
    restartedPid: restarted.child.pid,
  })}`);

}

async function assertWaitingOrHandedOffMedia(target: ChatTarget, messageId: string): Promise<IngressJobRow> {
  const row = await waitValue("media durable admission record", () => {
    const current = ingressJob(target, messageId);
    return current && Number(current.ack_ready) === 1 ? current : undefined;
  });
  if (row.spool_paths_json !== null) {
    const paths = JSON.parse(row.spool_paths_json) as unknown;
    assert.ok(Array.isArray(paths), "persisted spool_paths_json must be a JSON array");
    for (const path of paths) assert.ok(typeof path === "string" && existsSync(path), "every persisted spool path must exist before ACK");
  }
  return row;
}

async function unknownMergeOutcomeFlow(holder: ChatTarget, candidate: ChatTarget, holderCwd: string): Promise<void> {
  await stopActive("SIGTERM");
  await createUnknownLease(holder, holderCwd);
  const current = await launch();
  const headBefore = await mainHead();
  const commitsBefore = await mainCommitCount();
  const effectsBefore = runnerEvents().filter((event) => event.kind === "MERGED").length;
  assert.equal(runnerCount("ingress-unknown-holder", "START"), 0, "startup must not replay the injected unknown merge");

  const mergeBefore = fixture!.sentMessages.length;
  const mergeId = send(current.connection, candidate, "/thread merge", "merge-beside-unknown-prior-outcome");
  await waitAck(current.connection, mergeId, "merge beside unknown prior outcome");
  const gate = await waitRunnerGate("ingress-unknown-candidate");
  const candidateLease = await waitValue("candidate merge process despite unknown sibling outcome", () => {
    const row = hostMerge(mergeId);
    return row?.phase === "running" && row.pid && row.pgid ? row : undefined;
  });
  assert.equal(candidateLease.pid, gate.runnerPid);
  assert.equal(candidateLease.pgid, gate.pgid);
  assert.equal(runnerCount("ingress-unknown-candidate", "START"), 1, "unknown merge outcome is not a workspace resource lock");
  assert.equal(runnerCount("ingress-unknown-holder", "START"), 0, "unknown original merge is never automatically replayed");
  assert.equal(await mainHead(), headBefore, "the admitted candidate remains before Git mutation while its gate is held");
  assert.equal(runnerEvents().filter((event) => event.kind === "MERGED").length, effectsBefore);
  const unknownRow = dbQuery<HostMergeRow>(
    "SELECT id, source_id, phase, pid, pgid, outcome_kind, resource_cwds FROM host_merge_leases WHERE id = ?",
    "ingress-benchmark-injected-unknown",
  );
  assert.equal(unknownRow?.phase, "unknown", "dispatching a new merge must not rewrite the unresolved old outcome");

  const statusBefore = fixture!.sentMessages.length;
  const statusBinding = binding(candidate);
  assert.ok(statusBinding, "candidate status output must have a bound session");
  const statusReceiptStart = proxiedSendReceipts.length;
  const statusId = send(current.connection, candidate, "/status", "status-during-unknown-merge-sibling");
  await waitAck(current.connection, statusId, "status beside running merge and unknown outcome");
  const statusReply = await waitStatusOutput(
    candidate,
    statusBefore,
    statusReceiptStart,
    statusBinding,
    "status beside running merge and unknown outcome",
  );
  assert.ok(isAlive(gate.sleeperPid), "same-chat control remains responsive while the candidate merge is held");

  await releaseGate(gate);
  await waitPidsGone(gate);
  await waitReply(candidate, mergeBefore, "candidate merge receipt beside unknown outcome", (text) => text.includes("子区合并成功"));
  const candidateOutcome = hostMerge(mergeId);
  assert.ok(
    candidateOutcome === null || candidateOutcome.outcome_kind === "succeeded",
    "the independent candidate's actual outcome is persisted normally",
  );
  assert.equal(runnerCount("ingress-unknown-candidate", "START"), 1);
  assert.equal(runnerCount("ingress-unknown-candidate", "MERGED"), 1);
  assert.equal(runnerCount("ingress-unknown-holder", "START"), 0, "the unresolved original operation remains unreplayed");
  const unresolvedAfterCandidate = dbQuery<HostMergeRow>(
    "SELECT id, source_id, phase, pid, pgid, outcome_kind, resource_cwds FROM host_merge_leases WHERE id = ?",
    "ingress-benchmark-injected-unknown",
  );
  assert.equal(unresolvedAfterCandidate?.phase, "unknown", "a separate successful merge must not settle the old unknown outcome");
  assert.notEqual(await mainHead(), headBefore);
  assert.equal(await mainCommitCount(), commitsBefore + 2, "the independent candidate adds one source and one merge commit");
  assert.equal(
    runnerEvents().filter((event) => event.kind === "MERGED").length,
    effectsBefore + 1,
  );
  console.log(`CASE merge-runs-beside-unknown-outcome ${JSON.stringify({
    unresolved: { phase: unresolvedAfterCandidate?.phase, sourceId: unresolvedAfterCandidate?.source_id, resources: JSON.parse(unresolvedAfterCandidate!.resource_cwds!) },
    candidate: { messageId: mergeId, phase: candidateLease.phase, outcome: candidateOutcome?.outcome_kind, runnerPid: gate.runnerPid, pgid: gate.pgid },
    ackCounts: { merge: ackCount(current.connection, mergeId), status: ackCount(current.connection, statusId) },
    statusReply,
    unknownOriginalStarts: runnerCount("ingress-unknown-holder", "START"),
    candidateGitEffects: runnerCount("ingress-unknown-candidate", "MERGED"),
    process: current.child.pid,
  })}`);
  await stopActive("SIGTERM");
}

async function unknownNewRecoveryFlow(
  target: ChatTarget,
  cwd: string,
  stopAfterLiveWorkerRefusal = false,
): Promise<void> {
  const initial = active ?? await launch();
  await bindSession(initial.connection, target, cwd, "unknown-new-recovery-initial");
  const originalBinding = binding(target)!;
  const queuedMarker = "unknown-new-queued";
  const originalNewText = `/new ${cwd}`;

  assert.ok(!existsSync(`${ompStartGate}.armed`), "controlled OMP gate must be unarmed before the recovery case");
  await writeFile(`${ompStartGate}.armed`, "hold\n");
  const oldNewId = send(initial.connection, target, originalNewText, "unknown-new-original");
  await waitAck(initial.connection, oldNewId, "unknown /new before SIGKILL");
  await waitUntil("old /new candidate reached the controlled OMP startup gate", () =>
    existsSync(`${ompStartGate}.started`) && existsSync(`${ompStartGate}.pid`));
  const oldWorkerPid = Number(readFileSync(`${ompStartGate}.pid`, "utf8").trim());
  assert.ok(Number.isSafeInteger(oldWorkerPid) && oldWorkerPid > 0 && isAlive(oldWorkerPid),
    "the interrupted /new must own a live candidate worker process");
  const oldWorkerLedger = await waitValue("exact old /new candidate worker ledger", () =>
    dbQuery<{ id: string; session_id: string; state: string }>(
      "SELECT id, session_id, state FROM worker_ledger WHERE pid = ?",
      oldWorkerPid,
    ));
  assert.equal(oldWorkerLedger.state, "running", "the interrupted candidate must be a managed live worker");
  assert.notEqual(oldWorkerLedger.session_id, originalBinding.session_id,
    "the interrupted /new candidate must already own a distinct session identity");
  const oldNewJob = await waitValue("old /new dispatch intent", () => {
    const row = ingressJob(target, oldNewId);
    return row?.state === "dispatch-intent" ? row : undefined;
  });
  assert.equal(Number(oldNewJob.ack_ready), 1, "the dispatched /new must already be durably ACK-ready");

  const writer = new Database(stateDbPath);
  try {
    const changed = writer.query(`
      UPDATE ingress_jobs
      SET state = 'unknown', updated_at = ?
      WHERE bot_uid = ? AND source_kind = 'recv' AND source_id = ? AND state = 'dispatch-intent'
    `).run(Date.now(), fixture!.botUid, recvIngressSourceId(target.channelType, target.channelId, oldNewId));
    assert.equal(changed.changes, 1, "fault injection must retain the real live worker while marking its transition unknown");
  } finally {
    writer.close();
  }
  assert.equal(ingressJob(target, oldNewId)?.state, "unknown");
  assert.equal(dbQuery<{ state: string }>("SELECT state FROM worker_ledger WHERE pid = ?", oldWorkerPid)?.state, "running");

  // The first worker has already consumed the gate. Re-arm it to detect any forbidden recovery worker.
  await rm(`${ompStartGate}.started`, { force: true });
  await rm(`${ompStartGate}.pid`, { force: true });
  await writeFile(`${ompStartGate}.armed`, "hold\n");
  const blockedRecoveryStart = fixture!.sentMessages.length;
  const blockedRecoveryId = send(initial.connection, target, originalNewText, "unknown-new-live-worker-refusal");
  await waitAck(initial.connection, blockedRecoveryId, "new /new while the unknown transition worker is live");
  const blockedRecoveryReply = await waitReply(
    target,
    blockedRecoveryStart,
    "refusal while unknown /new worker is live",
    text => /无法确认|未确认|仍在运行/u.test(text) && /等待|\/stop|\/cancel/u.test(text),
  );
  assert.ok(isAlive(oldWorkerPid), "the original candidate worker remains live during recovery refusal");
  assert.equal(dbQuery<{ state: string }>("SELECT state FROM worker_ledger WHERE pid = ?", oldWorkerPid)?.state, "running");
  assert.deepEqual(binding(target), originalBinding, "a live unknown worker must not change the old binding");
  assert.ok(existsSync(`${ompStartGate}.armed`), "blocked recovery must not spawn a second candidate worker");
  assert.ok(!existsSync(`${ompStartGate}.started`), "blocked recovery must not consume the re-armed worker gate");

  console.log(`CASE unknown-new-live-worker-refusal ${JSON.stringify({
    oldNewMessageId: oldNewId,
    blockedRecoveryMessageId: blockedRecoveryId,
    oldWorkerPid,
    oldWorkerStillLive: isAlive(oldWorkerPid),
    workerLedger: dbQuery<{ state: string }>("SELECT state FROM worker_ledger WHERE pid = ?", oldWorkerPid),
    oldTransitionState: ingressJob(target, oldNewId)?.state,
    bindingUnchanged: binding(target)?.session_id === originalBinding.session_id,
    secondCandidateSpawned: existsSync(`${ompStartGate}.started`),
    blockedRecoveryReply,
  })}`);
  await rm(`${ompStartGate}.armed`, { force: true });
  if (stopAfterLiveWorkerRefusal) {
    const stopCode = await stopActive("SIGKILL");
    assert.notEqual(stopCode, 0);
    await waitUntil("the live /new worker exits under its parent-death watchdog", () => !isAlive(oldWorkerPid), 15_000);
    return;
  }

  const queuedId = send(initial.connection, target, `INGRESS_HOLD:${queuedMarker}`, "message-behind-unknown-new");
  await waitAck(initial.connection, queuedId, "message behind the held /new");
  assert.equal(taskRow(queuedId), null, "the message behind the unresolved /new must not be handed to a task");
  assert.equal(modelCallCount(queuedMarker), 0, "the old message must not reach the local model before restart");

  const firstStop = await stopActive("SIGKILL");
  assert.notEqual(firstStop, 0, "SIGKILL must not be reported as a graceful CLI exit");
  await waitUntil("old /new candidate worker exited under the parent-death watchdog", () => !isAlive(oldWorkerPid), 15_000);
  const restarted = await launch();
  const unknownJob = await waitValue("old /new remains unknown after restart", () => {
    const row = ingressJob(target, oldNewId);
    return row?.state === "unknown" ? row : undefined;
  });
  assert.equal(Number(unknownJob.ack_ready), 1);
  assert.deepEqual(binding(target), originalBinding, "recovery must not publish the interrupted candidate as the binding");
  assert.equal(taskRow(queuedId), null, "startup must not replay the old message as a task");
  assert.equal(modelCallCount(queuedMarker), 0, "startup must not send the old message to the local model");

  replay(restarted.connection, target, originalNewText, oldNewId);
  await waitReplayAck(restarted.connection, oldNewId, "duplicate unknown /new");
  replay(restarted.connection, target, originalNewText, blockedRecoveryId);
  await waitReplayAck(restarted.connection, blockedRecoveryId, "duplicate refused /new");
  replay(restarted.connection, target, `INGRESS_HOLD:${queuedMarker}`, queuedId);
  await waitReplayAck(restarted.connection, queuedId, "duplicate blocked message");
  await Bun.sleep(3_000);
  assert.equal(ingressJob(target, oldNewId)?.state, "unknown", "redelivery must not make the old /new executable again");
  assert.deepEqual(binding(target), originalBinding, "redelivery must not change the old binding");
  assert.equal(taskRow(queuedId), null, "redelivery must not create a task for the old message");
  assert.equal(modelCallCount(queuedMarker), 0, "redelivery must not send the old message to the model");

  const recoveryStart = fixture!.sentMessages.length;
  const recoveryId = send(restarted.connection, target, `/new ${cwd}`, "unknown-new-explicit-recovery");
  await waitAck(restarted.connection, recoveryId, "new /new recovery command");
  const recoveryReceipt = await waitReply(target, recoveryStart, "successful explicit /new recovery", (text) =>
    text.startsWith("已创建会话 "));
  const recoveredBinding = await waitValue("new binding published by explicit /new recovery", () => {
    const row = binding(target);
    return row && row.session_id !== originalBinding.session_id && row.session_file ? row : undefined;
  });
  assert.notEqual(recoveredBinding.session_id, oldWorkerLedger.session_id,
    "explicit recovery must not reuse the unknown candidate's session identity");
  assert.equal(recoveredBinding.cwd, await realpath(cwd));
  const recoveredSessionFile = recoveredBinding.session_file;
  assert.ok(recoveredSessionFile, "recovery binding must include a session file");
  assert.notEqual(recoveredSessionFile, originalBinding.session_file,
    "recovery must create a session distinct from the pre-interruption session");
  assert.ok(await Bun.file(recoveredSessionFile).exists(), "recovery binding must reference a real session file");
  assert.ok(recoveryReceipt.includes(recoveredBinding.session_id), "the success receipt must identify the committed new session");

  let queuedNotice = sentText(target).find((text) => text.includes(queuedId));
  if (!queuedNotice) {
    queuedNotice = await waitReply(target, 0, "not-executed notice for the old queued message", (text) => text.includes(queuedId));
  }
  assert.match(queuedNotice, /未执行|不会自动执行|尚未执行/u,
    "the notice must clearly say that the old queued message was not executed");
  assert.match(queuedNotice, /重新发送|忽略/u, "the notice must leave resending or ignoring to the user");
  const queuedNoticeCount = () => sentText(target).filter((text) => text.includes(queuedId)).length;
  assert.equal(queuedNoticeCount(), 1, "one old message must produce exactly one disposition notice");
  assert.equal(taskRow(queuedId), null, "the disposition notice must not be backed by an auto-executed task");
  assert.equal(modelCallCount(queuedMarker), 0, "the old message must never reach the local model");
  assert.equal(ingressJob(target, oldNewId)?.state, "unknown", "successful recovery must preserve the old /new outcome as unknown");

  const newMarker = "unknown-new-recovered-message";
  const newMessageId = send(restarted.connection, target, `INGRESS_HOLD:${newMarker}`, "message-after-new-recovery");
  await waitAck(restarted.connection, newMessageId, "message after new /new recovery");
  await waitTaskCompleted(newMessageId, "message after recovered /new");
  const newMessageReply = await waitReply(target, recoveryStart, "new-session task reply", (text) =>
    text.includes(`INGRESS_REPLY:${newMarker}`));
  const completedTask = taskRow(newMessageId);
  assert.equal(completedTask?.state, "completed");
  assert.equal(completedTask?.session_id, recoveredBinding.session_id,
    "the post-recovery message must execute in the newly committed session");
  assert.equal(modelCallCount(newMarker), 1, "the post-recovery message must reach the finite local model exactly once");
  assert.ok(modelRequests.find((request) => request.label === newMarker)?.body.includes(newMarker),
    "the finite local model request must contain the new message");
  assert.ok((await readFile(recoveredSessionFile, "utf8")).includes(newMarker),
    "the new message must be persisted in the recovered session history");
  assert.equal(modelCallCount(queuedMarker), 0, "the old queued message must remain unexecuted after recovery");
  assert.equal(taskRow(queuedId), null);

  const secondStop = await stopActive("SIGKILL");
  assert.notEqual(secondStop, 0);
  const afterSecondRestart = await launch();
  assert.deepEqual(binding(target), recoveredBinding, "a second restart must preserve the recovered binding");
  for (const [messageId, text, label] of [
    [oldNewId, originalNewText, "unknown /new after second restart"],
    [blockedRecoveryId, originalNewText, "refused /new after second restart"],
    [queuedId, `INGRESS_HOLD:${queuedMarker}`, "old queued message after second restart"],
    [newMessageId, `INGRESS_HOLD:${newMarker}`, "completed new message after second restart"],
  ] as const) {
    replay(afterSecondRestart.connection, target, text, messageId);
    await waitReplayAck(afterSecondRestart.connection, messageId, label);
  }
  await Bun.sleep(3_000);
  assert.deepEqual(binding(target), recoveredBinding, "duplicate delivery after restart must not change the recovered binding");
  assert.equal(ingressJob(target, oldNewId)?.state, "unknown");
  assert.equal(taskRow(queuedId), null, "old queued input must remain unexecuted after repeated delivery and restart");
  assert.equal(taskRow(newMessageId)?.state, "completed");
  assert.equal(taskRow(newMessageId)?.session_id, recoveredBinding.session_id);
  assert.equal(modelCallCount(queuedMarker), 0);
  assert.equal(modelCallCount(newMarker), 1, "repeated delivery and restart must not execute the completed message twice");
  assert.equal(queuedNoticeCount(), 1, "repeated delivery and restart must not duplicate the disposition notice");
  console.log(`CASE unknown-new-explicit-recovery ${JSON.stringify({
    oldNewMessageId: oldNewId,
    blockedRecoveryMessageId: blockedRecoveryId,
    blockedRecoveryReply,
    queuedMessageId: queuedId,
    oldWorkerPid,
    oldCandidateSessionId: oldWorkerLedger.session_id,
    workerLedgerAfterRecovery: dbQuery<{ state: string }>("SELECT state FROM worker_ledger WHERE pid = ?", oldWorkerPid)?.state,
    oldWorkerExited: !isAlive(oldWorkerPid),
    oldNewState: ingressJob(target, oldNewId)?.state,
    explicitRecoveryMessageId: recoveryId,
    originalSessionId: originalBinding.session_id,
    recoveredSessionId: recoveredBinding.session_id,
    recoveredTask: { messageId: newMessageId, state: taskRow(newMessageId)?.state, sessionId: taskRow(newMessageId)?.session_id },
    oldQueuedTask: taskRow(queuedId),
    localModelCalls: { oldQueued: modelCallCount(queuedMarker), recoveredMessage: modelCallCount(newMarker) },
    noticesForOldMessage: queuedNoticeCount(),
    ackCounts: {
      oldNewAfterRestart: ackCount(restarted.connection, oldNewId),
      refusedNewAfterRestart: ackCount(restarted.connection, blockedRecoveryId),
      queuedAfterRestart: ackCount(restarted.connection, queuedId),
      oldNewAfterSecondRestart: ackCount(afterSecondRestart.connection, oldNewId),
      refusedNewAfterSecondRestart: ackCount(afterSecondRestart.connection, blockedRecoveryId),
      queuedAfterSecondRestart: ackCount(afterSecondRestart.connection, queuedId),
      completedAfterSecondRestart: ackCount(afterSecondRestart.connection, newMessageId),
    },
    recoveryReceipt,
    newMessageReply,
    cliRestarts: 2,
  })}`);
  await stopActive("SIGTERM");
}

async function cardSendHeldFlow(
  current: CliRun,
  sourceTarget: ChatTarget,
  heldTarget: ChatTarget,
  independentTarget: ChatTarget,
): Promise<void> {
  const sourceSendStart = fixture!.sentMessages.length;
  const sourceReceiptStart = proxiedSendReceipts.length;
  const sourceQueryId = send(current.connection, sourceTarget, "/switch", "card-source-query");
  await waitAck(current.connection, sourceQueryId, "source /switch card query");
  const sourceCard = await waitValue("interactive /switch card request", () =>
    fixture!.sentMessages.slice(sourceSendStart).find(message => {
      const payload = message.body.payload as Record<string, unknown> | undefined;
      return targetMessage(message, sourceTarget) && payload?.profile === "octo/v2";
    }),
  );
  const sourceCardReceiptId = await waitValue("interactive /switch card HTTP receipt", () =>
    proxiedSendReceipts.slice(sourceReceiptStart).find(receipt =>
      receipt.channelId === sourceTarget.channelId
      && receipt.channelType === sourceTarget.channelType
      && receipt.profile === "octo/v2",
    )?.messageId,
  );
  const sourcePayload = sourceCard.body.payload as Record<string, unknown>;
  const sourceEnvelope = sourcePayload.card as {
    actions?: Array<{ id?: unknown }>;
    body?: Array<{ type?: unknown; choices?: unknown }>;
  };
  const sourceActionId = sourceEnvelope.actions?.[0]?.id;
  const sourceInput = sourceEnvelope.body?.find(node => node.type === "Input.ChoiceSet");
  const sourceChoices = sourceInput?.choices as Array<{ value?: unknown }> | undefined;
  const sourceChoice = sourceChoices?.find(choice => typeof choice.value === "string")?.value;
  assert.ok(typeof sourceActionId === "string" && typeof sourceChoice === "string");

  const cardGate = holdApiGate("card-send-held", (path, body) => {
    const payload = body.payload as Record<string, unknown> | undefined;
    return path === "/v1/bot/sendMessage"
      && body.channel_id === heldTarget.channelId
      && Number(body.channel_type) === heldTarget.channelType
      && payload?.profile === "octo/v2";
  });
  const heldSendStart = fixture!.sentMessages.length;
  const heldReceiptStart = proxiedSendReceipts.length;
  const heldQueryId = send(current.connection, heldTarget, "/switch", "card-send-held");
  await waitAck(current.connection, heldQueryId, "held /switch card query must ACK independently");
  await waitUntil("held interactive card send HTTP request", () => cardGate.claimed);
  const heldCard = await waitValue("held interactive card request reached encrypted fixture", () =>
    fixture!.sentMessages.slice(heldSendStart).find(message => {
      const payload = message.body.payload as Record<string, unknown> | undefined;
      return targetMessage(message, heldTarget) && payload?.profile === "octo/v2";
    }),
  );
  assert.equal(cardGate.responseReleased, false, "the card HTTP response must remain held after the fixture receives it");

  const statusBefore = fixture!.sentMessages.length;
  const statusBinding = binding(heldTarget);
  assert.ok(statusBinding, "status card must be tied to the held chat's bound session");
  const statusReceiptStart = proxiedSendReceipts.length;
  const statusId = send(current.connection, heldTarget, "/status", "query-during-card-send");
  await waitAck(current.connection, statusId, "same-chat status while card send is held");

  const independentBefore = fixture!.sentMessages.length;
  const independentId = send(
    current.connection,
    independentTarget,
    "INGRESS_REPLY:card-send-independent",
    "ordinary-input-during-card-send",
  );
  await waitAck(current.connection, independentId, "independent task while card send is held");
  await waitTaskCompleted(independentId, "independent task while card send is held");

  const sourceEditsBefore = fixture!.messageEdits.length;
  queueBotEvent({
    event_id: 65_001,
    event_type: "card_action",
    event_data: {
      message_id: sourceCardReceiptId,
      channel_id: sourceTarget.channelId,
      channel_type: sourceTarget.channelType,
      action_id: sourceActionId,
      operator_uid: fixture!.ownerUid,
      inputs: { config_value: sourceChoice },
    },
  });
  await waitUntil(
    "card action event ACK while another card send HTTP is held",
    () => fixture!.botEventAcks.filter(({ path }) => path === "/v1/bot/events/65001/ack").length === 1,
  );
  assert.equal(cardGate.responseReleased, false, "the unrelated card action must be acknowledged before releasing the held card send");

  releaseApiGate(cardGate);
  await waitUntil("released card send HTTP response", () => cardGate.responseReleased);
  const heldSendDiagnostic = (target: ChatTarget, messageId: string, visibleSince: number): Record<string, unknown> => {
    const inbound = dbQuery<InboundProgressRow>(
      "SELECT supported, kind, command_state, task_id, accepted_at FROM inbound WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND message_id = ?",
      fixture!.botUid,
      target.channelType,
      target.channelId,
      messageId,
    );
    const job = ingressJob(target, messageId);
    const currentTask = taskRow(messageId);
    const acceptedAt = inbound?.accepted_at ?? 0;
    const outbox = dbQueryAll<{
      id: string;
      task_id: string | null;
      kind: string;
      state: string;
      attempts: number;
      last_error: string | null;
      remote_message_id: string | null;
      stream_message_id: string | null;
      desired_version: number;
      acked_version: number;
      created_at: number;
      sent_at: number | null;
    }>(
      `SELECT id, task_id, kind, state, attempts, last_error, remote_message_id, stream_message_id,
              desired_version, acked_version, created_at, sent_at
       FROM outbox
       WHERE bot_uid = ? AND channel_type = ? AND channel_id = ? AND created_at >= ?
       ORDER BY created_at DESC, rowid DESC LIMIT 8`,
      fixture!.botUid,
      target.channelType,
      target.channelId,
      acceptedAt,
    ).map(row => ({ ...row, last_error: boundedDiagnosticText(row.last_error) }));
    const chatBinding = binding(target);
    const targetReceipts = proxiedSendReceipts
      .filter(receipt => receipt.channelId === target.channelId && receipt.channelType === target.channelType)
      .slice(-8);
    return {
      messageId,
      recvAckCount: ackCount(current.connection, messageId),
      inbound,
      ingressJob: job === null ? null : {
        sourceId: job.source_id,
        sourceKind: job.source_kind,
        ackReady: job.ack_ready,
        state: job.state,
        lane: job.lane,
        checkpointPresent: Boolean(job.operation_checkpoint_json),
        consumerKind: job.consumer_kind,
        consumerId: job.consumer_id,
      },
      task: currentTask === null ? null : { sessionId: currentTask.session_id, state: currentTask.state },
      chatBinding: chatBinding === null ? null : {
        sessionId: chatBinding.session_id,
        cwdPinned: chatBinding.cwd_pinned,
        sessionFileExists: chatBinding.session_file !== null,
      },
      outbox,
      visibleReplies: sentText(target, visibleSince).slice(-8).map(text => boundedDiagnosticText(text)),
      visibleCards: visibleCardSummaries(target, visibleSince),
      visibleSendReceipts: targetReceipts,
    };
  };
  const releaseSnapshot = {
    gate: {
      claimed: cardGate.claimed,
      releaseRequested: cardGate.releaseRequested,
      responseReleased: cardGate.responseReleased,
    },
    heldCardObserved: targetMessage(heldCard, heldTarget),
    heldCardReceipts: proxiedSendReceipts.slice(heldReceiptStart).filter(receipt =>
      receipt.channelId === heldTarget.channelId && receipt.channelType === heldTarget.channelType,
    ).slice(-4),
    status: heldSendDiagnostic(heldTarget, statusId, statusBefore),
    independent: heldSendDiagnostic(independentTarget, independentId, independentBefore),
  };
  console.log(`CARD_SEND_HELD_RESPONSE_RELEASED ${JSON.stringify(releaseSnapshot)}`);
  let statusReply: StatusOutputEvidence;
  try {
    statusReply = await waitStatusOutput(
      heldTarget,
      statusBefore,
      statusReceiptStart,
      statusBinding,
      "same-chat /status text or content-verified card after card-send HTTP release",
    );
  } catch (error) {
    const detail = {
      ...releaseSnapshot,
      gate: {
        claimed: cardGate.claimed,
        releaseRequested: cardGate.releaseRequested,
        responseReleased: cardGate.responseReleased,
      },
      statusAtTimeout: heldSendDiagnostic(heldTarget, statusId, statusBefore),
      independentAtTimeout: heldSendDiagnostic(independentTarget, independentId, independentBefore),
    };
    throw new Error(
      `${error instanceof Error ? error.message : String(error)}\nCARD_SEND_HELD_DIAGNOSTIC ${JSON.stringify(detail)}`,
    );
  }
  const independentReply = await waitReply(
    independentTarget,
    independentBefore,
    "independent local-model reply after card-send HTTP release",
    text => text.includes("INGRESS_REPLY:card-send-independent"),
  );
  await waitUntil(
    "card action result edit after held card send release",
    () => fixture!.messageEdits.slice(sourceEditsBefore).some(edit =>
      edit.body.message_id === sourceCardReceiptId
      && typeof edit.body.content_edit === "string"
    ),
  );
  const heldCardReceiptId = await waitValue("held card HTTP receipt after release", () =>
    proxiedSendReceipts.slice(heldReceiptStart).find(receipt =>
      receipt.channelId === heldTarget.channelId
      && receipt.channelType === heldTarget.channelType
      && receipt.profile === "octo/v2",
    )?.messageId,
  );
  const heldPayload = heldCard.body.payload as Record<string, unknown>;
  const heldEnvelope = heldPayload.card as {
    actions?: Array<{ id?: unknown }>;
    body?: Array<{ type?: unknown; choices?: unknown }>;
  };
  const heldActionId = heldEnvelope.actions?.[0]?.id;
  const heldInput = heldEnvelope.body?.find(node => node.type === "Input.ChoiceSet");
  const heldChoices = heldInput?.choices as Array<{ value?: unknown }> | undefined;
  const heldChoice = heldChoices?.find(choice => typeof choice.value === "string")?.value;
  assert.ok(typeof heldActionId === "string" && typeof heldChoice === "string");

  const heldEditsBefore = fixture!.messageEdits.length;
  queueBotEvent({
    event_id: 65_002,
    event_type: "card_action",
    event_data: {
      message_id: heldCardReceiptId,
      channel_id: heldTarget.channelId,
      channel_type: heldTarget.channelType,
      action_id: heldActionId,
      operator_uid: fixture!.ownerUid,
      inputs: { config_value: heldChoice },
    },
  });
  await waitUntil(
    "released card action event ACK",
    () => fixture!.botEventAcks.filter(({ path }) => path === "/v1/bot/events/65002/ack").length === 1,
  );
  await waitUntil(
    "released card action result edit",
    () => fixture!.messageEdits.slice(heldEditsBefore).some(edit =>
      edit.body.message_id === heldCardReceiptId
      && typeof edit.body.content_edit === "string"
    ),
  );
  console.log(`CASE card-send-held ${JSON.stringify({
    heldQueryMessageId: heldQueryId,
    cardHttpResponseReleased: cardGate.claimed && cardGate.responseReleased,
    sameChatStatus: statusReply,
    independentTask: { messageId: independentId, state: taskRow(independentId)?.state, reply: independentReply },
    botEvents: [65_001, 65_002].map(eventId => ({
      eventId,
      ackCount: fixture!.botEventAcks.filter(({ path }) => path === `/v1/bot/events/${eventId}/ack`).length,
    })),
    sourceCardMessageId: sourceCardReceiptId,
    heldCardMessageId: heldCardReceiptId,
  })}`);
}

async function cardRedrawHeldFlow(
  current: CliRun,
  target: ChatTarget,
  independentTarget: ChatTarget,
): Promise<void> {
  const sentBefore = fixture!.sentMessages.length;
  const receiptBefore = proxiedSendReceipts.length;
  const queryId = send(current.connection, target, "/switch", "card-redraw-query");
  await waitAck(current.connection, queryId, "card query before held redraw");
  const cardMessage = await waitValue("interactive card before held redraw", () =>
    fixture!.sentMessages.slice(sentBefore).find(message => {
      const payload = message.body.payload as Record<string, unknown> | undefined;
      return targetMessage(message, target) && payload?.profile === "octo/v2";
    }),
  );
  const cardReceiptId = await waitValue("interactive card HTTP receipt before held redraw", () =>
    proxiedSendReceipts.slice(receiptBefore).find(receipt =>
      receipt.channelId === target.channelId
      && receipt.channelType === target.channelType
      && receipt.profile === "octo/v2",
    )?.messageId,
  );
  const payload = cardMessage.body.payload as Record<string, unknown>;
  const card = payload.card as {
    actions?: Array<{ id?: unknown }>;
    body?: Array<{ type?: unknown; choices?: unknown }>;
  };
  const actionId = card.actions?.[0]?.id;
  const choiceInput = card.body?.find(node => node.type === "Input.ChoiceSet");
  const choices = choiceInput?.choices as Array<{ value?: unknown }> | undefined;
  const choice = choices?.find(option => typeof option.value === "string")?.value;
  assert.ok(typeof actionId === "string" && typeof choice === "string");

  const editsBefore = fixture!.messageEdits.length;
  const editGate = holdApiGate("card-redraw-held", (path, body) =>
    path === "/v1/bot/message/edit"
    && body.channel_id === target.channelId
    && Number(body.channel_type) === target.channelType
    && body.message_id === cardReceiptId
    && typeof body.content_edit === "string"
  );
  queueBotEvent({
    event_id: 65_003,
    event_type: "card_action",
    event_data: {
      message_id: cardReceiptId,
      channel_id: target.channelId,
      channel_type: target.channelType,
      action_id: actionId,
      operator_uid: fixture!.ownerUid,
      inputs: { config_value: choice },
    },
  });
  await waitUntil("card redraw HTTP request", () => editGate.claimed);
  assert.equal(editGate.responseReleased, false, "the card redraw HTTP response must remain held");

  const statusBefore = fixture!.sentMessages.length;
  const statusBinding = binding(target);
  assert.ok(statusBinding, "redraw status output must have a bound session");
  const statusReceiptStart = proxiedSendReceipts.length;
  const statusId = send(current.connection, target, "/status", "control-during-card-redraw");
  await waitAck(current.connection, statusId, "same-chat control while card redraw is held");
  const taskBefore = fixture!.sentMessages.length;
  const taskId = send(
    current.connection,
    independentTarget,
    "INGRESS_REPLY:card-redraw-independent",
    "ordinary-input-during-card-redraw",
  );
  await waitAck(current.connection, taskId, "other-chat input while card redraw is held");
  await waitTaskCompleted(taskId, "other-chat task while card redraw is held");
  assert.equal(editGate.responseReleased, false, "same-chat control and other-chat work must finish while redraw response is held");

  releaseApiGate(editGate);
  await waitUntil("released card redraw HTTP response", () => editGate.responseReleased);
  await waitUntil(
    "card redraw event ACK",
    () => fixture!.botEventAcks.filter(({ path }) => path === "/v1/bot/events/65003/ack").length === 1,
  );
  await waitUntil(
    "card redraw result delivered through edit lifecycle",
    () => fixture!.messageEdits.slice(editsBefore).some(edit =>
      edit.body.message_id === cardReceiptId
      && typeof edit.body.content_edit === "string"
    ),
  );
  const statusReply = await waitStatusOutput(
    target,
    statusBefore,
    statusReceiptStart,
    statusBinding,
    "same-chat status reply after redraw release",
  );
  const taskReply = await waitReply(
    independentTarget,
    taskBefore,
    "independent task reply after redraw release",
    text => text.includes("INGRESS_REPLY:card-redraw-independent"),
  );
  console.log(`CASE card-redraw-held ${JSON.stringify({
    messageId: queryId,
    cardMessageId: cardReceiptId,
    redrawHttpResponseReleased: editGate.claimed && editGate.responseReleased,
    botEventAckCount: fixture!.botEventAcks.filter(({ path }) => path === "/v1/bot/events/65003/ack").length,
    sameChatStatus: statusReply,
    independentTask: { messageId: taskId, state: taskRow(taskId)?.state, reply: taskReply },
  })}`);
}

async function mergeReceiptHttpFlow(
  current: CliRun,
  target: ChatTarget,
  branch: string,
  independentTarget: ChatTarget,
  cancelWithInput: boolean,
): Promise<void> {
  const commitsBefore = await mainCommitCount();
  const headBefore = await mainHead();
  const mergeId = send(current.connection, target, "/thread merge", `${branch}-merge`);
  const receiptGate = holdApiGate(`${branch}-receipt-http`, (path, body) => {
    const payload = body.payload as Record<string, unknown> | undefined;
    return path === "/v1/bot/sendMessage"
      && body.channel_id === target.channelId
      && Number(body.channel_type) === target.channelType
      && payload?.type === 1
      && typeof payload.content === "string"
      && payload.content.startsWith("子区合并成功：");
  });
  const progressEditGate = holdApiGate(`${branch}-terminal-card-edit`, (path, body) =>
    path === "/v1/bot/message/edit"
    && body.channel_id === target.channelId
    && Number(body.channel_type) === target.channelType
    && typeof body.content_edit === "string"
    && body.content_edit.includes("线程合并 · 合并成功"),
  );
  await waitAck(current.connection, mergeId, `${branch} merge command`);
  await waitUntil(`${branch} durable merge outcome`, () => {
    const lease = hostMerge(mergeId);
    return lease?.phase === "exited" && lease.outcome_kind === "succeeded";
  });
  await waitUntil(`${branch} terminal card edit HTTP request`, () => progressEditGate.claimed);
  await waitUntil(`${branch} archive plan persisted`, () =>
    latestThreadMergeEvent(target)?.archive === "scheduled",
  );
  const archiveCountBefore = archiveCalls(target).length;
  assert.equal(archiveCountBefore, 0, `${branch} must not archive while the real terminal card edit is held`);

  let helpId: string | undefined;
  let helpBefore = 0;
  let statusId: string | undefined;
  let statusBefore = 0;
  let statusReceiptStart = 0;
  let statusBinding: BindingRow | null = null;
  let taskId: string | undefined;
  let taskBefore = 0;
  let archiveGenerationBeforeInput: number | null = null;
  let archiveGenerationAfterInput: number | null = null;
  let archiveGenerationAfterStatus: number | null = null;

  releaseApiGate(progressEditGate);
  await waitUntil(`${branch} terminal card edit HTTP response after release`, () => progressEditGate.responseReleased);
  await waitUntil(`${branch} success receipt HTTP request`, () => receiptGate.claimed);
  assert.equal(receiptGate.responseReleased, false, `${branch} real merge receipt HTTP response must remain held`);
  assert.equal(archiveCalls(target).length, archiveCountBefore,
    `${branch} must wait for the success receipt HTTP response after card/body tail drains`);
  if (cancelWithInput) {
    archiveGenerationBeforeInput = threadArchiveGeneration(target);
    helpBefore = fixture!.sentMessages.length;
    helpId = send(current.connection, target, "/help", `${branch}-new-authorized-input`);
    await waitAck(current.connection, helpId, `${branch} new authorized input while receipt HTTP is held`);
    archiveGenerationAfterInput = threadArchiveGeneration(target);
    const cancellationEvidence = archiveCancellationEvidence(
      target,
      helpId,
      mergeId,
      archiveGenerationBeforeInput,
      receiptGate,
    );
    assert.ok(
      archiveGenerationAfterInput > archiveGenerationBeforeInput,
      `${branch} reliable new input must advance the durable archive generation: ${JSON.stringify(cancellationEvidence)}`,
    );
    const helpIngress = ingressJob(target, helpId);
    assert.ok(
      helpIngress !== null && Number(helpIngress.ack_ready) === 1,
      `${branch} new input must be durably ACK-ready: ${JSON.stringify(cancellationEvidence)}`,
    );
    assert.equal(
      inboundProgress(target, helpId)?.kind,
      "command",
      `${branch} archive cancellation input must be an accepted command`,
    );
  } else {
    statusBefore = fixture!.sentMessages.length;
    statusBinding = binding(independentTarget);
    assert.ok(statusBinding, `${branch} independent status output must have a bound session`);
    statusReceiptStart = proxiedSendReceipts.length;
    statusId = send(current.connection, independentTarget, "/status", `${branch}-independent-status`);
    await waitAck(current.connection, statusId, `${branch} independent status while receipt HTTP is held`);
    taskBefore = fixture!.sentMessages.length;
    taskId = send(
      current.connection,
      independentTarget,
      `INGRESS_REPLY:${branch}-independent-task`,
      `${branch}-independent-task`,
    );
    await waitAck(current.connection, taskId, `${branch} independent ordinary task while receipt HTTP is held`);
    await waitTaskCompleted(taskId, `${branch} independent ordinary task while receipt HTTP is held`);
  }
  assert.equal(archiveCalls(target).length, archiveCountBefore,
    `${branch} must not archive while the actual success receipt response is held`);

  releaseApiGate(receiptGate);
  await waitUntil(`${branch} success receipt HTTP response after release`, () => receiptGate.responseReleased);
  if (cancelWithInput) {
    if (helpId === undefined) throw new Error("cancellation scenario did not submit its new input");
    await waitReply(
      target,
      helpBefore,
      `${branch} accepted input result after held receipt release`,
      text => text.includes("/help · 查看帮助"),
    );
    const statusAfterCancelBefore = fixture!.sentMessages.length;
    const statusAfterCancelBinding = binding(target);
    assert.ok(statusAfterCancelBinding, `${branch} status output after cancellation must have a bound session`);
    const statusAfterCancelReceiptStart = proxiedSendReceipts.length;
    const statusAfterCancelId = send(current.connection, target, "/status", `${branch}-after-cancel-status`);
    await waitAck(current.connection, statusAfterCancelId, `${branch} same-chat status after cancellation`);
    await waitStatusOutput(
      target,
      statusAfterCancelBefore,
      statusAfterCancelReceiptStart,
      statusAfterCancelBinding,
      `${branch} same-chat status after cancellation`,
    );
    archiveGenerationAfterStatus = threadArchiveGeneration(target);
    assert.equal(archiveCalls(target).length, archiveCountBefore,
      `${branch} new authorized input must prevent the later archive call`);
  } else {
    if (statusId === undefined || taskId === undefined || statusBinding === null) {
      throw new Error("receipt-held scenario did not exercise independent status and input");
    }
    await waitStatusOutput(
      independentTarget,
      statusBefore,
      statusReceiptStart,
      statusBinding,
      `${branch} independent status reply after receipt release`,
    );
    await waitReply(
      independentTarget,
      taskBefore,
      `${branch} independent task reply after receipt release`,
      text => text.includes(`INGRESS_REPLY:${branch}-independent-task`),
    );
    await waitUntil(`${branch} archive after receipt and card tail drain`, () =>
      archiveCalls(target).length === archiveCountBefore + 1,
    );
    assert.equal(archiveCalls(target).length, archiveCountBefore + 1,
      `${branch} must archive once, only after the actual receipt response and card tail complete`);
  }
  assert.equal(runnerCount(branch, "MERGED"), 1, `${branch} real Git effect must occur exactly once`);
  assert.equal(await mainCommitCount(), commitsBefore + 2, `${branch} contributes one source and one merge commit`);
  assert.notEqual(await mainHead(), headBefore);
  console.log(`CASE ${cancelWithInput
    ? "merge-receipt-http-held-new-input-cancels-archive"
    : "merge-receipt-http-held"} ${JSON.stringify({
      messageId: mergeId,
      mergeOutcome: hostMerge(mergeId)?.outcome_kind,
      terminalCardHttpResponseReleased: progressEditGate.claimed && progressEditGate.responseReleased,
      receiptHttpResponseReleased: receiptGate.claimed && receiptGate.responseReleased,
      newInputMessageId: helpId,
      archiveGenerations: {
        beforeInput: archiveGenerationBeforeInput,
        afterInput: archiveGenerationAfterInput,
        afterStatus: archiveGenerationAfterStatus,
      },
      archive: archiveCalls(target).length,
      receiptOutbox: outboxObservations(target),
      mergeEvent: latestThreadMergeEvent(target),
      git: { headBefore, headAfter: await mainHead(), commitsBefore, commitsAfter: await mainCommitCount(), mergeEffects: runnerCount(branch, "MERGED") },
    })}`);
}

async function allProcessRows(): Promise<ProcessRow[]> {
  const output = await run(["/bin/ps", "-axo", "pid=,ppid=,pgid=,command="]);
  return output.split("\n").flatMap((line) => {
    const fields = line.trim().split(/\s+/u);
    if (fields.length < 4) return [];
    const pid = Number(fields[0]);
    const ppid = Number(fields[1]);
    const pgid = Number(fields[2]);
    if (![pid, ppid, pgid].every(Number.isSafeInteger)) return [];
    return [{ pid, ppid, pgid, command: fields.slice(3).join(" ") }];
  });
}

async function stopFixtureAgentRuntime(): Promise<void> {
  if (!fixture) return;
  const botUid = fixture.botUid;
  const runtimeRoot = agentRuntimeDomainPaths(stateDir, botUid, "legacy").runtimeRoot;
  const manifests = [join(runtimeRoot, "runtime.json")];
  const domainsDir = join(runtimeRoot, "domains");
  if (existsSync(domainsDir)) {
    for (const entry of await readdir(domainsDir, { withFileTypes: true })) {
      if (entry.isDirectory()) manifests.push(join(domainsDir, entry.name, "runtime.json"));
    }
  }

  for (const manifestPath of manifests) {
    const manifest = await inspectAgentRuntimeManifest(manifestPath);
    if (!manifest?.running) continue;
    if (manifest.botUid !== botUid) throw new Error("Fixture agent runtime belongs to a different Bot");
    const runtimeBuildIdentity = manifest.runtimeBuildIdentity;
    const domain = agentRuntimeDomainPaths(stateDir, botUid, runtimeBuildIdentity ?? "legacy");
    if (resolve(domain.manifestPath) !== resolve(manifestPath)) {
      throw new Error("Fixture agent runtime manifest does not match its isolated domain path");
    }

    const connected = await connectAgentRuntime({
      stateDir,
      botUid,
      ...(runtimeBuildIdentity === undefined ? {} : { runtimeBuildIdentity }),
    }).catch(async error => {
      const current = await inspectAgentRuntimeManifest(manifestPath);
      if (!current?.running) return undefined;
      throw error;
    });
    if (!connected) continue;
    try {
      await connected.handle.shutdown();
    } finally {
      await connected.client.disconnect().catch(() => {});
    }
    const stopped = await inspectAgentRuntimeManifest(manifestPath);
    assert.ok(stopped === undefined || !stopped.running, `fixture agent runtime PID ${manifest.pid} did not stop`);
  }
}

async function waitForFixtureProcessExit(timeoutMs = 5_000): Promise<ProcessRow[]> {
  const deadline = Date.now() + timeoutMs;
  let leftovers: ProcessRow[] = [];
  let emptySamples = 0;
  while (Date.now() < deadline) {
    leftovers = (await allProcessRows()).filter(row => row.pid !== process.pid && row.command.includes(root));
    if (leftovers.length === 0) {
      emptySamples += 1;
      if (emptySamples >= 2) return [];
    } else {
      emptySamples = 0;
    }
    await Bun.sleep(50);
  }
  return leftovers;
}

async function cleanup(): Promise<void> {
  await writeFile(`${ompStartGate}.abort`, "stop\n");
  for (const gate of modelGates.values()) gate.resolve();
  mediaGate.resolve();
  for (const gate of heldApiGates) releaseApiGate(gate);
  if (active?.child.exitCode === null) active.child.kill("SIGTERM");
  for (const child of children) {
    if (child.exitCode !== null) continue;
    child.kill("SIGTERM");
    try {
      await childExit(child, 5_000);
    } catch {
      child.kill("SIGKILL");
      await child.exited;
    }
  }
  await stopFixtureAgentRuntime();
  active = undefined;

  // Stop only process groups created by this fixture's wt-compatible runner. Their PIDs are written
  // beneath its unique temporary directory and the CLI ledger proves they are our own children.
  for (const event of runnerEvents().filter((row) => row.kind === "START")) {
    const gatePrefix = join(gateDir, `${event.branch}.${event.attempt}`);
    const sleeperPath = `${gatePrefix}.sleep.pid`;
    if (!existsSync(sleeperPath)) continue;
    const sleeper = Number((await readFile(sleeperPath, "utf8")).trim());
    if (Number.isSafeInteger(sleeper) && sleeper > 0 && isAlive(sleeper)) process.kill(sleeper, "SIGTERM");
  }
  if (database) {
    database.close();
    database = undefined;
  }
  await fixture?.close();
  await localServer?.stop(true);

  const leftovers = await waitForFixtureProcessExit();
  const logs = (await Promise.all(outputPromises)).flat().join("\n");
  if (!succeeded) console.error(logs.replaceAll(fixture?.botToken ?? "", "[fixture-token]"));
  const credentialLeaked = logs.includes(fixture?.botToken ?? "never-a-token");
  if (leftovers.length === 0) await rm(root, { recursive: true, force: true });
  if (succeeded) assert.deepEqual(leftovers, [], `temporary CLI/RPC/Git processes leaked: ${JSON.stringify(leftovers)}`);
  assert.ok(!credentialLeaked, "CLI output must not leak its fixture credential");
}

try {
  fixture = await createOctoProtocolFixture({
    cardProfileBody: (
      selectedScenario === "card-send-held"
      || selectedScenario === "card-redraw-held"
      || selectedScenario === "merge-receipt-http-held"
      || selectedScenario === "merge-receipt-http-held-new-input-cancels-archive"
    ) ? acceptanceCardProfileBody : { enabled: false },
    botEventsStatus: selectedScenario === "card-send-held" || selectedScenario === "card-redraw-held" ? 200 : 404,
    botEventBatches,
  });
  localServer = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      const url = new URL(request.url);
      if (url.pathname.startsWith("/v1/bot/")) return await proxyOctoApi(request, url);
      if (url.pathname === "/media/spool-proof") {
        mediaRequests += 1;
        // The test polls this counter with a deadline before releasing the explicit HTTP gate.
        if (mediaRequests > 1) return new Response("expired after first durable fetch", { status: 410 });
        await mediaGate.promise;
        return new Response("INGRESS_MEDIA_SPOOL_BYTES:000000000000", {
          headers: { "content-type": "application/octet-stream" },
        });
      }
      if (url.pathname === "/v1/models" && request.method === "GET") {
        return Response.json({ object: "list", data: [{ id: "probe", object: "model" }] });
      }
      if (request.method !== "POST") return new Response("not found", { status: 404 });
      let body: Record<string, unknown>;
      try {
        body = await request.json() as Record<string, unknown>;
      } catch {
        modelError = `non-JSON request ${request.method} ${url.pathname}`;
        return new Response("bad local model request", { status: 400 });
      }
      const serialized = JSON.stringify(body.messages ?? body);
      const label = modelLabel(body);
      const call = modelCallCount(label) + 1;
      modelRequests.push({ label, path: url.pathname, body: serialized, call });
      const gate = modelGates.get(label);
      if (gate) await gate.promise;
      return localModelResponse(label, call);
    },
  });
  await installLocalFilesAndEnvironment();
  await setupAndRun();

  for (const delivery of deliveries) {
    assert.equal(ackCount(delivery.connection, delivery.messageId), 1, `${delivery.label} message ${delivery.messageId} must have one exact ACK`);
  }
  assert.equal(modelError, undefined, "all OMP model requests must stay on the finite local fixture");
  assert.ok(fixture.registerRequests.length > 0, "real CLI must register only against the local encrypted Octo fixture");
  assert.ok(fixture.connections.every((connection) => Boolean(connection.aesKey && connection.aesIv)), "every CLI WebSocket must use fixture encryption");
  if (selectedScenario === undefined) {
    assert.ok(modelRequests.length > 0, "ordinary input must call the finite local model");
  }
  assert.ok(modelRequests.every((request) => request.path.startsWith("/v1/")), "model requests must stay on the local API fixture");
  console.log(`RUNNER wt-compatible-script (not installed Worktrunk) ${JSON.stringify({ scenario: selectedScenario ?? "all", ompCommand, cliRuns: children.length, localModelRequests: modelRequests.length, encryptedConnections: fixture.connections.length })}`);
  console.log(`METRIC exact_recvacks=${deliveries.length}`);
  console.log(`METRIC worktree_merge_effects=${runnerEvents().filter((event) => event.kind === "MERGED").length}`);
  console.log(`METRIC media_download_requests=${mediaRequests}`);
  console.log(`EVIDENCE ${JSON.stringify({
    deliveries: deliveries.map(({ messageId, label, connection }) => ({ messageId, label, ackCount: ackCount(connection, messageId), connection: fixture!.connections.indexOf(connection) + 1 })),
    worktreeEvents: runnerEvents(),
    modelCalls: modelRequests.map(({ label, path, call }) => ({ label, path, call })),
    mediaRequests,
    heldApiGates: heldApiGates.map(({ label, claimed, responseReleased }) => ({ label, claimed, responseReleased })),
    proxiedSendReceipts: proxiedSendReceipts.length,
    botEventAcks: fixture.botEventAcks.map(({ path }) => path),
  })}`);
  succeeded = true;
} finally {
  await cleanup();
}
