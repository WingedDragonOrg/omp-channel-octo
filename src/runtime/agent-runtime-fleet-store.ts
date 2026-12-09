import { Database, type SQLQueryBindings } from "bun:sqlite";
import { createHash } from "node:crypto";
import { chmodSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import type { AgentRuntimeStage, AgentRuntimeWorkerSnapshot } from "./agent-runtime-protocol.ts";

export const AGENT_RUNTIME_SESSION_BUSY_CODE = "agent-runtime-session-busy" as const;

export class AgentRuntimeSessionBusyError extends Error {
  readonly code = AGENT_RUNTIME_SESSION_BUSY_CODE;

  constructor() {
    super("该 OMP session 已由另一个 runtime run 占用");
    this.name = "AgentRuntimeSessionBusyError";
  }
}

export interface AgentRuntimeDomainRecord {
  readonly buildIdentity: string;
  readonly runtimeDir: string;
  readonly manifestPath: string;
  readonly ledgerPath: string;
  readonly status: "starting" | "current" | "draining" | "retired" | "released";
  readonly legacy: boolean;
  readonly runtimeId?: string;
  readonly protocolVersion?: number;
  readonly runtimePid?: number;
  readonly processIdentity?: string;
}

export interface AgentRuntimeRunIdentity {
  readonly buildIdentity: string;
  readonly runtimeId: string;
  readonly taskId: string;
  readonly runId: string;
  readonly stage: AgentRuntimeStage | "claimed";
  readonly settled: boolean;
}

export interface AgentRuntimeRunStageUpdate {
  readonly buildIdentity: string;
  readonly runtimeId: string;
  readonly taskId: string;
  readonly runId: string;
  readonly stage: AgentRuntimeStage;
}
export interface AgentRuntimeSettledRunEvidence {
  readonly runtimeId: string;
  readonly runId: string;
  readonly stage: "exited-confirmed" | "not-spawned";
  readonly process: { readonly pid: number; readonly pgid: number; readonly identity: string } | null;
  readonly dispatches: readonly {
    readonly dispatchId: string;
    readonly state: "completed" | "failed" | "unknown";
  }[];
}

export interface AgentRuntimeSettledOutputEvidence {
  readonly outboxId: string;
  readonly kind: string;
  readonly payloadHash: string;
  readonly deliveryState: "pending" | "unknown" | "sent" | "dead";
  readonly streamMessageId: string | null;
  readonly segmentIndex: number | null;
  readonly desiredVersion: number | null;
  readonly ackedVersion: number | null;
  readonly streamFinal: boolean | null;
  readonly committedAt: number;
}

export interface AgentRuntimeSettledHostCallEvidence {
  readonly runtimeCallId: string | null;
  readonly runtimeId: string | null;
  readonly runId: string | null;
  readonly dispatchId: string | null;
  readonly toolCallId: string | null;
  readonly toolName: string;
  readonly state: "pending" | "returned" | "rejected";
  readonly resultHash: string | null;
  readonly settledAt: number | null;
}

export interface AgentRuntimeSettledTaskReceipt {
  readonly taskId: string;
  readonly terminalState: "completed" | "failed" | "cancelled" | "interrupted";
  readonly resultHash: string;
  readonly settledBy: {
    readonly runtimeId: string;
    readonly runId: string;
    readonly dispatchId: string;
  } | null;
  readonly runs: readonly AgentRuntimeSettledRunEvidence[];
  readonly outputs: readonly AgentRuntimeSettledOutputEvidence[];
  readonly hostCallTrackingStartedAt: number | null;
  readonly hostCalls: readonly AgentRuntimeSettledHostCallEvidence[];
}

export interface AgentRuntimeSettledWorkerRun {
  readonly buildIdentity: string;
  readonly snapshot: AgentRuntimeWorkerSnapshot;
}


export interface AgentRuntimeSessionOwner {
  readonly runtimeId: string;
  readonly taskId: string;
  readonly runId: string;
}

export interface AgentRuntimeSessionClaimInput {
  readonly runtimeId: string;
  readonly taskId: string;
  readonly runId: string;
  readonly sessionId?: string;
  readonly sessionFile?: string;
  readonly handoffFrom?: {
    readonly runtimeId: string;
    readonly runId: string;
  };
}

export interface AgentRuntimeDomainRegistration {
  readonly buildIdentity: string;
  readonly runtimeDir: string;
  readonly manifestPath: string;
  readonly ledgerPath: string;
  readonly legacy: boolean;
}

export interface AgentRuntimeCreateIntentRecord {
  readonly buildIdentity: string;
  readonly taskId: string;
  readonly runId: string;
}
export interface AgentRuntimeDomainSwitch {
  readonly previousCurrent: string | undefined;
  readonly draining: readonly string[];
}

function transaction<T>(db: Database, operation: () => T): T {
  db.exec("BEGIN IMMEDIATE");
  try {
    const result = operation();
    db.exec("COMMIT");
    return result;
  } catch (error) {
    db.exec("ROLLBACK");
    throw error;
  }
}

export function runtimeSessionKeys(input: { readonly sessionId?: string; readonly sessionFile?: string }): string[] {
  const keys: string[] = [];
  if (input.sessionId) keys.push(JSON.stringify(["session", input.sessionId]));
  if (input.sessionFile) keys.push(JSON.stringify(["file", resolve(input.sessionFile)]));
  if (keys.length === 0) throw new Error("An exact OMP session identity is required");
  return [...new Set(keys)];
}

function terminalStage(stage: string): boolean {
  return stage === "exited-confirmed" || stage === "not-spawned";
}
function settledEvidenceMatchesSnapshot(
  evidence: AgentRuntimeSettledRunEvidence,
  snapshot: AgentRuntimeWorkerSnapshot,
  sameRuntimeDomain: (runtimeIdA: string, runtimeIdB: string) => boolean,
): boolean {
  if (
    !sameRuntimeDomain(evidence.runtimeId, snapshot.runtimeId)
    || evidence.runId !== snapshot.runId
    || evidence.stage !== snapshot.stage
  ) return false;
  if (evidence.process === null) {
    if (snapshot.process !== null) return false;
  } else if (
    !snapshot.process
    || evidence.process.pid !== snapshot.process.pid
    || evidence.process.pgid !== snapshot.process.pgid
    || evidence.process.identity !== snapshot.process.identity
  ) return false;
  if (evidence.dispatches.length !== snapshot.dispatches.length) return false;
  const dispatches = new Map(
    snapshot.dispatches.map(dispatch => [dispatch.dispatchId, dispatch.state] as const),
  );
  return evidence.dispatches.every(dispatch => dispatches.get(dispatch.dispatchId) === dispatch.state);
}

function hasOnlyKeys(value: unknown, keys: readonly string[]): boolean {
  return value !== null
    && typeof value === "object"
    && !Array.isArray(value)
    && Object.keys(value).every(key => keys.includes(key));
}

export function isCompleteAgentRuntimeSettlementEvidence(
  receipt: AgentRuntimeSettledTaskReceipt,
): boolean {
  if (
    !receipt
    || !hasOnlyKeys(receipt, [
      "taskId", "terminalState", "resultHash", "settledBy", "runs", "outputs",
      "hostCallTrackingStartedAt", "hostCalls",
    ])
    || typeof receipt.taskId !== "string"
    || receipt.taskId.length === 0
    || !["completed", "failed", "cancelled", "interrupted"].includes(receipt.terminalState)
    || !/^[a-f0-9]{64}$/u.test(receipt.resultHash)
    || (receipt.settledBy !== null && (
      !hasOnlyKeys(receipt.settledBy, ["runtimeId", "runId", "dispatchId"])
      || typeof receipt.settledBy.runtimeId !== "string"
      || receipt.settledBy.runtimeId.length === 0
      || typeof receipt.settledBy.runId !== "string"
      || receipt.settledBy.runId.length === 0
      || typeof receipt.settledBy.dispatchId !== "string"
      || receipt.settledBy.dispatchId.length === 0
    ))
    || !Array.isArray(receipt.runs)
    || !Array.isArray(receipt.outputs)
    || !Array.isArray(receipt.hostCalls)
    || typeof receipt.hostCallTrackingStartedAt !== "number"
    || !Number.isSafeInteger(receipt.hostCallTrackingStartedAt)
    || receipt.hostCallTrackingStartedAt <= 0
  ) return false;
  const runsByKey = new Map<string, AgentRuntimeSettledRunEvidence>();
  for (const run of receipt.runs) {
    if (
      !run
      || !hasOnlyKeys(run, ["runtimeId", "runId", "stage", "process", "dispatches"])
      || typeof run.runtimeId !== "string"
      || run.runtimeId.length === 0
      || typeof run.runId !== "string"
      || run.runId.length === 0
      || (run.stage !== "exited-confirmed" && run.stage !== "not-spawned")
      || (run.process !== null && (
        !run.process
        || !hasOnlyKeys(run.process, ["pid", "pgid", "identity"])
        || !Number.isSafeInteger(run.process.pid)
        || run.process.pid <= 0
        || !Number.isSafeInteger(run.process.pgid)
        || run.process.pgid <= 0
        || typeof run.process.identity !== "string"
        || run.process.identity.length === 0
      ))
      || !Array.isArray(run.dispatches)
    ) return false;
    const dispatchIds = new Set<string>();
    for (const dispatch of run.dispatches) {
      if (
        !dispatch
        || !hasOnlyKeys(dispatch, ["dispatchId", "state"])
        || typeof dispatch.dispatchId !== "string"
        || dispatch.dispatchId.length === 0
        || !["completed", "failed", "unknown"].includes(dispatch.state)
        || dispatchIds.has(dispatch.dispatchId)
      ) return false;
      dispatchIds.add(dispatch.dispatchId);
    }
    const key = JSON.stringify([run.runtimeId, run.runId]);
    if (runsByKey.has(key)) return false;
    runsByKey.set(key, run);
  }
  const outboxIds = new Set<string>();
  for (const output of receipt.outputs) {
    if (
      !output
      || !hasOnlyKeys(output, [
        "outboxId", "kind", "payloadHash", "deliveryState", "streamMessageId",
        "segmentIndex", "desiredVersion", "ackedVersion", "streamFinal", "committedAt",
      ])
      || typeof output.outboxId !== "string"
      || output.outboxId.length === 0
      || outboxIds.has(output.outboxId)
      || typeof output.kind !== "string"
      || output.kind.length === 0
      || !/^[a-f0-9]{64}$/u.test(output.payloadHash)
      || !["pending", "unknown", "sent", "dead"].includes(output.deliveryState)
      || (output.streamMessageId !== null
        && (typeof output.streamMessageId !== "string" || output.streamMessageId.length === 0))
      || (output.segmentIndex !== null
        && (!Number.isSafeInteger(output.segmentIndex) || output.segmentIndex < 0))
      || (output.desiredVersion !== null
        && (!Number.isSafeInteger(output.desiredVersion) || output.desiredVersion < 0))
      || (output.ackedVersion !== null
        && (!Number.isSafeInteger(output.ackedVersion) || output.ackedVersion < 0))
      || (output.streamFinal !== null && typeof output.streamFinal !== "boolean")
      || (output.streamMessageId !== null && output.streamFinal !== true)
      || !Number.isSafeInteger(output.committedAt)
      || output.committedAt <= 0
    ) return false;
    outboxIds.add(output.outboxId);
  }
  const runtimeCallIds = new Set<string>();
  for (const call of receipt.hostCalls) {
    if (
      !call
      || !hasOnlyKeys(call, [
        "runtimeCallId", "runtimeId", "runId", "dispatchId", "toolCallId",
        "toolName", "state", "resultHash", "settledAt",
      ])
      || typeof call.runtimeCallId !== "string"
      || call.runtimeCallId.length === 0
      || typeof call.runtimeId !== "string"
      || call.runtimeId.length === 0
      || typeof call.runId !== "string"
      || call.runId.length === 0
      || typeof call.dispatchId !== "string"
      || call.dispatchId.length === 0
      || typeof call.toolName !== "string"
      || call.toolName.length === 0
      || (call.state !== "returned" && call.state !== "rejected")
      || typeof call.resultHash !== "string"
      || !/^[a-f0-9]{64}$/u.test(call.resultHash)
      || typeof call.settledAt !== "number"
      || !Number.isSafeInteger(call.settledAt)
      || call.settledAt <= 0
    ) return false;
    const run = runsByKey.get(JSON.stringify([call.runtimeId, call.runId]));
    if (!run || !run.dispatches.some(dispatch => dispatch.dispatchId === call.dispatchId)) return false;
    const key = JSON.stringify([call.runtimeId, call.runId, call.dispatchId, call.runtimeCallId]);
    if (runtimeCallIds.has(key)) return false;
    runtimeCallIds.add(key);
  }
  const settledBy = receipt.settledBy;
  if (settledBy === null) {
    if (receipt.runs.some(run => run.dispatches.length > 0)) return false;
  } else {
    const run = runsByKey.get(JSON.stringify([settledBy.runtimeId, settledBy.runId]));
    const dispatch = run?.dispatches.find(candidate => candidate.dispatchId === settledBy.dispatchId);
    if (!run
      || run.stage !== "exited-confirmed"
      || !dispatch
      || (dispatch.state !== "completed" && dispatch.state !== "failed")
      || (receipt.terminalState === "completed" && dispatch.state !== "completed")) return false;
  }
  return true;
}

function canonicalReceiptValue(value: unknown): string {
  if (value === null) return "null";
  if (typeof value === "string" || typeof value === "boolean") return JSON.stringify(value);
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new Error("Settlement receipt contains a non-finite number");
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) return `[${value.map(canonicalReceiptValue).join(",")}]`;
  if (typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, entry]) => entry !== undefined)
      .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
    return `{${entries.map(([key, entry]) =>
      `${JSON.stringify(key)}:${canonicalReceiptValue(entry)}`
    ).join(",")}}`;
  }
  throw new Error("Settlement receipt contains a non-JSON value");
}

function settlementReceiptHash(receipt: AgentRuntimeSettledTaskReceipt): string {
  return createHash("sha256").update(canonicalReceiptValue(receipt)).digest("hex");
}

function receiptEvidenceExtends(
  previous: AgentRuntimeSettledTaskReceipt,
  next: AgentRuntimeSettledTaskReceipt,
): boolean {
  if (
    previous.taskId !== next.taskId
    || previous.terminalState !== next.terminalState
    || previous.resultHash !== next.resultHash
    || previous.hostCallTrackingStartedAt !== next.hostCallTrackingStartedAt
    || canonicalReceiptValue(previous.settledBy) !== canonicalReceiptValue(next.settledBy)
  ) return false;
  const containsPrior = <T>(
    priorItems: readonly T[],
    nextItems: readonly T[],
    identity: (item: T) => string,
  ): boolean => {
    if (priorItems.length > nextItems.length) return false;
    const nextByIdentity = new Map<string, string>();
    for (const item of nextItems) {
      const key = identity(item);
      if (nextByIdentity.has(key)) return false;
      nextByIdentity.set(key, canonicalReceiptValue(item));
    }
    return priorItems.every(item => nextByIdentity.get(identity(item)) === canonicalReceiptValue(item));
  };
  return containsPrior(
    previous.runs,
    next.runs,
    run => JSON.stringify([run.runtimeId, run.runId]),
  ) && containsPrior(previous.outputs, next.outputs, output => output.outboxId)
    && containsPrior(
      previous.hostCalls,
      next.hostCalls,
      call => JSON.stringify([call.runtimeId, call.runId, call.dispatchId, call.runtimeCallId]),
    );
}

function canAdvanceReceipt(
  priorHash: string | null,
  priorJson: string | null,
  receipt: AgentRuntimeSettledTaskReceipt,
  receiptHash: string,
): boolean {
  const canonicalNext = canonicalReceiptValue(receipt);
  if (priorHash === null && priorJson === null) return true;
  if (priorHash === receiptHash) return priorJson === null || priorJson === canonicalNext;
  if (priorJson === null) return false;
  try {
    const previous = JSON.parse(priorJson) as AgentRuntimeSettledTaskReceipt;
    if (
      canonicalReceiptValue(previous) !== priorJson
      || (priorHash !== null && settlementReceiptHash(previous) !== priorHash)
      || !isCompleteAgentRuntimeSettlementEvidence(previous)
    ) return false;
    return receiptEvidenceExtends(previous, receipt);
  } catch {
    return false;
  }
}

type DomainRow = {
  build_identity: string;
  runtime_dir: string;
  manifest_path: string;
  ledger_path: string;
  status: AgentRuntimeDomainRecord["status"];
  legacy: number;
  runtime_id: string | null;
  protocol_version: number | null;
  runtime_pid: number | null;
  process_identity: string | null;
};

type RunRow = {
  build_identity: string;
  runtime_id: string;
  task_id: string;
  run_id: string;
  stage: string;
  settled: number;
};

export class AgentRuntimeFleetStore {
  readonly path: string;
  readonly #db: Database;
  #closed = false;

  constructor(path: string) {
    this.path = resolve(path);
    mkdirSync(dirname(this.path), { recursive: true, mode: 0o700 });
    this.#db = new Database(this.path);
    chmodSync(this.path, 0o600);
    this.#db.exec(`
      PRAGMA busy_timeout = 5000;
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = FULL;
      CREATE TABLE IF NOT EXISTS fleet_domains (
        build_identity TEXT PRIMARY KEY,
        runtime_dir TEXT NOT NULL,
        manifest_path TEXT NOT NULL,
        ledger_path TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('starting', 'current', 'draining', 'retired', 'released')),
        legacy INTEGER NOT NULL,
        runtime_id TEXT,
        protocol_version INTEGER,
        runtime_pid INTEGER,
        process_identity TEXT,
        registered_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS fleet_runtime_aliases (
        runtime_id TEXT PRIMARY KEY,
        build_identity TEXT NOT NULL
      );
      CREATE UNIQUE INDEX IF NOT EXISTS fleet_domains_one_current
        ON fleet_domains(status) WHERE status = 'current';
      CREATE TABLE IF NOT EXISTS fleet_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS fleet_task_fences (
        task_id TEXT PRIMARY KEY,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS fleet_runs (
        build_identity TEXT NOT NULL,
        runtime_id TEXT NOT NULL,
        task_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        stage TEXT NOT NULL,
        settled INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (build_identity, task_id, run_id)
      );
      CREATE INDEX IF NOT EXISTS fleet_runs_task ON fleet_runs(task_id, build_identity);
      CREATE TABLE IF NOT EXISTS fleet_settled_task_receipts (
        task_id TEXT PRIMARY KEY,
        terminal_state TEXT NOT NULL CHECK (terminal_state IN ('completed', 'failed', 'cancelled', 'interrupted')),
        result_hash TEXT NOT NULL CHECK (length(result_hash) = 64),
        receipt_hash TEXT,
        receipt_json TEXT,
        recorded_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS fleet_session_claims (
        session_key TEXT PRIMARY KEY,
        build_identity TEXT NOT NULL,
        task_id TEXT NOT NULL,
        run_id TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS fleet_session_claims_run
        ON fleet_session_claims(build_identity, task_id, run_id);
      CREATE TABLE IF NOT EXISTS fleet_run_sessions (
        session_key TEXT NOT NULL,
        build_identity TEXT NOT NULL,
        task_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        PRIMARY KEY (session_key, build_identity, task_id, run_id)
      );
      CREATE INDEX IF NOT EXISTS fleet_run_sessions_run
        ON fleet_run_sessions(build_identity, task_id, run_id);
      CREATE TABLE IF NOT EXISTS fleet_create_intents (
        build_identity TEXT NOT NULL,
        task_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        PRIMARY KEY (build_identity, task_id, run_id)
      );
      CREATE INDEX IF NOT EXISTS fleet_create_intents_task ON fleet_create_intents(task_id);
    `);
    const receiptColumns = this.#db.query<{ name: string }, SQLQueryBindings[]>(
      "PRAGMA table_info(fleet_settled_task_receipts)",
    ).all();
    if (!receiptColumns.some(column => column.name === "receipt_hash")) {
      this.#db.exec("ALTER TABLE fleet_settled_task_receipts ADD COLUMN receipt_hash TEXT");
    }
    if (!receiptColumns.some(column => column.name === "receipt_json")) {
      this.#db.exec("ALTER TABLE fleet_settled_task_receipts ADD COLUMN receipt_json TEXT");
    }
  }

  registerDomain(input: AgentRuntimeDomainRegistration): void {
    this.#assertOpen();
    this.#db.query(`
      INSERT INTO fleet_domains (
        build_identity, runtime_dir, manifest_path, ledger_path, status, legacy, registered_at
      ) VALUES (?, ?, ?, ?, 'starting', ?, ?)
      ON CONFLICT(build_identity) DO UPDATE SET
        runtime_dir = excluded.runtime_dir,
        manifest_path = excluded.manifest_path,
        ledger_path = excluded.ledger_path,
        legacy = excluded.legacy
    `).run(input.buildIdentity, resolve(input.runtimeDir), resolve(input.manifestPath), resolve(input.ledgerPath), input.legacy ? 1 : 0, Date.now());
  }

  beginVersionSwitch(buildIdentity: string): AgentRuntimeDomainSwitch {
    this.#assertOpen();
    return transaction(this.#db, () => {
      const previousCurrent = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
        "SELECT build_identity FROM fleet_domains WHERE status = 'current'",
      ).get()?.build_identity;
      const target = this.#db.query<{ status: string }, SQLQueryBindings[]>(
        "SELECT status FROM fleet_domains WHERE build_identity = ?",
      ).get(buildIdentity);
      if (!target) throw new Error("Agent runtime target domain was not registered");
      const draining = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(`
        SELECT build_identity FROM fleet_domains
        WHERE build_identity <> ? AND status IN ('current', 'draining')
        ORDER BY registered_at
      `).all(buildIdentity).map(row => row.build_identity);
      this.#db.query(`
        UPDATE fleet_domains SET status = 'draining'
        WHERE build_identity <> ? AND status IN ('current', 'draining')
      `).run(buildIdentity);
      if (target.status !== "current") {
        this.#db.query("UPDATE fleet_domains SET status = 'starting' WHERE build_identity = ?").run(buildIdentity);
      }
      this.#db.query(`
        INSERT INTO fleet_meta(key, value) VALUES ('desired_build_identity', ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
      `).run(buildIdentity);
      return { previousCurrent, draining };
    });
  }

  publishVersionSwitch(buildIdentity: string): void {
    this.#assertOpen();
    transaction(this.#db, () => {
      const target = this.#db.query<{ status: string }, SQLQueryBindings[]>(
        "SELECT status FROM fleet_domains WHERE build_identity = ?",
      ).get(buildIdentity);
      if (!target || target.status === "released") throw new Error("Agent runtime target domain cannot become current");
      if (this.hasCreateIntents(undefined, buildIdentity)) throw new Error("Agent runtime target domain has an unsettled create request");
      const orphanedCreate = this.#db.query(`
        SELECT 1 FROM fleet_create_intents i
        LEFT JOIN fleet_runs r
          ON r.build_identity = i.build_identity AND r.task_id = i.task_id AND r.run_id = i.run_id
        WHERE i.build_identity <> ? AND (r.run_id IS NULL OR r.settled = 1)
        LIMIT 1
      `).get(buildIdentity);
      if (orphanedCreate) throw new Error("Agent runtime version switch has an unowned create request");
      this.#db.query(`
        UPDATE fleet_domains SET status = 'retired'
        WHERE build_identity <> ? AND status IN ('current', 'draining')
      `).run(buildIdentity);
      this.#db.query("UPDATE fleet_domains SET status = 'current' WHERE build_identity = ?").run(buildIdentity);
      this.#db.query("DELETE FROM fleet_meta WHERE key = 'desired_build_identity'").run();
    });
  }

  rollbackVersionSwitch(buildIdentity: string, previousCurrent: string | undefined): void {
    this.#assertOpen();
    transaction(this.#db, () => {
      if (previousCurrent) {
        const previous = this.#db.query<{ status: string }, SQLQueryBindings[]>(
          "SELECT status FROM fleet_domains WHERE build_identity = ?",
        ).get(previousCurrent);
        if (previous && previous.status !== "released") {
          this.#db.query("UPDATE fleet_domains SET status = 'current' WHERE build_identity = ?").run(previousCurrent);
        }
      }
      this.#db.query(`
        UPDATE fleet_domains SET status = 'retired'
        WHERE build_identity = ? AND status = 'starting'
      `).run(buildIdentity);
      this.#db.query("DELETE FROM fleet_meta WHERE key = 'desired_build_identity'").run();
    });
  }

  currentBuildIdentity(): string | undefined {
    return this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
      "SELECT build_identity FROM fleet_domains WHERE status = 'current'",
    ).get()?.build_identity;
  }

  listDomains(): readonly AgentRuntimeDomainRecord[] {
    this.#assertOpen();
    return this.#db.query<DomainRow, SQLQueryBindings[]>(`
      SELECT build_identity, runtime_dir, manifest_path, ledger_path, status, legacy, runtime_id, protocol_version, runtime_pid, process_identity
      FROM fleet_domains ORDER BY CASE status WHEN 'current' THEN 0 WHEN 'draining' THEN 1 WHEN 'retired' THEN 2 ELSE 3 END, registered_at
    `).all().map(row => ({
      buildIdentity: row.build_identity,
      runtimeDir: row.runtime_dir,
      manifestPath: row.manifest_path,
      ledgerPath: row.ledger_path,
      status: row.status,
      legacy: row.legacy === 1,
      ...(row.runtime_id === null ? {} : { runtimeId: row.runtime_id }),
      ...(row.protocol_version === null ? {} : { protocolVersion: row.protocol_version }),
      ...(row.runtime_pid === null ? {} : { runtimePid: row.runtime_pid }),
      ...(row.process_identity === null ? {} : { processIdentity: row.process_identity }),
    }));
  }

  getDomain(buildIdentity: string): AgentRuntimeDomainRecord | undefined {
    return this.listDomains().find(domain => domain.buildIdentity === buildIdentity);
  }

  updateDomainRuntime(buildIdentity: string, runtimeId: string, protocolVersion: number, runtimePid: number, processIdentity: string): void {
    this.#assertOpen();
    transaction(this.#db, () => {
      const prior = this.#db.query<{ runtime_id: string | null }, SQLQueryBindings[]>(
        "SELECT runtime_id FROM fleet_domains WHERE build_identity = ?",
      ).get(buildIdentity);
      if (prior?.runtime_id) this.#recordRuntimeAlias(prior.runtime_id, buildIdentity);
      this.#recordRuntimeAlias(runtimeId, buildIdentity);
      this.#db.query(`
        UPDATE fleet_domains SET runtime_id = ?, protocol_version = ?, runtime_pid = ?, process_identity = ? WHERE build_identity = ?
      `).run(runtimeId, protocolVersion, runtimePid, processIdentity, buildIdentity);
    });
  }
  recoverRuntimeStart(buildIdentity: string, runtimeId: string, protocolVersion: number, runtimePid: number, processIdentity: string): void {
    this.#assertOpen();
    transaction(this.#db, () => {
      const domain = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
        "SELECT build_identity FROM fleet_domains WHERE build_identity = ?",
      ).get(buildIdentity);
      if (!domain) throw new Error("Agent runtime domain is not registered");
      const priorRuntime = this.#db.query<{ runtime_id: string | null }, SQLQueryBindings[]>(
        "SELECT runtime_id FROM fleet_domains WHERE build_identity = ?",
      ).get(buildIdentity);
      if (priorRuntime?.runtime_id) this.#recordRuntimeAlias(priorRuntime.runtime_id, buildIdentity);
      this.#recordRuntimeAlias(runtimeId, buildIdentity);
      this.#db.query(`
        UPDATE fleet_domains SET runtime_id = ?, protocol_version = ?, runtime_pid = ?, process_identity = ? WHERE build_identity = ?
      `).run(runtimeId, protocolVersion, runtimePid, processIdentity, buildIdentity);
      const pending = this.#db.query<{ task_id: string; run_id: string }, SQLQueryBindings[]>(`
        SELECT task_id, run_id FROM fleet_create_intents WHERE build_identity = ?
      `).all(buildIdentity);
      for (const run of pending) {
        this.#db.query(`
          UPDATE fleet_runs SET runtime_id = ?, stage = CASE
            WHEN stage IN ('exited-confirmed', 'not-spawned') THEN stage ELSE 'unknown' END, updated_at = ?
          WHERE build_identity = ? AND task_id = ? AND run_id = ?
        `).run(runtimeId, Date.now(), buildIdentity, run.task_id, run.run_id);
      }
      this.#db.query("DELETE FROM fleet_create_intents WHERE build_identity = ?").run(buildIdentity);
      const unstarted = this.#db.query<{ task_id: string; run_id: string }, SQLQueryBindings[]>(`
        SELECT task_id, run_id FROM fleet_runs r
        WHERE build_identity = ? AND stage = 'claimed'
          AND NOT EXISTS (
            SELECT 1 FROM fleet_create_intents i
            WHERE i.build_identity = r.build_identity AND i.task_id = r.task_id AND i.run_id = r.run_id
          )
      `).all(buildIdentity);
      for (const run of unstarted) {
        this.#db.query(`
          UPDATE fleet_runs SET runtime_id = ?, stage = 'not-spawned', settled = 0, updated_at = ?
          WHERE build_identity = ? AND task_id = ? AND run_id = ?
        `).run(runtimeId, Date.now(), buildIdentity, run.task_id, run.run_id);
      }
    });
  }

  setDomainStatus(buildIdentity: string, status: AgentRuntimeDomainRecord["status"]): void {
    this.#assertOpen();
    this.#db.query("UPDATE fleet_domains SET status = ? WHERE build_identity = ?").run(status, buildIdentity);
  }

  findDomainByRuntimeId(runtimeId: string): AgentRuntimeDomainRecord | undefined {
    this.#assertOpen();
    const row = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
      `SELECT build_identity FROM fleet_runtime_aliases WHERE runtime_id = ?
       UNION SELECT build_identity FROM fleet_domains WHERE runtime_id = ? LIMIT 1`,
    ).get(runtimeId, runtimeId);
    return row ? this.getDomain(row.build_identity) : undefined;
  }

  #sameRuntimeDomain(runtimeIdA: string, runtimeIdB: string): boolean {
    if (!runtimeIdA || !runtimeIdB) return false;
    const domainA = this.findDomainByRuntimeId(runtimeIdA);
    const domainB = this.findDomainByRuntimeId(runtimeIdB);
    return Boolean(
      domainA
      && domainB
      && domainA.status !== "released"
      && domainB.status !== "released"
      && domainA.buildIdentity === domainB.buildIdentity
    );
  }

  claimSession(input: AgentRuntimeSessionClaimInput, buildIdentity: string): void {
    this.#assertOpen();
    const keys = runtimeSessionKeys(input);
    transaction(this.#db, () => {
      this.#cleanupSettledClaims(keys);
      const domain = this.#db.query<{ status: string }, SQLQueryBindings[]>(
        "SELECT status FROM fleet_domains WHERE build_identity = ? AND runtime_id = ?",
      ).get(buildIdentity, input.runtimeId);
      if (!domain || domain.status !== "current") throw new Error("Agent runtime domain is not the current creation target");
      const fence = this.#db.query("SELECT 1 FROM fleet_task_fences WHERE task_id = ?").get(input.taskId);
      if (fence) throw new Error("Agent runtime task is sealed");
      const currentOwner = this.#db.query<RunRow, SQLQueryBindings[]>(`
        SELECT r.build_identity, r.runtime_id, r.task_id, r.run_id, r.stage, r.settled
        FROM fleet_runs r JOIN fleet_session_claims c
          ON c.build_identity = r.build_identity AND c.task_id = r.task_id AND c.run_id = r.run_id
        WHERE c.session_key = ?
      `);
      const conflictingOwners = new Map<string, RunRow>();
      for (const key of keys) {
        const owner = currentOwner.get(key);
        if (!owner) continue;
        const ownerKey = JSON.stringify([owner.runtime_id, owner.task_id, owner.run_id]);
        conflictingOwners.set(ownerKey, owner);
      }
      const sameOwner = [...conflictingOwners.values()].every(owner =>
        owner.build_identity === buildIdentity
        && owner.task_id === input.taskId
        && owner.run_id === input.runId);
      let handoffBuildIdentity: string | undefined;
      if (conflictingOwners.size > 0 && !sameOwner) {
        const source = input.handoffFrom;
        if (!source || conflictingOwners.size !== 1) throw new AgentRuntimeSessionBusyError();
        const owner = [...conflictingOwners.values()][0]!;
        const sourceDomain = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
          "SELECT build_identity FROM fleet_runtime_aliases WHERE runtime_id = ?",
        ).get(source.runtimeId);
        if (
          !sourceDomain
          || owner.build_identity !== sourceDomain.build_identity
          || owner.task_id !== input.taskId
          || owner.run_id !== source.runId
          || owner.stage !== "exited-confirmed"
          || this.#db.query("SELECT 1 FROM fleet_create_intents WHERE task_id = ? LIMIT 1").get(input.taskId) !== null
        ) throw new AgentRuntimeSessionBusyError();
        handoffBuildIdentity = sourceDomain.build_identity;
        const otherKeys = this.#db.query<{ session_key: string }, SQLQueryBindings[]>(`
          SELECT session_key FROM fleet_session_claims
          WHERE build_identity = ? AND task_id = ? AND run_id = ?
        `).all(sourceDomain.build_identity, input.taskId, source.runId).map(row => row.session_key);
        for (const key of otherKeys) {
          this.#db.query(`
            UPDATE fleet_session_claims SET build_identity = ?, task_id = ?, run_id = ?
            WHERE session_key = ? AND build_identity = ? AND task_id = ? AND run_id = ?
          `).run(buildIdentity, input.taskId, input.runId, key, sourceDomain.build_identity, input.taskId, source.runId);
        }
      }
      for (const key of keys) {
        const owner = currentOwner.get(key);
        if (!owner || (handoffBuildIdentity === owner.build_identity && owner.task_id === input.taskId && owner.run_id === input.handoffFrom?.runId)) continue;
        if (owner.build_identity !== buildIdentity || owner.task_id !== input.taskId || owner.run_id !== input.runId) {
          throw new AgentRuntimeSessionBusyError();
        }
      }
      const priorRun = this.#db.query<{ stage: string; settled: number }, SQLQueryBindings[]>(`
        SELECT stage, settled FROM fleet_runs WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).get(buildIdentity, input.taskId, input.runId);
      if (priorRun?.settled === 1) throw new Error("Agent runtime run is already settled");
      this.#db.query(`
        INSERT INTO fleet_runs(build_identity, runtime_id, task_id, run_id, stage, settled, updated_at)
        VALUES (?, ?, ?, ?, 'claimed', 0, ?)
        ON CONFLICT(build_identity, task_id, run_id) DO UPDATE SET
          runtime_id = excluded.runtime_id,
          stage = CASE WHEN fleet_runs.stage = 'claimed' THEN 'claimed' ELSE fleet_runs.stage END,
          updated_at = excluded.updated_at
      `).run(buildIdentity, input.runtimeId, input.taskId, input.runId, Date.now());
      for (const key of keys) {
        this.#db.query(`
          INSERT INTO fleet_session_claims(session_key, build_identity, task_id, run_id)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(session_key) DO UPDATE SET
            build_identity = excluded.build_identity,
            task_id = excluded.task_id,
            run_id = excluded.run_id
        `).run(key, buildIdentity, input.taskId, input.runId);
        this.#addRunSession(buildIdentity, input.taskId, input.runId, key);
      }
    });
  }

  beginWorkerCreate(input: AgentRuntimeSessionClaimInput, buildIdentity: string): void {
    this.#assertOpen();
    const keys = input.sessionId || input.sessionFile ? runtimeSessionKeys(input) : [];
    transaction(this.#db, () => {
      this.#cleanupSettledClaims(keys);
      const domain = this.#db.query<{ status: string }, SQLQueryBindings[]>(
        "SELECT status FROM fleet_domains WHERE build_identity = ? AND runtime_id = ?",
      ).get(buildIdentity, input.runtimeId);
      if (!domain || domain.status !== "current") throw new Error("Agent runtime domain is not the current creation target");
      if (this.#db.query("SELECT 1 FROM fleet_task_fences WHERE task_id = ?").get(input.taskId)) {
        throw new Error("Agent runtime task is sealed");
      }
      const prior = this.#db.query<{ stage: string; settled: number }, SQLQueryBindings[]>(`
        SELECT stage, settled FROM fleet_runs WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).get(buildIdentity, input.taskId, input.runId);
      if (prior && prior.stage !== "claimed") throw new Error("Agent runtime run already exists");
      if (prior?.settled === 1) throw new Error("Agent runtime run is already settled");
      for (const key of keys) {
        const owner = this.#db.query<{ build_identity: string; task_id: string; run_id: string }, SQLQueryBindings[]>(
          "SELECT build_identity, task_id, run_id FROM fleet_session_claims WHERE session_key = ?",
        ).get(key);
        if (owner && (owner.build_identity !== buildIdentity || owner.task_id !== input.taskId || owner.run_id !== input.runId)) {
          throw new AgentRuntimeSessionBusyError();
        }
      }
      this.#db.query(`
        INSERT INTO fleet_runs(build_identity, runtime_id, task_id, run_id, stage, settled, updated_at)
        VALUES (?, ?, ?, ?, 'spawn-intent', 0, ?)
        ON CONFLICT(build_identity, task_id, run_id) DO UPDATE SET
          runtime_id = excluded.runtime_id,
          stage = 'spawn-intent',
          updated_at = excluded.updated_at
      `).run(buildIdentity, input.runtimeId, input.taskId, input.runId, Date.now());
      for (const key of keys) {
        this.#db.query(`
          INSERT INTO fleet_session_claims(session_key, build_identity, task_id, run_id)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(session_key) DO UPDATE SET
            build_identity = excluded.build_identity,
            task_id = excluded.task_id,
            run_id = excluded.run_id
        `).run(key, buildIdentity, input.taskId, input.runId);
        this.#addRunSession(buildIdentity, input.taskId, input.runId, key);
      }
      this.#db.query(`
        INSERT INTO fleet_create_intents(build_identity, task_id, run_id, started_at)
        VALUES (?, ?, ?, ?)
      `).run(buildIdentity, input.taskId, input.runId, Date.now());
    });
  }

  finishWorkerCreate(buildIdentity: string, taskId: string, runId: string): void {
    this.#assertOpen();
    this.#db.query(`
      DELETE FROM fleet_create_intents WHERE build_identity = ? AND task_id = ? AND run_id = ?
    `).run(buildIdentity, taskId, runId);
  }

  createIntents(buildIdentity?: string): readonly AgentRuntimeCreateIntentRecord[] {
    this.#assertOpen();
    const rows = buildIdentity === undefined
      ? this.#db.query<AgentRuntimeCreateIntentRecord, SQLQueryBindings[]>(`
          SELECT build_identity AS buildIdentity, task_id AS taskId, run_id AS runId
          FROM fleet_create_intents ORDER BY build_identity, task_id, run_id
        `).all()
      : this.#db.query<AgentRuntimeCreateIntentRecord, SQLQueryBindings[]>(`
          SELECT build_identity AS buildIdentity, task_id AS taskId, run_id AS runId
          FROM fleet_create_intents WHERE build_identity = ? ORDER BY task_id, run_id
        `).all(buildIdentity);
    return rows;
  }

  /** Finish an offline create only after its exact no-dispatch worker identity is terminal. */
  reconcileOfflineCreateIntent(
    buildIdentity: string,
    snapshot: AgentRuntimeWorkerSnapshot,
  ): boolean {
    this.#assertOpen();
    if (
      !buildIdentity
      || !snapshot
      || snapshot.taskId.length === 0
      || snapshot.runId.length === 0
      || !snapshot.runtimeId
      || snapshot.activeDispatchId !== null
      || snapshot.dispatches.length !== 0
      || (snapshot.stage === "not-spawned" && snapshot.process !== null)
      || (snapshot.stage === "exited-confirmed" && snapshot.process === null)
      || (snapshot.stage !== "not-spawned" && snapshot.stage !== "exited-confirmed")
    ) return false;
    return transaction(this.#db, () => {
      const intent = this.#db.query("SELECT 1 FROM fleet_create_intents WHERE build_identity = ? AND task_id = ? AND run_id = ?")
        .get(buildIdentity, snapshot.taskId, snapshot.runId);
      const run = this.#db.query<{ runtime_id: string; settled: number }, SQLQueryBindings[]>(`
        SELECT runtime_id, settled FROM fleet_runs
        WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).get(buildIdentity, snapshot.taskId, snapshot.runId);
      const existingAlias = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
        "SELECT build_identity FROM fleet_runtime_aliases WHERE runtime_id = ?",
      ).get(snapshot.runtimeId);
      if (
        !intent
        || !run
        || run.settled !== 0
        || run.runtime_id !== snapshot.runtimeId
        || (existingAlias != null && existingAlias.build_identity !== buildIdentity)
      ) return false;
      const observedKeys = new Set(snapshot.sessionId || snapshot.sessionFile
        ? runtimeSessionKeys({
            ...(snapshot.sessionId ? { sessionId: snapshot.sessionId } : {}),
            ...(snapshot.sessionFile ? { sessionFile: snapshot.sessionFile } : {}),
          })
        : []);
      const expectedKeys = this.#db.query<{ session_key: string }, SQLQueryBindings[]>(`
        SELECT session_key FROM fleet_run_sessions
        WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).all(buildIdentity, snapshot.taskId, snapshot.runId);
      if (expectedKeys.some(({ session_key }) => !observedKeys.has(session_key))) return false;
      this.#cleanupSettledClaims([...observedKeys]);
      for (const key of observedKeys) {
        const owner = this.#db.query<{ build_identity: string; task_id: string; run_id: string }, SQLQueryBindings[]>(`
          SELECT build_identity, task_id, run_id FROM fleet_session_claims WHERE session_key = ?
        `).get(key);
        if (owner && (
          owner.build_identity !== buildIdentity
          || owner.task_id !== snapshot.taskId
          || owner.run_id !== snapshot.runId
        )) return false;
      }
      this.#recordRuntimeAlias(snapshot.runtimeId, buildIdentity);
      for (const key of observedKeys) {
        this.#db.query(`
          INSERT INTO fleet_session_claims(session_key, build_identity, task_id, run_id)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(session_key) DO NOTHING
        `).run(key, buildIdentity, snapshot.taskId, snapshot.runId);
        this.#addRunSession(buildIdentity, snapshot.taskId, snapshot.runId, key);
      }
      this.#db.query(`
        UPDATE fleet_runs SET stage = ?, settled = 1, updated_at = ?
        WHERE build_identity = ? AND task_id = ? AND run_id = ? AND settled = 0
      `).run(snapshot.stage, Date.now(), buildIdentity, snapshot.taskId, snapshot.runId);
      this.#db.query(`
        DELETE FROM fleet_create_intents WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).run(buildIdentity, snapshot.taskId, snapshot.runId);
      this.#releaseRunClaims(buildIdentity, snapshot.taskId, snapshot.runId);
      return true;
    });
  }

  addWorkerSessionKeys(input: AgentRuntimeSessionClaimInput, buildIdentity: string): void {
    this.#assertOpen();
    const keys = runtimeSessionKeys(input);
    transaction(this.#db, () => {
      this.#cleanupSettledClaims(keys);
      for (const key of keys) {
        const owner = this.#db.query<{ build_identity: string; task_id: string; run_id: string }, SQLQueryBindings[]>(
          "SELECT build_identity, task_id, run_id FROM fleet_session_claims WHERE session_key = ?",
        ).get(key);
        if (owner && (owner.build_identity !== buildIdentity || owner.task_id !== input.taskId || owner.run_id !== input.runId)) {
          throw new AgentRuntimeSessionBusyError();
        }
        this.#db.query(`
          INSERT INTO fleet_session_claims(session_key, build_identity, task_id, run_id)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(session_key) DO NOTHING
        `).run(key, buildIdentity, input.taskId, input.runId);
        this.#addRunSession(buildIdentity, input.taskId, input.runId, key);
      }
    });
  }

  updateRunStage(input: AgentRuntimeRunStageUpdate): void {
    this.#assertOpen();
    transaction(this.#db, () => {
      this.#recordRuntimeAlias(input.runtimeId, input.buildIdentity);
      this.#db.query(`
        INSERT INTO fleet_runs(build_identity, runtime_id, task_id, run_id, stage, settled, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?)
        ON CONFLICT(build_identity, task_id, run_id) DO UPDATE SET
          runtime_id = excluded.runtime_id,
          stage = excluded.stage,
          updated_at = excluded.updated_at
      `).run(
        input.buildIdentity,
        input.runtimeId,
        input.taskId,
        input.runId,
        input.stage,
        Date.now(),
      );
    });
  }

  importWorkerSnapshot(buildIdentity: string, snapshot: AgentRuntimeWorkerSnapshot): void {
    this.#assertOpen();
    const keys = snapshot.sessionId || snapshot.sessionFile
      ? runtimeSessionKeys({
        ...(snapshot.sessionId ? { sessionId: snapshot.sessionId } : {}),
        ...(snapshot.sessionFile ? { sessionFile: snapshot.sessionFile } : {}),
      })
      : [];
    transaction(this.#db, () => {
      this.#recordRuntimeAlias(snapshot.runtimeId, buildIdentity);
      this.#cleanupSettledClaims(keys);
      const prior = this.#db.query<{ settled: number; stage: string }, SQLQueryBindings[]>(`
        SELECT settled, stage FROM fleet_runs WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).get(buildIdentity, snapshot.taskId, snapshot.runId);
      const preservedSettled = prior?.settled === 1;
      const stage = prior?.settled === 1 && terminalStage(prior.stage) ? prior.stage : snapshot.stage;
      this.#db.query(`
        INSERT INTO fleet_runs(build_identity, runtime_id, task_id, run_id, stage, settled, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(build_identity, task_id, run_id) DO UPDATE SET
          runtime_id = excluded.runtime_id,
          stage = excluded.stage,
          settled = MAX(fleet_runs.settled, excluded.settled),
          updated_at = excluded.updated_at
      `).run(buildIdentity, snapshot.runtimeId, snapshot.taskId, snapshot.runId, stage, preservedSettled ? 1 : 0, Date.now());
      for (const key of keys) {
        if (!terminalStage(stage) || !preservedSettled) {
          const owner = this.#db.query<RunRow, SQLQueryBindings[]>(`
            SELECT r.build_identity, r.runtime_id, r.task_id, r.run_id, r.stage, r.settled
            FROM fleet_session_claims c
            JOIN fleet_runs r
              ON r.build_identity = c.build_identity AND r.task_id = c.task_id AND r.run_id = c.run_id
            WHERE c.session_key = ?
          `).get(key);
          const sameRun = owner?.build_identity === buildIdentity
            && owner.task_id === snapshot.taskId
            && owner.run_id === snapshot.runId;
          const sameTerminalHistory = owner
            && owner.settled === 0
            && terminalStage(owner.stage)
            && terminalStage(stage)
            && !preservedSettled;
          if (owner && !sameRun && !sameTerminalHistory) throw new AgentRuntimeSessionBusyError();
          this.#db.query(`
            INSERT INTO fleet_session_claims(session_key, build_identity, task_id, run_id)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(session_key) DO NOTHING
          `).run(key, buildIdentity, snapshot.taskId, snapshot.runId);
          this.#addRunSession(buildIdentity, snapshot.taskId, snapshot.runId, key);
        }
      }
      if (preservedSettled && terminalStage(stage)) this.#releaseRunClaims(buildIdentity, snapshot.taskId, snapshot.runId);
    });
  }

  reconcileSettledTaskHistory(
    receipts: readonly AgentRuntimeSettledTaskReceipt[],
    runs: readonly AgentRuntimeSettledWorkerRun[],
  ): void {
    this.#assertOpen();
    const receiptsByTask = new Map<string, AgentRuntimeSettledTaskReceipt>();
    for (const receipt of receipts) {
      if (!isCompleteAgentRuntimeSettlementEvidence(receipt)) {
        throw new Error("Agent runtime task settlement evidence is incomplete");
      }
      const evidence: readonly AgentRuntimeSettledRunEvidence[] = Array.isArray(receipt.runs)
        ? receipt.runs as readonly AgentRuntimeSettledRunEvidence[]
        : [];
      const hasSettledDispatch = receipt.settledBy !== null && evidence.some(run =>
        run.runtimeId === receipt.settledBy?.runtimeId
        && run.runId === receipt.settledBy?.runId
        && run.dispatches.some(dispatch =>
          dispatch.dispatchId === receipt.settledBy?.dispatchId
          && (dispatch.state === "completed"
            || (receipt.terminalState !== "completed" && dispatch.state === "failed")))
      );
      const noDispatchReceipt = receipt.settledBy === null
        && evidence.every(run => run.dispatches.length === 0);
      if (
        typeof receipt.taskId !== "string"
        || receipt.taskId.length === 0
        || !["completed", "failed", "cancelled", "interrupted"].includes(receipt.terminalState)
        || !/^[a-f0-9]{64}$/u.test(receipt.resultHash)
        || evidence.length === 0
        || (!hasSettledDispatch && !noDispatchReceipt)
        || receiptsByTask.has(receipt.taskId)
      ) {
        throw new Error("Agent runtime task settlement receipt is invalid");
      }
      receiptsByTask.set(receipt.taskId, receipt);
    }
    const runsByTask = new Map<string, AgentRuntimeSettledWorkerRun[]>();
    for (const run of runs) {
      if (!terminalStage(run.snapshot.stage) || !receiptsByTask.has(run.snapshot.taskId)) {
        throw new Error("Agent runtime settled history does not match its task receipt");
      }
      const taskRuns = runsByTask.get(run.snapshot.taskId) ?? [];
      taskRuns.push(run);
      runsByTask.set(run.snapshot.taskId, taskRuns);
    }
    for (const [taskId, receipt] of receiptsByTask) {
      const taskRuns = runsByTask.get(taskId) ?? [];
      if (taskRuns.length !== receipt.runs.length || taskRuns.length === 0) {
        throw new Error("Agent runtime task receipt does not cover all worker history");
      }
      const matched = new Set<AgentRuntimeSettledRunEvidence>();
      for (const run of taskRuns) {
        const snapshotDomain = this.findDomainByRuntimeId(run.snapshot.runtimeId);
        const candidates = receipt.runs.filter(evidence =>
          evidence.runId === run.snapshot.runId
          && this.#sameRuntimeDomain(evidence.runtimeId, run.snapshot.runtimeId)
        );
        const evidence = candidates[0];
        if (
          run.snapshot.taskId !== taskId
          || !snapshotDomain
          || snapshotDomain.status === "released"
          || snapshotDomain.buildIdentity !== run.buildIdentity
          || candidates.length !== 1
          || !evidence
          || matched.has(evidence)
          || !settledEvidenceMatchesSnapshot(evidence, run.snapshot, (left, right) =>
            this.#sameRuntimeDomain(left, right)
          )
        ) {
          throw new Error("Agent runtime task receipt does not match worker history");
        }
        matched.add(evidence);
      }
      if (matched.size !== receipt.runs.length) throw new Error("Agent runtime task receipt contains unknown worker history");
    }
    transaction(this.#db, () => {
      for (const receipt of receiptsByTask.values()) {
        const receiptHash = settlementReceiptHash(receipt);
        const prior = this.#db.query<{
          terminal_state: string;
          result_hash: string;
          receipt_hash: string | null;
          receipt_json: string | null;
        }, SQLQueryBindings[]>(`
          SELECT terminal_state, result_hash, receipt_hash, receipt_json
          FROM fleet_settled_task_receipts WHERE task_id = ?
        `).get(receipt.taskId);
        if (prior && (
          prior.terminal_state !== receipt.terminalState
          || prior.result_hash !== receipt.resultHash
          || !canAdvanceReceipt(prior.receipt_hash, prior.receipt_json, receipt, receiptHash)
        )) {
          throw new Error("Agent runtime task settlement receipt changed");
        }
        if (this.#db.query("SELECT 1 FROM fleet_create_intents WHERE task_id = ? LIMIT 1").get(receipt.taskId)) {
          throw new Error("Agent runtime task still has a worker creation intent");
        }
        const taskRuns = runsByTask.get(receipt.taskId)!;
        const matchedStoreRuns = new Set(taskRuns.map(run =>
          JSON.stringify([run.buildIdentity, run.snapshot.taskId, run.snapshot.runId])
        ));
        for (const unsettled of this.unsettledRunsForTask(receipt.taskId)) {
          if (!matchedStoreRuns.has(JSON.stringify([
            unsettled.buildIdentity,
            unsettled.taskId,
            unsettled.runId,
          ]))) {
            throw new Error("Agent runtime task receipt omits unsettled worker history");
          }
        }
        this.#db.query(`
          INSERT INTO fleet_settled_task_receipts(task_id, terminal_state, result_hash, receipt_hash, receipt_json, recorded_at)
          VALUES (?, ?, ?, ?, ?, ?)
          ON CONFLICT(task_id) DO UPDATE SET
            receipt_hash = excluded.receipt_hash,
            receipt_json = excluded.receipt_json
        `).run(
          receipt.taskId,
          receipt.terminalState,
          receipt.resultHash,
          receiptHash,
          canonicalReceiptValue(receipt),
          Date.now(),
        );
      }
      for (const { buildIdentity, snapshot } of runs) {
        this.#recordRuntimeAlias(snapshot.runtimeId, buildIdentity);
        this.#db.query(`
          INSERT INTO fleet_runs(build_identity, runtime_id, task_id, run_id, stage, settled, updated_at)
          VALUES (?, ?, ?, ?, ?, 1, ?)
          ON CONFLICT(build_identity, task_id, run_id) DO UPDATE SET
            runtime_id = excluded.runtime_id,
            stage = excluded.stage,
            settled = 1,
            updated_at = excluded.updated_at
        `).run(buildIdentity, snapshot.runtimeId, snapshot.taskId, snapshot.runId, snapshot.stage, Date.now());
        this.#releaseRunClaims(buildIdentity, snapshot.taskId, snapshot.runId);
      }
    });
  }
  /** Update existing fleet rows and release claims without synthesizing a task settlement receipt. */
  releaseLegacyTerminalRuns(runs: readonly AgentRuntimeSettledWorkerRun[]): boolean {
    this.#assertOpen();
    if (runs.length === 0) return false;
    const taskId = runs[0]!.snapshot.taskId;
    const runKeys = new Set<string>();
    for (const { buildIdentity, snapshot } of runs) {
      const key = JSON.stringify([buildIdentity, snapshot.taskId, snapshot.runId]);
      if (!buildIdentity
        || snapshot.taskId !== taskId
        || !snapshot.runId
        || runKeys.has(key)
        || (snapshot.stage !== "exited-confirmed" && snapshot.stage !== "not-spawned")
        || snapshot.activeDispatchId !== null
        || snapshot.dispatches.some(dispatch => dispatch.state !== "completed" && dispatch.state !== "failed")
        || (snapshot.stage === "not-spawned" && (snapshot.process !== null || snapshot.dispatches.length > 0))
        || (snapshot.stage === "exited-confirmed" && snapshot.process === null)) return false;
      runKeys.add(key);
    }
    return transaction(this.#db, () => {
      if (!this.#db.query("SELECT 1 FROM fleet_task_fences WHERE task_id = ?").get(taskId)
        || this.hasCreateIntents(taskId)) return false;
      const rows = this.#db.query<RunRow, SQLQueryBindings[]>(`
        SELECT build_identity, runtime_id, task_id, run_id, stage, settled
        FROM fleet_runs WHERE task_id = ?
      `).all(taskId);
      if (rows.length !== runs.length) return false;
      for (const { buildIdentity, snapshot } of runs) {
        const row = rows.find(candidate =>
          candidate.build_identity === buildIdentity && candidate.run_id === snapshot.runId
        );
        if (!row
          || !this.#sameRuntimeDomain(row.runtime_id, snapshot.runtimeId)
          || row.stage !== snapshot.stage
          || (row.settled !== 0 && row.settled !== 1)) return false;
      }
      const outstanding = this.unsettledRunsForTask(taskId);
      if (outstanding.some(run =>
        !runKeys.has(JSON.stringify([run.buildIdentity, run.taskId, run.runId]))
      )) return false;
      for (const { buildIdentity, snapshot } of runs) {
        const row = rows.find(candidate =>
          candidate.build_identity === buildIdentity && candidate.run_id === snapshot.runId
        )!;
        if (row.settled === 0) {
          this.#db.query(`
            UPDATE fleet_runs SET runtime_id = ?, stage = ?, settled = 1, updated_at = ?
            WHERE build_identity = ? AND task_id = ? AND run_id = ? AND settled = 0
          `).run(snapshot.runtimeId, snapshot.stage, Date.now(), buildIdentity, taskId, snapshot.runId);
        }
        this.#releaseRunClaims(buildIdentity, taskId, snapshot.runId);
      }
      return true;
    });
  }
  reconcileNotSpawnedTaskReceipt(
    receipt: AgentRuntimeSettledTaskReceipt,
    expectedRun?: { readonly runtimeId: string; readonly runId: string },
  ): boolean {
    if (
      !receipt
      || typeof receipt.taskId !== "string"
      || receipt.taskId.length === 0
      || !["completed", "failed", "cancelled", "interrupted"].includes(receipt.terminalState)
      || !/^[a-f0-9]{64}$/u.test(receipt.resultHash)
      || receipt.settledBy !== null
      || !Array.isArray(receipt.runs)
      || !isCompleteAgentRuntimeSettlementEvidence(receipt)
      || receipt.runs.some(run =>
        !run
        || typeof run.runtimeId !== "string"
        || run.runtimeId.length === 0
        || typeof run.runId !== "string"
        || run.runId.length === 0
        || run.stage !== "not-spawned"
        || run.process !== null
        || !Array.isArray(run.dispatches)
        || run.dispatches.length !== 0
      )
    ) return false;
    if (expectedRun && (!expectedRun.runtimeId || !expectedRun.runId)) return false;
    return transaction(this.#db, () => {
      if (this.#db.query(`
        SELECT 1 FROM fleet_create_intents WHERE task_id = ? LIMIT 1
      `).get(receipt.taskId) !== null) return false;
      if (this.#db.query("SELECT 1 FROM fleet_task_fences WHERE task_id = ?").get(receipt.taskId) === null) {
        return false;
      }
      const receiptHash = settlementReceiptHash(receipt);
      const previous = this.#db.query<{
        terminal_state: string;
        result_hash: string;
        receipt_hash: string | null;
        receipt_json: string | null;
      }, SQLQueryBindings[]>(`
        SELECT terminal_state, result_hash, receipt_hash, receipt_json
        FROM fleet_settled_task_receipts WHERE task_id = ?
      `).get(receipt.taskId);
      if (previous && (
        previous.terminal_state !== receipt.terminalState
        || previous.result_hash !== receipt.resultHash
        || !canAdvanceReceipt(previous.receipt_hash, previous.receipt_json, receipt, receiptHash)
      )) return false;
      const runs = this.#db.query<{
        build_identity: string;
        runtime_id: string;
        run_id: string;
        stage: string;
        settled: number;
      }, SQLQueryBindings[]>(`
        SELECT build_identity, runtime_id, run_id, stage, settled
        FROM fleet_runs WHERE task_id = ? ORDER BY build_identity, run_id
      `).all(receipt.taskId);
      if (runs.length === 0 || runs.some(run =>
        !(
          (run.stage === "claimed" && run.settled === 0)
          || (run.stage === "not-spawned" && (
            run.settled === 0 || (run.settled === 1 && previous !== null)
          ))
        )
      )) return false;
      if (receipt.runs.length > 0) {
        if (runs.length !== receipt.runs.length) return false;
        if (runs.some(run => {
          const domain = this.findDomainByRuntimeId(run.runtime_id);
          const candidates = receipt.runs.filter(evidence =>
            evidence.runId === run.run_id
            && this.#sameRuntimeDomain(evidence.runtimeId, run.runtime_id)
          );
          return domain?.status === "released"
            || domain?.buildIdentity !== run.build_identity
            || candidates.length !== 1;
        })) return false;
      }
      const targets = expectedRun
        ? runs.filter(run =>
          run.run_id === expectedRun.runId
          && this.#sameRuntimeDomain(run.runtime_id, expectedRun.runtimeId)
          && this.findDomainByRuntimeId(run.runtime_id)?.buildIdentity === run.build_identity
        )
        : runs;
      if (targets.length !== (expectedRun ? 1 : runs.length)) return false;
      this.#db.query(`
        INSERT INTO fleet_settled_task_receipts(task_id, terminal_state, result_hash, receipt_hash, receipt_json, recorded_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(task_id) DO UPDATE SET
          receipt_hash = excluded.receipt_hash,
          receipt_json = excluded.receipt_json
      `).run(
        receipt.taskId,
        receipt.terminalState,
        receipt.resultHash,
        receiptHash,
        canonicalReceiptValue(receipt),
        Date.now(),
      );
      for (const run of targets) {
        this.#db.query(`
          UPDATE fleet_runs SET stage = 'not-spawned', settled = 1, updated_at = ?
          WHERE build_identity = ? AND task_id = ? AND run_id = ?
        `).run(Date.now(), run.build_identity, receipt.taskId, run.run_id);
        this.#releaseRunClaims(run.build_identity, receipt.taskId, run.run_id);
      }
      return true;
    });
  }

  hasSettledTaskReceipt(receipt: AgentRuntimeSettledTaskReceipt): boolean {
    this.#assertOpen();
    if (
      !receipt
      || typeof receipt.taskId !== "string"
      || receipt.taskId.length === 0
      || !["completed", "failed", "cancelled", "interrupted"].includes(receipt.terminalState)
      || !/^[a-f0-9]{64}$/u.test(receipt.resultHash)
      || !Array.isArray(receipt.runs)
      || !isCompleteAgentRuntimeSettlementEvidence(receipt)
      || (receipt.settledBy !== null && (
        typeof receipt.settledBy !== "object"
        || typeof receipt.settledBy.runtimeId !== "string"
        || typeof receipt.settledBy.runId !== "string"
        || typeof receipt.settledBy.dispatchId !== "string"
      ))
      || receipt.runs.some(run => !run || !Array.isArray(run.dispatches))
    ) return false;
    const hasSettledBy = receipt.settledBy === null
      ? receipt.runs.every(run => run.dispatches.length === 0)
      : receipt.runs.some(run =>
        run.runtimeId === receipt.settledBy?.runtimeId
        && run.runId === receipt.settledBy?.runId
        && run.dispatches.some((dispatch: AgentRuntimeSettledRunEvidence["dispatches"][number]) =>
          dispatch.dispatchId === receipt.settledBy?.dispatchId
          && (dispatch.state === "completed"
            || (receipt.terminalState !== "completed" && dispatch.state === "failed")))
      );
    if (!hasSettledBy) return false;
    const saved = this.#db.query<{
      terminal_state: string;
      result_hash: string;
      receipt_hash: string | null;
    }, SQLQueryBindings[]>(`
      SELECT terminal_state, result_hash, receipt_hash FROM fleet_settled_task_receipts WHERE task_id = ?
    `).get(receipt.taskId);
    return saved?.terminal_state === receipt.terminalState
      && saved.result_hash === receipt.resultHash
      && saved.receipt_hash === settlementReceiptHash(receipt)
      && !this.hasCreateIntents(receipt.taskId)
      && this.unsettledRunsForTask(receipt.taskId).length === 0;
  }




  sealTask(taskId: string): void {
    this.#assertOpen();
    transaction(this.#db, () => {
      this.#db.query("INSERT INTO fleet_task_fences(task_id, created_at) VALUES (?, ?) ON CONFLICT(task_id) DO NOTHING")
        .run(taskId, Date.now());
      const unstarted = this.#db.query<{ build_identity: string; runtime_id: string; run_id: string }, SQLQueryBindings[]>(`
        SELECT build_identity, runtime_id, run_id FROM fleet_runs r
        WHERE task_id = ? AND stage = 'claimed' AND settled = 0
          AND NOT EXISTS (
            SELECT 1 FROM fleet_create_intents i
            WHERE i.build_identity = r.build_identity AND i.task_id = r.task_id AND i.run_id = r.run_id
          )
      `).all(taskId);
      for (const run of unstarted) {
        this.#db.query(`
          UPDATE fleet_runs SET stage = 'not-spawned', settled = 0, updated_at = ?
          WHERE build_identity = ? AND task_id = ? AND run_id = ?
        `).run(Date.now(), run.build_identity, taskId, run.run_id);
      }
    });
  }

  isTaskSealed(taskId: string): boolean {
    this.#assertOpen();
    return this.#db.query("SELECT 1 FROM fleet_task_fences WHERE task_id = ?").get(taskId) !== null;
  }

  hasCreateIntents(taskId?: string, buildIdentity?: string): boolean {
    this.#assertOpen();
    if (taskId !== undefined && buildIdentity !== undefined) {
      return this.#db.query("SELECT 1 FROM fleet_create_intents WHERE task_id = ? AND build_identity = ? LIMIT 1")
        .get(taskId, buildIdentity) !== null;
    }
    if (taskId !== undefined) return this.#db.query("SELECT 1 FROM fleet_create_intents WHERE task_id = ? LIMIT 1").get(taskId) !== null;
    if (buildIdentity !== undefined) return this.#db.query("SELECT 1 FROM fleet_create_intents WHERE build_identity = ? LIMIT 1").get(buildIdentity) !== null;
    return this.#db.query("SELECT 1 FROM fleet_create_intents LIMIT 1").get() !== null;
  }
  createIntentDomains(taskId?: string): readonly string[] {
    this.#assertOpen();
    const query = taskId === undefined
      ? this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
        "SELECT DISTINCT build_identity FROM fleet_create_intents ORDER BY build_identity",
      )
      : this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
        "SELECT DISTINCT build_identity FROM fleet_create_intents WHERE task_id = ? ORDER BY build_identity",
      );
    return (taskId === undefined ? query.all() : query.all(taskId)).map(row => row.build_identity);
  }

  runDomainsForTask(taskId: string): readonly string[] {
    this.#assertOpen();
    return [...new Set(this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(`
      SELECT DISTINCT r.build_identity FROM fleet_runs r
      WHERE r.task_id = ? AND (
        r.settled = 0 OR r.stage NOT IN ('exited-confirmed', 'not-spawned')
        OR EXISTS (
          SELECT 1 FROM fleet_session_claims c
          WHERE c.build_identity = r.build_identity AND c.task_id = r.task_id AND c.run_id = r.run_id
        )
      )
      ORDER BY r.build_identity
    `).all(taskId).map(row => row.build_identity))];
  }
  unsettledRunsForTask(taskId: string): readonly AgentRuntimeRunIdentity[] {
    this.#assertOpen();
    const rows = this.#db.query<{
      build_identity: string;
      runtime_id: string;
      task_id: string;
      run_id: string;
      stage: string;
      settled: number;
    }, SQLQueryBindings[]>(`
      SELECT r.build_identity, r.runtime_id, r.task_id, r.run_id, r.stage, r.settled
      FROM fleet_runs r
      WHERE r.task_id = ? AND (
        r.settled = 0 OR r.stage NOT IN ('exited-confirmed', 'not-spawned')
        OR EXISTS (
          SELECT 1 FROM fleet_session_claims c
          WHERE c.build_identity = r.build_identity AND c.task_id = r.task_id AND c.run_id = r.run_id
        )
      )
      ORDER BY r.build_identity, r.run_id
    `).all(taskId);
    return rows.map(row => ({
      buildIdentity: row.build_identity,
      runtimeId: row.runtime_id,
      taskId: row.task_id,
      runId: row.run_id,
      stage: row.stage as AgentRuntimeRunIdentity["stage"],
      settled: row.settled === 1,
    }));
  }


  isDomainDrained(buildIdentity: string): boolean {
    this.#assertOpen();
    const pending = this.#db.query("SELECT 1 FROM fleet_create_intents WHERE build_identity = ? LIMIT 1").get(buildIdentity);
    if (pending) return false;
    const unfinished = this.#db.query(`
      SELECT 1 FROM fleet_runs WHERE build_identity = ? AND (settled = 0 OR stage NOT IN ('exited-confirmed', 'not-spawned')) LIMIT 1
    `).get(buildIdentity);
    if (unfinished) return false;
    const claims = this.#db.query("SELECT 1 FROM fleet_session_claims WHERE build_identity = ? LIMIT 1").get(buildIdentity);
    return claims === null;
  }

  runtimeIdsForTask(taskId: string): readonly string[] {
    this.#assertOpen();
    return [...new Set(this.#db.query<{ runtime_id: string }, SQLQueryBindings[]>(
      "SELECT runtime_id FROM fleet_runs WHERE task_id = ? ORDER BY runtime_id",
    ).all(taskId).map(row => row.runtime_id))];
  }

  markDomainReleased(buildIdentity: string): void {
    this.#assertOpen();
    if (!this.isDomainDrained(buildIdentity)) throw new Error("Agent runtime domain still owns unsettled work");
    this.#db.query("UPDATE fleet_domains SET status = 'released' WHERE build_identity = ?").run(buildIdentity);
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#db.close();
  }

  #recordRuntimeAlias(runtimeId: string, buildIdentity: string): void {
    const prior = this.#db.query<{ build_identity: string }, SQLQueryBindings[]>(
      "SELECT build_identity FROM fleet_runtime_aliases WHERE runtime_id = ?",
    ).get(runtimeId);
    if (prior && prior.build_identity !== buildIdentity) throw new Error("Agent runtime ID is already assigned to another domain");
    this.#db.query(`
      INSERT INTO fleet_runtime_aliases(runtime_id, build_identity) VALUES (?, ?)
      ON CONFLICT(runtime_id) DO NOTHING
    `).run(runtimeId, buildIdentity);
  }

  #addRunSession(buildIdentity: string, taskId: string, runId: string, sessionKey: string): void {
    this.#db.query(`
      INSERT INTO fleet_run_sessions(session_key, build_identity, task_id, run_id)
      VALUES (?, ?, ?, ?)
      ON CONFLICT(session_key, build_identity, task_id, run_id) DO NOTHING
    `).run(sessionKey, buildIdentity, taskId, runId);
  }

  #cleanupSettledClaims(sessionKeys: readonly string[]): void {
    for (const sessionKey of sessionKeys) {
      const owner = this.#db.query<RunRow, SQLQueryBindings[]>(`
        SELECT r.build_identity, r.runtime_id, r.task_id, r.run_id, r.stage, r.settled
        FROM fleet_session_claims c
        JOIN fleet_runs r
          ON r.build_identity = c.build_identity AND r.task_id = c.task_id AND r.run_id = c.run_id
        WHERE c.session_key = ?
      `).get(sessionKey);
      if (owner?.settled === 1 && terminalStage(owner.stage)) {
        this.#releaseRunClaims(owner.build_identity, owner.task_id, owner.run_id);
      }
    }
  }

  #releaseRunClaims(buildIdentity: string, taskId: string, runId: string): void {
    const keys = new Set([
      ...this.#db.query<{ session_key: string }, SQLQueryBindings[]>(`
        SELECT session_key FROM fleet_run_sessions
        WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).all(buildIdentity, taskId, runId).map(row => row.session_key),
      ...this.#db.query<{ session_key: string }, SQLQueryBindings[]>(`
        SELECT session_key FROM fleet_session_claims
        WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).all(buildIdentity, taskId, runId).map(row => row.session_key),
    ]);
    this.#db.query(`
      DELETE FROM fleet_run_sessions WHERE build_identity = ? AND task_id = ? AND run_id = ?
    `).run(buildIdentity, taskId, runId);
    for (const sessionKey of keys) {
      const owner = this.#db.query<{ build_identity: string; task_id: string; run_id: string }, SQLQueryBindings[]>(`
        SELECT build_identity, task_id, run_id FROM fleet_session_claims WHERE session_key = ?
      `).get(sessionKey);
      if (!owner) continue;
      const ownerRun = this.#db.query<{ stage: string; settled: number }, SQLQueryBindings[]>(`
        SELECT stage, settled FROM fleet_runs WHERE build_identity = ? AND task_id = ? AND run_id = ?
      `).get(owner.build_identity, owner.task_id, owner.run_id);
      const ownerIsReleased = owner.build_identity === buildIdentity
        && owner.task_id === taskId
        && owner.run_id === runId;
      const ownerWasAlreadySettled = ownerRun?.settled === 1 && terminalStage(ownerRun.stage);
      if (!ownerIsReleased && !ownerWasAlreadySettled) continue;
      const next = this.#db.query<{
        build_identity: string;
        task_id: string;
        run_id: string;
      }, SQLQueryBindings[]>(`
        SELECT s.build_identity, s.task_id, s.run_id
        FROM fleet_run_sessions s
        JOIN fleet_runs r
          ON r.build_identity = s.build_identity AND r.task_id = s.task_id AND r.run_id = s.run_id
        WHERE s.session_key = ? AND (r.settled = 0 OR r.stage NOT IN ('exited-confirmed', 'not-spawned'))
        ORDER BY r.updated_at, s.build_identity, s.task_id, s.run_id
        LIMIT 1
      `).get(sessionKey);
      if (next) {
        this.#db.query(`
          UPDATE fleet_session_claims
          SET build_identity = ?, task_id = ?, run_id = ?
          WHERE session_key = ?
        `).run(next.build_identity, next.task_id, next.run_id, sessionKey);
      } else {
        this.#db.query("DELETE FROM fleet_session_claims WHERE session_key = ?").run(sessionKey);
      }
    }
  }

  #assertOpen(): void {
    if (this.#closed) throw new Error("Agent runtime fleet store is closed");
  }
}
