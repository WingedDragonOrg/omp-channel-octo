import { existsSync } from "node:fs";
import { processAlive, queryProcess, queryProcessGroup } from "../omp/process.ts";
import { getAgentRuntimeBuildIdentity } from "./aot-runtime.ts";
import {
  AGENT_RUNTIME_SESSION_BUSY_CODE,
  AgentRuntimeFleetStore,
  isCompleteAgentRuntimeSettlementEvidence,
  AgentRuntimeSessionBusyError,
  type AgentRuntimeDomainRecord,
  type AgentRuntimeRunIdentity,
  type AgentRuntimeSessionClaimInput,
  type AgentRuntimeSettledRunEvidence,
  type AgentRuntimeSettledTaskReceipt,
  type AgentRuntimeSettledWorkerRun,
} from "./agent-runtime-fleet-store.ts";
import {
  AGENT_RUNTIME_SUPERSEDED_CODE,
  AgentRuntimeSupersededError,
  agentRuntimeDomainPaths,
  connectAgentRuntime,
  ensureAgentRuntime,
  inspectAgentRuntimeManifest,
  readAgentRuntimeWorkerSnapshots,
  type AgentRuntimeLaunchOptions,
  type EnsureAgentRuntimeResult,
} from "./agent-runtime.ts";
import type { AgentRuntimeTaskSealSnapshot, AgentRuntimeWorkerSnapshot } from "./agent-runtime-protocol.ts";

const LEGACY_BUILD_IDENTITY = "legacy";
const CREATE_INTENT_WAIT_MS = 30_000;

export type AgentRuntimeFleetOptions = Omit<AgentRuntimeLaunchOptions, "runtimeBuildIdentity" | "fleetStorePath">;

export interface AgentRuntimeFleet {
  readonly current: EnsureAgentRuntimeResult;
  all(): readonly EnsureAgentRuntimeResult[];
  byRuntimeId(runtimeId: string): EnsureAgentRuntimeResult | undefined;
  sameRuntimeDomain(runtimeIdA: string, runtimeIdB: string): boolean;
  claimSession(input: Omit<AgentRuntimeSessionClaimInput, "runtimeId">): Promise<void>;
  unsettledRunsForTask(taskId: string): readonly AgentRuntimeRunIdentity[];
  isTaskReceiptSettled(receipt: AgentRuntimeSettledTaskReceipt): boolean;
  releaseSession(input: {
    readonly runtimeId: string;
    readonly taskId: string;
    readonly runId: string;
    readonly receipt: AgentRuntimeSettledTaskReceipt;
  }): Promise<boolean>;
  /** Releases untracked legacy claims only after every dispatch is complete and every worker exit is confirmed. */
  releaseLegacyTerminalTask(taskId: string): Promise<boolean>;
  sealTask(taskId: string): Promise<readonly AgentRuntimeTaskSealSnapshot[]>;
  drainRetired(): Promise<void>;
  disconnect(): Promise<void>;
}

class AgentRuntimeFleetController implements AgentRuntimeFleet {
  readonly current: EnsureAgentRuntimeResult;
  readonly #options: AgentRuntimeFleetOptions;
  readonly #currentBuildIdentity: string;
  readonly #store: AgentRuntimeFleetStore;
  readonly #connections: Map<string, EnsureAgentRuntimeResult>;
  #closed = false;

  constructor(
    options: AgentRuntimeFleetOptions,
    currentBuildIdentity: string,
    store: AgentRuntimeFleetStore,
    connections: Map<string, EnsureAgentRuntimeResult>,
    current: EnsureAgentRuntimeResult,
  ) {
    this.#options = options;
    this.#currentBuildIdentity = currentBuildIdentity;
    this.#store = store;
    this.#connections = connections;
    this.current = current;
  }

  all(): readonly EnsureAgentRuntimeResult[] {
    if (this.#closed) return [];
    const current = this.#connections.get(this.#currentBuildIdentity);
    return [
      ...(current?.client.connected ? [current] : []),
      ...[...this.#connections.entries()]
        .filter(([identity, result]) => identity !== this.#currentBuildIdentity && result.client.connected)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([, result]) => result),
    ];
  }

  byRuntimeId(runtimeId: string): EnsureAgentRuntimeResult | undefined {
    if (this.#closed) return undefined;
    const domain = this.#store.findDomainByRuntimeId(runtimeId);
    if (!domain || domain.status === "released") return undefined;
    const result = this.#connections.get(domain.buildIdentity);
    return result?.client.connected ? result : undefined;
  }

  sameRuntimeDomain(runtimeIdA: string, runtimeIdB: string): boolean {
    if (this.#closed || !runtimeIdA || !runtimeIdB) return false;
    const domainA = this.#store.findDomainByRuntimeId(runtimeIdA);
    const domainB = this.#store.findDomainByRuntimeId(runtimeIdB);
    return Boolean(
      domainA
      && domainB
      && domainA.status !== "released"
      && domainB.status !== "released"
      && domainA.buildIdentity === domainB.buildIdentity
    );
  }
  unsettledRunsForTask(taskId: string): readonly AgentRuntimeRunIdentity[] {
    this.#assertOpen();
    return this.#store.unsettledRunsForTask(taskId);
  }
  isTaskReceiptSettled(receipt: AgentRuntimeSettledTaskReceipt): boolean {
    if (this.#closed || !isValidSettlementReceipt(receipt)) return false;
    return this.#store.hasSettledTaskReceipt(receipt);
  }



  async claimSession(input: Omit<AgentRuntimeSessionClaimInput, "runtimeId">): Promise<void> {
    this.#assertOpen();
    if (!this.current.client.connected) throw new Error("Current agent runtime is unavailable");
    this.#store.claimSession({ ...input, runtimeId: this.current.client.runtimeId }, this.#currentBuildIdentity);
  }

  async releaseSession(input: {
    readonly runtimeId: string;
    readonly taskId: string;
    readonly runId: string;
    readonly receipt: AgentRuntimeSettledTaskReceipt;
  }): Promise<boolean> {
    this.#assertOpen();
    const receipt = input.receipt;
    if (
      !receipt
      || receipt.taskId !== input.taskId
      || !isValidSettlementReceipt(receipt)
      || (receipt.runs.length > 0
        && !receipt.runs.some(run =>
          run.runId === input.runId && this.sameRuntimeDomain(run.runtimeId, input.runtimeId)
        ))
    ) return false;
    const candidate = this.#store.unsettledRunsForTask(input.taskId).some(run =>
      run.runId === input.runId && this.sameRuntimeDomain(run.runtimeId, input.runtimeId)
    );
    if (!candidate) return this.#store.hasSettledTaskReceipt(receipt);
    try {
      await this.sealTask(input.taskId);
    } catch {
      return false;
    }
    if (this.#store.hasCreateIntents(input.taskId)) return false;
    const runs = await this.#taskWorkerRuns(input.taskId);
    if (!runs) return false;
    if (runs.length === 0) {
      return this.#store.reconcileNotSpawnedTaskReceipt(receipt, {
        runtimeId: input.runtimeId,
        runId: input.runId,
      });
    }
    if (runs.length !== receipt.runs.length) return false;
    const matchedEvidence = new Set<AgentRuntimeSettledRunEvidence>();
    for (const { snapshot } of runs) {
      const candidates = receipt.runs.filter(evidence =>
        evidence.runId === snapshot.runId
        && this.sameRuntimeDomain(evidence.runtimeId, snapshot.runtimeId)
      );
      const evidence = candidates[0];
      if (
        snapshot.taskId !== receipt.taskId
        || candidates.length !== 1
        || !evidence
        || matchedEvidence.has(evidence)
        || !matchesSettledEvidence(evidence, snapshot, (left, right) =>
          this.sameRuntimeDomain(left, right)
        )
      ) return false;
      matchedEvidence.add(evidence);
    }
    if (matchedEvidence.size !== receipt.runs.length) return false;
    if (this.#store.unsettledRunsForTask(input.taskId).some(run => !runs.some(candidate =>
      candidate.buildIdentity === run.buildIdentity
      && candidate.snapshot.taskId === run.taskId
      && candidate.snapshot.runId === run.runId
    ))) return false;
    if (!receiptCoversDispatchHistory(
      receipt,
      runs.map(({ snapshot }) => snapshot),
      (left, right) => this.sameRuntimeDomain(left, right),
    )) return false;
    for (const { snapshot } of runs) {
      if (snapshot.stage !== "exited-confirmed" && snapshot.stage !== "not-spawned") return false;
      if (!await confirmsWorkerExit(snapshot)) return false;
    }
    try {
      this.#store.reconcileSettledTaskHistory([receipt], runs);
      return true;
    } catch {
      return false;
    }
  }
  /**
   * Release receiptless legacy claims after the caller confirms terminal task and channel state.
   * Dispatch outcomes are preserved; only completed/failed dispatches and confirmed exits qualify.
   */
  async releaseLegacyTerminalTask(taskId: string): Promise<boolean> {
    this.#assertOpen();
    if (!taskId) return false;
    if (this.#store.unsettledRunsForTask(taskId).length === 0) return true;
    try {
      this.#store.sealTask(taskId);
      await this.#waitForCreateIntents(taskId);
    } catch {
      return false;
    }
    if (this.#store.hasCreateIntents(taskId)) return false;
    const runs = await this.#taskWorkerRuns(taskId);
    if (!runs || runs.length === 0) return false;
    const runKeys = new Set(runs.map(run =>
      JSON.stringify([run.buildIdentity, run.snapshot.taskId, run.snapshot.runId])
    ));
    if (runKeys.size !== runs.length) return false;
    const outstanding = this.#store.unsettledRunsForTask(taskId);
    if (outstanding.some(candidate => !runs.some(run =>
      run.buildIdentity === candidate.buildIdentity
      && run.snapshot.runId === candidate.runId
      && this.sameRuntimeDomain(candidate.runtimeId, run.snapshot.runtimeId)
    ))) return false;
    for (const { snapshot } of runs) {
      if (snapshot.botUid !== this.#options.botUid
        || snapshot.taskId !== taskId
        || snapshot.activeDispatchId !== null
        || (snapshot.stage !== "exited-confirmed" && snapshot.stage !== "not-spawned")
        || snapshot.dispatches.some(dispatch =>
          dispatch.dispatchId !== taskId
          || (dispatch.state !== "completed" && dispatch.state !== "failed"))
        || (snapshot.stage === "not-spawned" && (snapshot.process !== null || snapshot.dispatches.length > 0))
        || (snapshot.stage === "exited-confirmed" && snapshot.process === null)) return false;
      if (snapshot.stage === "exited-confirmed" && !await confirmsWorkerExit(snapshot)) return false;
    }
    try {
      return this.#store.releaseLegacyTerminalRuns(runs);
    } catch {
      return false;
    }
  }

  async sealTask(taskId: string): Promise<readonly AgentRuntimeTaskSealSnapshot[]> {
    this.#assertOpen();
    // This durable fence is written before waiting for creates or sending cancellation to any domain.
    this.#store.sealTask(taskId);
    await this.#waitForCreateIntents(taskId);
    const domains = this.#store.runDomainsForTask(taskId);
    const sealed: AgentRuntimeTaskSealSnapshot[] = [];
    for (const buildIdentity of domains) {
      const result = await this.#connectionForDomain(buildIdentity);
      if (!result) throw new Error(`Agent runtime domain ${buildIdentity} is unavailable; task remains sealed`);
      const snapshot = await result.client.sealTask(taskId);
      if (snapshot.taskId !== taskId) throw new Error("Agent runtime returned a mismatched task seal");
      for (const worker of snapshot.workers) {
        if (worker.taskId !== taskId || worker.runtimeId !== result.handle.runtimeId) {
          throw new Error("Agent runtime returned a worker owned by another domain");
        }
        this.#store.updateRunStage({
          buildIdentity,
          runtimeId: worker.runtimeId,
          taskId: worker.taskId,
          runId: worker.runId,
          stage: worker.stage,
        });
      }
      sealed.push(snapshot);
    }
    return sealed;
  }

  async drainRetired(): Promise<void> {
    this.#assertOpen();
    const domains = this.#store.listDomains().filter(domain =>
      domain.buildIdentity !== this.#currentBuildIdentity
      && (domain.status === "draining" || domain.status === "retired"),
    );
    for (const domain of domains) await this.#drainDomain(domain);
  }

  async disconnect(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const clients = [...this.#connections.values()].map(result => result.client.disconnect());
    this.#connections.clear();
    await Promise.allSettled(clients);
    this.#store.close();
  }

  async #waitForCreateIntents(taskId: string): Promise<void> {
    const deadline = Date.now() + CREATE_INTENT_WAIT_MS;
    let nextProbe = 0;
    while (this.#store.hasCreateIntents(taskId)) {
      const identities = this.#store.createIntentDomains(taskId);
      for (const identity of identities) {
        const result = await this.#connectionForDomain(identity);
        if (!result) throw new Error(`Agent runtime create intent in ${identity} cannot be observed; task remains sealed`);
        if (Date.now() >= nextProbe) await result.client.listWorkers();
      }
      if (Date.now() >= deadline) throw new Error("Agent runtime worker creation did not settle; task remains sealed");
      nextProbe = Date.now() + 250;
      await Bun.sleep(25);
    }
  }

  async #connectionForDomain(buildIdentity: string): Promise<EnsureAgentRuntimeResult | undefined> {
    const known = this.#connections.get(buildIdentity);
    if (known?.client.connected) return known;
    const domain = this.#store.getDomain(buildIdentity);
    if (!domain || domain.status === "released") return undefined;
    let result: EnsureAgentRuntimeResult;
    if (buildIdentity === LEGACY_BUILD_IDENTITY) {
      const manifest = await inspectAgentRuntimeManifest(domain.manifestPath);
      if (manifest?.running) {
        result = await connectAgentRuntime({
          stateDir: this.#options.stateDir,
          botUid: this.#options.botUid,
          runtimeBuildIdentity: LEGACY_BUILD_IDENTITY,
        });
      } else if (existsSync(domain.ledgerPath)) {
        result = await ensureAgentRuntime({
          ...this.#options,
          runtimeBuildIdentity: LEGACY_BUILD_IDENTITY,
          fleetStorePath: this.#store.path,
        });
      } else {
        return undefined;
      }
    } else if (buildIdentity === this.#currentBuildIdentity) {
      result = await ensureAgentRuntime({
        ...this.#options,
        runtimeBuildIdentity: buildIdentity,
        fleetStorePath: this.#store.path,
      });
    } else {
      const manifest = await inspectAgentRuntimeManifest(domain.manifestPath);
      if (!manifest?.running) return undefined;
      result = await connectAgentRuntime({
        stateDir: this.#options.stateDir,
        botUid: this.#options.botUid,
        runtimeBuildIdentity: buildIdentity,
      });
    }
    await this.#syncDomain(buildIdentity, result);
    this.#connections.set(buildIdentity, result);
    return result;
  }

  async #syncDomain(buildIdentity: string, result: EnsureAgentRuntimeResult): Promise<void> {
    await syncDomain(this.#store, buildIdentity, this.#options.cliEnv, result);
  }

  async #taskWorkerRuns(taskId: string): Promise<AgentRuntimeSettledWorkerRun[] | undefined> {
    const runs: AgentRuntimeSettledWorkerRun[] = [];
    for (const domain of this.#store.listDomains()) {
      const connected = this.#connections.get(domain.buildIdentity);
      let snapshots: readonly AgentRuntimeWorkerSnapshot[];
      try {
        snapshots = connected?.client.connected
          ? await connected.client.listWorkers()
          : await readAgentRuntimeWorkerSnapshots(domain.ledgerPath, this.#options.botUid);
      } catch {
        return undefined;
      }
      for (const snapshot of snapshots) {
        if (snapshot.taskId !== taskId) continue;
        if (snapshot.botUid !== this.#options.botUid) return undefined;
        runs.push({ buildIdentity: domain.buildIdentity, snapshot });
      }
    }
    return runs;
  }

  async #drainDomain(domain: AgentRuntimeDomainRecord): Promise<void> {
    if (!this.#store.isDomainDrained(domain.buildIdentity)) {
      throw new Error(`Agent runtime domain ${domain.buildIdentity} still owns unsettled workers or sessions`);
    }
    const result = this.#connections.get(domain.buildIdentity);
    if (result?.client.connected) {
      const workers = await result.client.listWorkers();
      for (const worker of workers) {
        if (!await confirmsWorkerExit(worker)) {
          throw new Error(`Agent runtime domain ${domain.buildIdentity} still has a worker process group`);
        }
      }
      await result.handle.shutdown();
      await result.client.disconnect();
      this.#connections.delete(domain.buildIdentity);
    } else {
      const manifest = await inspectAgentRuntimeManifest(domain.manifestPath);
      if (manifest?.running) {
        throw new Error(`Agent runtime domain ${domain.buildIdentity} is running but cannot be connected`);
      }
      if (domain.runtimePid !== undefined) {
        const process = await queryProcess(domain.runtimePid);
        if (process || processAlive(domain.runtimePid)) {
          throw new Error(`Agent runtime domain ${domain.buildIdentity} still has a runtime process or its PID identity cannot be confirmed`);
        }
      }
      for (const worker of await readAgentRuntimeWorkerSnapshots(domain.ledgerPath, this.#options.botUid)) {
        if (!await confirmsWorkerExit(worker)) {
          throw new Error(`Agent runtime domain ${domain.buildIdentity} still has a worker process group`);
        }
      }
      if (result) {
        await result.client.disconnect().catch(() => {});
        this.#connections.delete(domain.buildIdentity);
      }
    }
    this.#store.markDomainReleased(domain.buildIdentity);
  }

  #assertOpen(): void {
    if (this.#closed) throw new Error("Agent runtime fleet is disconnected");
  }
}

async function reconcileOfflineCreateIntents(
  store: AgentRuntimeFleetStore,
  targetBuildIdentity: string,
  botUid: string,
): Promise<void> {
  for (const buildIdentity of store.createIntentDomains().filter(identity => identity !== targetBuildIdentity)) {
    const domain = store.getDomain(buildIdentity);
    if (domain === undefined) continue;
    let snapshots: readonly AgentRuntimeWorkerSnapshot[];
    try {
      snapshots = await readAgentRuntimeWorkerSnapshots(domain.ledgerPath, botUid);
    } catch {
      continue;
    }
    const intents = store.createIntents(buildIdentity);
    for (const intent of intents) {
      const matches = snapshots.filter(snapshot =>
        snapshot.taskId === intent.taskId && snapshot.runId === intent.runId);
      if (matches.length !== 1) continue;
      const observed = matches[0]!;
      if (observed.botUid !== botUid
        || observed.activeDispatchId !== null
        || observed.dispatches.length !== 0) continue;
      let terminal = observed;
      if (observed.stage === "not-spawned") {
        if (observed.process !== null) continue;
      } else {
        if (observed.process === null) continue;
        if (observed.stage !== "exited-confirmed") {
          terminal = { ...observed, stage: "exited-confirmed" };
        }
        if (!await confirmsWorkerExit(terminal)) continue;
      }
      store.reconcileOfflineCreateIntent(buildIdentity, terminal);
    }
  }
}
function receiptCoversDispatchHistory(
  receipt: AgentRuntimeSettledTaskReceipt,
  snapshots: readonly AgentRuntimeWorkerSnapshot[],
  sameRuntimeDomain: (runtimeIdA: string, runtimeIdB: string) => boolean,
): boolean {
  const settledBy = receipt.settledBy;
  if (settledBy === null) return snapshots.every(snapshot => snapshot.dispatches.length === 0);
  const settledByRun = snapshots.find(snapshot =>
    snapshot.runId === settledBy.runId
    && sameRuntimeDomain(snapshot.runtimeId, settledBy.runtimeId)
  );
  if (
    !settledByRun
    || settledByRun.stage !== "exited-confirmed"
    || !settledByRun.dispatches.some(dispatch =>
      dispatch.dispatchId === settledBy.dispatchId
      && (dispatch.state === "completed"
        || (receipt.terminalState !== "completed" && dispatch.state === "failed"))
    )
  ) return false;
  const isSettledByRun = (snapshot: AgentRuntimeWorkerSnapshot): boolean =>
    snapshot.runId === settledByRun.runId
    && sameRuntimeDomain(snapshot.runtimeId, settledByRun.runtimeId);
  return snapshots.every(snapshot => snapshot.dispatches.every(dispatch =>
    dispatch.state !== "unknown"
    || (
      !isSettledByRun(snapshot)
      && settledByRun.dispatches.some(settled =>
        settled.dispatchId === dispatch.dispatchId
        && (settled.state === "completed" || settled.state === "failed")
      )
    )
  ));
}
async function confirmsWorkerExit(snapshot: AgentRuntimeWorkerSnapshot): Promise<boolean> {
  if (snapshot.stage === "not-spawned") {
    return snapshot.process === null && snapshot.dispatches.length === 0;
  }
  if (snapshot.stage !== "exited-confirmed" || !snapshot.process) return false;
  const processInfo = snapshot.process;
  const current = await queryProcess(processInfo.pid).catch(() => undefined);
  if (current || processAlive(processInfo.pid)) return false;
  const members = await queryProcessGroup(processInfo.pgid).catch(() => undefined);
  if (!members) return false;
  return members.length === 0;
}

function matchesSettledEvidence(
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

function isValidSettlementReceipt(receipt: AgentRuntimeSettledTaskReceipt): boolean {
  if (
    !receipt
    || typeof receipt.taskId !== "string"
    || receipt.taskId.length === 0
    || !["completed", "failed", "cancelled", "interrupted"].includes(receipt.terminalState)
    || !/^[a-f0-9]{64}$/u.test(receipt.resultHash)
    || !Array.isArray(receipt.runs)
    || !isCompleteAgentRuntimeSettlementEvidence(receipt)
    || (receipt.runs.length === 0 && receipt.settledBy !== null)
    || (receipt.settledBy !== null && (
      typeof receipt.settledBy !== "object"
      || typeof receipt.settledBy.runtimeId !== "string"
      || typeof receipt.settledBy.runId !== "string"
      || typeof receipt.settledBy.dispatchId !== "string"
    ))
  ) return false;
  const runKeys = new Set<string>();
  let settledByFound = receipt.settledBy === null;
  for (const run of receipt.runs) {
    if (
      !run
      || !run.runtimeId
      || !run.runId
      || !["exited-confirmed", "not-spawned"].includes(run.stage)
      || !Array.isArray(run.dispatches)
      || (run.stage === "not-spawned" && (run.process !== null || run.dispatches.length !== 0))
      || (run.stage === "exited-confirmed"
        && (!run.process || !Number.isSafeInteger(run.process.pid) || run.process.pid <= 0
          || !Number.isSafeInteger(run.process.pgid) || run.process.pgid <= 0
          || typeof run.process.identity !== "string" || run.process.identity.length === 0))
    ) return false;
    if (receipt.settledBy === null && run.dispatches.length !== 0) return false;
    const runKey = JSON.stringify([run.runtimeId, run.runId]);
    if (runKeys.has(runKey)) return false;
    runKeys.add(runKey);
    const dispatchIds = new Set<string>();
    for (const dispatch of run.dispatches) {
      if (
        !dispatch
        || typeof dispatch.dispatchId !== "string"
        || dispatch.dispatchId.length === 0
        || !["completed", "failed", "unknown"].includes(dispatch.state)
        || dispatchIds.has(dispatch.dispatchId)
      ) return false;
      dispatchIds.add(dispatch.dispatchId);
      if (
        receipt.settledBy !== null
        && run.runtimeId === receipt.settledBy.runtimeId
        && run.runId === receipt.settledBy.runId
        && dispatch.dispatchId === receipt.settledBy.dispatchId
        && (dispatch.state === "completed"
          || (receipt.terminalState !== "completed" && dispatch.state === "failed"))
      ) settledByFound = true;
  }
  }
  return settledByFound;
}


export async function ensureAgentRuntimeFleet(options: AgentRuntimeFleetOptions): Promise<AgentRuntimeFleet> {
  const buildIdentity = getAgentRuntimeBuildIdentity();
  const currentPaths = agentRuntimeDomainPaths(options.stateDir, options.botUid, buildIdentity);
  const store = new AgentRuntimeFleetStore(currentPaths.fleetStorePath);
  const connections = new Map<string, EnsureAgentRuntimeResult>();
  try {
    const legacyPaths = agentRuntimeDomainPaths(options.stateDir, options.botUid, LEGACY_BUILD_IDENTITY);
    store.registerDomain({
      buildIdentity: LEGACY_BUILD_IDENTITY,
      runtimeDir: legacyPaths.runtimeDir,
      manifestPath: legacyPaths.manifestPath,
      ledgerPath: legacyPaths.ledgerPath,
      legacy: true,
    });
    if (store.currentBuildIdentity() !== LEGACY_BUILD_IDENTITY
      && store.getDomain(LEGACY_BUILD_IDENTITY)?.status === "starting") {
      store.setDomainStatus(LEGACY_BUILD_IDENTITY, "retired");
    }
    const legacyDomain = store.getDomain(LEGACY_BUILD_IDENTITY)!;
    store.registerDomain({
      buildIdentity,
      runtimeDir: currentPaths.runtimeDir,
      manifestPath: currentPaths.manifestPath,
      ledgerPath: currentPaths.ledgerPath,
      legacy: false,
    });
    if (legacyDomain.status !== "released") {
      const legacyWorkers = await readAgentRuntimeWorkerSnapshots(legacyDomain.ledgerPath, options.botUid);
      for (const worker of legacyWorkers) store.importWorkerSnapshot(LEGACY_BUILD_IDENTITY, worker);
      if (existsSync(legacyDomain.manifestPath) || existsSync(legacyDomain.ledgerPath)) {
        try {
          const manifest = await inspectAgentRuntimeManifest(legacyDomain.manifestPath);
          const legacy = manifest?.running
            ? await connectAgentRuntime({
              stateDir: options.stateDir,
              botUid: options.botUid,
              runtimeBuildIdentity: LEGACY_BUILD_IDENTITY,
            })
            : await ensureAgentRuntime({
              ...options,
              runtimeBuildIdentity: LEGACY_BUILD_IDENTITY,
              fleetStorePath: currentPaths.fleetStorePath,
            });
          await syncDomain(store, LEGACY_BUILD_IDENTITY, options.cliEnv, legacy);
          connections.set(LEGACY_BUILD_IDENTITY, legacy);
        } catch {
          // Preserve imported exact-session claims; an unreachable legacy runtime does not block publishing the new domain.
        }
      }
    }

    for (const domain of store.listDomains()) {
      if (domain.buildIdentity === buildIdentity || domain.buildIdentity === LEGACY_BUILD_IDENTITY || domain.status === "released") continue;
      try {
        const manifest = await inspectAgentRuntimeManifest(domain.manifestPath);
        if (!manifest?.running || manifest.botUid !== options.botUid) continue;
        const connected = await connectAgentRuntime({
          stateDir: options.stateDir,
          botUid: options.botUid,
          runtimeBuildIdentity: domain.buildIdentity,
        });
        await syncDomain(store, domain.buildIdentity, options.cliEnv, connected);
        connections.set(domain.buildIdentity, connected);
      } catch {
        // Unreachable domains keep their durable session claims; only exact terminal ledger evidence settles creates.
      }
    }
    const previousCurrent = store.currentBuildIdentity();
    const switching = previousCurrent === buildIdentity ? undefined : store.beginVersionSwitch(buildIdentity);
    let current: EnsureAgentRuntimeResult | undefined;
    try {
      current = await ensureAgentRuntime({
        ...options,
        runtimeBuildIdentity: buildIdentity,
        fleetStorePath: currentPaths.fleetStorePath,
      });
      await syncDomain(store, buildIdentity, options.cliEnv, current);
      if (switching) {
        await reconcileOfflineCreateIntents(store, buildIdentity, options.botUid);
        store.publishVersionSwitch(buildIdentity);
      }
      connections.set(buildIdentity, current);
    } catch (error) {
      if (switching) store.rollbackVersionSwitch(buildIdentity, switching.previousCurrent);
      if (current) {
        await current.client.disconnect().catch(() => {});
      }
      throw error;
    }
    if (!current) throw new Error("Agent runtime current domain is unavailable");

    for (const domain of store.listDomains()) {
      if (domain.buildIdentity === buildIdentity || domain.status === "released" || connections.has(domain.buildIdentity)) continue;
      try {
        const manifest = await inspectAgentRuntimeManifest(domain.manifestPath);
        if (!manifest?.running || manifest.botUid !== options.botUid) continue;
        const connected = await connectAgentRuntime({
          stateDir: options.stateDir,
          botUid: options.botUid,
          runtimeBuildIdentity: domain.buildIdentity,
        });
        await syncDomain(store, domain.buildIdentity, options.cliEnv, connected);
        connections.set(domain.buildIdentity, connected);
      } catch {
        // Persisted but unreachable domains remain unavailable; runtimeId routing must fail closed.
      }
    }

    return new AgentRuntimeFleetController(options, buildIdentity, store, connections, current);
  } catch (error) {
    await Promise.allSettled([...connections.values()].map(result => result.client.disconnect()));
    store.close();
    throw error;
  }
}

async function syncDomain(
  store: AgentRuntimeFleetStore,
  buildIdentity: string,
  cliEnv: AgentRuntimeLaunchOptions["cliEnv"],
  result: EnsureAgentRuntimeResult,
): Promise<void> {
  store.updateDomainRuntime(
    buildIdentity,
    result.handle.runtimeId,
    result.client.protocolVersion,
    result.handle.pid,
    result.handle.processIdentity,
  );
  await result.client.updateCliEnv(cliEnv);
  for (const snapshot of await result.client.listWorkers()) {
    if (snapshot.runtimeId !== result.handle.runtimeId) throw new Error("Agent runtime worker ledger has a mismatched runtime identity");
    store.importWorkerSnapshot(buildIdentity, snapshot);
  }
}

export {
  AGENT_RUNTIME_SESSION_BUSY_CODE,
  AGENT_RUNTIME_SUPERSEDED_CODE,
  AgentRuntimeSessionBusyError,
  AgentRuntimeSupersededError,
};
export type {
  AgentRuntimeRunIdentity,
  AgentRuntimeSettledRunEvidence,
  AgentRuntimeSettledTaskReceipt,
} from "./agent-runtime-fleet-store.ts";
