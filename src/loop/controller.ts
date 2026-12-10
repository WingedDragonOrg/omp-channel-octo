import type { ChatTarget } from "../contracts.ts";
import type { ChannelStore } from "../store/index.ts";
import { LoopThreadBindings } from "./thread-bindings.ts";
import { renderLoopInput } from "./render.ts";
import type { LoopBinding, LoopInput, LoopReadPort, LoopTaskKey, LoopTaskRoute, LoopTaskRouteEnding } from "./types.ts";
import type { LoopJudge } from "./decision.ts";

const SCAN_INTERVAL_MS = 60_000;
const SCAN_FAILURE_NOTIFY_AFTER = 3;

export type LoopDeliveryOutcome = "accepted" | "not-accepted" | "unknown";

export interface LoopControllerOptions {
  readonly store: ChannelStore;
  readonly read: LoopReadPort;
  readonly botUid: string;
  readonly judge?: LoopJudge;
  readonly validateTarget: (binding: LoopBinding, target: ChatTarget, signal: AbortSignal) => Promise<void>;
  readonly deliver: (
    input: LoopInput,
    binding: LoopBinding,
    target: ChatTarget,
    text: string,
    guard: () => boolean,
    beforeWorkerSteer: () => boolean,
    beforeTaskAccept: () => boolean,
    onWorkerSteerAccepted: () => void,
  ) => Promise<LoopDeliveryOutcome>;
  readonly isStopping: () => boolean;
  readonly notifyFault: (binding: LoopBinding) => Promise<void>;
  readonly notifyScanFault: (binding: LoopBinding) => Promise<void>;
}


interface LoopDestination {
  target: ChatTarget;
  route: LoopTaskRoute | null;
  ending: LoopTaskRouteEnding | null;
  key: LoopTaskKey | null;
}

/** An ending fact stops child routing only while it still describes the current route version. */
function endingApplies(ending: LoopTaskRouteEnding | null, route: LoopTaskRoute | null): boolean {
  return route !== null
    && ending !== null
    && ending.threadChannelId === route.threadChannelId
    && ending.routeVersion === route.version;
}

function sameBinding(left: LoopBinding | null, right: LoopBinding | null): boolean {
  return left === null
    ? right === null
    : right !== null
      && left.workspaceId === right.workspaceId
      && left.version === right.version;
}

function bindingKey(binding: LoopBinding): string {
  return `${binding.botUid}:${binding.groupId}:${binding.workspaceId}`;
}

function sameLoopInputEvidence(left: LoopInput, right: LoopInput): boolean {
  return left.id === right.id
    && left.botUid === right.botUid
    && left.groupId === right.groupId
    && left.workspaceId === right.workspaceId
    && left.bindingVersion === right.bindingVersion
    && left.kind === right.kind
    && left.taskId === right.taskId
    && JSON.stringify(left.tasks) === JSON.stringify(right.tasks)
    && JSON.stringify(left.previous) === JSON.stringify(right.previous)
    && left.target?.channelType === right.target?.channelType
    && left.target?.channelId === right.target?.channelId;
}


interface PreparedLoopDelivery {
  input: LoopInput;
  binding: LoopBinding;
  destination: LoopDestination;
}

export class LoopController {
  readonly threads: LoopThreadBindings;

  private readonly abortController = new AbortController();
  private readonly bindingOperations = new Set<Promise<unknown>>();
  private readonly activeScans = new Map<string, Promise<void>>();
  private readonly scanNotifications = new Set<Promise<void>>();
  private readonly scanFailures = new Map<string, {
    binding: LoopBinding;
    consecutive: number;
    notified: boolean;
  }>();
  private readonly bindingGenerations = new Map<string, number>();
  private readonly workspaceReadTails = new Map<string, Promise<void>>();
  private readonly deliveryFailures = new Set<string>();
  private started = false;
  private stopping = false;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private cycle: Promise<void> | undefined;
  private delivery: Promise<void> | undefined;
  private deliveryRequested = false;
  private stopPromise: Promise<void> | undefined;

  constructor(private readonly options: LoopControllerOptions) {
    this.threads = new LoopThreadBindings(options.store, options.read, options.botUid);
  }

  /** Called after old worker process groups have been recovered, before normal delivery starts. */
  async recover(): Promise<void> {
    await this.threads.recover();
    for (const input of this.options.store.listLoopInputs(this.options.botUid)) {
      if (input.state !== "intent") continue;
      if (input.target !== null && this.hasConfirmedAcceptance(input, input.target)) {
        this.options.store.markLoopInputDelivered(input.id);
      } else {
        this.options.store.markLoopInputUnknown(input.id);
      }
    }
  }

  start(): void {
    if (this.started || this.stopping || this.options.isStopping()) return;
    this.started = true;
    void this.runCycle().catch(() => {});
  }

  async bind(
    groupId: string,
    selector: string,
    signal?: AbortSignal,
  ): Promise<{ binding: LoopBinding; changed: boolean }> {
    const generation = (this.bindingGenerations.get(groupId) ?? 0) + 1;
    this.bindingGenerations.set(groupId, generation);
    const operation = this.bindAndDeliver(groupId, selector, generation, signal);
    this.bindingOperations.add(operation);
    try {
      return await operation;
    } finally {
      this.bindingOperations.delete(operation);
    }
  }

  async stop(): Promise<void> {
    if (this.stopPromise) return this.stopPromise;
    this.stopPromise = this.stopInternal();
    return this.stopPromise;
  }

  private async stopInternal(): Promise<void> {
    this.stopping = true;
    this.started = false;
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.abortController.abort(new Error("Loop controller stopped"));
    await Promise.allSettled([
      ...(this.cycle === undefined ? [] : [this.cycle]),
      ...(this.delivery === undefined ? [] : [this.delivery]),
      ...this.bindingOperations,
      ...this.activeScans.values(),
    ]);
    await Promise.allSettled(this.scanNotifications);
  }


  private signal(external?: AbortSignal): AbortSignal {
    return external === undefined
      ? this.abortController.signal
      : AbortSignal.any([this.abortController.signal, external]);
  }
  private serializeWorkspaceRead<T>(
    groupId: string,
    workspaceId: string,
    operation: () => Promise<T>,
  ): Promise<T> {
    const key = JSON.stringify([this.options.botUid, groupId, workspaceId]);
    const previous = this.workspaceReadTails.get(key) ?? Promise.resolve();
    const running = previous.then(operation, operation);
    const tail = running.then(() => {}, () => {});
    this.workspaceReadTails.set(key, tail);
    void tail.then(() => {
      if (this.workspaceReadTails.get(key) === tail) this.workspaceReadTails.delete(key);
    });
    return running;
  }

  private async bindAndDeliver(
    groupId: string,
    selector: string,
    generation: number,
    externalSignal?: AbortSignal,
  ): Promise<{ binding: LoopBinding; changed: boolean }> {
    const signal = this.signal(externalSignal);
    if (signal.aborted || this.stopping || this.options.isStopping()) {
      throw signal.reason ?? new Error("Loop binding cancelled");
    }
    const observed = this.options.store.getLoopBinding(this.options.botUid, groupId);
    const workspace = await this.options.read.resolveWorkspace(selector, signal);
    if (this.bindingGenerations.get(groupId) !== generation) {
      throw new Error("更新的绑定请求已开始；本次结果未应用。");
    }
    if (signal.aborted || this.stopping || this.options.isStopping()) {
      throw signal.reason ?? new Error("Loop binding cancelled");
    }
    const result = await this.serializeWorkspaceRead(groupId, workspace.workspaceId, async () => {
      if (this.bindingGenerations.get(groupId) !== generation) {
        throw new Error("更新的绑定请求已开始；本次结果未应用。");
      }
      if (signal.aborted || this.stopping || this.options.isStopping()) {
        throw signal.reason ?? new Error("Loop binding cancelled");
      }
      const tasks = await this.options.read.listTasks(workspace.workspaceId, signal);
      if (this.bindingGenerations.get(groupId) !== generation) {
        throw new Error("更新的绑定请求已开始；本次结果未应用。");
      }
      if (signal.aborted || this.stopping || this.options.isStopping()) {
        throw signal.reason ?? new Error("Loop binding cancelled");
      }
      const current = this.options.store.getLoopBinding(this.options.botUid, groupId);
      if (!sameBinding(observed, current)) {
        throw new Error("绑定读取期间当前 workspace 已变化；本次结果未应用，请重试。");
      }
      const bound = this.options.store.bindLoopWorkspace(
        this.options.botUid,
        groupId,
        workspace,
        tasks,
      );
      if (!bound.changed) this.options.store.commitLoopScan(bound.binding, tasks);
      return bound;
    });
    void this.drainPendingInputs().catch(() => this.logDeliveryFailure(result.binding));
    return result;
  }

  private runCycle(): Promise<void> {
    if (this.cycle !== undefined) return this.cycle;
    if (this.stopping || !this.started || this.options.isStopping()) return Promise.resolve();
    const operation = this.scanAndDeliver();
    this.cycle = operation;
    void operation.then(
      () => {
        if (this.cycle !== operation) return;
        this.cycle = undefined;
        this.scheduleNextScan();
      },
      () => {
        if (this.cycle !== operation) return;
        this.cycle = undefined;
        this.scheduleNextScan();
      },
    );
    return operation;
  }

  private async scanAndDeliver(): Promise<void> {
    const signal = this.abortController.signal;
    for (const binding of this.options.store.listLoopBindings(this.options.botUid)) {
      if (signal.aborted || this.stopping || this.options.isStopping()) return;
      const key = bindingKey(binding);
      if (this.activeScans.has(key)) continue;
      const operation = this.scanBinding(binding);
      this.activeScans.set(key, operation);
      void operation.then(
        () => {
          if (this.activeScans.get(key) === operation) this.activeScans.delete(key);
        },
        () => {
          if (this.activeScans.get(key) === operation) this.activeScans.delete(key);
        },
      );
    }
    void this.drainPendingInputs().catch(() => {});
  }

  private async scanBinding(binding: LoopBinding): Promise<void> {
    const signal = this.abortController.signal;
    const key = bindingKey(binding);
    try {
      const committed = await this.serializeWorkspaceRead(binding.groupId, binding.workspaceId, async () => {
        if (
          signal.aborted
          || this.stopping
          || this.options.isStopping()
          || !sameBinding(binding, this.options.store.getLoopBinding(this.options.botUid, binding.groupId))
        ) return false;
        const tasks = await this.options.read.listTasks(binding.workspaceId, signal);
        if (
          signal.aborted
          || this.stopping
          || this.options.isStopping()
          || !sameBinding(binding, this.options.store.getLoopBinding(this.options.botUid, binding.groupId))
        ) return false;
        return this.options.store.commitLoopScan(binding, tasks);
      });
      if (!committed) return;
      this.scanFailures.delete(key);
      void this.drainPendingInputs().catch(() => {});
    } catch {
      if (signal.aborted || this.stopping || this.options.isStopping()) return;
      if (!sameBinding(binding, this.options.store.getLoopBinding(this.options.botUid, binding.groupId))) return;
      const episode = this.scanFailures.get(key);
      const current = episode !== undefined && sameBinding(episode.binding, binding)
        ? episode
        : { binding, consecutive: 0, notified: false };
      current.consecutive = Math.min(SCAN_FAILURE_NOTIFY_AFTER, current.consecutive + 1);
      this.scanFailures.set(key, current);
      if (current.consecutive !== SCAN_FAILURE_NOTIFY_AFTER || current.notified) return;
      current.notified = true;
      const notification = Promise.resolve()
        .then(() => this.options.notifyScanFault(binding))
        .catch(() => {
          if (
            this.scanFailures.get(key) === current
            && sameBinding(current.binding, binding)
            && sameBinding(binding, this.options.store.getLoopBinding(this.options.botUid, binding.groupId))
          ) current.notified = false;
        });
      this.scanNotifications.add(notification);
      void notification.then(() => this.scanNotifications.delete(notification));
    }
  }

  private drainPendingInputs(): Promise<void> {
    if (this.delivery !== undefined) {
      this.deliveryRequested = true;
      return this.delivery;
    }
    if (this.stopping || this.options.isStopping()) return Promise.resolve();
    const operation = Promise.resolve().then(async () => {
      do {
        this.deliveryRequested = false;
        await this.deliverPendingInputs();
      } while (this.deliveryRequested && !this.stopping && !this.options.isStopping());
    });
    this.delivery = operation;
    void operation.then(
      () => {
        if (this.delivery !== operation) return;
        this.delivery = undefined;
        if (this.deliveryRequested && !this.stopping && !this.options.isStopping()) {
          this.deliveryRequested = false;
          void this.drainPendingInputs().catch(() => {});
        }
      },
      () => {
        if (this.delivery === operation) this.delivery = undefined;
      },
    );
    return operation;
  }

  private scheduleNextScan(): void {
    if (this.stopping || !this.started || this.options.isStopping() || this.timer !== undefined) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.runCycle().catch(() => {});
    }, SCAN_INTERVAL_MS);
    this.timer.unref();
  }


  private async deliverPendingInputs(): Promise<void> {
    for (const pending of this.options.store.listLoopInputs(this.options.botUid)) {
      if (this.stopping || this.options.isStopping() || this.abortController.signal.aborted) return;
      const prepared = await this.preparePendingInput(pending.id);
      if (prepared === null) continue;
      const { input, binding, destination } = prepared;
      const routes = new Map<string, string>();
      const endedRoutes = new Map<string, string>();
      for (const task of input.tasks) {
        const key = {
          botUid: input.botUid,
          groupId: input.groupId,
          workspaceId: input.workspaceId,
          taskId: task.taskId,
        };
        const route = this.options.store.getLoopTaskRoute(key);
        if (route !== null) routes.set(task.taskId, route.threadChannelId);
        const ending = this.options.store.getLoopTaskRouteEnding(key);
        if (endingApplies(ending, route)) endedRoutes.set(task.taskId, route!.threadChannelId);
      }
      const text = renderLoopInput(input, destination.target, routes, endedRoutes);
      const beforeWorkerSteer = (): boolean => this.claimIntent(input, destination.target, binding, destination);
      const beforeTaskAccept = (): boolean => this.claimIntent(input, destination.target, binding, destination);
      let steerAccepted = false;
      let outcome: LoopDeliveryOutcome;
      try {
        outcome = await this.options.deliver(
          input,
          binding,
          destination.target,
          text,
          () => this.guard(input, binding, destination),
          beforeWorkerSteer,
          beforeTaskAccept,
          () => { steerAccepted = true; },
        );
      } catch {
        const current = this.options.store.getLoopInput(input.id);
        if (
          current?.state === "pending"
          && (steerAccepted || this.hasConfirmedAcceptance(current, destination.target))
          && this.options.store.claimLoopInputIntent(input.id, destination.target)
        ) {
          this.options.store.markLoopInputDelivered(input.id);
          this.deliveryFailures.delete(bindingKey(binding));
          continue;
        }
        if (current?.state === "intent") {
          if (steerAccepted || (
            current.target !== null
            && this.hasConfirmedAcceptance(current, current.target)
          )) {
            this.options.store.markLoopInputDelivered(input.id);
          } else {
            this.options.store.markLoopInputUnknown(input.id);
            this.logDeliveryFailure(binding);
          }
        } else {
          this.logDeliveryFailure(binding);
        }
        continue;
      }
      const current = this.options.store.getLoopInput(input.id);
      if (current?.state === "pending" && (steerAccepted || outcome === "accepted")) {
        if (this.options.store.claimLoopInputIntent(input.id, destination.target)) {
          this.options.store.markLoopInputDelivered(input.id);
          this.deliveryFailures.delete(bindingKey(binding));
        }
        continue;
      }
      if (current?.state === "pending" && outcome === "unknown") {
        if (this.options.store.claimLoopInputIntent(input.id, destination.target)) {
          this.options.store.markLoopInputUnknown(input.id);
          this.logDeliveryFailure(binding);
        }
        continue;
      }
      if (current?.state !== "intent") continue;
      if (steerAccepted || outcome === "accepted") {
        this.deliveryFailures.delete(bindingKey(binding));
        this.options.store.markLoopInputDelivered(input.id);
      } else if (outcome === "not-accepted") {
        this.options.store.markLoopInputPending(input.id);
      } else {
        this.logDeliveryFailure(binding);
        this.options.store.markLoopInputUnknown(input.id);
      }
    }
  }

  private async preparePendingInput(id: string): Promise<PreparedLoopDelivery | null> {
    const signal = this.abortController.signal;
    const shouldStop = (): boolean => this.stopping || this.options.isStopping() || signal.aborted;
    while (!shouldStop()) {
      const input = this.options.store.prepareLoopInput(id);
      if (input === null) return null;
      const binding = this.options.store.getLoopBinding(input.botUid, input.groupId);
      if (
        binding === null
        || binding.workspaceId !== input.workspaceId
        || binding.version !== input.bindingVersion
      ) return null;
      let destination = this.destination(input);
      const messageId = this.messageId(input);
      const acceptedTask = this.options.store.getTaskByMessageId(input.botUid, destination.target, messageId);
      const commandState = this.options.store.getCommandClaimState(input.botUid, destination.target, messageId);
      if (acceptedTask !== null || commandState === "completed") {
        if (this.options.store.claimLoopInputIntent(input.id, destination.target)) {
          this.options.store.markLoopInputDelivered(input.id);
        }
        return null;
      }
      if (commandState === "pending") {
        if (this.options.store.claimLoopInputIntent(input.id, destination.target)) {
          this.options.store.markLoopInputUnknown(input.id);
        }
        return null;
      }

      try {
        await this.options.validateTarget(binding, destination.target, signal);
      } catch {
        if (shouldStop()) return null;
        if (this.guard(input, binding, destination)) {
          await this.notifyInputFault(input, binding);
          return null;
        }
      }
      if (shouldStop()) return null;
      if (!this.guard(input, binding, destination)) {
        const currentBinding = this.options.store.getLoopBinding(input.botUid, input.groupId);
        if (!sameBinding(binding, currentBinding)) return null;
        const updated = this.destination(input);
        if (
          updated.target.channelType === destination.target.channelType
          && updated.target.channelId === destination.target.channelId
          && updated.route?.version === destination.route?.version
        ) return null;
        destination = updated;
        try {
          await this.options.validateTarget(binding, destination.target, signal);
        } catch {
          if (shouldStop()) return null;
          if (this.guard(input, binding, destination)) await this.notifyInputFault(input, binding);
          return null;
        }
        if (shouldStop()) return null;
      }
      if (!this.guard(input, binding, destination)) return null;


      let decision: "wake" | "skip" | "unknown" = "wake";
      if (this.options.judge !== undefined) {
        try {
          decision = await this.options.judge(input, signal);
        } catch {
          decision = "unknown";
        }
      }
      if (shouldStop()) return null;
      const refreshedInput = this.options.store.prepareLoopInput(input.id);
      if (refreshedInput === null) return null;
      if (!sameLoopInputEvidence(input, refreshedInput)) continue;
      if (!this.guard(refreshedInput, binding, destination)) continue;
      if (refreshedInput.state !== "pending") return null;

      const acceptedAfterJudgment = this.options.store.getTaskByMessageId(
        refreshedInput.botUid,
        destination.target,
        messageId,
      );
      const commandAfterJudgment = this.options.store.getCommandClaimState(
        refreshedInput.botUid,
        destination.target,
        messageId,
      );
      if (acceptedAfterJudgment !== null || commandAfterJudgment === "completed") {
        if (this.options.store.claimLoopInputIntent(refreshedInput.id, destination.target)) {
          this.options.store.markLoopInputDelivered(refreshedInput.id);
        }
        return null;
      }
      if (commandAfterJudgment === "pending") {
        if (this.options.store.claimLoopInputIntent(refreshedInput.id, destination.target)) {
          this.options.store.markLoopInputUnknown(refreshedInput.id);
        }
        return null;
      }

      if (decision === "skip") {
        if (this.options.store.markLoopInputSuperseded(refreshedInput, destination.target)) return null;
        continue;
      }
      return { input: refreshedInput, binding, destination };
    }
    return null;
  }

  private destination(input: LoopInput): LoopDestination {
    if (input.taskId === null) {
      return {
        target: { channelType: 2, channelId: input.groupId },
        route: null,
        ending: null,
        key: null,
      };
    }
    const key: LoopTaskKey = {
      botUid: input.botUid,
      groupId: input.groupId,
      workspaceId: input.workspaceId,
      taskId: input.taskId,
    };
    const route = this.options.store.getLoopTaskRoute(key);
    const ending = this.options.store.getLoopTaskRouteEnding(key);
    return {
      target: route === null || endingApplies(ending, route)
        ? { channelType: 2, channelId: input.groupId }
        : { channelType: 5, channelId: route.threadChannelId },
      route,
      ending,
      key,
    };
  }

  private guard(input: LoopInput, binding: LoopBinding, destination: LoopDestination): boolean {
    if (this.stopping || this.options.isStopping() || this.abortController.signal.aborted) return false;
    const currentBinding = this.options.store.getLoopBinding(input.botUid, input.groupId);
    if (!sameBinding(binding, currentBinding)) return false;
    if (!this.options.store.isLoopInputObserved(input)) return false;
    if (destination.key === null) return true;
    const currentRoute = this.options.store.getLoopTaskRoute(destination.key);
    if (
      currentRoute?.version !== destination.route?.version
      || currentRoute?.threadChannelId !== destination.route?.threadChannelId
    ) return false;
    const currentEnding = this.options.store.getLoopTaskRouteEnding(destination.key);
    return endingApplies(currentEnding, currentRoute) === endingApplies(destination.ending, destination.route);
  }

  private claimIntent(
    input: LoopInput,
    target: ChatTarget,
    binding: LoopBinding,
    destination: LoopDestination,
  ): boolean {
    if (!this.guard(input, binding, destination)) return false;
    return this.options.store.claimLoopInputIntent(input.id, target);
  }

  private async notifyInputFault(input: LoopInput, binding: LoopBinding): Promise<void> {
    const relatedFault = this.options.store.listLoopInputs(this.options.botUid).some((candidate) =>
      candidate.id !== input.id
      && candidate.faultNotified
      && candidate.botUid === input.botUid
      && candidate.groupId === input.groupId
      && candidate.workspaceId === input.workspaceId
      && candidate.taskId === input.taskId);
    const changed = this.options.store.markLoopInputFault(input.id, true);
    if (!changed || relatedFault) return;
    try {
      await this.options.notifyFault(binding);
    } catch {
      // The durable input remains pending; another input in the same fault episode will not spam.
    }
  }

  private logDeliveryFailure(binding: LoopBinding): void {
    const key = bindingKey(binding);
    if (this.deliveryFailures.has(key)) return;
    this.deliveryFailures.add(key);
    console.error(`[loop] input delivery failed group=${binding.groupId} workspace=${binding.workspaceId}`);
  }

  private messageId(input: LoopInput): string {
    return `loop:${input.id}`;
  }

  private hasConfirmedAcceptance(input: LoopInput, target: ChatTarget): boolean {
    const messageId = this.messageId(input);
    return this.options.store.getTaskByMessageId(input.botUid, target, messageId) !== null
      || this.options.store.getCommandClaimState(input.botUid, target, messageId) === "completed";
  }
}
