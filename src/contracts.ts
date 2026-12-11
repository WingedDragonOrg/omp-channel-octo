import type { ExecutionEvent, ExecutionSnapshot } from "./cards/execution-tracker.ts";
import type { CommitContent } from "./cards/commit-content.ts";
import type { ProjectSessionState } from "./session/project-session.ts";
import type { DecisionsConfig, DecisionFetch } from "./references/types.ts";
import type { LoopReadPort } from "./loop/types.ts";
import type { DiscoveryRemote } from "./discovery/remote.ts";
import type { WatchCollector, WatchJudge } from "./watch/types.ts";
import type { WatchSourceFactory } from "./watch/source-types.ts";
import type { LockHandle } from "./runtime/bot-lock.ts";
import type { ScheduleClock } from "./scheduler/types.ts";

export interface ChatTarget {
  channelId: string;
  channelType: 1 | 2 | 5;
}

export type ThreadListenLevel = "off" | "merge" | "task";

export type InboundAttachmentKind = "image" | "file" | "audio" | "video";

/**
 * One downloadable object carried by an inbound message. `url` is always an absolute
 * http/https URL; relative or otherwise unusable references never produce an entry.
 */
export interface InboundAttachment {
  url: string;
  kind: InboundAttachmentKind;
  /** Client-declared name; empty when the client sent none. */
  name: string;
  /** Client-declared byte size; `0` when unknown. Only used for the pre-download size check. */
  size: number;
  /** Client-declared duration in seconds for audio/video; `0` when unknown. */
  durationSeconds: number;
}

/**
 * Text of the message a reply quotes, taken from the payload the client embedded in
 * `reply`. Quoted media never lives here: it is merged into `InboundMessage.attachments`
 * so the normal download and prompt blocks apply to it.
 */
export interface InboundQuote {
  /** Display name of the quoted message's sender, as the quoting client rendered it. */
  senderName: string;
  text: string;
}

/** One attachment download performed by the transport. */
export interface AttachmentDownload {
  url: string;
  path: string;
  maxBytes: number;
  signal?: AbortSignal;
}

export interface InboundMessage extends ChatTarget {
  messageId: string;
  senderId: string;
  /** Text extractable from this message; empty for media without caption. */
  text: string;
  mentionedUserIds: string[];
  /** Attachments carried by this message, already filtered to absolute http/https URLs. */
  attachments: InboundAttachment[];
  /**
   * Message this one replies to, as the client quoted it; `null` when it is not a reply.
   * The quoted media is merged into `attachments`, so only its text needs a separate field.
   */
  quoted: InboundQuote | null;
  /** True when the message yields usable input: non-empty text or at least one attachment. */
  supported: boolean;
  /**
   * Per-channel monotonic WuKongIM sequence of this message. `0` means the
   * transport could not decode one, and such messages never participate in
   * group history accounting.
   */
  messageSeq: number;
  /** Server send time in epoch milliseconds; `0` means unknown. */
  messageTimestamp: number;
}

/**
 * Delivery choice for a message that arrives while its chat already runs a task:
 * `steer` injects it into the running OMP turn, `queue` runs it after that turn yields.
 */
export type ChatAppendMode = "steer" | "queue";

export interface BotIdentity {
  uid: string;
  name: string;
  /** Owner private-chat UID returned by Bot registration, when available. */
  ownerUid?: string;
}

export interface SendReceipt {
  messageId?: string;
}

/**
 * Capability tier an Octo card frame needs: `octo/v1` carries display elements and local
 * actions, `octo/v2` adds `Action.Submit` and `Input.*`.
 */
export type CardProfile = "octo/v1" | "octo/v2";

/** One Octo interactive card message (raw type 17) with its authoritative plain text. */
export interface CardFrame {
  card: Record<string, unknown>;
  plain: string;
  profile: CardProfile;
}

/** A `card_action` event: one answered click on a card this Bot sent. */
export interface BotCardAction {
  messageId: string;
  channelType: 1 | 2 | 5;
  /** Consumer-side channel id: the peer uid in a DM, the channel itself in groups/threads. */
  channelId: string;
  actionId: string;
  operatorUid: string;
  inputs: Record<string, string>;
}

/**
 * One entry of this Bot's event queue. Event types the channel does not consume stay
 * addressable so they can be acknowledged instead of redelivered forever.
 */
export type BotEvent =
  | { eventId: number; kind: "card_action"; action: BotCardAction }
  | { eventId: number; kind: "other" };

export interface BotEventFetch {
  /** Exclusive cursor: the read returns events with a strictly greater id. */
  afterEventId: number;
  limit: number;
  /** Long-poll hold in seconds; `0` reads once and answers immediately. */
  waitSeconds: number;
  signal?: AbortSignal;
}

/** Attachment descriptor of one history message; `url` is always an absolute http(s) link. */
export interface HistoryMessageAttachment {
  kind: InboundAttachmentKind;
  name: string;
  size: number;
  url: string;
}

/**
 * One message of a group/thread channel history window. `attachments` carries the absolute
 * download references of media-bearing messages (added 2026-09-20); absent means none/unknown.
 * An attachment-bearing message with empty text is a full history entry in its own right.
 */
export interface HistoryMessage {
  seq: number;
  senderId: string;
  text: string;
  timestamp: number;
  attachments?: HistoryMessageAttachment[];
}

/**
 * Server-side channel history page request. `untilSeq === 0` means "the newest
 * `limit` messages"; otherwise the page covers `[sinceSeq, untilSeq)` starting
 * at `sinceSeq` and is truncated by `limit` (WuKongIM `pull_mode=1`).
 */
export interface HistoryFetch {
  sinceSeq: number;
  untilSeq: number;
  limit: number;
  signal?: AbortSignal;
}

/** Retry knob for `deleteThread`; see the method's doc comment. */
export interface DeleteThreadOptions {
  freshConnection?: boolean;
}

export interface InboundReceipt {
  ackReady: Promise<void>;
}

export interface ChannelTransport {
  initialize(): Promise<BotIdentity>;
  start(
    onMessage: (message: InboundMessage) => InboundReceipt,
    onOnline: () => void,
  ): Promise<void>;
  /** Group/thread history page; rejects when the server call fails. */
  fetchGroupMessages(target: ChatTarget, fetch: HistoryFetch): Promise<HistoryMessage[]>;
  /** Downloads one inbound attachment to `path`; returns the stored byte count. */
  downloadAttachment(request: AttachmentDownload): Promise<number>;
  /** Best-effort Octo server-side transcription of a saved audio file; `null` when unavailable. */
  transcribeAudio(path: string, signal?: AbortSignal): Promise<string | null>;
  /** Fetches current group/thread context; `signal` cancels the bounded HTTP request. */
  getGroupContext(target: ChatTarget, signal?: AbortSignal): Promise<GroupContext | null>;
  updateGroupContext(
    target: ChatTarget,
    content: string,
    signal?: AbortSignal,
  ): Promise<{ version: number }>;
  getGroupInfo(groupId: string, signal?: AbortSignal): Promise<GroupInfo>;
  /** Group-level 免@ decision as the server computes it; rejects when the call fails. */
  getGroupMentionPref(groupId: string, signal?: AbortSignal): Promise<GroupMentionPref>;
  getGroupMembers(groupId: string, signal?: AbortSignal): Promise<GroupMember[]>;
  /** Display identity of one user by uid; rejects when the server cannot resolve it. */
  getUserInfo(uid: string, signal?: AbortSignal): Promise<UserInfo>;
  updateGroupInfo(
    groupId: string,
    patch: GroupInfoPatch,
    signal?: AbortSignal,
  ): Promise<void>;
  listThreads(groupId: string, signal?: AbortSignal): Promise<ThreadSummary[]>;
  createThread(groupId: string, name: string, signal?: AbortSignal): Promise<ThreadSummary>;
  getThread(groupId: string, shortId: string, signal?: AbortSignal): Promise<ThreadSummary>;
  getThreadMembers(groupId: string, shortId: string, signal?: AbortSignal): Promise<GroupMember[]>;
  joinThread(groupId: string, shortId: string, signal?: AbortSignal): Promise<void>;
  leaveThread(groupId: string, shortId: string, signal?: AbortSignal): Promise<void>;
  /**
   * Deletes one thread. `freshConnection` is the retry knob: it makes the call spend a
   * connection of its own instead of a pooled one, so a retry after a transient server
   * failure cannot run on the connection the failed attempt used.
   */
  deleteThread(
    groupId: string,
    shortId: string,
    signal?: AbortSignal,
    options?: DeleteThreadOptions,
  ): Promise<void>;
  /**
   * Archives one thread. The server call is idempotent — archiving an already-archived thread
   * answers success — and any message sent into the thread afterwards reactivates it, so callers
   * archive only after the chat's own output has been delivered.
   */
  archiveThread(groupId: string, shortId: string, signal?: AbortSignal): Promise<void>;
  sendFile(
    target: ChatTarget,
    path: string,
    kind: "image" | "file",
    clientMsgNo: string,
    signal?: AbortSignal,
  ): Promise<SendReceipt>;
  sendText(
    target: ChatTarget,
    text: string,
    clientMsgNo: string,
    signal?: AbortSignal,
    mention?: TextMention,
  ): Promise<SendReceipt>;
  editText(
    target: ChatTarget,
    messageId: string,
    text: string,
    signal?: AbortSignal,
    mention?: TextMention,
  ): Promise<void>;
  sendTyping(target: ChatTarget, signal?: AbortSignal): Promise<void>;
  sendProgressCard(
    target: ChatTarget,
    progress: ProgressCard,
    clientMsgNo: string,
    signal?: AbortSignal,
  ): Promise<SendReceipt | null>;
  /**
   * Edits one remote progress card. For the same remote card, `cardSeq` MUST increase strictly
   * with every edit and continue increasing across process restarts.
   */
  editProgressCard(
    target: ChatTarget,
    messageId: string,
    progress: ProgressCard,
    cardSeq: number,
    signal?: AbortSignal,
  ): Promise<void>;
  /** Sends one card frame; `null` when the deployment profile cannot carry it. */
  sendCard(
    target: ChatTarget,
    frame: CardFrame,
    clientMsgNo: string,
    signal?: AbortSignal,
  ): Promise<SendReceipt | null>;
  /**
   * Edits a card this Bot sent; rejects when the frame cannot be carried. For the same remote
   * card, `cardSeq` MUST increase strictly with every edit and continue increasing across process
   * restarts.
   */
  editCard(
    target: ChatTarget,
    messageId: string,
    frame: CardFrame,
    cardSeq: number,
    signal?: AbortSignal,
  ): Promise<void>;
  /** Reads this Bot's event queue; `null` when the deployment has no Bot event endpoint. */
  fetchBotEvents(fetch: BotEventFetch): Promise<BotEvent[] | null>;
  /** Acknowledges one processed event so the server stops redelivering it. */
  ackBotEvent(eventId: number, signal?: AbortSignal): Promise<void>;
  stop(): Promise<void>;
}
export interface GroupContext {
  present: boolean;
  content: string;
  version: number;
  updatedAt: string | null;
  updatedBy: string;
}

export interface GroupInfo {
  groupId: string;
  name: string;
  notice: string;
  creator: string;
  status: number;
  createdAt: string;
}

export interface GroupInfoPatch {
  name?: string;
  notice?: string;
}

/**
 * Per-group 免@ decision. The server AND-combines the bot owner's intent
 * (`bot_mention_pref.no_mention`) with the group's own `allow_no_mention` switch,
 * and reports the result in `effective`; only `effective` decides whether the bot
 * may answer a group message without an @mention.
 */
export interface GroupMentionPref {
  effective: boolean;
}

export interface GroupMember {
  uid: string;
  name: string;
  role: number;
  robot: boolean;
  joinedAt: string;
}

/** One user as `GET /v1/bot/user/info` reports it; `name` is empty when the account has none. */
export interface UserInfo {
  uid: string;
  name: string;
}

export interface ThreadSummary {
  shortId: string;
  groupId: string;
  channelId: string;
  name: string;
  creatorUid: string;
  status: number;
  memberCount: number;
  messageCount: number;
  createdAt: string;
  updatedAt: string;
}
 
export type ProgressCard = ExecutionSnapshot;
export interface TextMention {
  uids: string[];
  entities: Array<{ uid: string; offset: number; length: number }>;
}


export interface TextEvent {
  type: "text";
  messageId: string;
  text: string;
  final: boolean;
}

/**
 * A user-attributed steering message left OMP's steering queue and joined the running turn's
 * context, so the next provider call carries it. The queue is FIFO, so consumption follows the
 * order the messages were delivered in.
 */
export interface SteerConsumedEvent {
  type: "steer_consumed";
  /** The user text before OMP input hooks added persistent context to the native message. */
  originalText: string;
  /** The exact user body OMP persisted and passed to the provider, including input-hook context. */
  text: string;
  atMs: number;
}

/**
 * The run completed without generation: OMP answered a prompt locally (the prompt ack or a
 * `prompt_result` carries `agentInvoked: false`), so no assistant turn ever existed. Emitted
 * once, immediately before the run settles; a completion replay after settlement is ignored.
 */
export interface LocalCommandEvent {
  type: "local_command";
}

/** The native session compaction phase represented by a safe worker notice. */
export type WorkerCompactionStatus = "started" | "completed" | "failed" | "cancelled" | "skipped";
/**
 * One upstream UI notification, native command output, or host-generated session compaction notice.
 * For `notify`, `messageId` preserves the validated upstream frame id (nonempty,
 * control-free, at most 200 UTF-16 code units); native command output gets a
 * request-scoped generated id. `text` is sanitized and bounded. `level` follows
 * upstream severity, with native command output and unknown levels using `info`.
 */
export interface WorkerNoticeEvent {
  type: "notice";
  messageId: string;
  text: string;
  level: "info" | "warning" | "error";
  /** Present only on fixed-text host notices for native compaction lifecycle events. */
  compactionStatus?: WorkerCompactionStatus;
}

/**
 * OMP started generating for this prompt: the run opened its live turn boundary (`agent_start`),
 * so the prompt is a real turn and not just an early acknowledgement of a local-only command.
 * Reported once per run, before any of its output, and never for a prompt OMP answers locally
 * (`agentInvoked: false`). The service records the acceptance durably, so a task whose worker dies
 * after this point is resumed instead of replayed from its original input.
 */
export interface PromptAcceptedEvent {
  type: "prompt_accepted";
}

export interface WorkerGoalUpdatedEvent {
  type: "goal_updated";
  goal: WorkerGoal | null;
}

export interface WorkerGoalAcceptedEvent {
  type: "goal_accepted";
  goalId: string;
}

export type WorkerEvent =
  | TextEvent
  | ExecutionEvent
  | SteerConsumedEvent
  | WorkerNoticeEvent
  | LocalCommandEvent
  | PromptAcceptedEvent
  | WorkerGoalUpdatedEvent
  | WorkerGoalAcceptedEvent;

export interface WorkerProcess {
  pid: number;
  pgid: number;
  identity: string;
  cwd: string;
}

/** Identity of the detached wt process group owned by one durable host merge operation. */
export type WorktreeMergeProcessIdentity = WorkerProcess;

/** Durable business result of one Worktrunk run, stored before command receipt/tool delivery. */
export type WorktreeMergeOutcome =
  | { kind: "succeeded"; summary: WorktreeMergeSummary }
  | { kind: "execution-failed"; exitCode: number; diagnostic: string };

/** Host-side terminal outcome for a merge command, including a confirmed non-start. */
export type HostMergeOutcome =
  | WorktreeMergeOutcome
  | { kind: "not-started"; diagnostic: string };
/** Exact plan/request identity of a host merge run, persisted before its worktrunk process starts. */
export interface HostMergeExecutionBinding {
  leaseId: string;
  botUid: string;
  target: ChatTarget;
  sourceId: string;
  cwd: string;
  resourceCwds: readonly string[];
  plan: WorktreeMergePlan;
  request: Omit<WorktreeMergeRequest, "lifecycle">;
  /** Private, lease-specific journal consumed only by startup recovery. */
  journalPath: string;
}

/** Result journal written by the independent worktrunk supervisor after group exit and output drain. */
export interface HostMergeRunEvidence {
  version: 2;
  binding: HostMergeExecutionBinding;
  process: WorktreeMergeProcessIdentity;
  result: {
    exitCode: number;
    stdout: string;
    stderr: string;
    timedOut: boolean;
    aborted: boolean;
    executionStarted: boolean;
    outputExceeded: boolean;
    processGroupExited: boolean;
    completedAt: number;
  };
  outcome: WorktreeMergeOutcome | null;
  digest: string;
}


/** Persisted presentation phase for one independent host-first thread merge card. */
export type HostMergeProgressPhase =
  | "preparing"
  | "process-started"
  | "process-exited"
  | "succeeded"
  | "execution-failed"
  | "not-started"
  | "cancelled"
  | "unknown";

/** Durable lifecycle callbacks for the single wt merge command (never for probes/create/remove). */
export interface WorktreeMergeLifecycle {
  /** Previously persisted result for this exact source; callers replay it without re-running wt. */
  readonly existingOutcome?: HostMergeOutcome;
  /** Persistent inbound generation captured when this merge was accepted; null disables recovery archive. */
  readonly archiveGeneration?: number | null;
  /** Bind the exact checked plan/request; pre-commit reservations attach it after commit, before wt spawn. */
  bindExecution?(plan: WorktreeMergePlan, request: Omit<WorktreeMergeRequest, "lifecycle">): void;
  /** Identity-safe run binding used by the independent result journal supervisor. */
  getRunBinding?(): HostMergeExecutionBinding | null;
  /** Persist an intent before spawning the guarded wt process. */
  beforeSpawn(cwd: string): void;
  /** Persist the verified command process identity before it is allowed to run. */
  onSpawn(identity: WorktreeMergeProcessIdentity): void | Promise<void>;
  /** Mark the command exited only after its whole process group and output pipes are drained. */
  onConfirmedExit(): void;
  /** Persist a known business outcome while retaining its lease for delivery/replay. */
  complete(outcome: WorktreeMergeOutcome): void;
  /** Remove the durable lease only after its result has been durably accepted by its consumer. */
  settle(): void;
  /** Clear an intent when no wt command was started and no process can still act. */
  onNotSpawned(): void;
  /** Keep the operation blocked when process exit cannot be confirmed. */
  onUnknown(): HostMergeOutcome | void;
}

/** One destructive stage of an owned-worktree removal. */
export type WorktreeRemovalStep = "worktree" | "branch";

/** Per-command process tracking for worktree removal; it never represents a merge result. */
export type WorktreeRemovalLifecycle = Omit<
  Pick<
    WorktreeMergeLifecycle,
    "beforeSpawn" | "onSpawn" | "onConfirmedExit" | "onNotSpawned" | "onUnknown"
  >,
  "onUnknown"
> & {
  /** Removal has no merge outcome to return. */
  onUnknown(): void;
};
export type WorktreeRemovalRefState = "pending" | "deleted" | "missing" | "retained";

/** Durable snapshot for retries: never infer a switched branch after its worktree is gone. */
export interface WorktreeRemovalPlan {
  path: string;
  repoRoot: string;
  commonDir: string;
  pathDevice: string | null;
  pathInode: string | null;
  registeredBranch: string;
  actualBranch: string | null;
  headOid: string | null;
  worktree: "pending" | "removed" | "missing";
  refs: Array<{ branch: string; oid: string | null; state: WorktreeRemovalRefState }>;
}

export type WorktreeRemovalProgress =
  | { step: "worktree"; state: "removed" | "missing" }
  | { step: "branch"; branch: string; state: Exclude<WorktreeRemovalRefState, "pending"> };



/** Native OMP CLI `commit` outcome with actual HEADs and optional sanitized Git metadata. */
export interface CommitResult {
  exitCode: number;
  headBefore: string | null;
  headAfter: string | null;
  content?: CommitContent;
}

export interface CommitWorkerOptions {
  cwd: string;
  /** Canonical `provider/id` passed to the native CLI when the chat has selected a model. */
  model?: string;
  /**
   * Called after managed process identity and watchdog setup. The caller MUST durably record this
   * process before `CommitWorker.run()` can release the native CLI gate and cause Git side effects.
   */
  onSpawn: (process: WorkerProcess) => void;
  /**
   * Synchronous, already-sanitized native commit progress. The callback is never awaited, and a
   * throwing consumer must not affect pipe draining, the CLI exit code, or the real Git result.
   */
  onProgress?: (event: Extract<ExecutionEvent, { type: "commit_progress" }>) => void;
  /**
   * Durable marker written immediately before the native CLI execution gate is opened. If it
   * cannot be persisted, the gate must remain closed; once written, restart recovery treats the
   * outcome conservatively as unknown.
   */
  onExecutionGateOpen?: () => void;
}

/** One managed native `omp commit` operation, kept separate from the chat's RPC session. */
export interface CommitWorker {
  /** Starts the native CLI once and resolves with its exit code, actual before/after HEAD, and optional sanitized content. */
  run(): Promise<CommitResult>;
  /** Terminates the whole managed process group; false means termination was not confirmed. */
  stop(): Promise<boolean>;
}

export interface WorkerContextScope {
  sidecarRoot: string;
  botUid: string;
  target: ChatTarget;
  /** Whether this bot's configured octo-cli identity is ready. */
  cliReady: boolean;
}

export interface WorkerOptions {
  cwd: string;
  sessionDir: string;
  sessionFile?: string;
  /** Exact source JSONL path for a native fork; mutually exclusive with `sessionFile`. */
  forkFrom?: string;
  /**
   * Canonical `provider/id` the worker starts with (`--model`). It wins over the model recorded in
   * a resumed session, so a chat's switch applies from the next started turn on.
   */
  model?: string;
  contextScope?: WorkerContextScope;
  /**
   * Enables OMP RPC goal continuation only for this process. Does not enable goal mode when the
   * active OMP profile has `goal.enabled: false`.
   */
  goalContinuation?: boolean;
  /** Restore the ratchet prelude for a session that accepted its native command. */
  ratchetEnabled?: boolean;
  /**
   * Cancels worker startup. If the process has spawned, startup rejects only after its managed
   * process group has been stopped or handed to the existing recovery path.
   */
  signal?: AbortSignal;
  /**
   * Called immediately after spawn. The caller MUST durably record the running process before
   * worker initialization can fail.
   */
  onSpawn: (process: WorkerProcess) => void;
}

/** One model OMP can use right now; `provider`/`id` are the canonical selector parts. */
export interface WorkerModelInfo {
  provider: string;
  id: string;
  name?: string;
}

/** What a single probe of the worker reports for the `/switch` command. */
export interface WorkerModelCatalog {
  /** The live session's model as `provider/id`; null when OMP reports none. */
  current: string | null;
  /** The session's thinking level (`off`…`max`); null when OMP reports none. */
  level: string | null;
  available: WorkerModelInfo[];
}

/**
 * Outcome of handing a selector to OMP's own `/switch`: either the resolved model and thinking
 * level the session now runs, or a selector OMP rejected (session unchanged).
 */
export type WorkerModelSwitch =
  | { ok: true; model: string; level: string | null }
  | { ok: false };

/**
 * OMP's native point-in-time context estimate. `tokens` is current estimated context occupancy,
 * not cumulative provider input/output/cache usage. Each measurement is independently nullable;
 * `model` is the canonical provider/id with OMP's optional thinking-level suffix.
 */
export interface WorkerContextUsage {
  sessionId: string;
  sessionFile: string;
  tokens: number | null;
  contextWindow: number | null;
  percent: number | null;
  model: string | null;
  fastMode?: { enabled: boolean; active: boolean };
}

export interface HostToolRuntimeCallStarted {
  readonly runtimeCallId: string;
  readonly runtimeId: string;
  readonly taskId: string;
  readonly runId: string;
  readonly dispatchId: string;
  readonly toolName: string;
  readonly toolCallId?: string;
}

export type HostToolRuntimeCallStartDisposition = "execute" | "skip";

export interface HostToolRuntimeCallSettled extends HostToolRuntimeCallStarted {
  readonly state: "returned" | "rejected";
  readonly resultHash: string;
}

export interface HostTool {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
  /**
   * Runs one native tool call. `toolCallId` is OMP's own identity for the call — independent of
   * the RPC request id and reused when a retry re-executes the same call; when the frame carried
   * one, legacy frames pass `undefined`. A consumer whose state must outlive the process keys
   * durable state on it instead of the RPC request id.
   */
  execute(args: Record<string, unknown>, signal: AbortSignal, toolCallId?: string): Promise<string>;
  /** Called when OMP accepts this exact native result; `resultHash` is SHA-256 of its raw UTF-8 text. */
  onResultAccepted?(toolCallId: string, resultHash: string): void;
  /** Internal runtime bridge acknowledgement; not a replacement for the native-ID callback above. */
  onRuntimeResultAccepted?(toolCallId: string | undefined, resultHash: string): void;
  /**
   * Called before a runtime host-tool request executes; the runtimeCallId is stable across
   * transport retries for this request and independent of OMP's optional native toolCallId.
   * Return "execute" for a newly persisted call, or to resume the exact persisted ask question
   * through its native toolCallId compare-and-set. Return "skip" for other existing calls whose
   * side-effect outcome is unknown; the runtime remains pending without re-execution.
   */
  onRuntimeCallStarted?(
    call: HostToolRuntimeCallStarted,
  ): void | HostToolRuntimeCallStartDisposition | Promise<void | HostToolRuntimeCallStartDisposition>;
  /**
   * Called only after OMP accepts the host-tool result; implementations should persist idempotently
   * by runtimeCallId. Only identity, state and result hash are exposed, never arguments or result text.
   */
  onRuntimeCallSettled?(call: HostToolRuntimeCallSettled): void | Promise<void>;
}

export interface ContextInjection {
  snapshot: GroupContext;
  injectionDecision: "initial" | "version-change" | "unchanged";
  attemptId: string;
  explanation?: string;
}

export interface PromptContext {
  tools?: HostTool[];
  contextInjection?: ContextInjection;
}

export type WorkerGoalStatus = "active" | "paused" | "budget-limited" | "complete" | "dropped";

/** Normalized native goal progress returned by OMP's structured goal RPC. */
export interface WorkerGoal {
  id: string;
  objective: string;
  status: WorkerGoalStatus;
  tokenBudget?: number;
  tokensUsed: number;
  timeUsedSeconds: number;
}

/** Native goal mode state; null when OMP has no journaled goal state. */
export interface WorkerGoalModeState {
  enabled: boolean;
  mode: "active" | "exiting";
  goal: WorkerGoal;
}

export interface WorkerGoalResult {
  goal: WorkerGoal | null;
  state: WorkerGoalModeState | null;
}

export type WorkerGoalRun =
  | { op: "create"; objective: string; tokenBudget?: number }
  | { op: "resume" }
  | { op: "recover"; goalId: string };

export type WorkerGoalErrorCode =
  | "unsupported"
  | "disabled"
  | "already-exists"
  | "already-active"
  | "identity-mismatch"
  | "invalid-request"
  | "invalid-response"
  | "continuation-disabled"
  | "native-error";

/** Stable, bounded worker error for goal RPC failures; never includes native payload text. */
export class WorkerGoalError extends Error {
  readonly code: WorkerGoalErrorCode;

  constructor(code: WorkerGoalErrorCode, message: string) {
    super(message);
    this.name = "WorkerGoalError";
    this.code = code;
  }
}

/** A definitive steer refusal; transport failures remain untyped because acceptance may be unknown. */
export class WorkerSteerRejectedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkerSteerRejectedError";
  }
}

/**
 * The bounded instruction `OmpWorker.resume` sends when OMP's own `/retry` reports there is no
 * resumable failed turn — a healthy or missing transcript tail. It continues the interrupted work
 * from the recorded history instead of replaying the original request, and it makes the agent
 * verify the outcome of any uncertain previous tool call before repeating that call.
 */
export const RESUME_CONTINUATION_PROMPT =
  "Continue the unfinished work in this session from the recorded history. Do not restart the original request: first verify the outcome of any previous tool call whose result is uncertain before repeating that call, then finish the remaining steps and report the result.";

export interface OmpAvailableSubcommand {
  name: string;
  description?: string;
  usage?: string;
}

/** The metadata returned by OMP's read-only `get_available_commands` RPC. */
export interface OmpAvailableCommand {
  name: string;
  source: string;
  description?: string;
  hint?: string;
  aliases?: string[];
  subcommands?: OmpAvailableSubcommand[];
}
export interface OmpSubagentSnapshot {
  id: string;
  index: number;
  agent: string;
  agentSource: string;
  description?: string;
  status: string;
  task?: string;
  assignment?: string;
  sessionFile?: string;
  lastUpdate: number;
  progress?: unknown;
  parentToolCallId?: string;
}

/** The full transcript response from OMP's read-only `get_subagent_messages` RPC. */
export interface OmpSubagentMessages {
  sessionFile: string;
  fromByte: number;
  nextByte: number;
  reset: boolean;
  entries: readonly unknown[];
  messages: readonly unknown[];
}


export interface OmpWorker {
  readonly sessionFile: string;
  readonly sessionId: string;
  refreshState(): Promise<ProjectSessionState>;
  prompt(
    text: string,
    onEvent: (event: WorkerEvent) => void,
    context?: PromptContext,
  ): Promise<void>;
  /** Runs an OMP-native side question without emitting its BTW frames into the main worker event stream. */
  btw(question: string, signal?: AbortSignal): Promise<string>;
  /**
   * Resume the bound session's interrupted turn after a worker restart, without replaying the
   * original request: `/retry` is dispatched in the already-selected session, and OMP continues
   * from the recorded transcript. A fully failed tool batch may re-execute its tools, so a
   * committed side effect of the interrupted turn is not guaranteed exactly-once. The native
   * command-output receipt and a local-only completion are control traffic: they are never
   * reported as worker events. When OMP answers `/retry` locally — there is no resumable failed
   * turn — one same-session continuation instruction (`RESUME_CONTINUATION_PROMPT`) is sent
   * instead. A real failure (RPC error, model error, timeout, dead worker) rejects, and nothing
   * is sent after it.
   */
  resume(onEvent: (event: WorkerEvent) => void, context?: PromptContext): Promise<void>;
  /** Reads, pauses, or drops the native goal; pause/drop remain callable during a goal run. */
  goal(op: "get" | "pause" | "drop"): Promise<WorkerGoalResult>;
  /**
   * Starts a native goal run without a generic prompt. It resolves only at session_settled and
   * reports native goal state. Recovery verifies the exact goal ID, retries the interrupted native
   * turn without a generic continuation prompt, then resumes the same goal when it remains valid.
   */
  runGoal(
    request: WorkerGoalRun,
    onEvent: (event: WorkerEvent) => void,
    context?: PromptContext,
  ): Promise<WorkerGoalResult>;
  /**
   * Injects a message into the running OMP turn. `WorkerSteerRejectedError` is a definite
   * non-delivery; other failures may leave the RPC outcome unknown.
   */
  steer(text: string): Promise<void>;
  /** Aborts the current OMP turn without clearing its queued messages or killing the worker. */
  abortTurn(): Promise<void>;
  /** Reads one non-prompting native context estimate within two seconds and honors cancellation. */
  contextUsage(signal?: AbortSignal): Promise<WorkerContextUsage>;
  /** Reads the OMP worker's current in-memory subagent roster without starting a turn. */
  getSubagents?(signal?: AbortSignal): Promise<readonly OmpSubagentSnapshot[]>;
  /** Reads one complete subagent transcript by its OMP roster ID, never by a caller-supplied path. */
  getSubagentMessages?(subagentId: string, signal?: AbortSignal): Promise<OmpSubagentMessages>;

  /** Reads the current model and OMP's available model catalog. */
  models(): Promise<WorkerModelCatalog>;
  /** Reads OMP's current slash-command metadata without dispatching a prompt. */
  availableCommands?(signal?: AbortSignal): Promise<readonly OmpAvailableCommand[]>;
  /** Receives OMP's live available-command catalog updates. */
  subscribeAvailableCommands?(
    listener: (commands: readonly OmpAvailableCommand[]) => void,
  ): () => void;
  /**
   * Hands a model selector to OMP's own `/switch`, which resolves it against the live catalog
   * (`provider/id`, model id or substring, `@role`, an optional `:level` suffix) and switches
   * this session. Works mid-turn: the dispatch is not an agent prompt.
   */
  switchModel(selector: string): Promise<WorkerModelSwitch>;
  /**
   * Stops the worker. Resolves `false` when termination cannot be confirmed; callers MUST keep
   * the worker's `cwd` blocked from reuse in that case.
   */
  stop(): Promise<boolean>;
}

export interface WorkerFactory {
  sessionRootsFor?(cwd: string): Promise<readonly string[]>;
  create(options: WorkerOptions): Promise<OmpWorker>;
  /** Creates a managed native CLI commit worker, with no RPC session or prompt side effects. */
  createCommit(options: CommitWorkerOptions): Promise<CommitWorker>;
  /**
   * Recovers a worker process. Resolves `false` when termination cannot be confirmed; callers
   * MUST keep `process.cwd` blocked from reuse in that case.
   */
  recover(process: WorkerProcess): Promise<boolean>;
}

/**
 * Why a task could not start. A bounded vocabulary: values reach service logs, the owner-only task
 * row and the chat notice, so they never carry paths, payloads or credentials.
 */
export type TaskStartupCode =
  /** The bound cwd (including an isolated workspace) is gone. */
  | "cwd-missing"
  /** The state directory's sessions folder is missing or unusable. */
  | "session-dir-missing"
  /** The bound session file is gone, or the resumed session state failed validation. */
  | "session-invalid"
  /** The child process could not be spawned. */
  | "spawn-failed"
  /** The spawned child's process identity could not be verified. */
  | "identity-unverified"
  /** The parent-death watchdog did not become ready. */
  | "watchdog-unavailable"
  /** No `ready` frame arrived within the worker startup budget. */
  | "not-ready"
  /** The child exited, or its output ended, before the worker was usable. */
  | "exited"
  /** Protocol negotiation, session creation or state handshake failed. */
  | "handshake-failed"
  /** A legacy runtime can retain existing workers but cannot create workers with this protocol. */
  | "runtime-upgrade-required";

/**
 * Typed startup failure thrown by the worker factory and by the host's binding checks. The message
 * keeps the human wording; `code` is what the channel classifies, logs and records.
 */
export class TaskStartupError extends Error {
  readonly code: TaskStartupCode;
  readonly diagnostic: string | undefined;

  constructor(code: TaskStartupCode, message: string, diagnostic?: string) {
    super(message);
    this.name = "TaskStartupError";
    this.code = code;
    this.diagnostic = diagnostic;
  }
}

/** Tags `error` with `code`, keeping an existing classification untouched. */
export function taskStartupError(code: TaskStartupCode, error: unknown): TaskStartupError {
  if (error instanceof TaskStartupError) return error;
  const message = error instanceof Error && error.message.trim().length > 0
    ? error.message
    : "task startup failed";
  return new TaskStartupError(code, message);
}

/**
 * One configured file-link resolver. SSH resolvers require a hostname; local resolvers
 * keep the same optional connection fields available for a shared resolver contract.
 */
export type FileLinkResolverConfig =
  | {
      type: "zed";
      mode: "local";
      hostname?: string;
      username?: string;
      port?: number;
    }
  | {
      type: "zed";
      mode: "ssh";
      hostname: string;
      username?: string;
      port?: number;
    };

/** Channel-wide file-link settings; an omitted configuration disables link resolution. */
export interface FileLinkConfig {
  resolvers: FileLinkResolverConfig[];
}

export interface GroupHistoryConfig {
  enabled: boolean;
  /** Upper bound of history entries injected per task turn (1..200). */
  maxMessages: number;
}

export interface CoreServiceConfig {
  ownerId?: string;
  allowedGroupIds: string[];
  stateDir: string;
  /**
   * Root of the per-project OMP session directories. `parseConfig` always supplies it
   * (defaults to `~/.oco/sessions`); a config that omits it falls back to
   * `<stateDir>/sessions` for the pre-isolation layout.
   */
  sessionsDir?: string;
  /** Injectable home for deterministic tests; production defaults to os.homedir(). */
  homeDir?: string;
  /** `parseConfig` always supplies this (defaults to enabled with `maxMessages = 50`); omitting it disables history. */
  groupHistory?: GroupHistoryConfig;
  /** Inbound attachment pipeline; `parseConfig` always supplies it (defaults to enabled, 25 MiB). */
  attachments?: AttachmentConfig;
  /** `ask` wait behavior; omitting it uses `DEFAULT_ASK_TIMEOUT_MS`. */
  ask?: AskConfig;
  /** Shared Decisions connection for reference classification and semantic watches. */
  decisions?: DecisionsConfig;
  /** Optional watch switch; omitted means follow enabled Decisions. */
  watch?: { enabled: boolean };
  /** Zed links apply to this channel when configured; absent disables resolution. */
  fileLinks?: FileLinkConfig;

}

export interface AttachmentConfig {
  enabled: boolean;
  /** Per-attachment byte ceiling; also the pre-download check against the client-declared size. */
  maxBytes: number;
}

/**
 * `ask` wait behavior. A question that waits past `timeoutMs` does not expire: the rows stay
 * pending, the cards stay submittable, and the turn waiting on them is stopped like a cancelled
 * tool call until the owner's answer arrives as a new turn input.
 */
export interface AskConfig {
  /** How long an `ask` waits for its answer. */
  timeoutMs: number;
}

/** Default `ask` wait (6 hours, the confirmed deployment default). */
export const DEFAULT_ASK_TIMEOUT_MS = 6 * 60 * 60 * 1_000;

export type ChatExecutionState =
  | "none"
  | "idle"
  | "queued"
  | "running"
  | "completed"
  | "failed"
  | "cancelled"
  | "interrupted";

export interface ServiceStatusSnapshot {
  version: 1;
  sampledAt: string;
  pid: number;
  botUid: string | null;
  ownerUid: string | null;
  runningSessions: number;
  queuedTasks: number;
}

export interface ChatStatusSnapshot {
  version: 1;
  sampledAt: string;
  channelType: number;
  channelId: string;
  state: ChatExecutionState;
  model: string | null;
  cwd: string | null;
  /**
   * Absolute workspace roots the current bot owns: every persisted chat binding cwd plus ready
   * thread workspace entries (shared) or project roots (single/separate), deduplicated. The client
   * resolves these remotely and matches the opened file against the longest containing root.
   */
  workspaceCwds: string[];
  queuedTasks: number;
  pendingQuestions: number;
}

export interface ChatDetailsSnapshot {
  version: 1;
  sampledAt: string;
  channelType: number;
  channelId: string;
  context: {
    source: "live" | "persisted" | "unavailable";
    stale: boolean;
    usedTokens: number | null;
    contextWindow: number | null;
    percent: number | null;
    model: string | null;
    fastMode?: { enabled: boolean; active: boolean };
    observedAt: string | null;
    note: string;
  };
  references: { pr: string[]; mr: string[] };
  tasks: {
    workspaceId: string;
    taskId: string;
    title: string | null;
    status: string | null;
    url: string | null;
  }[];
}
export interface ChatAgentHubAgent {
  id: string;
  parentId: string | null;
  agent: string;
  status: string;
  description: string | null;
  activity: unknown[];
  messages: unknown[];
}

export interface ChatAgentsSnapshot extends ChatTarget {
  version: 1;
  agents: ChatAgentHubAgent[];
}


interface ChatCommandSuggestionInput {
  acceptsText?: boolean;
  options?: { name: string; description?: string; valueHint?: string; values?: string[] }[];
  values?: string[];
}

export interface ChatCommandSubcommandSuggestion extends ChatCommandSuggestionInput {
  name: string;
  description?: string;
  hint?: string;
}

export interface ChatCommandSuggestion extends ChatCommandSuggestionInput {
  name: string;
  source: "channel" | "omp";
  description?: string;
  hint?: string;
  aliases?: string[];
  subcommands?: ChatCommandSubcommandSuggestion[];
}

export interface ChatCommandsSnapshot extends ChatTarget {
  version: 1;
  commands: ChatCommandSuggestion[];
  omp: "available" | "unavailable";
  /** True while the service is refreshing the OMP catalog in the background. */
  refreshing?: boolean;
}

export interface ChannelStatus {
  sessionId: string | null;
  cwd: string | null;
  state: ChatExecutionState;
  mode: ChatAppendMode;
  /** The effective next-worker model; null means no model is passed and OMP decides. */
  model: string | null;
  queued: number;
  outbox: number;
  unknownOutbox: number;
  pendingQuestionIds: string[];
}

export interface ChannelCommandContext {
  message: InboundMessage;
  name: string;
  argument: string;
}

export interface ChannelCommandHandler {
  name: string;
  intercept: boolean;
  handle(context: ChannelCommandContext): Promise<void> | void;
}

/** One legacy PID-file lock verified by inode before a controlled upgrade archives it. */
export interface LegacyBotLockIdentity {
  path: string;
  dev: number;
  ino: number;
}

/** Called only by an explicit migration path while the new per-Bot SQLite lease is held. */
export type LegacyBotLockTakeover = (
  botUid: string,
  locks: readonly LegacyBotLockIdentity[],
) => Promise<readonly LegacyBotLockIdentity[]>;
/** Read-only legacy activity check; callers must not stop or archive any old instance. */
export type LegacyBotLockCheck = (
  botUid: string | undefined,
  registrationFingerprint: string,
) => Promise<void>;

/** Strict UID lock acquired while the shared cross-process registration gate is held. */
export interface BotRegistrationLock {
  release(): Promise<void>;
}

/** Registration identity and gate passed from the CLI to CoreService. */
export interface BotRegistrationGuard {
  /** UID bound to this token and API source by a prior real registration response. */
  readonly trustedBotUid: string | undefined;
  /** A deferred legacy gate needs explicit upgrade quiescence before it can be recovered. */
  readonly requiresLegacyGateTakeover?: boolean;
  /** Prelock a known UID; legacy PID locks require an explicit verified takeover callback. */
  prepareRegistration(
    candidateBotUid?: string,
    legacyLockTakeover?: LegacyBotLockTakeover,
    legacyBotLockCheck?: LegacyBotLockCheck,
  ): Promise<BotRegistrationLock | undefined>;
  /** Durably records dispatch intent before initialize; an unconfirmed request must not be replayed. */
  beginRegistration(): Promise<void>;
  /** Persists the real response UID, then strictly acquires that UID before service startup. */
  acquireBotLock(botUid: string): Promise<BotRegistrationLock>;
  /** Records only the UID returned by the current registration response. */
  rememberBotUid(botUid: string): Promise<void>;
  /** Releases the gate only before dispatch or after the response identity is durably recorded. */
  releaseGate(): Promise<void>;
}

export interface ChannelServiceOptions {
  config: CoreServiceConfig;
  transport: ChannelTransport;
  workerFactory: WorkerFactory;
  /** Production OMP workers live in a per-Bot runtime process that survives channel restarts. */
  agentRuntime?: {
    ompCommand: string;
    ompExtraArgs?: readonly string[];
    startupTimeoutMs?: number;
    cancelTimeoutMs?: number;
  };
  loopWebOrigin?: string;
  /** Legacy state-migration lock, released on shutdown; never authorizes Bot registration. */
  migrationLock?: { botUid: string; lock: LockHandle };
  /** UID from the legacy migration; a real-response mismatch is rejected before mutating the store. */
  stateMigrationBotUid?: string;
  /** Required before startup transport initialization; state UIDs and migration locks are not identity proof. */
  botRegistration?: BotRegistrationGuard;
  commandHandlers?: readonly ChannelCommandHandler[];
  /** HTTP seam for the explicitly configured reference decision provider. */
  decisionsFetch?: DecisionFetch;
  /** Injectable collector and judge seams for offline watch integration tests. */
  watchCollector?: WatchCollector;
  watchJudge?: WatchJudge;
  /** Injectable adapter factory for isolated multi-source watch integration tests. */
  watchSourceFactory?: WatchSourceFactory;
  /**
   * Supervisor restart port, present only when the host detected the process supervisor that
   * runs this channel. `request` asks that supervisor to restart the program, which stops this
   * process.
   */
  restart?: RestartPort;
  /**
   * Isolated thread workspaces, present when the host can materialize git worktrees.
   * `octo_management` reaches it through `create-thread`'s `worktree_name` argument, which names
   * the independent worktree created for the thread.
   */
  worktrees?: WorktreePort;
  /**
   * Per-bot octo-cli credential. `provision` runs once the bot identity is known, so OMP tasks
   * can call `octo-cli` as this bot; failures leave the agent without a CLI identity.
   */
  cliCredentials?: CliCredentialPort;
  /** Calendar clock/timer seam for isolated scheduler integration. Production defaults to system time. */
  scheduleClock?: ScheduleClock;
  /**
   * Operator-visible allowlist baseline. A chat the owner enables at runtime is durable in the
   * state store on its own; this port is what keeps the config file's `allowedGroupIds` in step,
   * and a failure there only costs that mirror.
   */
  allowlistWriteback?: AllowlistWriteback;
  /** Authenticated Loop reads for group workspace binding and polling. */
  loop?: LoopReadPort;
  /** Read-only, authenticated remote sources used by the cross-chat discovery tool. */
  discovery?: DiscoveryRemote;
}

export interface AllowlistWriteback {
  /** Appends one chat id to the config file's allowlist; idempotent, atomic, mode-preserving. */
  append(groupId: string): Promise<void>;
}

export interface CliCredentialPort {
  provision(botUid: string): Promise<void>;
  /** Actual worker CLI identity, undefined until per-bot provisioning has succeeded. */
  env(): Record<string, string> | undefined;
}

export interface RestartPort {
  request(): Promise<void>;
}

export interface ThreadWorkspaceRequest {
  /** Chat directory the workspace is derived from: the calling chat's cwd. */
  baseDir: string;
  /** Thread name, used for the workspace directory and branch. */
  label: string;
  /** Server-assigned thread id, used to keep the workspace name unique. */
  threadId: string;
  /** Exact project worktree directory, when the caller owns a shared workspace entry. */
  path?: string;
  /** Git ref from which the new branch starts. */
  base?: string;
  /** Synchronize only a thread-created workspace from its source branch's fetched upstream. */
  sync?: boolean;
  /** Durable identity for a workspace-add create receipt; omitted for ordinary thread creation. */
  operationId?: string;
  /** Persist planned ownership before the worktree creation command can have side effects. */
  onPlanned?: (workspace: { cwd: string; branch: string; repo: string }) => void;
  /** Durable process ownership for a create whose result may survive cancellation or restart. */
  lifecycle?: WorktreeCreateLifecycle;
}

/** Per-command process tracking for one worktree-creation process group. */
export interface WorktreeCreateLifecycle {
  beforeSpawn(cwd: string): void;
  onSpawn(process: WorkerProcess): void;
  onConfirmedExit(): void;
  onNotSpawned(): void;
  onUnknown(): void;
}

export interface ThreadWorkspace {
  /** Absolute directory the new thread is bound to. */
  cwd: string;
  /** Branch the workspace checks out. */
  branch: string;
  /** Present only when the caller explicitly requested synchronization for thread creation. */
  sync?: ThreadWorkspaceSync;
}

/** Safe, per-project result of the optional thread workspace upstream synchronization. */
export interface ThreadWorkspaceSync {
  status: "synced" | "fallback" | "explicit-base";
  originalHead: string;
  head: string;
  reason?: string;
}

/** `version` is display metadata only and does not affect whether an executable wt is available. */
export type WorktrunkProbe =
  | { available: true; command: string; version?: string }
  | { available: false; reason: "missing" };

/** Resolved Worktrunk target and the exact checked-out source/target worktree paths. */
export interface WorktreeMergePlan {
  /** Target ref exactly as passed to `wt merge` (resolved to wt's default when omitted). */
  target: string;
  /** Canonical source path, followed by the checked-out target path when one exists. */
  cwds: readonly string[];
  /** Canonical Git common directory captured by the same source validation as the plan. */
  commonDir?: string;
  /** Source path identity captured before spawn; absence alone never proves merge success. */
  sourceIdentity?: { path: string; device: string; inode: string };
}

/** One `wt merge` invocation; every optional field maps to a wt flag, wt's defaults apply otherwise. */
export interface WorktreeMergeRequest {
  /** The worktree to merge; `wt merge` merges the branch checked out here into the target. */
  cwd: string;
  /** Canonical repository recorded by ownership; validation only, never passed to wt. */
  repo?: string;
  /** Checked-out branch recorded by ownership; validation only, never passed to wt. */
  branch?: string;
  /** Target branch; wt defaults to the repository's default branch. */
  target?: string;
  squash?: boolean;
  commit?: boolean;
  rebase?: boolean;
  /** Whether wt removes the worktree (and a merged branch) after a successful merge. */
  remove?: boolean;
  ff?: boolean;
  stage?: "all" | "tracked" | "none";
  /** Internal process lifecycle; never serialized to wt's command arguments. */
  lifecycle?: WorktreeMergeLifecycle;
}

export interface WorktreeMergeSummary {
  branch: string;
  target: string;
  squashed: boolean;
  rebased: boolean;
  committed: boolean;
  removed: boolean;
  /** Actual target-branch commit, when the merge port can report it. */
  commit?: string;
  /** Single/separate task directory kept because it could not be safely removed after the merge. */
  workspaceRootRetained?: string;
}

export interface WorktreeRemovalRequest {
  /** Worktree directory to remove. */
  path: string;
  /** Discard uncommitted changes and, with deleteBranch, permit deleting an unmerged branch. */
  force?: boolean;
  /** Canonical source repository whose Git common directory owns the worktree. */
  repo?: string;
  /** Recorded local branch associated with the owned worktree. */
  branch?: string;
  /** Also delete the recorded branch after worktree removal; omitted retains legacy worktree-only behavior. */
  deleteBranch?: boolean;
  /** Returns fresh process callbacks for each destructive command actually spawned. */
  lifecycle?: (step: WorktreeRemovalStep) => WorktreeRemovalLifecycle;
  /** Force authorization for deleting a different branch currently checked out by this owned worktree. */
  allowBranchMismatch?: boolean;
  /** Prior pre-read identities and confirmed cleanup steps for a new explicit retry. */
  expectedPlan?: WorktreeRemovalPlan;
  /** Persist the inspected identity before the first destructive step. */
  onPlanned?: (plan: WorktreeRemovalPlan) => void;
  /** Persist each independently confirmed worktree/ref result before continuing. */
  onProgress?: (progress: WorktreeRemovalProgress) => void;
}

export type WorktreeRemovalOutcome =
  | { kind: "missing"; branchOutcome?: "deleted" | "missing" | "kept" }
  | {
      kind: "removed";
      via: "wt" | "git";
      branchOutcome: "deleted" | "kept" | "missing" | null;
    };

export interface WorktreePort {
  /**
   * Creates a worktree at `request.path` when supplied, otherwise beside the repository containing
   * `baseDir`.
   */
  create(request: ThreadWorkspaceRequest, signal?: AbortSignal): Promise<ThreadWorkspace>;
  /** Resolves wt's merge target and checked-out source/target paths without merging. */
  planMerge(request: WorktreeMergeRequest, signal?: AbortSignal): Promise<WorktreeMergePlan>;
  /**
   * Merges the workspace's branch into the target branch through the Worktrunk pipeline. There is
   * no fallback: without an executable wt this rejects with a bounded reason.
   */
  merge(request: WorktreeMergeRequest, signal?: AbortSignal): Promise<WorktreeMergeSummary>;
  /**
   * Removes one workspace through wt when available, otherwise through plain git. It rejects
   * unowned, replaced or separately checked-out paths; deleteBranch adds a separately tracked,
   * compare-and-delete branch step, while omitted retains worktree-only behavior.
   */
  remove(request: WorktreeRemovalRequest, signal?: AbortSignal): Promise<WorktreeRemovalOutcome>;
  /** Confirms or terminates only the exact process group identity recorded by a host merge. */
  recoverMergeProcess?(identity: WorktreeMergeProcessIdentity): Promise<boolean>;
  /** Probes the local Worktrunk; the result drives creation, merging and the command prompts. */
  worktrunk(signal?: AbortSignal): Promise<WorktrunkProbe>;
}

export interface ChannelService {
  /** Synchronously registers one delivery and returns its independent durable-admission ticket. */
  receive(message: InboundMessage): InboundReceipt;
  /** Waits only until this delivery may be protocol-ACKed; it never waits for business completion. */
  submitInbound(message: InboundMessage): Promise<void>;
  statusSnapshot(): ServiceStatusSnapshot;
  chatStatusSnapshot(target: ChatTarget): ChatStatusSnapshot;
  chatDetailsSnapshot(target: ChatTarget, signal: AbortSignal): Promise<ChatDetailsSnapshot>;
  chatCommandsSnapshot(target: ChatTarget, signal: AbortSignal): Promise<ChatCommandsSnapshot | null>;
  chatAgentsSnapshot(target: ChatTarget, signal: AbortSignal): Promise<ChatAgentsSnapshot>;
  status(target: ChatTarget): Promise<ChannelStatus>;
  start(): Promise<void>;
  stop(): Promise<void>;
}
