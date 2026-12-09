/**
 * `/thread` 家族命令：`/thread <任务>` 把意图交给助手创建/派发子区；具备 ready fork 来源记录的子区，
 * `/thread merge` 与 `/thread remove` 只归档 Octo 子区；普通隔离工作区仍由宿主处理本地操作。
 * 命令 claim、常规任务接管、回执与归档仍通过 `CoreService` 完成。
 */
import { createHash } from "node:crypto";
import type { InboundMessage, WorktreeMergeSummary, WorktreePort } from "../contracts.ts";
import type {
  IngressConsumer,
  IngressOperationCheckpoint,
} from "../inbound/ingress-types.ts";
import type { Outbox } from "../outbox.ts";
import type { ChannelStore } from "../store/index.ts";
import type {
  BindingRecord,
  HostMergeLeaseRecord,
  HostRemovalLeaseRecord,
  HostThreadRemovalOutcome,
  InboundClaim,
  ThreadWorkspaceRecord,
} from "../store/store-records.ts";
import { WorktreeMergeExecutionError } from "../threads/thread-merge.ts";
import { worktrunkUnavailableText } from "../workspace/worktrunk.ts";

import { safeDisplayText } from "../cards/execution-text.ts";
function stableUuid(namespace: string, sourceId: string): string {
  const bytes = createHash("sha256").update(`${namespace}\0${sourceId}`).digest();
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const value = bytes.subarray(0, 16).toString("hex");
  return `${value.slice(0, 8)}-${value.slice(8, 12)}-${value.slice(12, 16)}-${value.slice(16, 20)}-${value.slice(20)}`;
}

function mergeReceiptId(botUid: string, target: InboundMessage, sourceId: string): string {
  return stableUuid(
    "thread-merge-receipt",
    JSON.stringify([botUid, target.channelType, target.channelId, sourceId]),
  );
}
const THREAD_USAGE = [
  "用法：/thread <任务>；create-thread 必须提供完整任务 worktree_name（1–100 字符 ASCII slug），无 projects 的单仓创建与带 Loop task_id 的创建同样必需，缺失会在远端子区分配前被拒绝；无 projects 时按调用方 cwd 所属仓库建立单仓 worktree；显式 projects（包括 single）还须提供互不冲突的稳定 ASCII 项目名（如 admin-web、customer-web），省略 layout 表示 single；多项目必须明确选择 layout=shared|separate；",
  "agent 根据任务意图和已知仓库用途自行确定完整语义任务名并规范化为 1–100 字符 ASCII slug；项目名也要是互不冲突的 1–100 字符 ASCII slug。名称过长时改用更短但完整的语义名，不翻译、不截断；只有无法判断显式项目真实身份时才向 owner 问最少必要问题；显式项目的 repo/base 无法确定时向 owner 澄清，不臆造路径。",
  "background 只写简短用途，不放任务正文、SDD 或验收标准；实际路径以 create-thread 返回为准，不预先臆造。整批 ready=true 后才可派发，未就绪时报告资源结果并停止；",
  "之后用 thread-dispatch 派发任务；普通子区内 /thread merge [补充说明] 由宿主执行默认合并与清理；仅实际合并失败后派发一次修复任务，并保留补充说明；普通子区内 /thread remove [--force] 清理本地隔离工作区并在成功后归档；已就绪的 fork 子区的这两个命令只归档 Octo 子区，不触碰本地资源。",
].join("");
const THREAD_REMOVE_USAGE = "用法：/thread remove [--force]；普通子区清理当前子区持久记录归属的本地隔离工作区与分支；已就绪的 fork 子区只归档 Octo 子区。";
const THREAD_GROUP_ONLY_TEXT = "/thread 需要在群聊中使用。";
const THREAD_NESTED_TEXT = "当前会话已是子区，不能再建子区。";
const THREAD_MERGE_THREAD_ONLY_TEXT = "/thread merge 只在子区中使用。";
const THREAD_MERGE_NO_WORKSPACE_TEXT =
  "当前子区未绑定隔离工作区，/thread merge 不可用。";
const THREAD_MERGE_UNCONFIGURED_TEXT =
  "本部署未配置隔离工作区能力，/thread merge 不可用。";
const THREAD_MERGE_MULTI_PROJECT_TEXT = "当前为多项目工作区，不支持 /thread merge。";
const THREAD_REMOVE_THREAD_ONLY_TEXT = "/thread remove 只在子区中使用。";
const THREAD_REMOVE_NO_OWNERSHIP_TEXT = "当前子区没有持久隔离工作区归属；为避免误删当前目录，未执行清理。";
const THREAD_REMOVE_UNCONFIGURED_TEXT = "本部署未配置隔离工作区能力，/thread remove 不可用。";

/**
 * Instruction block for a `/thread` message: the command hands the intent over instead of
 * creating anything, and the assistant names the sub-thread and its workspace itself, then drives
 * `octo_management`. The dispatch body always follows SDD shape (goal, scope, constraints,
 * acceptance): a requirement clear enough to generate the SDD from is dispatched without a
 * clarification round, so the thread generates the SDD and starts at once; anything else is
 * dispatched after at most the few SDD-shaped answers it takes to hand it over, with the remaining
 * clarification left to the thread (guided by a clarification skill when the environment has one).
 * Completion notices follow the persisted listen policy for the target thread.
 */
function threadIntentPrompt(intent: string): string {
  return [
    "用户希望把下面这件事放进隔离子区处理，而不是在当前会话直接执行。",
    "先理解意图，确定简洁的子区名称与工作区计划：create-thread 一律要求提供完整任务 worktree_name，不存在不带工作区的普通子区；无 projects 时按调用方 cwd 所属仓库建立单仓 worktree（legacy 参数路径），带 Loop task_id 时同样必须提供；若指定项目仓库或 base，则必须传 projects=[{name,repo,base?}]，包括单项目也须同时提供完整任务 worktree_name，单项目省略 layout 表示 single；多项目必须列出所有项目并明确选择 layout=shared 或 separate（每项 repo 为绝对规范路径，base 为可选 Git 起始 ref；shared 是一个子区，separate 是每个项目一个子区）。",
    "显式 projects 的项目、repo 或多项目 layout 无法从意图中可靠确定时，只向 owner 问最少必要的问题；不要臆造 repo 路径，也不要用调用方 cwd 冒充显式项目 repo；无 projects 的单仓路径由宿主按调用方 cwd 解析。",
    "根据任务意图与已知仓库用途自行确定完整语义的 worktree_name（无 projects 与带 Loop task_id 的创建同样必填），并作为所有项目共用的 1–100 字符 ASCII slug，不追加项目序号或项目名；project name 是独立稳定目录 slug，需是唯一且明确限定项目的 1–100 字符 ASCII 名称（如 admin-web、customer-web）。不得翻译或截断；名称过长时改用更短但完整的名称，只有无法判断显式项目真实身份时才向 owner 问最少必要问题。",
    "调用 octo_management create-thread 时始终传入 worktree_name，并按需传入完整 projects/layout；缺少 worktree_name 会在远端分配前被拒绝，补齐后重试；background 只写简短用途，不放任务正文、SDD 或验收标准；实际成功资源路径以创建结果为准，不预先臆造路径。",
    "必须等待 create-thread 返回整批 ready=true 后才能调用 thread-dispatch；若 ready=false，说明各项目/子区的成功与失败资源并停止，不派发任何实现任务。",
    "整批就绪后，再按 short_id（separate 时逐项目对应）调用 thread-dispatch。派发正文按 SDD 格式写（目标、范围、约束与验收标准）：",
    "- 需求简单或非常明确时，保留全部意图并按 SDD 格式写清，让子区直接生成 SDD 并立刻开工；",
    "- 否则先按 SDD 要素写已知信息，并在子区内用最少问答补齐 owner 决策，必要时引导使用 spec-design 等技能；详细的需求澄清在子区内进行，不要留在当前会话。",
    "background 不要在 dispatch 时重写；SDD、任务细节和验收标准只放在派发正文。",
    "派发后的完成与合并摘要由子区持久化 listen 策略控制。",
    "完成后简要汇报子区名称、short_id 与真实工作区路径。",
    "",
    "原始意图：",
    intent,
  ].join("\n");
}

/**
 * `/thread model` is a control command only when `model` is its complete first word. Similar task
 * names such as `model-fix` stay on the ordinary thread-intent path.
 */
function readThreadModelArgument(argument: string): string | undefined {
  const trimmed = argument.trimStart();
  if (!/^model(?:$|\s)/iu.test(trimmed)) return undefined;
  return trimmed.slice("model".length).trim();
}

/**
 * `/thread` 参数按首词识别合并意图：首词是 `merge`（其后为行尾或非字母数字、下划线、连字符
 * 的分隔符——`merge-fix` 这类名字不算）时返回去掉分隔符并单行化后的补充说明（可为空串），
 * 其余情况返回 `undefined`。
 */
function readThreadMergeNote(argument: string): string | undefined {
  const trimmed = argument.trim();
  if (!/^merge(?:$|[^\p{L}\p{N}_-])/iu.test(trimmed)) return undefined;
  const note = trimmed
    .slice("merge".length)
    .replace(/^[\s,，、:：]+/u, "")
    .replace(/[\p{Cc}\p{Cf}]+/gu, " ")
    .replace(/\s+/gu, " ")
    .trim();
  return note.length > 200 ? `${note.slice(0, 199)}…` : note;
}

function readThreadRemoveForce(argument: string): boolean | null | undefined {
  const trimmed = argument.trim();
  if (!/^remove(?:$|\s)/iu.test(trimmed)) return undefined;
  const rest = trimmed.slice("remove".length).trim();
  if (rest.length === 0) return false;
  if (rest === "--force") return true;
  return null;
}

function removalReceiptId(botUid: string, target: InboundMessage, sourceId: string): string {
  return stableUuid(
    "thread-remove-receipt",
    JSON.stringify([botUid, target.channelType, target.channelId, sourceId]),
  );
}

function boundedThreadCommandError(error: unknown): string {
  return safeDisplayText(error instanceof Error ? error.message : String(error), 200) ?? "未知错误";
}

function threadMergeRepairPrompt(
  workspacePath: string,
  note: string,
  error: string,
  originalCommand: string,
): string {
  return [
    "用户已确认合并当前子区工作区。宿主实际执行默认 wt merge pipeline 时失败；请在原工作区检查并修复这次失败所需的最小问题。",
    "保留当前仓库与工作区，不要自行运行 wt；修复后调用 octo_management 的 thread-merge 动作让宿主重试。向 owner 说明修复和最终结果。",
    "失败与修复过程只留在本子区，不要向创建聊天发送失败或修复通知。",
    "",
    "原始 /thread merge 命令（敏感内容已遮盖）：",
    originalCommand,
    "",
    "宿主返回的实际执行错误：",
    error,
    ...(note.length === 0 ? [] : ["", "owner 补充说明：", note]),
    "",
    "隔离工作区：",
    workspacePath,
  ].join("\n");
}

function threadMergeReceipt(summary: WorktreeMergeSummary & { archive?: "scheduled" }): string {
  const workspace = summary.removed
    ? "已清理工作区与已合并分支"
    : "按参数保留工作区";
  const archive = summary.archive === "scheduled" ? "；回执送达后将归档子区" : "";
  const retainedRoot = summary.workspaceRootRetained === undefined
    ? ""
    : `；任务目录清理未完成（登记路径：${safeDisplayText(summary.workspaceRootRetained, 300) ?? "路径无法安全显示"}）`;
  return `子区合并成功：${summary.branch} → ${summary.target}；${workspace}${retainedRoot}${archive}。`;
}

function threadMergeNotStartedReceipt(diagnostic: string): string {
  const detail = safeDisplayText(diagnostic, 200);
  return detail === undefined
    ? "子区合并未启动，未执行合并；不会自动重试。"
    : `子区合并未启动，未执行合并；不会自动重试：${detail}`;
}

/**
 * `/thread` 命令可触及的状态端口：绑定/所有权资格、命令 claim、隔离合并执行、稳定回执与归档，
 * 以及常规任务接管。宿主合并的聊天与会话调度由 `CoreService` 持有。
 */
export interface ThreadCommandIngressHooks {
  readonly signal?: AbortSignal;
  readonly onReservationInstalled: () => void;
  readonly checkpoint?: (
    phase: Exclude<Extract<IngressOperationCheckpoint, { kind: "command" }>["phase"], "dispatch-intent" | "cancel-intent" | "commit-stop-intent" | "interrupt-intent">,
  ) => void;
  readonly markDispatchIntent: (hostLedgerId: string) => boolean;
  readonly acceptsInitialSessionBinding: (binding: BindingRecord) => boolean;
  readonly handoffToConsumer?: (
    consumer: IngressConsumer,
    persistConsumer: () => boolean,
  ) => boolean;
}
export interface ThreadCommandsDeps {
  readonly store: Pick<ChannelStore, "getBinding" | "getThreadWorkspace" | "getThreadForkByTarget" | "getTask" | "getTaskByMessageId" | "getCommandClaimState" | "completeCommand" | "releaseClaim" | "getHostRemovalLeaseBySourceId" | "getHostMergeLeaseBySourceId" | "getOutbox">;
  /** Read or change the group default using the same serialized model-config path as `/switch`. */
  readonly handleThreadModel: (message: InboundMessage, argument: string) => Promise<void>;
  /** Ensures creation provenance/default policy before a merge-intent mutation. */
  readonly ensureThreadListen: (message: InboundMessage) => Promise<void>;
  /** Ready fork provenance selects the shared durable Octo archive path without local cleanup. */
  readonly archiveForkThread: (message: InboundMessage, mode: "merge" | "remove") => Promise<void>;
  /** 阻止未就绪或已缺失工作区的命令改写当前回合或创建任务。 */
  readonly refuseIncompleteThreadWorkspace: (message: InboundMessage) => Promise<boolean>;
  /** 绑定行按键的 bot 身份；start 之前不存在，命令只在 start 之后到达。 */
  readonly botUid: () => string | undefined;
  /** 隔离工作区能力：缺席即本部署未配置，合并命令只回文案。 */
  readonly worktrees?: WorktreePort;
  readonly archiveGeneration: (target: InboundMessage) => number;
  readonly stopping: () => boolean;
  readonly executeHostMerge: (
    message: InboundMessage,
    binding: BindingRecord,
    receiptOutboxId: string,
    archiveGeneration: number,
    operatorNote: string,
    onAccepted?: () => void,
    ingressHooks?: ThreadCommandIngressHooks,
  ) => Promise<WorktreeMergeSummary & { archive?: "scheduled" }>;
  /** Execute owned local cleanup under CoreService's exact session order and durable process bookkeeping. */
  readonly executeHostRemoval: (
    message: InboundMessage,
    ownership: ThreadWorkspaceRecord,
    force: boolean,
    receiptOutboxId: string,
    archiveGeneration: number,
    ingressHooks?: ThreadCommandIngressHooks,
  ) => Promise<HostThreadRemovalOutcome | { kind: "refused"; message: string }>;
  /** 将一条已持久化成功回执入队；id 由命令 sourceId 稳定派生。 */
  readonly enqueueMergeReceipt: (target: InboundMessage, id: string, text: string) => void;
  /** 命令结果已持久交付后释放对应 outcome lease。 */
  readonly settleHostMerge: (target: InboundMessage, sourceId: string) => void;
  readonly enqueueRemovalReceipt: (target: InboundMessage, id: string, text: string) => void;
  readonly settleHostRemoval: (target: InboundMessage, sourceId: string) => void;
  readonly recoverRemovalArchive: (
    target: InboundMessage,
    receiptOutboxId: string,
    archiveGeneration: number | null,
    deferUntilReady?: boolean,
  ) => boolean;
  /** Reconciles the durable child-route ending from a recovered removal outcome before settlement. */
  readonly reconcileRemovalEnding?: (target: InboundMessage, complete: boolean) => Promise<void>;
  /** Reconciles the durable child-route ending from a recovered merge outcome before settlement. */
  readonly reconcileMergeEnding?: (target: InboundMessage, removed: boolean) => Promise<void>;
  /** 启动恢复成功结果时，重建严格 receipt barrier 后的归档排定。 */
  readonly recoverMergeArchive: (
    target: InboundMessage,
    receiptOutboxId: string,
    sourceId: string,
    archiveGeneration: number | null,
  ) => boolean | void;
  /** 以 strict receipt barrier 异步启动已经排定的归档。 */
  readonly runThreadArchive: (target: InboundMessage) => void;
  /**
   * 原始命令 ID 作为稳定 operationId 读取已有成功收据：非 null 表示该操作已成功，
   * 直接返回而不再执行 wt、不改新操作的 pending；回执/归档由既有 lease/outbox 负责。
   */
  readonly replayThreadMergeSuccess: (
    target: InboundMessage,
    operationId: string,
  ) => Promise<string | null>;
  /** 唯一组装点：`/thread` 的正文与随消息发来的图片/引用一起进入任务。 */
  readonly materialize: (
    message: InboundMessage,
    text?: string,
    signal?: AbortSignal,
    options?: { readonly allowHistoryAttachmentAssociation?: boolean },
  ) => Promise<string | null>;
  /** 命令 claim 与普通命令同一路径；仅 `/thread <任务>` 会在接受任务前释放。 */
  readonly commandClaim: (message: InboundMessage, name: string) => InboundClaim;
  /** 与普通消息同一条的门后 typing 包装。 */
  readonly withMessageTyping: <T>(message: InboundMessage, work: () => Promise<T>) => Promise<T>;
  /** 运行中的回合接受 steering 时把指令并入该回合，否则返回 false 走排队任务。 */
  readonly appendToRunningTask: (message: InboundMessage, text: string) => Promise<boolean>;
  /** 把修复上下文按普通 durable task 语义接受；schedule=false 留给 startup restart recovery。 */
  readonly acceptTask: (message: InboundMessage, text: string, schedule?: boolean) => Promise<boolean>;
  /** 回一条资格/用法文案。 */
  readonly enqueueText: Outbox["enqueueText"];
}

export class ThreadCommands {
  constructor(private readonly deps: ThreadCommandsDeps) {}

  /**
   * `/thread <任务>`: hand the intent to the assistant instead of creating a sub-thread here. The
   * message carries an instruction block, so the agent reads the intent, names the sub-thread and
   * its workspace itself, and drives `octo_management`: a simple or unambiguous intent is
   * dispatched as the work itself so the thread starts at once, an underspecified one after at
   * most the few answers it takes to hand it over, with the detailed, SDD-shaped clarification
   * left to the thread. The body follows the chat's append mode like any other message the
   * assistant has to read: a running turn that accepts steering gets the instruction inside that
   * turn, otherwise it becomes a durable task (`queue` mode included) that waits behind the run.
   * Only groups grow threads, so DMs and threads themselves are refused.
   */
  async handle(
    message: InboundMessage,
    argument: string,
    preparedRequest?: string,
    ingressHooks?: ThreadCommandIngressHooks,
    ingressTaskDispatch?: (body: string) => Promise<void>,
    onHostMergeAccepted?: () => void,
  ): Promise<void> {
    const modelArgument = readThreadModelArgument(argument);
    if (modelArgument !== undefined) {
      await this.deps.handleThreadModel(message, modelArgument);
      return;
    }
    const mergeNote = readThreadMergeNote(argument);
    if (mergeNote !== undefined) {
      await this.handleThreadMergeCommand(message, mergeNote, onHostMergeAccepted, ingressHooks);
      return;
    }
    const removeForce = readThreadRemoveForce(argument);
    if (removeForce !== undefined) {
      if (removeForce === null) await this.deps.enqueueText(message, THREAD_REMOVE_USAGE, null);
      else await this.handleThreadRemoveCommand(message, removeForce, ingressHooks);
      return;
    }
    if (message.channelType === 5) {
      await this.deps.enqueueText(message, THREAD_NESTED_TEXT, null);
      return;
    }
    if (message.channelType !== 2) {
      await this.deps.enqueueText(message, THREAD_GROUP_ONLY_TEXT, null);
      return;
    }
    const intent = argument.trim();
    if (intent.length === 0) {
      await this.deps.enqueueText(message, THREAD_USAGE, null);
      return;
    }
    // 这条命令的正文就是交给助手的任务正文：先释放命令 claim，再走与普通任务同一条组装点
    // （claim + 下载 + 转写 + 附件块），否则随消息发来的图片只剩 `[图片]` 占位。
    this.deps.store.releaseClaim(this.deps.commandClaim(message, "thread"));
    await this.deps.withMessageTyping(message, async () => {
      const request = preparedRequest ?? await this.deps.materialize(
        message,
        intent,
        undefined,
        { allowHistoryAttachmentAssociation: false },
      );
      if (request === null) return;
      const body = threadIntentPrompt(request);
      if (ingressTaskDispatch !== undefined) {
        await ingressTaskDispatch(body);
        return;
      }
      if (await this.deps.appendToRunningTask(message, body)) return;
      await this.deps.acceptTask(message, body);
    });
  }

  /** Resume only durable command delivery; a known merge outcome is never executed again. */
  async recoverHostMergeOutcome(lease: HostMergeLeaseRecord): Promise<void> {
    const outcome = lease.outcome;
    if (!outcome) throw new Error("host merge command recovery requires a persisted outcome");
    const target: InboundMessage = {
      channelType: lease.channelType,
      channelId: lease.channelId,
      messageId: lease.sourceId,
      senderId: lease.senderId ?? "",
      text: lease.commandText ?? "",
      mentionedUserIds: [],
      attachments: [],
      quoted: null,
      supported: true,
      messageSeq: lease.messageSeq ?? 0,
      messageTimestamp: 0,
    };
    if (outcome.kind === "succeeded") {
      if (lease.commandText === null) throw new Error("host merge success recovery is missing its original command");
      await this.deps.reconcileMergeEnding?.(target, outcome.summary.removed);
      const receiptId = lease.receiptOutboxId ?? mergeReceiptId(lease.botUid, target, lease.sourceId);
      const archiveScheduled = outcome.summary.removed
        ? this.deps.recoverMergeArchive(target, receiptId, lease.sourceId, lease.archiveGeneration)
        : false;
      const currentOwnership = this.deps.store.getThreadWorkspace(lease.botUid, target);
      const workspaceRootRetained = currentOwnership?.layout === "shared"
        ? undefined
        : currentOwnership?.workspaceRoot ?? undefined;
      const generatedReceipt = threadMergeReceipt({
        ...outcome.summary,
        ...(workspaceRootRetained === undefined ? {} : { workspaceRootRetained }),
        ...(archiveScheduled !== false ? { archive: "scheduled" as const } : {}),
      });
      const existingReceipt = this.deps.store.getOutbox(receiptId);
      const receiptText = existingReceipt?.botUid === lease.botUid
        && existingReceipt.channelType === target.channelType
        && existingReceipt.channelId === target.channelId
        && existingReceipt.kind === "text"
        ? existingReceipt.text ?? generatedReceipt
        : generatedReceipt;
      this.deps.enqueueMergeReceipt(target, receiptId, receiptText);
      this.completeRecoveredThreadCommand(lease.botUid, target);
      this.deps.settleHostMerge(target, lease.sourceId);
      return;
    }
    if (outcome.kind === "not-started") {
      await this.deps.reconcileMergeEnding?.(target, false);
      const receiptId = lease.receiptOutboxId ?? mergeReceiptId(lease.botUid, target, lease.sourceId);
      this.deps.enqueueMergeReceipt(target, receiptId, threadMergeNotStartedReceipt(outcome.diagnostic));
      this.completeRecoveredThreadCommand(lease.botUid, target);
      this.deps.settleHostMerge(target, lease.sourceId);
      return;
    }
    if (lease.commandText === null) throw new Error("host merge repair recovery is missing its original command");
    await this.deps.reconcileMergeEnding?.(target, false);
    await this.acceptMergeRepairTask({
      message: target,
      sourceId: lease.sourceId,
      workspacePath: lease.cwd,
      note: lease.operatorNote ?? "",
      error: safeDisplayText(outcome.diagnostic, 200) ?? "未知错误",
      originalCommand: lease.commandText,
      schedule: false,
    });
    this.completeRecoveredThreadCommand(lease.botUid, target);
    this.deps.settleHostMerge(target, lease.sourceId);
  }

  /** Restore only the durable receipt/archive path; never retry a removal after process recovery. */
  async recoverHostRemovalOutcome(lease: HostRemovalLeaseRecord): Promise<void> {
    const outcome = lease.outcome;
    if (outcome === null) throw new Error("host removal recovery requires a persisted outcome");
    if (lease.commandText === null || lease.receiptOutboxId.length === 0) {
      throw new Error("host removal recovery is missing its original receipt identity");
    }
    const target: InboundMessage = {
      channelType: lease.channelType,
      channelId: lease.channelId,
      messageId: lease.sourceId,
      senderId: lease.senderId ?? "",
      text: lease.commandText,
      mentionedUserIds: [],
      attachments: [],
      quoted: null,
      supported: true,
      messageSeq: lease.messageSeq ?? 0,
      messageTimestamp: 0,
    };
    this.deps.enqueueRemovalReceipt(target, lease.receiptOutboxId, outcome.receiptText);
    await this.deps.reconcileRemovalEnding?.(target, outcome.kind === "complete");
    if (outcome.kind === "complete") {
      this.deps.recoverRemovalArchive(target, lease.receiptOutboxId, lease.archiveGeneration, true);
    }
    this.completeRecoveredThreadCommand(lease.botUid, target);
    this.deps.settleHostRemoval(target, lease.sourceId);
  }

  private completeRecoveredThreadCommand(botUid: string, message: InboundMessage): void {
    const claim = this.deps.commandClaim(message, "thread");
    this.deps.store.completeCommand(claim);
    if (this.deps.store.getCommandClaimState(botUid, message, message.messageId) !== "completed") {
      throw new Error("recovered host command completion was not persisted");
    }
  }

  private publishHostRemovalOutcome(
    message: InboundMessage,
    sourceId: string,
    receiptOutboxId: string,
    outcome: HostThreadRemovalOutcome,
    archiveGeneration: number | null,
  ): void {
    this.deps.enqueueRemovalReceipt(message, receiptOutboxId, outcome.receiptText);
    if (outcome.kind === "complete" && archiveGeneration !== null
      && this.deps.recoverRemovalArchive(message, receiptOutboxId, archiveGeneration)) {
      this.deps.runThreadArchive(message);
    }
    this.deps.settleHostRemoval(message, sourceId);
  }

  private async archiveReadyFork(message: InboundMessage, mode: "merge" | "remove"): Promise<boolean> {
    const botUid = this.deps.botUid();
    if (botUid === undefined || this.deps.store.getThreadForkByTarget(botUid, message)?.phase !== "ready") {
      return false;
    }
    await this.deps.archiveForkThread(message, mode);
    return true;
  }

  private async handleThreadRemoveCommand(
    message: InboundMessage,
    force: boolean,
    ingressHooks?: ThreadCommandIngressHooks,
  ): Promise<void> {
    if (message.channelType !== 5) {
      await this.deps.enqueueText(message, THREAD_REMOVE_THREAD_ONLY_TEXT, null);
      return;
    }
    if (await this.archiveReadyFork(message, "remove")) return;
    const botUid = this.deps.botUid();
    if (botUid === undefined) {
      await this.deps.enqueueText(message, "Bot 身份未注册，未执行本地清理。", null);
      return;
    }
    const existing = this.deps.store.getHostRemovalLeaseBySourceId(botUid, message, message.messageId);
    if (existing !== null) {
      if (existing.outcome === null) {
        await this.deps.enqueueText(
          message,
          "此前的本地清理结果未确认；同一消息不会重放或视为成功。请核对资源状态后用新消息决定是否重试。",
          null,
        );
        return;
      }
      this.publishHostRemovalOutcome(
        message,
        message.messageId,
        existing.receiptOutboxId,
        existing.outcome,
        existing.archiveGeneration,
      );
      return;
    }
    const ownership = this.deps.store.getThreadWorkspace(botUid, message);
    if (ownership === null) {
      await this.deps.enqueueText(message, THREAD_REMOVE_NO_OWNERSHIP_TEXT, null);
      return;
    }
    if (!this.deps.worktrees) {
      await this.deps.enqueueText(message, THREAD_REMOVE_UNCONFIGURED_TEXT, null);
      return;
    }
    ingressHooks?.onReservationInstalled();
    ingressHooks?.checkpoint?.("waiting-session");
    const receiptOutboxId = removalReceiptId(botUid, message, message.messageId);
    const archiveGeneration = this.deps.archiveGeneration(message);
    let result: HostThreadRemovalOutcome | { kind: "refused"; message: string };
    try {
      result = await this.deps.executeHostRemoval(
        message,
        ownership,
        force,
        receiptOutboxId,
        archiveGeneration,
        ingressHooks,
      );
    } catch (error) {
      if (this.deps.stopping() || ingressHooks?.signal?.aborted) return;
      await this.deps.enqueueText(
        message,
        `本地工作区清理未完成且不会自动重试：${boundedThreadCommandError(error)}。请核对资源后重新执行 /thread remove。`,
        null,
      );
      return;
    }
    if (this.deps.stopping() || ingressHooks?.signal?.aborted) return;
    if (result.kind === "refused") {
      await this.deps.enqueueText(message, result.message, null);
      return;
    }
    this.publishHostRemovalOutcome(
      message,
      message.messageId,
      receiptOutboxId,
      result,
      archiveGeneration,
    );
  }

  /**
   * `/thread merge`: host-first；资格拒绝只回复，不接任务。实际 wt pipeline 成功后回稳定 outbox
   * receipt；只有 shared core 明确标记为执行失败时，才用稳定合成消息创建一次修复 task。
   */
  private async handleThreadMergeCommand(
    message: InboundMessage,
    mergeNote: string,
    onHostMergeAccepted?: () => void,
    ingressHooks?: ThreadCommandIngressHooks,
  ): Promise<void> {
    if (message.channelType !== 5) {
      await this.deps.enqueueText(message, THREAD_MERGE_THREAD_ONLY_TEXT, null);
      return;
    }
    if (await this.archiveReadyFork(message, "merge")) return;
    const replay = await this.deps.replayThreadMergeSuccess(message, message.messageId);
    if (replay !== null) return;
    const archiveGeneration = this.deps.archiveGeneration(message);
    const ownership = this.deps.store.getThreadWorkspace(this.deps.botUid()!, message);
    if (ownership?.layout === "shared") {
      await this.deps.enqueueText(message, THREAD_MERGE_MULTI_PROJECT_TEXT, null);
      return;
    }
    if (await this.deps.refuseIncompleteThreadWorkspace(message)) return;
    const worktrees = this.deps.worktrees;
    if (!worktrees) {
      await this.deps.enqueueText(message, THREAD_MERGE_UNCONFIGURED_TEXT, null);
      return;
    }
    const binding = this.deps.store.getBinding(this.deps.botUid()!, message);
    if (!binding || binding.cwdPinned !== true) {
      await this.deps.enqueueText(message, THREAD_MERGE_NO_WORKSPACE_TEXT, null);
      return;
    }
    ingressHooks?.onReservationInstalled();
    ingressHooks?.checkpoint?.("planning");
    const available = await worktrees.worktrunk(ingressHooks?.signal);
    if (!available.available) {
      await this.deps.enqueueText(
        message,
        `${worktrunkUnavailableText()}，/thread merge 不可用。`,
        null,
      );
      return;
    }
    await this.deps.ensureThreadListen(message);
    const receiptOutboxId = mergeReceiptId(this.deps.botUid()!, message, message.messageId);
    const note = safeDisplayText(mergeNote, 200) ?? "";
    const originalCommand = safeDisplayText(message.text, 800)
      ?? `/thread merge${note.length === 0 ? "" : ` ${note}`}`;
    await this.deps.withMessageTyping(message, async () => {
      let summary: WorktreeMergeSummary & { archive?: "scheduled" };
      try {
        summary = await this.deps.executeHostMerge(
          message,
          binding,
          receiptOutboxId,
          archiveGeneration,
          note,
          onHostMergeAccepted,
          ingressHooks,
        );
      } catch (error) {
        if (this.deps.stopping()) return;
        const botUid = this.deps.botUid();
        const nonStart = botUid === undefined
          ? null
          : this.deps.store.getHostMergeLeaseBySourceId(botUid, message, message.messageId);
        if (nonStart?.outcome?.kind === "not-started") {
          this.deps.enqueueMergeReceipt(
            message,
            nonStart.receiptOutboxId ?? receiptOutboxId,
            threadMergeNotStartedReceipt(nonStart.outcome.diagnostic),
          );
          if (botUid !== undefined) this.completeRecoveredThreadCommand(botUid, message);
          this.deps.settleHostMerge(message, message.messageId);
          return;
        }
        if (ingressHooks?.signal?.aborted) return;
        if (error instanceof WorktreeMergeExecutionError) {
          await this.acceptMergeRepairTask({
            message,
            sourceId: message.messageId,
            workspacePath: binding.cwd,
            note,
            error: boundedThreadCommandError(error),
            originalCommand,
          });
          this.deps.settleHostMerge(message, message.messageId);
          return;
        }
        await this.deps.enqueueText(
          message,
          `合并未完成且不会自动重试：${boundedThreadCommandError(error)}。请先核对目标分支与工作区，再决定是否重新发起。`,
          null,
        );
        return;
      }
      if (this.deps.stopping()) return;
      this.deps.enqueueMergeReceipt(message, receiptOutboxId, threadMergeReceipt(summary));
      this.deps.runThreadArchive(message);
      this.deps.settleHostMerge(message, message.messageId);
    });
  }

  private async acceptMergeRepairTask(input: {
    readonly message: InboundMessage;
    readonly sourceId: string;
    readonly workspacePath: string;
    readonly note: string;
    readonly error: string;
    readonly originalCommand: string;
    readonly schedule?: boolean;
  }): Promise<void> {
    const repairMessage: InboundMessage = {
      ...input.message,
      messageId: `thread-merge-repair:${input.sourceId}`,
      text: input.originalCommand,
      mentionedUserIds: [],
      attachments: [],
      quoted: null,
    };
    const prompt = threadMergeRepairPrompt(
      input.workspacePath,
      input.note,
      input.error,
      input.originalCommand,
    );
    const accepted = await this.deps.acceptTask(repairMessage, prompt, input.schedule);
    if (accepted) return;
    const botUid = this.deps.botUid();
    const existing = botUid === undefined
      ? null
      : this.deps.store.getTaskByMessageId(botUid, repairMessage, repairMessage.messageId);
    if (existing) return;
    await this.deps.enqueueText(
      input.message,
      "合并已实际失败，但修复任务未能持久接收；合并结果已保留待恢复，未重新执行合并。",
      null,
    );
    throw new Error("merge repair task was not durably accepted");
  }
}
