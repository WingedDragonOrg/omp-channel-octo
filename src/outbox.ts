import { randomUUID } from "node:crypto";
import { stat } from "node:fs/promises";
import type { ChannelTransport, ChatTarget, TextEvent, TextMention } from "./contracts.ts";
import { asAppError, failureText, type AppError } from "./errors.ts";
import type { ChannelStore } from "./store/index.ts";
import type {
  OutboxNoticeGuard,
  OutboxRecord,
  TextStreamOutboxCommit,
  TextStreamOutboxSegment,
} from "./store/store-records.ts";
import { parseReplyMemberMarkers, type ReplyTextPart } from "./outbox-mentions.ts";
import {
  createFileLinkStream,
  createZedFileLinkResolvers,
  protectedMarkdownLinkRanges,
  resolveMarkdownFileLinks,
  splitUtf8WithProtectedMarkdownLinks,
  type FileLinkResolution,
  type FileLinkStream,
} from "./file-links.ts";
import { streamTargetKey, targetKey } from "./target.ts";
export type { OutboxNoticeGuard } from "./store/store-records.ts";

const MAX_TEXT_BYTES = 3_000;
/** 同一条文本流两次编辑之间的最小间隔，合并高频快照。 */
const TEXT_MERGE_MS = 1_000;
/**
 * 单条投递在放弃（`dead`）前的最大尝试次数：到点就把队首让给后面的消息，一条投不出去的
 * 消息不能让整个聊天永久静音。预算按当前内容的连续失败次数计——成功投递或内容更新都会
 * 清零 `attempts`，因此流式消息不会把历史失败攒成一次误判。
 */
const MAX_OUTBOX_ATTEMPTS = 6;
/** 投递重试退避：1s 起、翻倍、上限 30s，向下抖动（与传输层重连同口径）。 */
const OUTBOX_RETRY_BASE_MS = 1_000;
const OUTBOX_RETRY_MAX_MS = 30_000;
const OUTBOX_RETRY_JITTER_MIN = 0.75;

/**
 * 分段断点候选，层级从高到低：换行 > 句末标点 > 逗号/顿号 > 空白，都没有才在窗口末尾硬切。
 * ASCII 标点只有后面是空白或文本结尾才算断点，免得小数、URL 和缩写被当成断点。
 */
const SENTENCE_CUTS: Record<string, true> = { "。": true, "！": true, "？": true, "；": true, "…": true };
const CLAUSE_CUTS: Record<string, true> = { "，": true, "、": true, ",": true, ";": true };
const WORD_CUTS: Record<string, true> = { " ": true, "\t": true };
const ASCII_CUTS: Record<string, true> = { ".": true, "!": true, "?": true, ",": true, ";": true };
const SPACE_CHARS: Record<string, true> = { " ": true, "\t": true, "\n": true, "\r": true };

/** 每个 code point 的 UTF-8 字节数；不落地编码结果，避免逐字符分配。 */
function utf8ByteLength(codePoint: number): number {
  if (codePoint < 0x80) return 1;
  if (codePoint < 0x800) return 2;
  if (codePoint < 0x10000) return 3;
  return 4;
}

/** 在 `cut` 处断开的层级：0 不是断点，1 换行，2 句末标点，3 逗号/顿号，4 空白。 */
function cutTier(characters: readonly string[], cut: number): number {
  const character = characters[cut - 1] as string;
  if (character === "\n") return 1;
  const following = characters[cut];
  if (
    ASCII_CUTS[character] === true &&
    following !== undefined &&
    SPACE_CHARS[following] !== true
  ) {
    return 0;
  }
  if (SENTENCE_CUTS[character] === true) return 2;
  if (CLAUSE_CUTS[character] === true) return 3;
  if (WORD_CUTS[character] === true) return 4;
  return 0;
}

/** 在 `(start, end]` 里取层级最高、同层最靠后的断点；没有断点时返回窗口末尾。 */
function findCut(characters: readonly string[], start: number, end: number): number {
  let sentence = -1;
  let clause = -1;
  let word = -1;
  for (let cut = end; cut > start; cut -= 1) {
    const tier = cutTier(characters, cut);
    if (tier === 0) continue;
    if (tier === 1) return cut;
    if (tier === 2 && sentence < 0) sentence = cut;
    else if (tier === 3 && clause < 0) clause = cut;
    else if (tier === 4 && word < 0) word = cut;
  }
  if (sentence > 0) return sentence;
  if (clause > 0) return clause;
  if (word > 0) return word;
  return end;
}

/**
 * 按 UTF-8 字节上限贪心分段：剩余内容放得下就是当前最后一段（流式增量继续编辑它），
 * 放不下就在恰好放得下的窗口内取最后一个自然断点——换行、句末标点、逗号/顿号、
 * 空白——都没有才在窗口末尾硬切。断点字符归上一段，其后的空白留在下一段开头，
 * 不修剪也不吞并。每段的边界只由它自己的窗口决定，所以已切出的段不随流式增量重排。
 */
export function splitUtf8(text: string, maxBytes = MAX_TEXT_BYTES): string[] {
  if (text.length === 0) return [""];
  const characters = Array.from(text);
  const chunks: string[] = [];
  let start = 0;
  while (start < characters.length) {
    let bytes = 0;
    let end = start;
    while (end < characters.length) {
      const size = utf8ByteLength(characters[end]?.codePointAt(0) ?? 0);
      if (bytes + size > maxBytes) break;
      bytes += size;
      end += 1;
    }
    if (end === characters.length) {
      chunks.push(characters.slice(start).join(""));
      break;
    }
    const cut = end > start ? findCut(characters, start, end) : start + 1;
    chunks.push(characters.slice(start, cut).join(""));
    start = cut;
  }
  return chunks;
}
interface MentionSpan {
  start: number;
  end: number;
  uid: string;
  codeUnitLength: number;
}

interface ProtectedSpan {
  start: number;
  end: number;
}

function isInsideMention(cut: number, mentions: readonly MentionSpan[]): boolean {
  let lower = 0;
  let upper = mentions.length - 1;
  while (lower <= upper) {
    const middle = Math.floor((lower + upper) / 2);
    const mention = mentions[middle] as MentionSpan;
    if (cut <= mention.start) {
      upper = middle - 1;
    } else if (cut >= mention.end) {
      lower = middle + 1;
    } else {
      return true;
    }
  }
  return false;
}

function findMentionSafeCut(
  characters: readonly string[],
  start: number,
  end: number,
  mentions: readonly MentionSpan[],
  protectedRanges: readonly ProtectedSpan[],
): number {
  let sentence = -1;
  let clause = -1;
  let word = -1;
  for (let cut = end; cut > start; cut -= 1) {
    if (
      isInsideMention(cut, mentions)
      || protectedRanges.some((range) => cut > range.start && cut < range.end)
    ) {
      continue;
    }
    const tier = cutTier(characters, cut);
    if (tier === 0) continue;
    if (tier === 1) return cut;
    if (tier === 2 && sentence < 0) sentence = cut;
    else if (tier === 3 && clause < 0) clause = cut;
    else if (tier === 4 && word < 0) word = cut;
  }
  if (sentence > 0) return sentence;
  if (clause > 0) return clause;
  if (word > 0) return word;
  return end;
}

/** Splits one parsed message while keeping mentions and converted file-link units intact. */
function splitMentionedText(
  parts: readonly ReplyTextPart[],
  protectedHrefs: readonly string[],
): TextStreamOutboxSegment[] {
  const textParts: string[] = [];
  const mentions: MentionSpan[] = [];
  let codePointOffset = 0;
  for (const part of parts) {
    textParts.push(part.text);
    let partCodePoints = 0;
    for (const _character of part.text) partCodePoints += 1;
    if (part.type === "mention") {
      mentions.push({
        start: codePointOffset,
        end: codePointOffset + partCodePoints,
        uid: part.uid,
        codeUnitLength: part.text.length,
      });
    }
    codePointOffset += partCodePoints;
  }

  const joinedText = textParts.join("");
  const characters = Array.from(joinedText);
  if (characters.length === 0) return [];
  const codeUnitOffsets = new Array<number>(characters.length + 1);
  codeUnitOffsets[0] = 0;
  for (let index = 0; index < characters.length; index += 1) {
    codeUnitOffsets[index + 1] = (codeUnitOffsets[index] ?? 0) + (characters[index]?.length ?? 0);
  }
  const protectedRanges = protectedMarkdownLinkRanges(joinedText, protectedHrefs).map((range) => ({
    start: codePointOffsetAt(codeUnitOffsets, range.start),
    end: codePointOffsetAt(codeUnitOffsets, range.end),
  }));

  const chunks: TextStreamOutboxSegment[] = [];
  let start = 0;
  while (start < characters.length) {
    let bytes = 0;
    let end = start;
    while (end < characters.length) {
      const size = utf8ByteLength(characters[end]?.codePointAt(0) ?? 0);
      if (bytes + size > MAX_TEXT_BYTES) break;
      bytes += size;
      end += 1;
    }
    const crossing = protectedRanges.find(
      (range) => range.start >= start && range.start < end && range.end > end,
    );
    const safeEnd = crossing?.start ?? end;
    let cut = end === characters.length
      ? end
      : findMentionSafeCut(characters, start, safeEnd, mentions, protectedRanges);
    if (cut < characters.length && isInsideMention(cut, mentions)) {
      const atom = mentions.find((mention) => cut > mention.start && cut < mention.end);
      if (atom) cut = atom.start > start ? atom.start : atom.end;
    }

    const uids: string[] = [];
    const uidSet = new Set<string>();
    const entities: TextMention["entities"] = [];
    for (const mention of mentions) {
      if (mention.start < start || mention.end > cut) continue;
      const uid = mention.uid;
      if (!uidSet.has(uid)) {
        uidSet.add(uid);
        uids.push(uid);
      }
      entities.push({
        uid,
        offset: (codeUnitOffsets[mention.start] ?? 0) - (codeUnitOffsets[start] ?? 0),
        length: mention.codeUnitLength,
      });
    }
    chunks.push({
      text: characters.slice(start, cut).join(""),
      mention: entities.length === 0 ? null : { uids, entities },
    });
    start = cut;
  }
  return chunks;
}

function codePointOffsetAt(offsets: readonly number[], codeUnitOffset: number): number {
  let low = 0;
  let high = offsets.length - 1;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    if ((offsets[middle] ?? 0) < codeUnitOffset) low = middle + 1;
    else high = middle;
  }
  return low;
}


function isPermanentOutboxError(error: unknown, item: OutboxRecord): boolean {
  if (!error || typeof error !== "object") return false;
  const candidate = error as {
    code?: unknown;
    permanent?: unknown;
    status?: unknown;
  };
  // bot API 把内部失败（含瞬时 500）包在线缆 400 上：机器码比状态码更可信。
  if (candidate.code === "err.server.bot_api.store_failed") return false;
  if (candidate.permanent === true) return true;
  if (
    typeof candidate.status === "number" &&
    candidate.status >= 400 &&
    candidate.status < 500 &&
    ![408, 409, 425, 429].includes(candidate.status)
  ) {
    return true;
  }
  return item.kind === "file" && candidate.code === "ENOENT";
}

/**
 * 出站投递需要的那部分服务状态。队列状态、节流计时器与在途尝试都留在本模块内；服务只经
 * `Outbox` 入队与排空，文字回复、流式编辑与文件投递因此共用一条通道。
 */
export interface OutboxDeps {
  readonly store: ChannelStore;
  readonly transport: ChannelTransport;
  botUid(): string | undefined;
  /** 只有已启动的服务才投递；未启动时入队内容留给下一个进程恢复。 */
  started(): boolean;
  /** Revalidates guarded notice authorization and source state at each transport dispatch. */
  noticeAllowed?(target: ChatTarget, botUid: string, guard: OutboxNoticeGuard): boolean;
  /** Called synchronously after a changed assistant final snapshot is durably committed. */
  onAssistantFinal?(target: ChatTarget, taskId: string, messageId: string, text: string): void;
}

export interface OutboxTextEnqueueReceipt {
  readonly ids: readonly string[];
  wait(signal: AbortSignal): Promise<"sent" | "dead">;
}


function stableTextOutboxId(prefix: string, index: number): string {
  return index === 0 ? prefix : `${prefix}:${index}`;
}

export function stableTextOutboxIds(prefix: string, text: string): string[] {
  return splitUtf8(text).map((_chunk, index) => stableTextOutboxId(prefix, index));
}

function sameNoticeGuard(left: OutboxNoticeGuard | null, right: OutboxNoticeGuard | null): boolean {
  if (left === null || right === null) return left === right;
  if (left.kind !== right.kind) return false;
  if (left.kind === "loop" && right.kind === "loop") {
    return left.workspaceId === right.workspaceId && left.bindingVersion === right.bindingVersion;
  }
  return left.kind === "watch-failure"
    && right.kind === "watch-failure"
    && left.watchId === right.watchId;
}

function deliveryWaitAbortError(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error("outbox delivery wait aborted");
}

export interface StreamTextOptions {
  /** Enables the ordinary assistant reply marker syntax; notices and host text must leave this false. */
  parseMentions?: boolean;
  /** Opts a task-event text stream into post-commit final-snapshot observation. */
  observeReferences?: boolean;
  /** Resolves configured Markdown file links using the persisted task context. */
  resolveFileLinks?: boolean;
  /** Resolver work is cancelled when its task or the service stops. */
  fileLinkSignal?: AbortSignal;
}

export interface Outbox {
  enqueueText(
    target: ChatTarget,
    text: string,
    taskId: string | null,
    stableIdPrefix?: string,
  ): OutboxTextEnqueueReceipt | void;
  enqueueTrackedText(
    target: ChatTarget,
    text: string,
    taskId: string,
    stableIdPrefix: string,
  ): OutboxTextEnqueueReceipt;
  enqueueNotice(
    target: ChatTarget,
    text: string,
    guard: OutboxNoticeGuard,
    stableIdPrefix?: string,
  ): void;
  enqueueStreamText(
    target: ChatTarget,
    taskId: string,
    event: TextEvent,
    options?: StreamTextOptions,
  ): void;
  flush(target: ChatTarget, announceUnknown?: boolean): Promise<void>;
  flushAll(): void;
  /** 注册一个任务的文本投递取消句柄：任务被中断时中止其所有在途尝试。 */
  registerTask(taskId: string): { stop(): void };
  /** 丢弃任务的取消句柄（任务结束时调用，无需中止）。 */
  forgetTask(taskId: string): void;
  /** 任务不再有排队内容时释放其取消句柄。 */
  releaseIfIdle(taskId: string): void;
  /** 停机第一步：中止所有在途投递尝试（文字、文件与送达状态提示）。 */
  abortAll(): void;
  /** 停机第二步：清掉重试与流式计时器。 */
  stopTimers(): void;
  /** 停机第三步：等待在途排空结束。 */
  settle(): Promise<void>;
  /** Waits for each message's latest file-link snapshot to commit and propagates persistence failures. */
  settleStreamText(taskId: string): Promise<void>;
}

export function createOutboxDelivery(deps: OutboxDeps): Outbox {
  const outboxFlushes = new Map<string, Promise<void>>();
  const outboxActive = new Set<string>();
  const retryTimers = new Map<string, NodeJS.Timeout>();
  const noticeCheckTimers = new Map<string, NodeJS.Timeout>();
  const streamTimers = new Map<string, NodeJS.Timeout>();
  const streamNotBefore = new Map<string, number>();
  const textAbortControllers = new Map<string, AbortController>();
  const deliveryAttempts = new Set<AbortController>();
  const fileLinkStreams = new Map<string, { taskId: string; stream: FileLinkStream }>();
  const deliveryWaiters = new Map<string, Set<() => void>>();

  function currentBotUid(): string {
    const uid = deps.botUid();
    if (uid === undefined) throw new Error("Bot 身份未注册");
    return uid;
  }
  function textDeliveryState(
    ids: readonly string[],
    target: ChatTarget,
    taskId: string | null,
  ): "sent" | "dead" | null {
    let allSent = true;
    const botUid = currentBotUid();
    for (const id of ids) {
      const item = deps.store.getOutbox(id);
      if (item === null) return null;
      if (
        item.botUid !== botUid
        || item.channelType !== target.channelType
        || item.channelId !== target.channelId
        || item.taskId !== taskId
        || item.kind !== "text"
        || item.clientMsgNo !== id
      ) throw new Error("stable text outbox identity conflicts with a different delivery");
      if (item.state === "dead") return "dead";
      if (item.state !== "sent") allSent = false;
    }
    return allSent ? "sent" : null;
  }

  function waitForTextDelivery(
    ids: readonly string[],
    target: ChatTarget,
    taskId: string | null,
    signal: AbortSignal,
  ): Promise<"sent" | "dead"> {
    return (async () => {
      if (ids.length === 0) return "sent";
      const aborted = Promise.withResolvers<never>();
      const abortWait = (): void => aborted.reject(deliveryWaitAbortError(signal));
      signal.addEventListener("abort", abortWait, { once: true });
      try {
        for (;;) {
          if (signal.aborted) throw deliveryWaitAbortError(signal);
          const state = textDeliveryState(ids, target, taskId);
          if (state !== null) return state;
          const changed = Promise.withResolvers<void>();
          const notify = (): void => changed.resolve();
          for (const id of ids) {
            const waiters = deliveryWaiters.get(id) ?? new Set<() => void>();
            waiters.add(notify);
            deliveryWaiters.set(id, waiters);
          }
          try {
            if (signal.aborted) throw deliveryWaitAbortError(signal);
            const current = textDeliveryState(ids, target, taskId);
            if (current !== null) return current;
            await Promise.race([changed.promise, aborted.promise]);
          } finally {
            for (const id of ids) {
              const waiters = deliveryWaiters.get(id);
              waiters?.delete(notify);
              if (waiters?.size === 0) deliveryWaiters.delete(id);
            }
          }
        }
      } finally {
        signal.removeEventListener("abort", abortWait);
      }
    })();
  }

  function notifyTextDeliveryChanged(id: string): void {
    for (const notify of deliveryWaiters.get(id) ?? []) notify();
  }

  function releaseTextAbortIfIdle(taskId: string): void {
    if (!deps.botUid()) return;
    const task = deps.store.getTask(taskId);
    if (
      !task ||
      task.state === "queued" ||
      task.state === "running" ||
      deps.store.listPendingOutbox(currentBotUid()).some((item) => item.taskId === taskId)
    ) {
      return;
    }
    textAbortControllers.delete(taskId);
    const streamMarker = `:${taskId}:`;
    for (const [key, timer] of streamTimers) {
      if (!key.includes(streamMarker)) continue;
      clearTimeout(timer);
      streamTimers.delete(key);
    }
    for (const key of streamNotBefore.keys()) {
      if (key.includes(streamMarker)) streamNotBefore.delete(key);
    }
    for (const [key, pipeline] of fileLinkStreams) {
      if (pipeline.taskId === taskId) fileLinkStreams.delete(key);
    }
  }

  async function settleStreamText(taskId: string): Promise<void> {
    const results = await Promise.allSettled([...fileLinkStreams.values()]
      .filter((pipeline) => pipeline.taskId === taskId)
      .map((pipeline) => pipeline.stream.settle()));
    const failures = results.flatMap((result) => result.status === "rejected" ? [result.reason] : []);
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(failures, "assistant file-link projections failed to settle");
    }
  }

  async function resolveWithAbort(
    resolution: FileLinkResolution | Promise<FileLinkResolution>,
    text: string,
    cwd: string,
    final: boolean,
    signal: AbortSignal,
  ): Promise<FileLinkResolution> {
    const fallback = await resolveMarkdownFileLinks(text, cwd, [], final);
    if (signal.aborted) return fallback;
    const { promise, resolve } = Promise.withResolvers<FileLinkResolution>();
    const abortHandler = (): void => resolve(fallback);
    signal.addEventListener("abort", abortHandler, { once: true });
    try {
      return await Promise.race([Promise.resolve(resolution), promise]);
    } finally {
      signal.removeEventListener("abort", abortHandler);
    }
  }
  function enqueueStreamText(
    target: ChatTarget,
    taskId: string,
    event: TextEvent,
    options: StreamTextOptions = {},
  ): void {
    if (!deps.botUid()) return;
    const bodyStreamId = `${taskId}:${event.messageId}`;
    const previousBody = deps.store.listTextStream(currentBotUid(), taskId, bodyStreamId);
    if (!event.final && previousBody.some((item) => item.streamFinal)) return;

    const context = options.resolveFileLinks === true
      ? deps.store.getTaskFileLinkContext(taskId)
      : null;
    const resolvers = context === null ? [] : createZedFileLinkResolvers(context.resolvers);
    if (context !== null && resolvers.length > 0) {
      let pipeline = fileLinkStreams.get(bodyStreamId);
      if (!pipeline) {
        const stream = createFileLinkStream(
          (text, final) => {
            const resolution = resolveMarkdownFileLinks(text, context.cwd, resolvers, final);
            return options.fileLinkSignal === undefined
              ? resolution
              : resolveWithAbort(resolution, text, context.cwd, final, options.fileLinkSignal);
          },
          (resolution, final) => {
            commitTextSnapshot(
              target,
              taskId,
              { ...event, text: resolution.text, final },
              options,
              resolution.protectedHrefs,
              bodyStreamId,
            );
          },
        );
        pipeline = { taskId, stream };
        fileLinkStreams.set(bodyStreamId, pipeline);
      }
      void pipeline.stream.enqueue(event.text, event.final).catch(() => {});
      return;
    }

    commitTextSnapshot(target, taskId, event, options, [], bodyStreamId);
  }

  function commitTextSnapshot(
    target: ChatTarget,
    taskId: string,
    event: TextEvent,
    options: StreamTextOptions,
    protectedHrefs: readonly string[],
    bodyStreamId: string,
  ): void {
    const previousBody = deps.store.listTextStream(currentBotUid(), taskId, bodyStreamId);
    if (!event.final && previousBody.some((item) => item.streamFinal)) return;
    const canParseMentions =
      options.parseMentions === true &&
      (target.channelType === 2 || target.channelType === 5);
    const bodySegments = canParseMentions
      ? splitMentionedText(
        parseReplyMemberMarkers(event.text, !event.final, MAX_TEXT_BYTES),
        protectedHrefs,
      )
      : event.text.length === 0
        ? []
        : protectedHrefs.length === 0
          ? splitUtf8(event.text).map((text) => ({ text, mention: null }))
          : splitUtf8WithProtectedMarkdownLinks(event.text, protectedHrefs)
            .map((text) => ({ text, mention: null }));
    const bodyCommit: TextStreamOutboxCommit = {
      botUid: currentBotUid(),
      target,
      taskId,
      streamMessageId: bodyStreamId,
      segments: bodySegments,
      final: event.final,
      forceFinalSentinel: event.final,
    };
    const changed = deps.store.commitTextStream(bodyCommit);
    if (changed && event.final && options.observeReferences === true && deps.onAssistantFinal) {
      try {
        deps.onAssistantFinal(target, taskId, event.messageId, bodySegments.map(segment => segment.text).join(""));
      } catch {
        // A synchronous observer must not affect durable outbox work or the worker event path.
      }
    }
    if (event.final) {
      // Final snapshots bypass the edit merge window, even if they only repeat a persisted final.
      void flushTarget(target).catch(() => {});
      return;
    }
    if (!changed) return;
    if (previousBody.length > 0) {
      scheduleStreamFlush(target, bodyStreamId);
    } else {
      void flushTarget(target).catch(() => {});
    }
  }

  function scheduleStreamFlush(target: ChatTarget, streamMessageId: string): void {
    const key = streamTargetKey(target, streamMessageId);
    if (streamTimers.has(key) || !deps.started()) return;
    const notBefore = streamNotBefore.get(key) ?? Date.now();
    const timer = setTimeout(() => {
      streamTimers.delete(key);
      void flushTarget(target).catch(() => {});
    }, Math.max(0, notBefore - Date.now()));
    streamTimers.set(key, timer);
  }

  function canSendStreamEdit(item: OutboxRecord, target: ChatTarget): boolean {
    if (!item.streamMessageId || !item.remoteMessageId) return true;
    const key = streamTargetKey(target, item.streamMessageId);
    const notBefore = streamNotBefore.get(key) ?? 0;
    if (Date.now() >= notBefore) return true;
    scheduleStreamFlush(target, item.streamMessageId);
    return false;
  }

  function markStreamEditStarted(item: OutboxRecord, target: ChatTarget): void {
    if (!item.streamMessageId) return;
    const key = streamTargetKey(target, item.streamMessageId);
    streamNotBefore.set(
      key,
      Math.max(streamNotBefore.get(key) ?? 0, Date.now() + TEXT_MERGE_MS),
    );
  }

  function enqueueText(
    target: ChatTarget,
    text: string,
    taskId: string | null,
    stableIdPrefix?: string,
  ): OutboxTextEnqueueReceipt | undefined {
    return enqueueTextInternal(target, text, taskId, stableIdPrefix, null);
  }

  function enqueueTrackedText(
    target: ChatTarget,
    text: string,
    taskId: string,
    stableIdPrefix: string,
  ): OutboxTextEnqueueReceipt {
    return enqueueTextInternal(target, text, taskId, stableIdPrefix, null);
  }
  function enqueueNotice(
    target: ChatTarget,
    text: string,
    guard: OutboxNoticeGuard,
    stableIdPrefix?: string,
  ): void {
    enqueueTextInternal(target, text, null, stableIdPrefix, guard);
  }

  function enqueueTextInternal(
    target: ChatTarget,
    text: string,
    taskId: string | null,
    stableIdPrefix: string,
    noticeGuard: OutboxNoticeGuard | null,
  ): OutboxTextEnqueueReceipt;
  function enqueueTextInternal(
    target: ChatTarget,
    text: string,
    taskId: string | null,
    stableIdPrefix: string | undefined,
    noticeGuard: OutboxNoticeGuard | null,
  ): OutboxTextEnqueueReceipt | undefined;
  function enqueueTextInternal(
    target: ChatTarget,
    text: string,
    taskId: string | null,
    stableIdPrefix: string | undefined,
    noticeGuard: OutboxNoticeGuard | null,
  ): OutboxTextEnqueueReceipt | undefined {
    const botUid = currentBotUid();
    const ids: string[] = [];
    for (const [index, chunk] of splitUtf8(text).entries()) {
      const id = stableIdPrefix === undefined ? randomUUID() : stableTextOutboxId(stableIdPrefix, index);
      const clientMsgNo = stableIdPrefix === undefined ? randomUUID() : id;
      const existing = stableIdPrefix === undefined ? null : deps.store.getOutbox(id);
      if (existing !== null) {
        if (!sameNoticeGuard(existing.noticeGuard, noticeGuard)) {
          throw new Error(noticeGuard === null
            ? "stable text outbox identity conflicts with a guarded notice"
            : "stable notice outbox identity conflicts with a different delivery");
        }
        if (
          existing.botUid !== botUid
          || existing.channelType !== target.channelType
          || existing.channelId !== target.channelId
          || existing.taskId !== taskId
          || existing.kind !== "text"
          || existing.text !== chunk
          || existing.clientMsgNo !== clientMsgNo
        ) throw new Error("stable text outbox identity conflicts with a different delivery");
      } else {
        deps.store.enqueueOutbox({
          id,
          botUid,
          channelId: target.channelId,
          channelType: target.channelType,
          taskId,
          kind: "text",
          text: chunk,
          path: null,
          fileKind: null,
          clientMsgNo,
          noticeGuard,
        });
      }
      ids.push(id);
    }
    flushTarget(target);
    return stableIdPrefix === undefined
      ? undefined
      : { ids, wait: signal => waitForTextDelivery(ids, target, taskId, signal) };
  }

  function flushAllOutbox(): void {
    if (!deps.botUid()) return;
    for (const target of deps.store.listPendingOutboxTargets(currentBotUid())) {
      const key = targetKey(target);
      clearTimeout(retryTimers.get(key));
      retryTimers.delete(key);
      const flush = flushTarget(target, true);
      void flush.then(
        () => {
          void flushTarget(target).catch(() => {});
        },
        () => {
          void flushTarget(target).catch(() => {});
        },
      );
    }
  }
  function flushTarget(target: ChatTarget, announceUnknown = false): Promise<void> {
    if (!deps.botUid() || !deps.started()) return Promise.resolve();
    const key = targetKey(target);
    if (outboxActive.has(key)) return outboxFlushes.get(key) ?? Promise.resolve();
    // New flush triggers must not bypass an active retry delay for a failed delivery.
    if (retryTimers.has(key)) return outboxFlushes.get(key) ?? Promise.resolve();
    outboxActive.add(key);
    const drain = flushTargetInternal(target, announceUnknown, key);
    outboxFlushes.set(key, drain);
    void drain.catch(() => {}).then(() => {
      if (outboxFlushes.get(key) === drain) outboxFlushes.delete(key);
    });
    return drain;
  }

  function clearNoticeCheckRetry(id: string): void {
    clearTimeout(noticeCheckTimers.get(id));
    noticeCheckTimers.delete(id);
  }

  function scheduleNoticeCheckRetry(target: ChatTarget, id: string, delay: number): void {
    if (noticeCheckTimers.has(id) || !deps.started()) return;
    let timer: NodeJS.Timeout;
    timer = setTimeout(() => {
      if (noticeCheckTimers.get(id) !== timer) return;
      noticeCheckTimers.delete(id);
      void flushTarget(target).catch(() => {});
    }, delay);
    noticeCheckTimers.set(id, timer);
  }

  function firstPendingOutboxItem(target: ChatTarget): OutboxRecord | undefined {
    for (const item of deps.store.listPendingOutbox(currentBotUid(), target)) {
      if (!noticeCheckTimers.has(item.id)) return item;
    }
    return undefined;
  }

  function retryDelay(attempts: number): number {
    const exponential = Math.min(
      OUTBOX_RETRY_MAX_MS,
      OUTBOX_RETRY_BASE_MS * 2 ** Math.max(0, attempts - 1),
    );
    return Math.round(
      exponential * (OUTBOX_RETRY_JITTER_MIN + Math.random() * (1 - OUTBOX_RETRY_JITTER_MIN)),
    );
  }

  function deferNoticeAfterPermissionReadFailure(
    item: OutboxRecord,
    target: ChatTarget,
    error: unknown,
  ): void {
    const reason = failureText(error, "notice authorization could not be checked");
    const attempts = deps.store.recordOutboxNoticeCheckFailure(item.id, reason);
    if (attempts === null) return;
    if (attempts >= MAX_OUTBOX_ATTEMPTS) {
      clearNoticeCheckRetry(item.id);
      console.error(
        `[outbox] 放弃投递 ${item.kind} ${item.id} target=${targetKey(target)} attempts=${attempts}：${reason}`,
      );
      deps.store.markOutboxDead(item.id, reason);
      notifyTextDeliveryChanged(item.id);
      return;
    }
    scheduleNoticeCheckRetry(target, item.id, retryDelay(attempts));
  }

  function dropUnauthorizedNotice(item: OutboxRecord, target: ChatTarget): boolean {
    if (item.noticeGuard === null) return false;
    try {
      if (deps.noticeAllowed?.(target, item.botUid, item.noticeGuard) === true) {
        clearNoticeCheckRetry(item.id);
        return false;
      }
    } catch (error) {
      deferNoticeAfterPermissionReadFailure(item, target, error);
      return true;
    }
    clearNoticeCheckRetry(item.id);
    deps.store.markOutboxDead(item.id, "notice is no longer current or authorized");
    notifyTextDeliveryChanged(item.id);
    return true;
  }

  async function flushTargetInternal(
    target: ChatTarget,
    announceUnknown: boolean,
    key: string,
  ): Promise<void> {
    let unknownNoticeSent = false;
    try {
      while (deps.started() && deps.botUid()) {
        const item = firstPendingOutboxItem(target);
        if (!item) return;
        if (
          item.streamMessageId &&
          !item.remoteMessageId &&
          item.state === "pending" &&
          item.attempts === 0 &&
          (item.text ?? "") === ""
        ) {
          deps.store.acknowledgeTextOutbox(item.id, item.desiredVersion, null);
          if (item.taskId) releaseTextAbortIfIdle(item.taskId);
          continue;
        }
        if (
          item.streamMessageId &&
          item.remoteMessageId &&
          !canSendStreamEdit(item, target)
        ) {
          return;
        }
        if (
          announceUnknown &&
          item.state === "unknown" &&
          !item.streamMessageId &&
          !unknownNoticeSent
        ) {
          if (dropUnauthorizedNotice(item, target)) continue;
          unknownNoticeSent = true;
          await sendUnknownNotice(target, item);
          // Shutdown or revocation can land while the best-effort status notice is in flight.
          if (!deps.started()) return;
        }
        // Keep the final check adjacent to sendOutbox: no await occurs before its transport call.
        if (dropUnauthorizedNotice(item, target)) continue;
        let attempted = item;
        try {
          const delivery = await sendOutbox(item, target);
          if (item.streamMessageId) {
            if (delivery.reconcile && delivery.remoteMessageId) {
              deps.store.bindTextOutbox(item.id, delivery.remoteMessageId);
              const bound = deps.store.getOutbox(item.id);
              if (bound?.remoteMessageId) {
                attempted = bound;
                const correction = await sendOutbox(bound, target);
                deps.store.acknowledgeTextOutbox(
                  bound.id,
                  correction.attemptedVersion,
                  correction.remoteMessageId,
                );
              }
              if (item.taskId) releaseTextAbortIfIdle(item.taskId);
              if (
                deps.store.listPendingOutbox(currentBotUid(), target).some(
                  (pending) => pending.streamMessageId === item.streamMessageId,
                )
              ) {
                scheduleStreamFlush(target, item.streamMessageId);
              }
              continue;
            }
            deps.store.acknowledgeTextOutbox(item.id, delivery.attemptedVersion, delivery.remoteMessageId);
            if (item.taskId) releaseTextAbortIfIdle(item.taskId);
          } else {
            deps.store.markOutboxSent(item.id);
            if (item.taskId) releaseTextAbortIfIdle(item.taskId);
            notifyTextDeliveryChanged(item.id);
          }
        } catch (error) {
          // Shutdown aborts are not delivery failures; preserve the durable row for recovery.
          if (!deps.started()) return;
          // Content updates reset the budget; an older in-flight failure must not spend it.
          if (attempted.streamMessageId) {
            const latest = deps.store.getOutbox(attempted.id);
            if (latest && latest.desiredVersion > attempted.desiredVersion) continue;
          }
          const reason = failureText(error, "transport unavailable; delivery is unknown");
          if (item.streamMessageId) {
            deps.store.failTextOutbox(item.id, attempted.desiredVersion, reason);
          } else {
            deps.store.markOutboxFailure(item.id, reason);
          }
          const attempts = attempted.attempts + 1;
          // 永久失败或重试预算耗尽：标记 dead 后继续排空队尾，不把后面的消息一起拖住。
          if (isPermanentOutboxError(error, item) || attempts >= MAX_OUTBOX_ATTEMPTS) {
            console.error(
              `[outbox] 放弃投递 ${item.kind} ${item.id} target=${key} attempts=${attempts}：${reason}`,
            );
            deps.store.markOutboxDead(item.id, reason);
            notifyTextDeliveryChanged(item.id);
            if (item.kind === "file") {
              enqueueText(target, "文件发送失败，未阻塞后续文字回复。", item.taskId);
            }
            continue;
          }
          scheduleOutboxRetry(target, attempts);
          return;
        }
      }
    } finally {
      // Release the drain slot synchronously, before this promise settles: an item enqueued
      // after the last queue read must start a fresh drain instead of waiting for an unrelated
      // flush trigger.
      outboxActive.delete(key);
    }
  }

  function scheduleOutboxRetry(target: ChatTarget, attempts: number): void {
    const key = targetKey(target);
    if (retryTimers.has(key) || !deps.started()) return;
    const delay = retryDelay(attempts);
    const timer = setTimeout(() => {
      retryTimers.delete(key);
      flushTarget(target);
    }, delay);
    retryTimers.set(key, timer);
  }

  async function sendUnknownNotice(target: ChatTarget, item: OutboxRecord): Promise<void> {
    try {
      await withDeliveryAttempt(null, (signal) =>
        deps.transport.sendText(
          target,
          "上一条消息送达状态未知，正在重试。",
          `delivery-unknown-${item.id}`,
          signal,
        ),
      );
    } catch {
      // The notice is intentionally best effort and never creates another outbox item.
    }
  }

  async function withDeliveryAttempt<T>(
    taskId: string | null,
    work: (signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    const attempt = new AbortController();
    const parent = taskId ? textAbortControllers.get(taskId) : undefined;
    const abort = () => attempt.abort();
    if (parent?.signal.aborted) attempt.abort();
    else parent?.signal.addEventListener("abort", abort, { once: true });
    deliveryAttempts.add(attempt);
    try {
      return await work(attempt.signal);
    } finally {
      deliveryAttempts.delete(attempt);
      parent?.signal.removeEventListener("abort", abort);
    }
  }

  async function sendOutbox(
    item: OutboxRecord,
    target: ChatTarget,
  ): Promise<{ remoteMessageId: string | null; reconcile: boolean; attemptedVersion: number }> {
    if (item.kind === "file") {
      if (!item.path || !item.fileKind) throw new Error("invalid file outbox item");
      const path = item.path;
      const fileKind = item.fileKind;
      await withDeliveryAttempt(null, async (signal) => {
        try {
          await stat(path);
        } catch (error) {
          if (asAppError(error).code === "ENOENT") {
            const missing = new Error("outbox file spool is missing") as AppError & { permanent?: boolean };
            missing.code = "ENOENT";
            missing.permanent = true;
            throw missing;
          }
          throw error;
        }
        // Shutdown can land while the stat is in flight: never start a fresh send after it.
        if (signal.aborted) throw new Error("outbox delivery aborted");
        await deps.transport.sendFile(target, path, fileKind, item.clientMsgNo, signal);
      });
      return { remoteMessageId: null, reconcile: false, attemptedVersion: 0 };
    }
    if (item.streamMessageId) {
      if (item.remoteMessageId) {
        markStreamEditStarted(item, target);
        await withDeliveryAttempt(item.taskId, (signal) =>
          deps.transport.editText(
            target,
            item.remoteMessageId!,
            item.text ?? "",
            signal,
            item.mention ?? undefined,
          ),
        );
        return {
          remoteMessageId: item.remoteMessageId,
          reconcile: false,
          attemptedVersion: item.desiredVersion,
        };
      }
      const reconcile = item.state === "unknown";
      deps.store.beginTextCreate(item.id);
      markStreamEditStarted(item, target);
      const createPayload = deps.store.getOutbox(item.id)?.createPayload ??
        item.createPayload ??
        { text: item.text ?? "", mention: item.mention };
      const receipt = await withDeliveryAttempt(item.taskId, (signal) =>
        deps.transport.sendText(
          target,
          createPayload.text,
          item.clientMsgNo,
          signal,
          createPayload.mention ?? undefined,
        ),
      );
      if (!receipt?.messageId) throw new Error("stream text send did not return a remote message id");
      return { remoteMessageId: receipt.messageId, reconcile, attemptedVersion: item.desiredVersion };
    }
    await withDeliveryAttempt(null, (signal) =>
      deps.transport.sendText(target, item.text ?? "", item.clientMsgNo, signal),
    );
    return { remoteMessageId: null, reconcile: false, attemptedVersion: 0 };
  }


  /** 注册一个任务的文本投递取消句柄：任务被中断时中止其所有在途文本尝试。 */
  function registerTask(taskId: string): { stop(): void } {
    const controller = new AbortController();
    textAbortControllers.set(taskId, controller);
    return {
      stop: () => {
        controller.abort();
        if (textAbortControllers.get(taskId) === controller) {
          textAbortControllers.delete(taskId);
        }
      },
    };
  }

  /** 丢弃任务的取消句柄（任务结束时调用，无需中止）。 */
  function forgetTask(taskId: string): void {
    textAbortControllers.delete(taskId);
  }

  function abortAll(): void {
    for (const controller of textAbortControllers.values()) controller.abort();
    for (const controller of deliveryAttempts) controller.abort();
  }

  function stopTimers(): void {
    for (const timer of retryTimers.values()) clearTimeout(timer);
    retryTimers.clear();
    for (const timer of streamTimers.values()) clearTimeout(timer);
    for (const timer of noticeCheckTimers.values()) clearTimeout(timer);
    noticeCheckTimers.clear();
    streamTimers.clear();
    streamNotBefore.clear();
  }

  async function settle(): Promise<void> {
    await Promise.allSettled([
      ...outboxFlushes.values(),
      ...[...fileLinkStreams.values()].map((pipeline) => pipeline.stream.settle()),
    ]);
  }

  return {
    enqueueText,
    enqueueTrackedText,
    enqueueStreamText,
    flush: flushTarget,
    flushAll: flushAllOutbox,
    registerTask,
    forgetTask,
    releaseIfIdle: releaseTextAbortIfIdle,
    abortAll,
    enqueueNotice,
    stopTimers,
    settle,
    settleStreamText,
  };
}
