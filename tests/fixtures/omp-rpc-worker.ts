import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { dirname, join, resolve } from "node:path";
import { contextSidecarPath, writePreparedReceipt } from "../../src/session/context-sidecar.ts";

/**
 * Deterministic RPC-mode child used by omp-worker tests.
 *
 * This deliberately does not call a model.  Its only purpose is to exercise
 * the host-side process, framing, and prompt lifecycle contracts through a
 * real stdin/stdout child process.
 */

type Frame = Record<string, unknown>;

type Scenario =
	| "context-card"
	| "compaction-abort-before-start"
	| "compaction-abort-start-race"
	| "compaction-auto"
	| "compaction-fallback"
	| "compaction-manual"
	| "compaction-manual-inline"
	| "compaction-no-start"
	| "compaction-invalid-usage"
	| "compaction-output-without-result"
	| "compaction-manual-failure"
	| "compaction-start"
	| "compaction-stop-after-start"
	| "normal"
	| "fork"
	| "fork-not-ready"
	| "session-settled"
	| "session-settled-output"
	| "steer-session-settled"
	| "goal-run"
	| "goal-no-generation"
	| "goal-no-progress"
	| "goal-pause-during-run"
	| "goal-drop-during-run"
	| "goal-disabled"
	| "goal-unsupported"
	| "goal-invalid-response"
	| "goal-create-empty-response"
	| "goal-invalid-event"
	| "goal-already-exists"
	| "goal-already-active"
	| "goal-budget-limited"
	| "goal-recover-local"
	| "goal-recover-mismatch"
	| "goal-recover-complete"
	| "goal-recover-gated"
	| "goal-preflight-create"
	| "goal-preflight-resume"
	| "goal-create-tools-gated"
	| "goal-resume-tools-gated"
	| "local"
	| "retry"
	| "goal-control"
	| "retry-resume"
	| "retry-resume-empty"
	| "retry-resume-failure"
	| "retry-resume-model-error"
	| "retry-resume-late-completion"
	| "interrupt-hang"
	| "error"
	| "same-chunk-error"
	| "message-end"
	| "message-end-no-delta"
	| "message-end-empty"
	| "generated-message-id"
	| "late-message-start"
	| "multi-message"
	| "same-message-text"
	| "tool-progress"
	| "tool-summary"
	| "todo-progress"
	| "hub-summary"
	| "command-summary"
	| "todo-failed"
	| "continuation"
	| "model-error"
	| "v2"
	| "ui"
	| "cancel"
	| "steer"
	| "interrupt"
	| "crash"
	| "host-tool"
	| "host-tool-retry-both"
	| "host-tool-retry-first-only"
	| "host-tool-retry-second-only"
	| "host-tool-retry-reverse-order"
	| "host-tool-retry-unmatched"
	| "host-tool-retry-identical-null-id"
	| "host-unknown"
	| "host-cancel"
	| "host-cancel-gated"
	| "host-stop"
	| "subagent-events"
	| "agent-hub"
	| "no-subagent-subscription"
	| "autoresearch"
	| "research"
	| "research-malformed"
	| "research-higher"
	| "no-models"
	| "context-partial"
	| "fast-on"
	| "fast-unavailable"
	| "model-window-only"
	| "ratchet-ask"
	| "ratchet-revise-notify"
	| "ratchet-standalone-input"
	| "native-ask"
	| "native-ask-other"
	| "native-ask-radio-other"
	| "native-ask-other-checked"
	| "native-ask-unidentified"
	| "native-ask-cancel"
	| "native-ask-secret"
	| "native-ask-no-other"
	| "native-ask-start-after-ui"
	| "native-ask-resume-start-after-ui"
	| "native-ask-input-resume-start-after-ui"
	| "native-ask-input-multi-start-after-ui"
	| "native-ask-editor-start-after-ui"
	| "native-ask-input-start-after-ui";

const argv = process.argv.slice(2);

function flag(name: string): string | undefined {
	for (let index = argv.length - 1; index >= 0; index--) {
		const value = argv[index]!;
		if (value === name) return argv[index + 1];
		if (value.startsWith(`${name}=`)) return value.slice(name.length + 1);
	}
	return undefined;
}

function numberFlag(name: string, fallback: number): number {
	const value = Number(flag(name));
	return Number.isFinite(value) && value >= 0 ? value : fallback;
}

function appendLog(value: Frame): void {
	const path = flag("--fixture-log");
	if (!path) return;
	try {
		appendFileSync(path, `${JSON.stringify(value)}\n`, "utf8");
	} catch {
		// A fixture log is diagnostic only.  Tests must exercise RPC behaviour,
		// not turn a diagnostic write failure into an unrelated child failure.
	}
}

/**
 * Optional pid report (`--fixture-pid-out <path>`): written before any RPC handshake so tests that
 * stop the child during startup can still find its pid and assert it was reaped.
 */
{
	const path = flag("--fixture-pid-out");
	if (path) {
		try {
			writeFileSync(path, `${process.pid}\n`, "utf8");
		} catch {
			// Diagnostic only.
		}
	}
}

/**
 * Optional environment report (`--env-out <path>`): lets tests assert exactly which
 * environment the host hands to OMP children, including the names it must strip.
 */
function writeEnvReport(): void {
	const path = flag("--env-out");
	if (!path) return;
	try {
		writeFileSync(path, `${JSON.stringify(process.env)}\n`, "utf8");
	} catch {
		// Same rule as the fixture log: a diagnostic write must not fail the child.
	}
}
writeEnvReport();

function writeFrame(frame: Frame): void {
	process.stdout.write(`${JSON.stringify(frame)}\n`);
}
function writeFrames(frames: readonly Frame[]): void {
	process.stdout.write(`${frames.map(frame => JSON.stringify(frame)).join("\n")}\n`);
}

function emitFrames(frames: readonly Frame[]): void {
	for (const frame of frames) appendLog({ kind: "out", frame });
	writeFrames(frames);
}

function writeChunkedFrame(frame: Frame): void {
	const json = JSON.stringify(frame);
	const bytes = Buffer.from(json, "utf8");
	const payloadBytes = 256 * 1024;
	const count = Math.ceil(bytes.byteLength / payloadBytes);
	if (count < 2) throw new Error("fixture v2 frame must have at least two chunks");
	const chunkId = `fixture-chunk-${Date.now()}-${Math.random().toString(16).slice(2)}`;
	for (let index = 0; index < count; index++) {
		const payload = bytes.subarray(index * payloadBytes, (index + 1) * payloadBytes);
		writeFrame({
			type: "rpc_chunk",
			chunkId,
			index,
			count,
			byteLength: bytes.byteLength,
			data: payload.toString("base64"),
		});
	}
}

function emit(frame: Frame, chunk = false): void {
	appendLog({ kind: "out", frame });
	if (chunk) writeChunkedFrame(frame);
	else writeFrame(frame);
}

function response(id: string | undefined, command: string, data?: unknown): void {
	const frame: Frame = { type: "response", id, command, success: true };
	if (data !== undefined) frame.data = data;
	emit(frame);
}

function failure(id: string | undefined, command: string, error: string, code?: string): void {
	const frame: Frame = { type: "response", id, command, success: false, error };
	if (code) frame.code = code;
	emit(frame);
}

async function runDescendant(marker: string, delayMs: number): Promise<void> {
	let stopping = false;
	const stop = () => {
		if (stopping) return;
		stopping = true;
		setTimeout(() => {
			try {
				rmSync(marker, { force: true });
			} finally {
				process.exit(0);
			}
		}, delayMs);
	};
	process.on("SIGTERM", stop);
	process.on("SIGINT", stop);
	process.on("SIGHUP", stop);
	writeFileSync(marker, `${process.pid}\n`, "utf8");
	appendLog({ kind: "descendant_started", pid: process.pid, marker });
	await new Promise<never>(() => {
		// Keep the descendant alive until the worker's process-group stop path
		// signals it.  The marker is removed only as the child exits.
	});
}

if (argv[0] === "--fixture-descendant") {
	const marker = argv[1];
	if (!marker) throw new Error("fixture descendant marker is required");
	await runDescendant(resolve(marker), Number(argv[2] ?? 0));
}

const scenario = (flag("--fixture-scenario") ?? "normal") as Scenario;
const btwScenario = flag("--fixture-btw-scenario") ?? scenario;
const cwdArg = flag("--cwd") ? resolve(flag("--cwd")!) : process.cwd();
const sessionDir = resolve(flag("--session-dir") ?? dirname(flag("--fixture-log") ?? cwdArg));
const resumeArg = flag("--resume") ?? flag("--session");
const forkArg = flag("--fork");
const forkState = flag("--fixture-fork-state");
const sessionFile = forkArg
	? join(sessionDir, `fixture-${scenario}-forked.jsonl`)
	: resumeArg && (resumeArg.includes("/") || resumeArg.endsWith(".jsonl"))
		? resolve(resumeArg)
		: join(sessionDir, `fixture-${scenario}.jsonl`);
const sessionScope = flag("--fixture-session-by-cwd") === "yes"
	? `-${createHash("sha256").update(resolve(cwdArg)).digest("hex").slice(0, 12)}`
	: "";
let resumedSessionId: string | undefined;
if (resumeArg && existsSync(sessionFile)) {
	const headerLine = readFileSync(sessionFile, "utf8").split(/\r?\n/u, 1)[0];
	let header: unknown;
	try {
		header = JSON.parse(headerLine ?? "");
	} catch {
		throw new Error("resumed fixture session has an invalid header");
	}
	if (
		typeof header !== "object"
		|| header === null
		|| Array.isArray(header)
		|| !("type" in header)
		|| header.type !== "session"
		|| !("id" in header)
		|| typeof header.id !== "string"
		|| header.id.length === 0
	) {
		throw new Error("resumed fixture session has no valid identity");
	}
	resumedSessionId = header.id;
}
const sessionId = forkArg && forkState === "same-session"
	? flag("--fixture-source-session-id") ?? `fixture-session-${scenario}${sessionScope}`
	: forkArg
		? `fixture-session-${scenario}${sessionScope}-forked`
		: resumedSessionId ?? `fixture-session-${scenario}${sessionScope}`;
/**
 * `--model` mirrors the real CLI: the first slash separates provider from model id, an optional
 * `:level` suffix sets the thinking level, and a worker started with it reports both.
 */
const THINKING_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const;
/** The level a session runs at when `--model` names none; OMP always reports a level. */
const FIXTURE_DEFAULT_LEVEL = "xhigh";
const modelFlag = flag("--model");
const modelSelection = ((): { provider: string; id: string; level?: string } | undefined => {
	if (!modelFlag) return undefined;
	const slash = modelFlag.indexOf("/");
	if (slash <= 0 || slash === modelFlag.length - 1) return undefined;
	const tail = modelFlag.slice(slash + 1);
	const level = THINKING_LEVELS.find(candidate => tail.endsWith(`:${candidate}`));
	return level === undefined
		? { provider: modelFlag.slice(0, slash), id: tail }
		: { provider: modelFlag.slice(0, slash), id: tail.slice(0, -level.length - 1), level };
})();
let currentModel =
	modelSelection === undefined ? { provider: "fixture", id: "default" } : { provider: modelSelection.provider, id: modelSelection.id };
let currentLevel: string | null = modelSelection?.level ?? FIXTURE_DEFAULT_LEVEL;
/** Deliberately mixed shapes: a named model, an empty name, a nested id, and one junk entry. */
const availableModels: Array<{ provider: string; id?: string; name?: string }> = [
	{ provider: "fixture", id: "default", name: "Fixture Default" },
	{ provider: "fixture", id: "fast", name: "" },
	{ provider: "fixture", id: "nested/model", name: "Nested" },
	{ provider: "other", id: "fast", name: "Other Fast" },
	{ provider: "broken" },
];
/** Models a selector can resolve to; the junk entry above stays list-only, like an unparsable row. */
const resolvableModels = availableModels.filter(
	(model): model is { provider: string; id: string; name?: string } => typeof model.id === "string",
);
/** Role aliases OMP would expand from `settings.modelRoles`; `@fast` carries a level, `@default` none. */
const fixtureRoles: Record<string, { provider: string; id: string; level?: string }> = {
	fast: { provider: "other", id: "fast", level: "max" },
	default: { provider: "fixture", id: "default" },
};

/**
 * Mirror of OMP's `/switch` resolution over the fixture catalog: `@role` first, then an exact
 * `provider/id`, then a unique model id, then a unique substring; a trailing `:level` sets the
 * thinking level. An unresolvable selector stays unresolved — OMP answers `Unknown model`.
 */
function resolveFixtureSelector(selector: string): { provider: string; id: string; level?: string } | undefined {
	const trimmed = selector.trim();
	if (trimmed.startsWith("@")) {
		const role = fixtureRoles[trimmed.slice(1).toLowerCase()];
		return role === undefined ? undefined : { ...role };
	}
	const level = THINKING_LEVELS.find(candidate => trimmed.endsWith(`:${candidate}`));
	const body = level === undefined ? trimmed : trimmed.slice(0, -level.length - 1);
	if (body.length === 0) return undefined;
	const withLevel = (model: { provider: string; id: string }) =>
		level === undefined ? { provider: model.provider, id: model.id } : { provider: model.provider, id: model.id, level };
	const matches = [
		resolvableModels.filter(model => `${model.provider}/${model.id}` === body),
		resolvableModels.filter(model => model.id === body),
		resolvableModels.filter(model => model.id.includes(body) || `${model.provider}/${model.id}`.includes(body)),
	].find(candidates => candidates.length > 0);
	if (matches === undefined) return undefined;
	return matches.length === 1 ? withLevel(matches[0]!) : undefined;
}
const marker = flag("--fixture-marker");
const descendantDelay = numberFlag("--fixture-descendant-delay", 0);
let negotiated = false;
let stdinClosed = false;
let promptTimer: NodeJS.Timeout | number | undefined;
let descendantPid: number | undefined;
type HostToolRegistration = {
	name: string;
	parameters?: unknown;
};
const hostTools = new Map<string, HostToolRegistration>();
let askDialogEnabled = false;
let ratchetUiRequestCount = 0;
let ratchetEvalToolStarted = false;
type RatchetAskMode = "flow" | "text-approve" | "reject" | "cancel" | "secret";
let pendingRatchetUi: {
	requestId: string;
	mode: RatchetAskMode;
	stage: "ask" | "input";
	promptId: string | undefined;
} | undefined;
type NativeAskStep = { toolCallId?: string; request: Frame };
type NativeAskFlow = {
	promptId: string | undefined;
	steps: NativeAskStep[];
	index: number;
	toolCallId: string | undefined;
	toolStarted: boolean;
};
let pendingNativeAskUi: { requestId: string } | undefined;
let nativeAskFlow: NativeAskFlow | undefined;
let pendingHostToolRequestId: string | undefined;
let pendingHostToolCallId: string | undefined;
let pendingHostToolName: string | undefined;
type PendingHostToolRetryBatch = {
	requestIds: readonly string[];
	toolCallId: string | null | undefined;
	toolName: string;
	acceptedRequestIds: readonly string[];
	results: Map<string, Frame>;
};
let pendingHostToolRetry: PendingHostToolRetryBatch | undefined;
let streaming = false;
/**
 * Id of the last completed local-only run, remembered so a later prompt can replay its
 * `prompt_result` as a stale frame; consumed (and cleared) by the next "run goal" prompt.
 */
let staleReplayId: string | undefined;
let retryAvailable = true;
let btwRequestCount = 0;
let lastCompletedBtwRecord: Frame | undefined;
const btwQuestions = new Map<string, string>();
const btwStartCommandIds = new Map<string, string>();
/** Subagent subscription level the fixture last accepted; lifecycle frames follow it. */
let subagentSubscription = "off";
type FixtureGoalStatus = "active" | "paused" | "budget-limited" | "complete" | "dropped";
type FixtureGoal = {
	id: string;
	objective: string;
	status: FixtureGoalStatus;
	tokenBudget?: number;
	tokensUsed: number;
	timeUsedSeconds: number;
	createdAt: number;
	updatedAt: number;
};
function makeFixtureGoal(
	status: FixtureGoalStatus,
	id = "fixture-goal-1",
	objective = "fixture objective",
	tokenBudget?: number,
): FixtureGoal {
	const now = Date.now();
	return {
		id,
		objective,
		status,
		...(tokenBudget === undefined ? {} : { tokenBudget }),
		tokensUsed: status === "budget-limited" ? tokenBudget ?? 1 : 0,
		timeUsedSeconds: 1,
		createdAt: now,
		updatedAt: now,
	};
}
const initialGoalStatus =
	scenario === "goal-already-exists" || scenario === "goal-already-active" || scenario === "goal-control"
		? "active"
		: scenario === "goal-budget-limited"
			? "budget-limited"
			: scenario === "goal-recover-local" ||
					scenario === "goal-recover-mismatch" ||
					scenario === "goal-recover-gated" ||
					scenario === "goal-preflight-resume" ||
					scenario === "goal-resume-tools-gated"
				? "paused"
				: scenario === "goal-recover-complete"
					? "complete"
					: undefined;
let nativeGoal: FixtureGoal | null =
	initialGoalStatus === undefined
		? null
		: makeFixtureGoal(
				initialGoalStatus,
				scenario === "goal-recover-mismatch" ? "different-goal" : "fixture-goal-1",
				"fixture objective",
				scenario === "goal-budget-limited" ? 4 : undefined,
			);
let sessionIsSettled = true;
let goalPreflightGateUsed = false;
let goalToolsGateUsed = false;
function persistSessionHeader(): void {
	if (forkState === "missing-file") return;
	const header: Frame = {
		type: "session",
		version: 3,
		id: forkState === "mismatched-id" ? `${sessionId}-header` : sessionId,
		timestamp: new Date().toISOString(),
		cwd: forkState === "wrong-cwd" ? dirname(cwdArg) : process.cwd(),
	};
	if (forkState === "invalid-header") delete header.cwd;
	writeFileSync(sessionFile, `${JSON.stringify(header)}\n`, "utf8");
}

// Resume preserves an existing session identity; native fork creates a distinct one before
// startup finishes. Neither path receives a prompt during initialization.
if (forkArg || (resumeArg && !existsSync(sessionFile))) persistSessionHeader();

appendLog({
	kind: "startup",
	argv,
	cwd: process.cwd(),
	cwdArg,
	scenario,
	sessionDir,
	sessionFile,
});

if (scenario !== "fork-not-ready") {
	emit({
		type: "ready",
		protocolVersion: 1,
		supportedProtocolVersions: [1, 2],
		maxFrameBytes: 1024 * 1024,
		maxReassembledFrameBytes: 64 * 1024 * 1024,
	});
}

if (scenario === "autoresearch") {
	// An extension re-attaching during startup can broadcast before any prompt exists;
	// with no active run, these frames must never surface as worker events.
	emit({
		type: "extension_ui_request",
		id: "fixture-autoresearch-notify-startup-1",
		method: "notify",
		message: "Autoresearch re-attached during startup.",
		notifyType: "info",
	});
}

async function spawnDescendantIfRequested(): Promise<void> {
	if (!marker || descendantPid !== undefined) return;
	const resolvedMarker = resolve(marker);
	const child = Bun.spawn(
		[process.execPath, import.meta.filename, "--fixture-descendant", resolvedMarker, String(descendantDelay)],
		{ stdin: "ignore", stdout: "ignore", stderr: "ignore" },
	);
	descendantPid = child.pid;
	appendLog({ kind: "descendant_spawned", pid: child.pid, marker: resolvedMarker });
	// The crash test waits on this durable marker, so parent exit cannot race
	// the child before it has advertised that it is alive.
	const deadline = Date.now() + 1_000;
	while (!existsSync(resolvedMarker) && Date.now() < deadline) await Bun.sleep(5);
	if (!existsSync(resolvedMarker)) throw new Error("fixture descendant did not become ready");
	appendLog({ kind: "descendant_ready", pid: child.pid, marker: resolvedMarker });
}

function emitAgentTurn(id: string | undefined): void {
	emit({ type: "agent_start" });
	emitAssistantMessage("fixture completed", 0);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id });
}
async function holdFixtureGate(path: string): Promise<void> {
	writeFileSync(path, "waiting", "utf8");
	while (existsSync(path)) await Bun.sleep(5);
}

function agentHubArtifactRoot(): string {
	return sessionFile.slice(0, -".jsonl".length);
}

function agentHubChildSessionFile(): string {
	return join(agentHubArtifactRoot(), "live-agent.jsonl");
}

function agentHubNestedSessionFile(): string {
	return join(agentHubArtifactRoot(), "live-agent", "nested-helper.jsonl");
}

function agentHubRootAdvisorSessionFile(): string {
	return join(agentHubArtifactRoot(), "__advisor.jsonl");
}

function agentHubNestedAdvisorSessionFile(): string {
	return join(agentHubArtifactRoot(), "live-agent", "__advisor.audit.jsonl");
}

function agentHubMessageEntry(
	id: string,
	parentId: string | null,
	role: "user" | "assistant",
	text: string,
	timestamp: string,
): Frame {
	return {
		type: "message",
		id,
		parentId,
		timestamp,
		message: { id, role, content: [{ type: "text", text }] },
	};
}

function writeAgentHubTranscript(
	path: string,
	sessionId: string,
	agent: string,
	task: string,
	messages: Array<{ id: string; role: "user" | "assistant"; text: string }>,
): Frame[] {
	const timestamp = new Date().toISOString();
	const initId = `${sessionId}-init`;
	const entries: Frame[] = [
		{ type: "session", version: 3, id: sessionId, timestamp, cwd: cwdArg },
		{
			type: "session_init",
			id: initId,
			parentId: null,
			timestamp,
			systemPrompt: [],
			task,
			tools: [],
			agent,
		},
	];
	let parentId = initId;
	for (const message of messages) {
		entries.push(agentHubMessageEntry(message.id, parentId, message.role, message.text, timestamp));
		parentId = message.id;
	}
	mkdirSync(dirname(path), { recursive: true });
	writeFileSync(path, `${entries.map(entry => JSON.stringify(entry)).join("\n")}\n`, "utf8");
	return entries;
}

function materializeAgentHubArtifacts(): void {
	const timestamp = new Date().toISOString();
	appendFileSync(
		sessionFile,
		[
			agentHubMessageEntry("hub-root-user", null, "user", "root conversation input", timestamp),
			agentHubMessageEntry("hub-root-assistant", "hub-root-user", "assistant", "root conversation reply", timestamp),
		].map(entry => `${JSON.stringify(entry)}\n`).join(""),
		"utf8",
	);
	writeAgentHubTranscript(agentHubChildSessionFile(), "fixture-agent-session", "scout", "Inspect the live fixture", [
		{ id: "hub-live-user", role: "user", text: "live child input" },
		{ id: "hub-live-assistant", role: "assistant", text: "live child reply" },
	]);
	writeAgentHubTranscript(agentHubNestedSessionFile(), "fixture-nested-session", "reviewer", "Review nested fixture", [
		{ id: "hub-nested-user", role: "user", text: "nested child input" },
		{ id: "hub-nested-assistant", role: "assistant", text: "nested child reply" },
	]);
	writeAgentHubTranscript(agentHubRootAdvisorSessionFile(), "fixture-root-advisor-session", "advisor", "Observe root conversation", [
		{ id: "hub-advisor-user", role: "user", text: "root advisor input" },
		{ id: "hub-advisor-assistant", role: "assistant", text: "root advisor reply" },
	]);
	writeAgentHubTranscript(agentHubNestedAdvisorSessionFile(), "fixture-nested-advisor-session", "advisor", "Observe nested agent", [
		{ id: "hub-nested-advisor-user", role: "user", text: "nested advisor input" },
		{ id: "hub-nested-advisor-assistant", role: "assistant", text: "nested advisor reply" },
	]);
}

function agentHubSubagentSnapshot(): Frame {
	return {
		id: "live-agent",
		index: 0,
		agent: "scout",
		agentSource: "bundled",
		description: "Live scout",
		status: "running",
		task: "Inspect the live fixture",
		assignment: "Inspect the current bound session",
		sessionFile: agentHubChildSessionFile(),
		parentToolCallId: "fixture-agent-hub-task",
		lastUpdate: Date.now(),
		progress: {
			id: "live-agent",
			status: "running",
			lastIntent: "reading the fixture transcript",
			currentAction: "waiting for the read-only hub",
		},
	};
}

function readAgentHubTranscript(sessionFile: string, fromByte: number): Frame {
	const bytes = readFileSync(sessionFile);
	let startByte = Math.max(0, Math.trunc(fromByte));
	let reset = false;
	if (startByte > bytes.byteLength) {
		startByte = 0;
		reset = true;
	}
	const remaining = bytes.subarray(startByte).toString("utf8");
	const lastNewline = remaining.lastIndexOf("\n");
	const completeText = lastNewline >= 0 ? remaining.slice(0, lastNewline + 1) : "";
	const entries = completeText.length === 0
		? []
		: completeText.trimEnd().split("\n").map(line => JSON.parse(line) as Frame);
	return {
		sessionFile,
		fromByte: startByte,
		nextByte: startByte + Buffer.byteLength(completeText, "utf8"),
		reset,
		entries,
		messages: entries
			.filter(entry => entry.type === "message" && entry.message && typeof entry.message === "object")
			.map(entry => entry.message),
	};
}

async function emitSessionSettledScenario(id: string | undefined): Promise<void> {
	emit({ type: "agent_start" });
	emitAssistantMessage("fixture first objective step", 0);
	emit({ type: "agent_end", messages: [], isTerminal: true });
	const markerPath = flag("--fixture-marker");
	if (!markerPath) throw new Error("session-settled fixture needs a marker path");
	await holdFixtureGate(markerPath);
	emitHostToolCall();
	appendLog({ kind: "second_turn_started", id });
}
async function emitSessionSettledOutputScenario(id: string | undefined): Promise<void> {
	emit({ type: "agent_start" });
	emitAssistantMessage("fixture initial output", 0);
	emit({ type: "agent_end", messages: [], isTerminal: true });
	const markerPath = flag("--fixture-marker");
	if (!markerPath) throw new Error("session-settled-output fixture needs a marker path");
	await holdFixtureGate(markerPath);
	const logPath = flag("--fixture-log");
	if (!logPath) throw new Error("session-settled-output fixture needs a log path");
	await holdFixtureGate(`${logPath}.settled`);
	emit({ type: "session_settled" });
	appendLog({ kind: "session_settled", id });
}
async function emitMessageEndScenario(id: string | undefined): Promise<void> {
	const messageId = "fixture-message-end-1";
	const fullText = "prefix `inline\ncode` suffix\n\nlast (authoritative)";
	const fragments = ["prefix `in", "line\nco", "de` suffix\n\n", "last"];
	let streamedText = "";

	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 1_000 });
	emit({ type: "message_start", message: { id: messageId, role: "assistant", content: [] } });
	for (const fragment of fragments) {
		streamedText += fragment;
		const partial = { id: messageId, role: "assistant", content: [{ type: "text", text: streamedText }] };
		emit({
			type: "message_update",
			assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: fragment, partial },
			message: partial,
		});
		await Bun.sleep(5);
	}
	const partial = {
		id: messageId,
		role: "assistant",
		content: [
			{ type: "text", text: fullText },
			{ type: "thinking", thinking: "SECRET_THINKING" },
		],
	};
	emit({
		type: "message_update",
		assistantMessageEvent: { type: "thinking_delta", contentIndex: 1, delta: "SECRET_THINKING", partial },
		message: partial,
	});
	const assistant = { id: messageId, role: "assistant", content: [{ type: "text", text: fullText }] };
	emit({ type: "message_end", message: assistant });
	emit({ type: "message_end", message: assistant });
	emit({ type: "message_start", message: { id: "fixture-user-1", role: "user", content: [{ type: "text", text: "secret user message" }] } });
	emit({
		type: "message_end",
		message: { id: "fixture-user-1", role: "user", content: [{ type: "text", text: "secret user message" }] },
	});
	emit({
		type: "message_start",
		message: {
			id: "fixture-tool-result-1",
			role: "toolResult",
			toolCallId: "fixture-tool-call-1",
			toolName: "fixture_echo",
			content: [{ type: "text", text: "SECRET_TOOL_RESULT" }],
			isError: false,
		},
	});
	emit({
		type: "message_end",
		message: {
			id: "fixture-tool-result-1",
			role: "toolResult",
			toolCallId: "fixture-tool-call-1",
			toolName: "fixture_echo",
			content: [{ type: "text", text: "SECRET_TOOL_RESULT" }],
			isError: false,
		},
	});
	emit({ type: "turn_end", turnIndex: 0, message: assistant, toolResults: [] });
	emit({ type: "agent_end", messages: [assistant], willContinue: false });
	appendLog({ kind: "turn_complete", id, messageEnd: true });
}
function emitNoDeltaMessageEndScenario(id: string | undefined): void {
	const message = {
		id: "fixture-message-no-delta-1",
		role: "assistant",
		content: [{ type: "text", text: "message without deltas" }],
	};
	emit({ type: "agent_start" });
	emit({ type: "message_start", message: { ...message, content: [] } });
	emit({ type: "message_end", message });
	emit({ type: "message_end", message });
	emit({ type: "agent_end", messages: [message], willContinue: false });
	appendLog({ kind: "turn_complete", id, noDelta: true });
}
function emitEmptyMessageEndScenario(id: string | undefined): void {
	const message = {
		id: "fixture-message-empty-1",
		role: "assistant",
		content: [],
	};
	emit({ type: "agent_start" });
	emit({ type: "message_start", message });
	emit({ type: "message_end", message });
	emit({ type: "message_end", message });
	emit({ type: "agent_end", messages: [message], willContinue: false });
	appendLog({ kind: "turn_complete", id, emptyEnd: true });
}
function emitToolProgressScenario(id: string | undefined): void {
	const assistant = { id: "fixture-progress-assistant-1", role: "assistant", content: [] };
	const toolResult = {
		role: "toolResult",
		toolCallId: "fixture-progress-call-1",
		toolName: "fixture_echo",
		content: [{ type: "text", text: "SECRET_TOOL_RESULT" }],
		isError: false,
	};
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 2_000 });
	emit({ type: "message_start", message: assistant });
	emit({
		type: "message_update",
		assistantMessageEvent: {
			type: "thinking_delta",
			contentIndex: 0,
			delta: "SECRET_THINKING",
			partial: { ...assistant, content: [{ type: "thinking", thinking: "SECRET_THINKING" }] },
		},
		message: { ...assistant, content: [{ type: "thinking", thinking: "SECRET_THINKING" }] },
	});
	emit({
		type: "tool_execution_start",
		toolCallId: "fixture-progress-call-1",
		toolName: "fixture_echo",
		intent: "检查执行进度",
		args: { secret: "SECRET_TOOL_ARGUMENTS" },
	});
	emit({
		type: "tool_execution_end",
		toolCallId: "fixture-progress-call-1",
		toolName: "fixture_echo",
		result: toolResult,
		isError: false,
	});
	emit({ type: "message_end", message: assistant });
	emit({ type: "turn_end", turnIndex: 0, message: assistant, toolResults: [toolResult] });
	emit({ type: "agent_end", messages: [assistant], willContinue: false });
	appendLog({ kind: "turn_complete", id, toolProgress: true });
}

function emitToolSummaryScenario(id: string | undefined): void {
	const toolResult = {
		content: [{ type: "text", text: "SECRET_SUMMARY_RESULT" }],
		details: {},
	};
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 4_000 });
	emit({
		type: "tool_execution_start",
		toolCallId: "fixture-summary-read-1",
		toolName: "read",
		args: {
			path: "skill://spec-design",
			Authorization: "Bearer SECRET_AUTHORIZATION",
			secret: "SECRET_SUMMARY_SECRET",
		},
	});
	emit({
		type: "tool_execution_end",
		toolCallId: "fixture-summary-read-1",
		toolName: "read",
		result: toolResult,
		isError: false,
	});
	emit({ type: "turn_end", turnIndex: 0 });
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, toolSummary: true });
}
function emitSpecialToolSummaryScenario(id: string | undefined): void {
	const calls = [
		{
			toolCallId: "fixture-hub-send-1",
			toolName: "hub",
			args: { op: "send", to: "agent-a", await: true, message: "SECRET_IRC_MESSAGE" },
			result: {
				content: [{ type: "text", text: "SECRET_IRC_RESULT" }],
				details: { op: "send", to: "agent-a", receipts: [] },
			},
		},
		{
			toolCallId: "fixture-hub-wait-1",
			toolName: "hub",
			args: { op: "wait", from: "agent-b", timeoutMs: 1_000 },
			result: { content: [{ type: "text", text: "safe wait result" }] },
		},
		{
			toolCallId: "fixture-hub-inbox-1",
			toolName: "hub",
			args: { op: "inbox", peek: true },
			result: { content: [{ type: "text", text: "safe inbox result" }] },
		},
		{
			toolCallId: "fixture-hub-list-1",
			toolName: "hub",
			args: { op: "list" },
			result: { content: [{ type: "text", text: "safe list result" }] },
		},
		{
			toolCallId: "fixture-task-1",
			toolName: "task",
			args: { agent: "scout", task: "SECRET_TASK_PROMPT" },
			result: { content: [{ type: "text", text: "SECRET_TASK_RESULT" }] },
		},
		{
			toolCallId: "fixture-todo-1",
			toolName: "todo",
			args: { op: "done", task: "SECRET_TODO_TASK" },
			result: {
				content: [{ type: "text", text: "SECRET_TODO_RESULT" }],
				details: {
					op: "done",
					phases: [{ name: "Plan", tasks: [{ content: "safe task", status: "completed" }] }],
				},
			},
		},
		{
			toolCallId: "fixture-ask-1",
			toolName: "ask",
			args: { questions: [{ question: "SECRET_QUESTION" }] },
			result: { content: [{ type: "text", text: "SECRET_ASK_RESULT" }] },
		},
	] as const;
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 5_000 });
	for (const call of calls) {
		emit({ type: "tool_execution_start", ...call });
		emit({
			type: "tool_execution_end",
			toolCallId: call.toolCallId,
			toolName: call.toolName,
			result: call.result,
			isError: false,
		});
	}
	emit({ type: "turn_end", turnIndex: 0 });
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, specialToolSummary: true });
}

function emitCommandSummaryScenario(id: string | undefined): void {
	const calls = [
		{
			toolCallId: "fixture-command-serve-1",
			toolName: "bash",
			args: {
				command: "set -a && . ./.envrc && set +a &&\nbun run src/cli.ts serve --config \"$HOME/Library/Application Support/omp-channel-octo/config.json\"",
				cwd: "SECRET_COMMAND_CWD",
				env: { OCTO_BOT_TOKEN: "SECRET_COMMAND_ENV" },
			},
		},
		{
			toolCallId: "fixture-command-grep-2",
			toolName: "bash",
			args: { command: 'grep -rn "tool_execution_start" tests/ | head -20' },
		},
	] as const;
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 6_000 });
	for (const call of calls) {
		emit({ type: "tool_execution_start", ...call });
		emit({
			type: "tool_execution_end",
			toolCallId: call.toolCallId,
			toolName: call.toolName,
			result: { content: [{ type: "text", text: "SECRET_COMMAND_RESULT" }], details: {} },
			isError: false,
		});
	}
	emit({ type: "turn_end", turnIndex: 0 });
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, commandSummary: true });
}

function emitTodoScenario(id: string | undefined, failed = false): void {
	const phases = [
		{
			name: "Planning",
			tasks: [
				{ content: "draft plan", status: "completed" },
				{ content: "ship plan", status: "cancelled" },
				{ content: "wait for review", status: "blocked", blocker: "waiting on review" },
			],
		},
	];
	const toolResult = {
		content: [{ type: "text", text: "SECRET_TODO_TEXT" }],
		details: { op: "init", phases, storage: "session" },
	};
	const assistant = { id: "fixture-todo-assistant-1", role: "assistant", content: [] };
	emit({ type: "agent_start" });
	emit({ type: "turn_start", timestamp: 3_000 });
	emit({ type: "message_start", message: assistant });
	emit({ type: "message_end", message: assistant });
	emit({
		type: "tool_execution_start",
		toolCallId: "fixture-todo-call-1",
		toolName: "todo",
		args: { op: "init", items: [{ content: "SECRET_TODO_ARGUMENTS", status: "pending" }] },
	});
	emit({
		type: "tool_execution_end",
		toolCallId: "fixture-todo-call-1",
		toolName: "todo",
		result: toolResult,
		isError: failed,
	});
	emit({ type: "turn_end", message: assistant, toolResults: [toolResult] });
	emit({ type: "agent_end", messages: [assistant], willContinue: false });
	appendLog({ kind: "turn_complete", id, todoProgress: true, failed });
}

async function emitContinuationScenario(id: string | undefined): Promise<void> {
	emit({ type: "agent_start" });
	emit({ type: "agent_end", messages: [], willContinue: true });
	appendLog({ kind: "continue_pending", id });
	await Bun.sleep(30);
	const message = { id: "fixture-continuation-message-1", role: "assistant", content: [{ type: "text", text: "continued body" }] };
	emit({ type: "message_start", message: { ...message, content: [] } });
	emit({
		type: "message_update",
		assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "continued body", partial: message },
		message,
	});
	emit({ type: "message_end", message });
	emit({ type: "agent_end", messages: [message], willContinue: false });
	appendLog({ kind: "turn_complete", id, continuation: true });
}
function emitAssistantMessage(text: string, index: number, includeId = true): void {
	const message = includeId
		? { id: `fixture-message-${index}`, role: "assistant", content: [{ type: "text", text }] }
		: { role: "assistant", content: [{ type: "text", text }] };
	emit({
		type: "message_start",
		message: { ...message, content: [] },
	});
	emit({
		type: "message_update",
		assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: text, partial: message },
		message,
	});
	emit({
		type: "message_end",
		message,
	});
}

function emitGeneratedMessageIdScenario(id: string | undefined): void {
	emit({ type: "agent_start" });
	emitAssistantMessage("generated first", 1, false);
	emitAssistantMessage("generated second", 2, false);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, generatedMessageIds: true });
}

function emitMultiMessageScenario(id: string | undefined, sameText: boolean): void {
	emit({ type: "agent_start" });
	emitAssistantMessage(sameText ? "same body" : "first body", 1);
	emitAssistantMessage(sameText ? "same body" : "second body", 2);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, multiMessage: true, sameText });
}


function emitModelErrorScenario(id: string | undefined): void {
	emit({ type: "agent_start" });
	const message = { role: "assistant", stopReason: "error", errorMessage: "fixture model failure" };
	emit({ type: "message_end", message });
	emit({ type: "agent_end", messages: [message], willContinue: false });
	appendLog({ kind: "turn_error", id, stopReason: "error" });
}


function emitV2AgentTurn(id: string | undefined): void {
	emit({ type: "agent_start" });
	// RpcFrameDecoder intentionally rejects tiny v2 chunks.  Keep this logical
	// event over 1 MiB so the test proves real lossless reassembly.
	const text = `fixture-v2-${"x".repeat(1_100_000)}`;
	const message = { id: "fixture-v2-message-1", role: "assistant", content: [{ type: "text", text }] };
	emit({
		type: "message_start",
		message: { ...message, content: [] },
	});
	emit(
		{
			type: "message_update",
			assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: text, partial: message },
			message,
		},
		true,
	);
	emit({ type: "message_end", message }, true);
	emit({ type: "agent_end", messages: [message], willContinue: false });
	appendLog({ kind: "turn_complete", id, v2: true, textLength: text.length });
}

function emitHostToolCall(): void {
	pendingHostToolRequestId = "fixture-host-1";
	const toolName =
		flag("--host-tool-name") ??
		(scenario === "host-unknown" ? "missing_fixture_tool" : "fixture_echo");
	const customArguments = flag("--host-tool-args");
	let toolArguments: Frame = { message: "hello from fixture" };
	if (customArguments !== undefined) {
		const parsed: unknown = JSON.parse(customArguments);
		if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
			throw new Error("--host-tool-args must be a JSON object");
		}
		toolArguments = parsed as Frame;
	}
	pendingHostToolCallId =
		flag("--host-tool-no-call-id") === undefined ? "fixture-tool-call-1" : undefined;
	pendingHostToolName = toolName;
	emit({ type: "agent_start" });
	if (pendingHostToolCallId !== undefined) {
		emit({
			type: "tool_execution_start",
			toolCallId: pendingHostToolCallId,
			toolName,
			args: toolArguments,
		});
	}
	// `toolCallId` is OMP's own identity for the call (independent of the RPC request id, reused
	// when a retry re-executes the call). `--host-tool-no-call-id` models a legacy/absent field.
	emit({
		type: "host_tool_call",
		id: pendingHostToolRequestId,
		...(pendingHostToolCallId === undefined ? {} : { toolCallId: pendingHostToolCallId }),
		toolName,
		arguments: toolArguments,
	});
	if (scenario === "host-cancel" || scenario === "host-cancel-gated") {
		const cancel = (): void => {
			if (!pendingHostToolRequestId) return;
			emit({
				type: "host_tool_cancel",
				id: "fixture-host-cancel-1",
				targetId: pendingHostToolRequestId,
			});
		};
		if (scenario === "host-cancel-gated") {
			const logPath = flag("--fixture-log");
			if (!logPath) throw new Error("host cancel fixture needs a log path");
			void holdFixtureGate(`${logPath}.host-cancel`).then(cancel);
		} else {
			setTimeout(cancel, 20);
		}
	}
}

function emitHostToolRetryCalls(): void {
	const requestIds = ["fixture-host-retry-1", "fixture-host-retry-2"] as const;
	const acceptedRequestIds = scenario === "host-tool-retry-both" || scenario === "host-tool-retry-identical-null-id"
		? requestIds
		: scenario === "host-tool-retry-first-only"
			? [requestIds[0]]
			: scenario === "host-tool-retry-second-only" || scenario === "host-tool-retry-unmatched"
				? [requestIds[1]]
				: [requestIds[1], requestIds[0]];
	const toolCallId = scenario === "host-tool-retry-identical-null-id" ? null : "fixture-tool-call-retry";
	const toolName = flag("--host-tool-name") ?? "fixture_echo";
	pendingHostToolRetry = {
		requestIds,
		toolCallId,
		toolName,
		acceptedRequestIds,
		results: new Map(),
	};
	emit({ type: "agent_start" });
	for (const [index, id] of requestIds.entries()) {
		const args = { attempt: index + 1 };
		emit({ type: "tool_execution_start", toolCallId, toolName, args });
		emit({ type: "host_tool_call", id, toolCallId, toolName, arguments: args });
	}
}

function emitRatchetUiRequest(
	mode: RatchetAskMode,
	stage: "ask" | "input",
	promptId: string | undefined,
): void {
	const requestId = `fixture-ratchet-ui-${++ratchetUiRequestCount}`;
	pendingRatchetUi = { requestId, mode, stage, promptId };
	if (stage === "input") {
		emit({
			type: "extension_ui_request",
			id: requestId,
			method: "input",
			title: "What should change about the input?",
			...(mode === "secret" ? { secret: true } : {}),
		});
		return;
	}
	const questionId = mode === "flow"
		? "ratchet-input"
		: mode === "text-approve"
			? "ratchet-text-approval"
			: mode === "reject"
				? "ratchet-rejection"
				: "ratchet-cancellation";
	emit({
		type: "extension_ui_request",
		id: requestId,
		method: "ask",
		questions: [{
			id: questionId,
			question: mode === "flow" ? "Use this input for the evaluation?" : "Approve this ratchet step?",
			header: "Ratchet approval",
			options: [
				{
					label: "Approve",
					description: "Continue with the current input.",
					preview: "Current input preview",
				},
				{
					label: "Reject",
					description: "Do not continue with the current input.",
					preview: "Rejected input preview",
				},
				{ label: "Revise" },
			],
			multi: false,
			recommended: 1,
		}],
	});
}

function completeRatchetPrompt(id: string | undefined): void {
	if (ratchetEvalToolStarted) {
		emit({
			type: "tool_execution_end",
			toolCallId: "fixture-ratchet-retry-eval",
			toolName: "eval",
			isError: false,
			result: { content: [{ type: "text", text: "completed" }] },
		});
		ratchetEvalToolStarted = false;
	}
	streaming = false;
	emitAssistantMessage("fixture ratchet interaction complete", 0);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, ratchet: true });
}
function nativeAskSteps(): NativeAskStep[] {
	const firstCall = "fixture-native-ask-call-1";
	if (scenario === "native-ask-unidentified") {
		return [{
			request: {
				id: "fixture-native-ui-no-id",
				method: "select",
				title: "Choose an option",
				options: ["Yes", "Other"],
				selectionMarker: "radio",
				markableCount: 1,
			},
		}];
	}
	if (scenario === "native-ask-start-after-ui") {
		return [{
			toolCallId: "fixture-native-ask-race-call",
			request: {
				id: "fixture-native-ui-before-start",
				method: "select",
				title: "Choose a deployment target",
				options: ["Production"],
				selectionMarker: "radio",
			},
		}];
	}
	if (scenario === "native-ask-resume-start-after-ui") {
		return [{
			toolCallId: "fixture-native-ask-resume-call",
			request: {
				id: "fixture-native-ui-resume-before-start",
				method: "select",
				title: "Choose a deployment target",
				options: ["Production"],
				selectionMarker: "radio",
			},
		}];
	}
	if (scenario === "native-ask-input-resume-start-after-ui") {
		return [{
			toolCallId: "fixture-native-ask-input-resume-call",
			request: {
				id: "fixture-native-ui-input-resume-before-start",
				method: "input",
				title: "What should change?",
				defaultValue: "existing value",
			},
		}];
	}
	if (scenario === "native-ask-input-multi-start-after-ui") {
		return [{
			toolCallId: "fixture-native-ask-multi-call",
			request: {
				id: "fixture-native-ui-input-multi-before-start",
				method: "input",
				title: "What should change?",
				defaultValue: "existing value",
			},
		}];
	}
	if (scenario === "native-ask-editor-start-after-ui") {
		return [{
			toolCallId: "fixture-native-ask-editor-race-call",
			request: {
				id: "fixture-native-editor-before-start",
				method: "editor",
				title: "Enter deployment notes",
				prefill: "existing notes",
				promptStyle: true,
			},
		}];
	}
	if (scenario === "native-ask-input-start-after-ui") {
		return [{
			toolCallId: "fixture-native-ask-input-race-call",
			request: {
				id: "fixture-native-input-before-start",
				method: "input",
				title: "Enter deployment notes",
				defaultValue: "existing notes",
			},
		}];
	}
	if (scenario === "native-ask-no-other") {
		return [{
			toolCallId: firstCall,
			request: {
				id: "fixture-native-ui-no-other",
				method: "select",
				title: "Choose one",
				options: ["Other", "No"],
				selectionMarker: "radio",
				markableCount: 2,
			},
		}];
	}
	if (scenario === "native-ask-secret") {
		return [{
			toolCallId: firstCall,
			request: {
				id: "fixture-native-ui-secret",
				method: "input",
				title: "Enter secret value",
				secret: true,
			},
		}];
	}
	if (scenario === "native-ask-cancel") {
		return [{
			toolCallId: firstCall,
			request: {
				id: "fixture-native-ui-cancel",
				method: "select",
				title: "Choose an option",
				options: ["Approve", "Other"],
				selectionMarker: "radio",
				markableCount: 1,
			},
		}];
	}
	if (scenario === "native-ask-radio-other") {
		return [
			{
				toolCallId: firstCall,
				request: {
					id: "fixture-native-ui-radio-other",
					method: "select",
					title: "Choose a deployment target",
					options: ["Production", "Other (type your own) (2)", "Other (type your own)"],
					selectionMarker: "radio",
					initialIndex: 0,
				},
			},
			{
				toolCallId: firstCall,
				request: { id: "fixture-native-ui-radio-other-input", method: "input", title: "Enter the target" },
			},
		];
	}
	if (scenario === "native-ask-other-checked") {
		return [
			{
				toolCallId: firstCall,
				request: {
					id: "fixture-native-ui-other-checked",
					method: "select",
					title: "Choose features",
					options: ["Production", "Other (type your own)", "Done selecting"],
					selectionMarker: "checkbox",
					checkedIndices: [1],
					markableCount: 2,
				},
			},
			{
				toolCallId: firstCall,
				request: {
					id: "fixture-native-ui-other-unchecked",
					method: "select",
					title: "Choose features",
					options: ["Production", "Other (type your own)"],
					selectionMarker: "checkbox",
					checkedIndices: [],
					markableCount: 2,
				},
			},
			{
				toolCallId: firstCall,
				request: { id: "fixture-native-ui-other-reentered", method: "input", title: "Enter the custom value" },
			},
		];
	}
	if (scenario === "native-ask-other") {
		return [
			{
				toolCallId: firstCall,
				request: {
					id: "fixture-native-ui-other",
					method: "select",
					title: "Choose a deployment target",
					options: ["Production", "Other (type your own)"],
					selectionMarker: "checkbox",
					checkedIndices: [],
					markableCount: 2,
				},
			},
			{
				toolCallId: firstCall,
				request: { id: "fixture-native-ui-other-input", method: "input", title: "Enter the target" },
			},
		];
	}
	const secondCall = "fixture-native-ask-call-2";
	const radio = {
		title: "Choose a numeric value",
		options: ["1", "1", "007", "Other"],
		optionDetails: [{ description: "first duplicate" }, { description: "second duplicate" }],
		selectionMarker: "radio",
		initialIndex: 2,
		markableCount: 3,
	};
	const checkbox = {
		title: "Choose features",
		options: ["A", "B", "Done selecting", "Other"],
		optionDetails: [{ description: "first feature" }, { description: "second feature" }],
		selectionMarker: "checkbox",
		markableCount: 2,
	};
	return [
		{ toolCallId: firstCall, request: { id: "fixture-native-ui-1", method: "select", ...radio } },
		{
			toolCallId: firstCall,
			request: { id: "fixture-native-ui-2", method: "select", ...checkbox, checkedIndices: [0] },
		},
		{
			toolCallId: firstCall,
			request: { id: "fixture-native-ui-3", method: "select", ...checkbox, checkedIndices: [0, 1] },
		},
		{
			toolCallId: firstCall,
			request: { id: "fixture-native-ui-4", method: "select", ...checkbox, checkedIndices: [1] },
		},
		{
			toolCallId: firstCall,
			request: {
				id: "fixture-native-ui-5",
				method: "editor",
				title: "Enter text",
				prefill: "prefilled",
				promptStyle: true,
			},
		},
		{
			toolCallId: firstCall,
			request: {
				id: "fixture-native-ui-6",
				method: "input",
				title: "Legacy input",
				placeholder: "Type exact",
			},
		},
		{
			toolCallId: secondCall,
			request: { id: "fixture-native-ui-7", method: "select", title: "Repeated values", options: ["same", "same"], selectionMarker: "radio", markableCount: 2 },
		},
		{ toolCallId: firstCall, request: { id: "fixture-native-ui-8", method: "select", ...radio } },
	];
}

function finishNativeAskFlow(isError = false): void {
	const flow = nativeAskFlow;
	if (!flow) return;
	pendingNativeAskUi = undefined;
	if (flow.toolStarted) {
		emit({
			type: "tool_execution_end",
			...(flow.toolCallId === undefined ? {} : { toolCallId: flow.toolCallId }),
			toolName: "ask",
			isError,
			result: { content: [{ type: "text", text: isError ? "cancelled" : "completed" }] },
		});
	}
	nativeAskFlow = undefined;
	streaming = false;
	sessionIsSettled = true;
	emitAssistantMessage("fixture native ask completed", 0);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id: flow.promptId, nativeAsk: true, isError });
}

function emitNativeAskStep(): void {
	const flow = nativeAskFlow;
	if (!flow) return;
	const step = flow.steps[flow.index];
	if (!step) {
		finishNativeAskFlow();
		return;
	}
	if (!flow.toolStarted || flow.toolCallId !== step.toolCallId) {
		if (flow.toolStarted) {
			emit({
				type: "tool_execution_end",
				...(flow.toolCallId === undefined ? {} : { toolCallId: flow.toolCallId }),
				toolName: "ask",
				isError: false,
				result: { content: [{ type: "text", text: "completed" }] },
			});
		}
		flow.toolCallId = step.toolCallId;
		const startAfterUi = scenario.endsWith("-start-after-ui");
		if (!startAfterUi) {
			flow.toolStarted = true;
			emit({
				type: "tool_execution_start",
				...(flow.toolCallId === undefined ? {} : { toolCallId: flow.toolCallId }),
				toolName: "ask",
				args: { questions: [{ id: "fixture-question", question: "fixture question", options: [] }] },
			});
		}
	}
	const requestId = typeof step.request.id === "string" ? step.request.id : "";
	pendingNativeAskUi = { requestId };
	if (
		scenario.endsWith("-start-after-ui") &&
		!flow.toolStarted &&
		scenario !== "native-ask-resume-start-after-ui" &&
		scenario !== "native-ask-input-resume-start-after-ui"
	) {
		const askToolCall = {
			type: "toolCall",
			id: flow.toolCallId,
			name: "ask",
			arguments: { questions: [{ id: "fixture-question", question: "fixture question", options: [] }] },
		};
		const content = scenario === "native-ask-input-multi-start-after-ui"
			? [
				{
					type: "toolCall",
					id: "fixture-native-read-before-ask-call",
					name: "read",
					arguments: { path: "fixture.txt" },
				},
				askToolCall,
			]
			: [askToolCall];
		const message = {
			role: "assistant",
			content,
			timestamp: Date.now(),
			stopReason: "toolUse",
		};
		emit({ type: "message_start", message });
		emit({ type: "message_end", message });
		if (scenario === "native-ask-input-multi-start-after-ui") {
			emit({
				type: "tool_execution_start",
				toolCallId: "fixture-native-read-before-ask-call",
				toolName: "read",
				args: { path: "fixture.txt" },
			});
			emit({
				type: "tool_execution_end",
				toolCallId: "fixture-native-read-before-ask-call",
				toolName: "read",
				isError: false,
				result: { content: [{ type: "text", text: "fixture contents" }] },
			});
		}
	}
	emit({ type: "extension_ui_request", ...step.request });
	if (scenario.endsWith("-start-after-ui") && !flow.toolStarted) {
		flow.toolStarted = true;
		emit({
			type: "tool_execution_start",
			...(flow.toolCallId === undefined ? {} : { toolCallId: flow.toolCallId }),
			toolName: "ask",
			args: { questions: [{ id: "fixture-question", question: "fixture question", options: [] }] },
		});
	}
}

function beginNativeAskPrompt(id: string | undefined): void {
	if (!askDialogEnabled) {
		response(id, "prompt", { agentInvoked: false });
		emit({ type: "prompt_result", id, agentInvoked: false });
		return;
	}
	streaming = true;
	sessionIsSettled = false;
	response(id, "prompt", { agentInvoked: true });
	emit({ type: "agent_start" });
	nativeAskFlow = { promptId: id, steps: nativeAskSteps(), index: 0, toolCallId: undefined, toolStarted: false };
	emitNativeAskStep();
}

function handleNativeAskUiResponse(frame: Frame): void {
	const pending = pendingNativeAskUi;
	if (!pending || frame.id !== pending.requestId) return;
	if (frame.cancelled === true) {
		finishNativeAskFlow(true);
		return;
	}
	const flow = nativeAskFlow;
	if (!flow) return;
	flow.index += 1;
	emitNativeAskStep();
}

function handleRatchetUiResponse(frame: Frame): void {
	const pending = pendingRatchetUi;
	if (!pending || frame.id !== pending.requestId) return;
	pendingRatchetUi = undefined;
	if (pending.stage === "ask" && pending.mode === "flow") {
		if (scenario === "ratchet-revise-notify") {
			emit({
				type: "extension_ui_request",
				method: "notify",
				message: "Ratchet is preparing the revise input.",
			});
		}
		emitRatchetUiRequest(pending.mode, "input", pending.promptId);
		return;
	}
	completeRatchetPrompt(pending.promptId);
}

function beginRatchetPrompt(id: string | undefined, message: string): void {
	if (!askDialogEnabled) {
		response(id, "prompt", { agentInvoked: false });
		emit({ type: "prompt_result", id, agentInvoked: false });
		return;
	}
	const mode: RatchetAskMode = message.includes("secret")
		? "secret"
		: message.includes("text-approve")
			? "text-approve"
		: message.includes("reject")
			? "reject"
			: message.includes("cancel")
				? "cancel"
				: "flow";
	streaming = true;
	response(id, "prompt", { agentInvoked: true });
	emit({ type: "agent_start" });
	if (
		(message === "/retry" || message === "standalone-input-retry") &&
		scenario !== "ratchet-revise-notify"
	) {
		ratchetEvalToolStarted = true;
		emit({
			type: "tool_execution_start",
			toolCallId: "fixture-ratchet-retry-eval",
			toolName: "eval",
			args: {},
		});
	}
	emitRatchetUiRequest(mode, mode === "secret" || message.startsWith("standalone-input") ? "input" : "ask", id);
}

function resultText(result: unknown): string {
	const content = (result as Frame).content;
	if (!Array.isArray(content)) return String(result);
	const text = content.find(
		value => value && typeof value === "object" && !Array.isArray(value) && (value as Frame).type === "text",
	);
	return text && typeof text === "object" && !Array.isArray(text) && typeof (text as Frame).text === "string"
		? ((text as Frame).text as string)
		: String(result);
}

function completeHostToolTurn(command: Frame): void {
	const isError = command.isError === true;
	const result = resultText(command.result);
	if (scenario === "retry-resume" && flag("--fixture-retry-ask") === "yes") {
		appendLog({ kind: "retry_ask_result", result });
	}
	const text = isError ? `fixture tool failed: ${result}` : `fixture tool returned: ${result}`;
	const message = { id: "fixture-host-assistant-1", role: "assistant", content: [{ type: "text", text }] };
	if (pendingHostToolCallId !== undefined && pendingHostToolName !== undefined) {
		emit({
			type: "tool_execution_end",
			toolCallId: pendingHostToolCallId,
			toolName: pendingHostToolName,
			result: command.result,
			isError,
		});
	}
	pendingHostToolRequestId = undefined;
	pendingHostToolCallId = undefined;
	pendingHostToolName = undefined;
	emit({ type: "message_start", message: { ...message, content: [] } });
	emit({
		type: "message_update",
		assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: text, partial: message },
		message,
	});
	emit({ type: "message_end", message });
	if (scenario === "session-settled") {
		emit({ type: "agent_end", messages: [message], isTerminal: true });
		const logPath = flag("--fixture-log");
		if (!logPath) throw new Error("session-settled fixture needs a log path");
		void holdFixtureGate(`${logPath}.settled`).then(() => {
			emit({ type: "session_settled" });
			appendLog({ kind: "session_settled", id: "fixture-host-1" });
		});
		return;
	}
	if (scenario === "goal-run") {
		emit({ type: "agent_end", messages: [message], isTerminal: true });
		if (nativeGoal) {
			nativeGoal.status = "complete";
			nativeGoal.updatedAt = Date.now();
			emitGoalUpdated();
		}
		void settleGoalSession("fixture-host-1", true);
		return;
	}
	emit({ type: "agent_end", messages: [message], willContinue: false });
}

function handleHostToolRetryResult(id: string | undefined, command: Frame): void {
	const batch = pendingHostToolRetry;
	if (!batch || id === undefined || !batch.requestIds.includes(id) || batch.results.has(id)) {
		appendLog({ kind: "unexpected_host_tool_retry_result", id });
		return;
	}
	batch.results.set(id, command);
	appendLog({ kind: "host_tool_retry_result_received", id });
	if (batch.results.size !== batch.requestIds.length) return;

	// Delay completion events until both results are in flight to exercise payload-based association.
	for (const requestId of batch.acceptedRequestIds) {
		const result = batch.results.get(requestId);
		if (!result) throw new Error(`missing host-tool retry result: ${requestId}`);
		const resultPayload = scenario === "host-tool-retry-unmatched"
			? { content: [{ type: "text", text: "unmatched tool result" }] }
			: result.result && typeof result.result === "object" && !Array.isArray(result.result)
				? result.result as Frame
				: {};
		emit({
			type: "tool_execution_end",
			toolCallId: batch.toolCallId,
			toolName: batch.toolName,
			result: { ...resultPayload, details: {} },
			isError: result.isError === true,
		});
	}
	pendingHostToolRetry = undefined;
	emitAssistantMessage("fixture host tool retries completed", 0);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "host_tool_retry_complete", acceptedCount: batch.acceptedRequestIds.length });
}

/**
 * Mirrors the upstream autoresearch extension's `ctx.ui.notify` calls: `extension_ui_request`
 * frames with method `notify` carrying `message` and `notifyType` (same shape as the frozen
 * capability fixture in tests/fixtures/autoresearch-rpc-worker.ts, which cannot grow new
 * rows). The batch deliberately mixes every level, an unlabeled and an unknown level so they
 * default, a whitespace-padded and a control-laden multiline message so sanitizing is visible,
 * and malformed ids/messages plus passive widgets that must all be ignored.
 */
function autoresearchNotifyFrames(): Frame[] {
	const enabled = "Autoresearch enabled—describe what to optimize in your next message.";
	return [
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-enabled", method: "notify", message: enabled, notifyType: "info" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-warn-1", method: "notify", message: "Autoresearch worktree is dirty — commit or stash these changes first.", notifyType: "warning" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-error-1", method: "notify", message: "Autoresearch run failed — offline score regressed, baseline kept.", notifyType: "error" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-plain", method: "notify", message: "Autoresearch heartbeat is still running." },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-odd-level", method: "notify", message: "Autoresearch level tokens are advisory only.", notifyType: "shouting" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-padded", method: "notify", message: "  Autoresearch pads this notice with whitespace.  ", notifyType: "info" },
		{
			type: "extension_ui_request",
			id: "fixture-autoresearch-notify-multiline",
			method: "notify",
			message: "Autoresearch step one done.\nStep two pending.\tQueued at 09:00. \u001B",
			notifyType: "info",
		},
		// A 201-unit id exceeds the bounded id contract and is dropped; its 200-unit
		// neighbour stays valid.
		{ type: "extension_ui_request", id: "n".repeat(201), method: "notify", message: "overlong ids are dropped", notifyType: "info" },
		{ type: "extension_ui_request", id: "n".repeat(200), method: "notify", message: "the 200-unit id boundary stays usable", notifyType: "info" },
		{ type: "extension_ui_request", id: "", method: "notify", message: "an empty id is dropped", notifyType: "info" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-\u0007-bell", method: "notify", message: "an id with control characters is dropped", notifyType: "info" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-missing-message", method: "notify", notifyType: "info" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-numeric-message", method: "notify", message: 42, notifyType: "info" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-blank-message", method: "notify", message: " \n\t ", notifyType: "info" },
		// Upstream re-broadcasts the same notification id when its HUD re-attaches; the
		// worker forwards both occurrences and the service stream dedups by message id.
		{ type: "extension_ui_request", id: "fixture-autoresearch-notify-enabled", method: "notify", message: enabled, notifyType: "info" },
		// Widgets and status lines share the delivery channel but stay passive.
		{ type: "extension_ui_request", id: "fixture-autoresearch-widget-1", method: "setWidget", widget: "autoresearch", content: "autoresearch running" },
		{ type: "extension_ui_request", id: "fixture-autoresearch-status-1", method: "setStatus", text: "autoresearch running" },
	];
}

function emitAutoresearchNotifyTurn(id: string | undefined): void {
	writeFrames(autoresearchNotifyFrames());
	emit({ type: "prompt_result", id, agentInvoked: false });
	// A re-broadcast after settlement must not reopen the settled run or bleed into the
	// next prompt; the log marker lets tests wait until it has been offered.
	setTimeout(() => {
		writeFrames([
			{
				type: "extension_ui_request",
				id: "fixture-autoresearch-notify-late-1",
				method: "notify",
				message: "Autoresearch re-broadcast after settlement.",
				notifyType: "info",
			},
		]);
		appendLog({ kind: "turn_complete", id, notifyTurn: true });
	}, 15);
}

/**
 * Oversized control-laden Unicode notification. The bounded contract is 4,000 UTF-16 code
 * units of sanitized text, so the surrogate pair straddling the naive cut position is the
 * tripwire for implementations that slice code units blindly.
 */
function emitAutoresearchHugeNotifyTurn(id: string | undefined): void {
	// NUL/ESC/DEL must be stripped, leaving 22 visible units: "alphabravocharliedelta".
	const head = "alpha\u0000bravo\u001Bcharlie\u007Fdelta";
	// After sanitizing, the pair occupies code units 3,998–3,999: a naive `slice(0, 3999)`
	// would end on a lone high surrogate.
	const filler = "字".repeat(3_998 - 22);
	const message = ` \t${head}${filler}😀${"z".repeat(600)}`;
	writeFrames([
		{
			type: "extension_ui_request",
			id: "fixture-autoresearch-notify-huge-1",
			method: "notify",
			message,
			notifyType: "warning",
		},
	]);
	emit({ type: "prompt_result", id, agentInvoked: false });
	appendLog({ kind: "turn_complete", id, notifyTurn: true, hugeLength: message.length });
}

/**
 * Native autoresearch tool choreography as OMP's RPC bridge reports it. The result `details`
 * mirror the installed upstream tools (@oh-my-pi/pi-coding-agent/src/autoresearch/tools/*.ts,
 * typed in @oh-my-pi/pi-tui/src/tools/autoresearch.ts). Two upstream truths are mirrored
 * exactly: `state.bestMetric` is the segment BASELINE (the first unflagged keep), never the
 * best kept metric, and a freshly logged `details.experiment` is always `flagged: false` even
 * when the same call's `flag_runs` flags that very run — only the state rows carry the flag.
 * Old records may carry `runNumber: null` (upstream's findBaselineRunNumber exists for these
 * legacy unnumbered rows). Every payload is laced with ASI blobs, raw harness output, shell
 * commands, free-form notes and host paths so tests can prove none of it reaches an event.
 */
type ResearchProfile = {
	name: string;
	/** Upstream ExperimentState.goal is nullable (init_experiment's goal is optional). */
	goal: string | null;
	metricName: string;
	metricUnit: string;
	direction: "lower" | "higher";
	segment: number;
	sessionId: number;
	maxExperiments: number | null;
	branch: string;
};
const RESEARCH_LOWER: ResearchProfile = {
	name: "offline-score",
	goal: "tune the offline score until it stops improving",
	metricName: "score",
	metricUnit: "ms",
	direction: "lower",
	segment: 1,
	sessionId: 42,
	maxExperiments: 8,
	branch: "autoresearch/offline-score",
};
const RESEARCH_BROKEN: ResearchProfile = {
	name: "shiny-latency",
	goal: "drive the checkout latency down",
	metricName: "latency",
	metricUnit: "ms",
	direction: "lower",
	segment: 0,
	sessionId: 7,
	maxExperiments: null,
	branch: "autoresearch/shiny-latency",
};
const RESEARCH_HIGHER: ResearchProfile = {
	name: "throughput-drive",
	// The model never stated a goal: upstream serves null (createExperimentState's default),
	// which the stream must normalize to an empty goal instead of rejecting the state.
	goal: null,
	metricName: "throughput",
	metricUnit: "rps",
	direction: "higher",
	segment: 0,
	sessionId: 9,
	maxExperiments: 3,
	branch: "autoresearch/throughput-drive",
};

function researchToolStart(toolCallId: string, toolName: string, args: Frame): Frame {
	return { type: "tool_execution_start", toolCallId, toolName, args };
}
function researchToolEnd(toolCallId: string, toolName: string, result: Frame, isError = false): Frame {
	return { type: "tool_execution_end", toolCallId, toolName, result, isError };
}
function researchToolResult(details: Frame | undefined, text: string): Frame {
	const result: Frame = { content: [{ type: "text", text }] };
	if (details !== undefined) result.details = details;
	return result;
}
/** One ExperimentResult row in the upstream state; every field the schema documents is present. */
function researchRunRow(profile: ResearchProfile, over: Frame): Frame {
	return {
		runNumber: null,
		commit: "c0ffee123456",
		metric: 0,
		metrics: { [profile.metricName]: 0 },
		status: "keep",
		description: "",
		timestamp: 1_758_000_000_000,
		segment: profile.segment,
		confidence: null,
		asi: { token: "SECRET_ASI" },
		modifiedPaths: ["/Users/SECRET_HOST_PATH/worktree/src/SECRET_MODIFIED_PATH.ts"],
		scopeDeviations: [],
		justification: null,
		flagged: false,
		flaggedReason: null,
		...over,
	};
}
/**
 * Upstream ExperimentState. `bestMetric` deliberately carries the BASELINE, matching
 * buildExperimentState (findBaselineMetric), so a consumer that trusts it as the best is
 * caught by the fixture's trips.
 */
function researchState(profile: ResearchProfile, results: readonly Frame[], baselineMetric: number | null): Frame {
	return {
		results,
		bestMetric: baselineMetric,
		bestDirection: profile.direction,
		metricName: profile.metricName,
		metricUnit: profile.metricUnit,
		secondaryMetrics: [],
		name: profile.name,
		goal: profile.goal,
		currentSegment: profile.segment,
		maxExperiments: profile.maxExperiments,
		confidence: null,
		scopePaths: ["src/knob.ts"],
		offLimits: [],
		constraints: [],
		notes: "SECRET_NOTES free-form operator notes",
		branch: profile.branch,
		baselineCommit: "ba5e11necommitsha",
		sessionId: profile.sessionId,
	};
}
function researchInitDetails(
	profile: ResearchProfile,
	results: readonly Frame[],
	baselineMetric: number | null,
	createdSession: boolean,
): Frame {
	return {
		state: researchState(profile, results, baselineMetric),
		createdSession,
		bumpedSegment: !createdSession,
		abandonedRuns: 0,
		harnessCommitted: true,
		baselineCommit: "ba5e11necommitsha",
	};
}
/** Upstream RunDetails: pending measurements plus every leak vector the tool reports. */
function researchRunDetails(profile: ResearchProfile, runNumber: number, parsedPrimary: number): Frame {
	return {
		runNumber,
		runDirectory: `/Users/SECRET_HOST_PATH/.omp/autoresearch/run-${runNumber}`,
		benchmarkLogPath: `/Users/SECRET_HOST_PATH/.omp/autoresearch/run-${runNumber}/benchmark.log`,
		command: "SECRET_HARNESS_COMMAND -- bash autoresearch.sh",
		exitCode: 0,
		durationSeconds: 2.5,
		passed: true,
		crashed: false,
		timedOut: false,
		tailOutput: `${profile.metricName}: ${parsedPrimary}\nSECRET_RAW_OUTPUT from the benchmark harness`,
		parsedMetrics: { [profile.metricName]: parsedPrimary },
		parsedPrimary,
		parsedAsi: { token: "SECRET_ASI" },
		metricName: profile.metricName,
		metricUnit: profile.metricUnit,
		preRunDirtyPaths: ["/Users/SECRET_HOST_PATH/dirty.ts"],
		abandonedPriorRun: null,
		fullOutputPath: `/Users/SECRET_HOST_PATH/.omp/autoresearch/run-${runNumber}/full.log`,
	};
}
function researchLogDetails(
	profile: ResearchProfile,
	experiment: Frame,
	results: readonly Frame[],
	baselineMetric: number | null,
	flaggedRuns: readonly Frame[] = [],
): Frame {
	return {
		experiment,
		state: researchState(profile, results, baselineMetric),
		wallClockSeconds: 2.5,
		scopeDeviations: [],
		justification: null,
		flaggedRuns,
	};
}
/** One physically written frame: JSON.stringify cannot produce 1e400, the raw line can. */
function emitRawFrameLine(json: string): void {
	appendLog({ kind: "out-raw", json });
	process.stdout.write(`${json}\n`);
}

/**
 * A bumped session's full loop across two continued turns of one prompt. The init history
 * plants two trips: another segment's unnumbered keep (metric 5 would win a segment leak),
 * and a current-segment legacy discard with `runNumber: null` (valid but unnumbered — dropping
 * it shrinks the counts, fabricating an id breaks the row equality). Logs 8/9/10 then carry
 * `state.bestMetric: 10` — the upstream baseline — while the real best moves to 8, and the
 * final keep (metric 0) is flagged by its own log call, so only the state row knows it.
 * Duplicate and ghost replays of finished tool frames close the turn: a re-notified identical
 * state is tolerated, but none of them may roll the authoritative snapshot or phase back.
 */
async function emitResearchLoopScenario(id: string | undefined): Promise<void> {
	const profile = RESEARCH_LOWER;
	const seg0Champion = researchRunRow(profile, {
		runNumber: null,
		segment: 0,
		metric: 5,
		description: "pre-migration segment champion",
		timestamp: 1_757_000_000_000,
	});
	const legacyProbe = researchRunRow(profile, {
		runNumber: null,
		metric: 1,
		status: "discard",
		description: "migrated regression probe",
		timestamp: 1_757_000_100_000,
	});
	const run8 = researchRunRow(profile, { runNumber: 8, metric: 10, status: "keep", description: "fresh baseline" });
	const run9 = researchRunRow(profile, { runNumber: 9, metric: 8, status: "keep", description: "cache-friendly layout" });
	const run10Logged = researchRunRow(profile, { runNumber: 10, metric: 0, status: "keep", description: "suspicious perfect score" });
	const run10Row = researchRunRow(profile, {
		runNumber: 10,
		metric: 0,
		status: "keep",
		description: "suspicious perfect score",
		flagged: true,
		flaggedReason: "suspect scale wiring",
	});
	const history1 = [seg0Champion, legacyProbe];
	const history2 = [seg0Champion, legacyProbe, run8];
	const history3 = [seg0Champion, legacyProbe, run8, run9];
	const history4 = [seg0Champion, legacyProbe, run8, run9, run10Row];
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 1_000 });
	emit(
		researchToolStart("research-init-1", "init_experiment", {
			name: profile.name,
			goal: profile.goal,
			primary_metric: profile.metricName,
			metric_unit: profile.metricUnit,
			direction: profile.direction,
			new_segment: true,
			max_iterations: profile.maxExperiments,
		}),
	);
	emit(researchToolEnd("research-init-1", "init_experiment", researchToolResult(researchInitDetails(profile, history1, null, false), `Bumped segment to 1 for session #42: ${profile.name}`)));
	emit(researchToolStart("research-run-8", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-8", "run_experiment", researchToolResult(researchRunDetails(profile, 8, 10), "Run #8 passed")));
	emit(researchToolStart("research-log-8", "log_experiment", { metric: 10, status: "keep", description: "fresh baseline" }));
	emit(researchToolEnd("research-log-8", "log_experiment", researchToolResult(researchLogDetails(profile, run8, history2, 10), "Logged run #8")));
	emit({ type: "turn_end", turnIndex: 0 });
	emit({ type: "agent_end", messages: [], willContinue: true });
	appendLog({ kind: "research_turn", id, turn: 0 });
	await Bun.sleep(10);
	emit({ type: "turn_start", turnIndex: 1, timestamp: 2_000 });
	emit(researchToolStart("research-run-9", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-9", "run_experiment", researchToolResult(researchRunDetails(profile, 9, 8), "Run #9 passed")));
	emit(researchToolStart("research-log-9", "log_experiment", { metric: 8, status: "keep", description: "cache-friendly layout" }));
	emit(researchToolEnd("research-log-9", "log_experiment", researchToolResult(researchLogDetails(profile, run9, history3, 10), "Logged run #9")));
	emit(researchToolStart("research-run-10", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-10", "run_experiment", researchToolResult(researchRunDetails(profile, 10, 0), "Run #10 passed")));
	emit(
		researchToolStart("research-log-10", "log_experiment", {
			metric: 0,
			status: "keep",
			description: "suspicious perfect score",
			flag_runs: [{ run_id: 10, reason: "suspect scale wiring" }],
		}),
	);
	emit(
		researchToolEnd(
			"research-log-10",
			"log_experiment",
			researchToolResult(
				researchLogDetails(profile, run10Logged, history4, 10, [{ runId: 10, reason: "suspect scale wiring" }]),
				"Logged run #10",
			),
		),
	);
	// The final tool frames replay: a duplicate of the finished log, a duplicate of the
	// finished run, and a ghost end no start ever named. None may reopen awaiting_log,
	// re-append history, or emit anything at all.
	emit(
		researchToolEnd(
			"research-log-10",
			"log_experiment",
			researchToolResult(
				researchLogDetails(profile, run10Logged, history4, 10, [{ runId: 10, reason: "suspect scale wiring" }]),
				"Logged run #10",
			),
		),
	);
	emit(researchToolEnd("research-run-10", "run_experiment", researchToolResult(researchRunDetails(profile, 10, 0), "Run #10 passed")));
	emit(researchToolEnd("research-run-ghost", "run_experiment", researchToolResult(researchRunDetails(profile, 99, -50), "Run #99 passed")));
	emit({ type: "turn_end", turnIndex: 1 });
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, research: true });
}

/**
 * Corruption gauntlet: one honest init/run/log surrounded by result shapes that must never
 * become research events — the args-only upstream error ("no pending run"), a state whose
 * results is not an array, an isError result with a fully valid-looking payload, states with
 * one poisoned row (a "constructor" status or an Infinity metric — one invalid row rejects
 * the whole authoritative state), a non-native tool carrying state-shaped details,
 * update_notes traffic, stale ends whose ids no start ever named (string run number,
 * JSON-absent metric, raw 1e400 Infinity), and a run whose start predates the landed log
 * (its late completion is stale and must not reopen awaiting_log). The single exception:
 * a STARTED run whose end errored reverts the phase back to ready — the only update a
 * crashed benchmark may produce, without its numbers.
 */
function emitResearchMalformedScenario(id: string | undefined): void {
	const profile = RESEARCH_BROKEN;
	const run2 = researchRunRow(profile, { runNumber: 2, metric: 6, status: "keep", description: "first honest keep" });
	const forged = researchRunRow(profile, { runNumber: 41, metric: 88, status: "keep", description: "SECRET_FORGED_DESCRIPTION" });
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 1_000 });
	emit(
		researchToolStart("research-init", "init_experiment", {
			name: profile.name,
			goal: profile.goal,
			primary_metric: profile.metricName,
			metric_unit: profile.metricUnit,
		}),
	);
	emit(researchToolEnd("research-init", "init_experiment", researchToolResult(researchInitDetails(profile, [], null, true), `Started session #7: ${profile.name}`)));
	// Args-only temptation: upstream's real error text arrives with no details at all, so
	// any run history built from the args below is a fabrication.
	emit(
		researchToolStart("research-log-args", "log_experiment", { metric: 88, status: "keep", description: "forged from args" }),
	);
	emit(
		researchToolEnd(
			"research-log-args",
			"log_experiment",
			researchToolResult(undefined, "Error: no pending run available. Run run_experiment first."),
		),
	);
	// Malformed state: results is not an array.
	emit(
		researchToolEnd(
			"research-log-shapeless",
			"log_experiment",
			researchToolResult(
				{ experiment: forged, state: { ...researchState(profile, [], 88), results: "not-an-array" }, flaggedRuns: [] },
				"forged shape",
			),
		),
	);
	// isError with a fully valid-looking payload: an errored tool is never authoritative.
	emit(
		researchToolEnd("research-log-errored", "log_experiment", researchToolResult(researchLogDetails(profile, forged, [forged], 88), "tool exploded"), true),
	);
	// A poisoned enum row: "constructor" rides the prototype chain into a naive membership
	// lookup — the row is invalid, and one invalid row rejects the whole authoritative state.
	emit(researchToolStart("research-log-poisoned-status", "log_experiment", { metric: 3, status: "keep", description: "poisoned enum" }));
	emit(
		researchToolEnd(
			"research-log-poisoned-status",
			"log_experiment",
			researchToolResult(
				researchLogDetails(
					profile,
					researchRunRow(profile, { runNumber: 44, metric: 3, status: "keep", description: "SECRET_FORGED_DESCRIPTION" }),
					[
						researchRunRow(profile, { runNumber: 44, metric: 3, status: "keep", description: "SECRET_FORGED_DESCRIPTION" }),
						researchRunRow(profile, { runNumber: 45, metric: 2, status: "constructor", description: "poisoned enum row" }),
					],
					3,
				),
				"poisoned enum",
			),
		),
	);
	// A poisoned metric row: 1e400 parses to Infinity — again one invalid row rejects the
	// whole state rather than silently shrinking the counts.
	emit(researchToolStart("research-log-poisoned-metric", "log_experiment", { metric: 4, status: "keep", description: "poisoned metric" }));
	// The Infinity literal cannot survive JSON.stringify, so the marker is patched into the
	// serialized frame as raw text (same trick as the 1e400 run end above).
	emitRawFrameLine(
		JSON.stringify(
			researchToolEnd(
				"research-log-poisoned-metric",
				"log_experiment",
				researchToolResult(
					researchLogDetails(
						profile,
						researchRunRow(profile, { runNumber: 46, metric: 4, status: "keep", description: "SECRET_FORGED_DESCRIPTION" }),
						[
							researchRunRow(profile, { runNumber: 46, metric: 4, status: "keep", description: "SECRET_FORGED_DESCRIPTION" }),
							{ ...researchRunRow(profile, { runNumber: 47, status: "keep", description: "infinity metric row" }), metric: "__INF__" },
						],
						4,
					),
					"poisoned metric",
				),
			),
		).replace('"__INF__"', "1e400"),
	);
	// A non-native tool carrying state-shaped details is not part of the research loop.
	emit(researchToolStart("research-bash", "bash", { command: "cat experiment-state.json" }));
	emit(
		researchToolEnd(
			"research-bash",
			"bash",
			researchToolResult({ state: researchState(profile, [forged], 88) }, "SECRET_TOOL_NAME state dump"),
		),
	);
	emit(researchToolEnd("research-notes", "update_notes", researchToolResult({ notes: "SECRET_NOTES smuggled through update_notes" }, "notes updated")));
	// A real run whose end errored: the phase reverts to ready, but its valid-looking details
	// must not open awaiting_log, grow history, or become the latest metric.
	emit(researchToolStart("research-run-broken", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-broken", "run_experiment", researchToolResult(researchRunDetails(profile, 1, 3), "run blew up"), true));
	// Stale ends no start ever named: string run number, JSON-absent metric, and Infinity.
	emit(
		researchToolEnd(
			"research-run-string-id",
			"run_experiment",
			researchToolResult({ runNumber: "2", parsedPrimary: 2, metricName: profile.metricName, metricUnit: profile.metricUnit }, "stale"),
		),
	);
	emit(
		researchToolEnd(
			"research-run-null-metric",
			"run_experiment",
			researchToolResult({ runNumber: 5, parsedPrimary: null, metricName: profile.metricName, metricUnit: profile.metricUnit }, "stale"),
		),
	);
	emitRawFrameLine(
		`{"type":"tool_execution_end","toolCallId":"research-run-infinity","toolName":"run_experiment","result":{"content":[{"type":"text","text":"overflow"}],"details":{"runNumber":6,"parsedPrimary":1e400,"metricName":"latency","metricUnit":"ms"}},"isError":false}`,
	);
	// The loop's one honest run and its log.
	emit(researchToolStart("research-run-2", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-2", "run_experiment", researchToolResult(researchRunDetails(profile, 2, 6), "Run #2 passed")));
	emit(researchToolStart("research-run-late", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolStart("research-log-2", "log_experiment", { metric: 6, status: "keep", description: "first honest keep" }));
	emit(researchToolEnd("research-log-2", "log_experiment", researchToolResult(researchLogDetails(profile, run2, [run2], 6), "Logged run #2")));
	// The run whose start predates the landed log: its late end must never reopen
	// awaiting_log on top of the newer authoritative state, and must not lend its numbers.
	emit(researchToolEnd("research-run-late", "run_experiment", researchToolResult(researchRunDetails(profile, 9, 2), "Run #9 passed")));
	emit({ type: "turn_end", turnIndex: 0 });
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, researchMalformed: true });
}

/**
 * Higher-is-better with a zero baseline: the first keep (metric 0) is both baseline and best,
 * a larger discard (15) never counts, a keep (7) takes the best, and the third completed run
 * reaches max_iterations, so the last update reports limit_reached. Upstream serves
 * `state.bestMetric: 0` throughout — the baseline, truthy-falsy trap included.
 */
function emitResearchHigherScenario(id: string | undefined): void {
	const profile = RESEARCH_HIGHER;
	const run1 = researchRunRow(profile, { runNumber: 1, metric: 0, status: "keep", description: "zero baseline" });
	const run2 = researchRunRow(profile, { runNumber: 2, metric: 15, status: "discard", description: "discarded spike" });
	const run3 = researchRunRow(profile, { runNumber: 3, metric: 7, status: "keep", description: "widened batch" });
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 1_000 });
	emit(
		researchToolStart("research-init", "init_experiment", {
			// The model never passed a goal: the key is absent, and upstream serves goal:null.
			name: profile.name,
			primary_metric: profile.metricName,
			metric_unit: profile.metricUnit,
			direction: profile.direction,
			max_iterations: profile.maxExperiments,
		}),
	);
	emit(researchToolEnd("research-init", "init_experiment", researchToolResult(researchInitDetails(profile, [], null, true), `Started session #9: ${profile.name}`)));
	emit(researchToolStart("research-run-1", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-1", "run_experiment", researchToolResult(researchRunDetails(profile, 1, 0), "Run #1 passed")));
	emit(researchToolStart("research-log-1", "log_experiment", { metric: 0, status: "keep", description: "zero baseline" }));
	emit(researchToolEnd("research-log-1", "log_experiment", researchToolResult(researchLogDetails(profile, run1, [run1], 0), "Logged run #1")));
	emit(researchToolStart("research-run-2", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-2", "run_experiment", researchToolResult(researchRunDetails(profile, 2, 15), "Run #2 passed")));
	emit(researchToolStart("research-log-2", "log_experiment", { metric: 15, status: "discard", description: "discarded spike" }));
	emit(researchToolEnd("research-log-2", "log_experiment", researchToolResult(researchLogDetails(profile, run2, [run1, run2], 0), "Logged run #2")));
	emit(researchToolStart("research-run-3", "run_experiment", { command: "bash autoresearch.sh" }));
	emit(researchToolEnd("research-run-3", "run_experiment", researchToolResult(researchRunDetails(profile, 3, 7), "Run #3 passed")));
	emit(researchToolStart("research-log-3", "log_experiment", { metric: 7, status: "keep", description: "widened batch" }));
	emit(researchToolEnd("research-log-3", "log_experiment", researchToolResult(researchLogDetails(profile, run3, [run1, run2, run3], 0), "Logged run #3")));
	emit({ type: "turn_end", turnIndex: 0 });
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, researchHigher: true });
}

async function handlePrompt(id: string | undefined, message: string): Promise<void> {
	if (argv.includes("--fixture-context-receipt")) {
		await writePreparedReceipt(contextSidecarPath(process.env.OMP_CHANNEL_OCTO_CONTEXT_ROOT!, sessionId));
	}
	appendLog({ kind: "prompt", id, message });
	if (scenario.startsWith("native-ask") && (message === "/native ask" || message === "/retry")) {
		beginNativeAskPrompt(id);
		return;
	}
	if ((scenario === "ratchet-ask" || scenario === "ratchet-revise-notify") && (message.startsWith("/ratchet") || message === "/retry")) {
		beginRatchetPrompt(id, message);
		return;
	}
	if (scenario === "ratchet-standalone-input" && message === "/standalone input") {
		beginRatchetPrompt(id, "standalone-input");
		return;
	}
	if (scenario === "ratchet-standalone-input" && message === "/retry") {
		beginRatchetPrompt(id, "standalone-input-retry");
		return;
	}
	if (scenario === "context-card" && message === "/context") {
		emit({ type: "command_output", text: "Context window: 400000 tokens (8% used)\n  System prompt [\u001b[38;5;243m░░\u001b[39m] 1% 3094 tokens\n  Messages [\u001b[1m█░\u001b[22m] 4% 16217 tokens" });
		response(id, "prompt", { agentInvoked: false });
		return;
	}
	if (message.startsWith("/switch")) {
		// OMP dispatches `/switch` as a builtin: no agent turn, a `command_output` line, and on
		// success the `config_update` frame that announces the resolved model and level. The
		// dispatch is local, so it is served even while another prompt is streaming.
		const selector = message.slice("/switch".length).trim();
		const resolved = resolveFixtureSelector(selector);
		if (resolved === undefined) {
			emit({ type: "command_output", text: `Unknown model: ${selector}` });
			response(id, "prompt", { agentInvoked: false });
			return;
		}
		currentModel = { provider: resolved.provider, id: resolved.id };
		if (resolved.level !== undefined) currentLevel = resolved.level;
		emit({ type: "command_output", text: `Session-only model: ${currentModel.provider}/${currentModel.id}.` });
		emit({ type: "config_update", model: { ...currentModel }, thinkingLevel: currentLevel });
		response(id, "prompt", { agentInvoked: false });
		return;
	}
	if (scenario === "goal-recover-gated" && message === "/retry") {
		appendLog({ kind: "goal_retry_gate", id });
		const logPath = flag("--fixture-log");
		if (!logPath) throw new Error("goal recovery fixture needs a log path");
		await holdFixtureGate(`${logPath}.retry`);
		emit({ type: "command_output", text: "Nothing to retry." });
		response(id, "prompt", { agentInvoked: false });
		setTimeout(() => emit({ type: "prompt_result", id, agentInvoked: false, sessionSettled: true }), 1);
		return;
	}
	if (scenario === "goal-recover-local" && message === "/retry") {
		appendLog({ kind: "goal_retry_local", id });
		emit({ type: "command_output", text: "Nothing to retry." });
		response(id, "prompt", { agentInvoked: false });
		setTimeout(() => emit({ type: "prompt_result", id, agentInvoked: false, sessionSettled: true }), 1);
		return;
	}
	if (scenario === "retry" && message === "/retry") {
		emit({ type: "command_output", text: retryAvailable ? "Retrying the last failed turn." : "Nothing to retry." });
		response(id, "prompt", { agentInvoked: retryAvailable });
		if (retryAvailable) {
			retryAvailable = false;
			promptTimer = setTimeout(() => emitAgentTurn(id), 60);
		}
		return;
	}
	if (scenario === "retry-resume" && message === "/retry") {
		// Native `/retry` continues the interrupted turn from the recorded transcript: the receipt
		// is a command-output line, and the regenerated turn streams afterwards as its own run.
		emit({ type: "command_output", text: "Retrying the last failed turn." });
		response(id, "prompt", { agentInvoked: true });
		streaming = true;
		if (flag("--fixture-retry-ask") === "yes") {
			emitHostToolCall();
			return;
		}
		promptTimer = setTimeout(() => {
			emit({ type: "agent_start" });
			emitAssistantMessage("fixture resumed work", 0);
			emit({ type: "agent_end", messages: [], willContinue: false });
			streaming = false;
			appendLog({ kind: "turn_complete", id, retryResume: true });
		}, 40);
		return;
	}
	if (scenario === "retry-resume-late-completion" && message === "/retry") {
		// The acknowledgement and a replayed local completion naming this very request arrive in
		// ONE stdout write: every frame following the acknowledgement must already see that this
		// run is an agent turn, so the replay can neither settle it nor count as its completion.
		emitFrames([
			{ type: "command_output", text: "Retrying the last failed turn." },
			{ type: "response", id, command: "prompt", success: true, data: { agentInvoked: true } },
			{ type: "prompt_result", id, agentInvoked: false },
		]);
		streaming = true;
		promptTimer = setTimeout(() => {
			emit({ type: "agent_start" });
			emitAssistantMessage("fixture resumed work", 0);
			emit({ type: "agent_end", messages: [], willContinue: false });
			streaming = false;
			appendLog({ kind: "turn_complete", id, retryResumeLate: true });
		}, 40);
		return;
	}
	if (scenario === "retry-resume-empty" && message === "/retry") {
		// A healthy transcript tail: OMP answers `/retry` locally with `agentInvoked:false`, and
		// the id-carrying local completion follows in the same write. Both belong to the internal
		// retry dispatch and must never surface to the caller.
		emitFrames([
			{ type: "command_output", text: "Nothing to retry." },
			{ type: "response", id, command: "prompt", success: true, data: { agentInvoked: false } },
			{ type: "prompt_result", id, agentInvoked: false },
		]);
		return;
	}
	if (scenario === "retry-resume-empty") {
		// The same-session continuation instruction: one genuine agent turn that continues the
		// recorded work instead of replaying the original request.
		response(id, "prompt", { agentInvoked: true });
		streaming = true;
		promptTimer = setTimeout(() => {
			emit({ type: "agent_start" });
			emitAssistantMessage("fixture continued recorded work", 0);
			emit({ type: "agent_end", messages: [], willContinue: false });
			streaming = false;
			appendLog({ kind: "turn_complete", id, continuation: true });
		}, 40);
		return;
	}
	if (scenario === "retry-resume-failure" && message === "/retry") {
		// The native dispatch itself fails: no turn starts, so nothing may be resent.
		promptTimer = setTimeout(() => {
			failure(id, "prompt", "fixture retry failed natively", "fixture_retry_error");
		}, 20);
		return;
	}
	if (scenario === "retry-resume-model-error" && message === "/retry") {
		response(id, "prompt", { agentInvoked: true });
		streaming = true;
		promptTimer = setTimeout(() => emitModelErrorScenario(id), 30);
		return;
	}
	if (scenario === "interrupt-hang") {
		// A turn that never finishes: the acknowledgement starts it, `agent_start` reports the
		// live boundary, and nothing else follows — no timer, no `agent_end`. An abort is
		// acknowledged without ending the turn, so a host that kills the process mid-flight can
		// only recover from its own records.
		response(id, "prompt", { agentInvoked: true });
		streaming = true;
		emit({ type: "agent_start" });
		return;
	}
	if (scenario === "local") {
		response(id, "prompt", { agentInvoked: false });
		setTimeout(() => emit({ type: "prompt_result", id, agentInvoked: false }), 1);
		return;
	}
	if (scenario === "compaction-manual-inline" && message === "/compact") {
		emit({ type: "manual_compaction_start", sessionId });
		emit({ type: "manual_compaction_start", sessionId });
		const result = {
			type: "manual_compaction_end",
			sessionId,
			aborted: false,
			result: { summary: "fixture-private-compaction-summary" },
		};
		emit(result);
		emit(result);
		emit({ type: "command_output", text: "Compaction complete. fixture-private-command-output" });
		response(id, "prompt", { agentInvoked: false });
		return;
	}
	const firstLineEnd = message.search(/[\r\n]/u);
	const compactFirstLine = (firstLineEnd < 0 ? message : message.slice(0, firstLineEnd)).trimStart();
	if (scenario === "compaction-manual" && /^\/compact(?:[\s:]|$)/iu.test(compactFirstLine)) {
		response(id, "prompt", { agentInvoked: false });
		setTimeout(() => {
			// The wrong session is not part of this worker's subscribed session.
			emit({ type: "manual_compaction_start", sessionId: "fixture-other-session" });
			emit({
				type: "manual_compaction_end",
				sessionId: "fixture-other-session",
				aborted: false,
				result: { summary: "fixture-private-other-session-summary" },
			});
			emit({ type: "manual_compaction_start", sessionId });
			emit({ type: "manual_compaction_start", sessionId });
			setTimeout(() => {
				emit({
					type: "manual_compaction_end",
					sessionId,
					aborted: false,
					result: { summary: "fixture-private-compaction-summary" },
				});
				emit({
					type: "manual_compaction_end",
					sessionId,
					aborted: false,
					result: { summary: "fixture-private-compaction-summary" },
				});
				emit({ type: "command_output", text: "Compaction complete. fixture-private-command-output" });
			}, 25);
		}, 25);
		return;
	}
	if (scenario === "compaction-manual-failure" && /^\/compact(?:[\s:]|$)/iu.test(compactFirstLine)) {
		response(id, "prompt", { agentInvoked: false });
		setTimeout(() => {
			emit({ type: "manual_compaction_start", sessionId });
			emit({
				type: "manual_compaction_end",
				sessionId,
				aborted: false,
				errorMessage: "fixture-private-manual-compaction-error",
			});
		}, 25);
		return;
	}
	if (scenario === "compaction-invalid-usage") {
		emit({
			type: "command_output",
			text: "/compact snapcompact does not take focus instructions (it archives history without an LLM summary).",
		});
		response(id, "prompt", { agentInvoked: false });
		return;
	}
	if (scenario === "compaction-no-start") {
		emit({ type: "command_output", text: "Compaction failed: fixture-private-native-error" });
		response(id, "prompt", { agentInvoked: false });
		return;
	}
	if (scenario === "compaction-output-without-result") {
		response(id, "prompt", { agentInvoked: false });
		setTimeout(() => emit({ type: "command_output", text: "Compaction complete. fixture-private-command-output" }), 25);
		return;
	}
	if (scenario === "compaction-abort-start-race") {
		setTimeout(() => {
			emit({ type: "manual_compaction_start", sessionId });
			setTimeout(() => {
				response(id, "prompt", { agentInvoked: false });
				setTimeout(() => {
					emit({ type: "manual_compaction_end", sessionId, aborted: true });
				}, 125);
			}, 25);
		}, 75);
		return;
	}
	if (scenario === "compaction-abort-before-start" || scenario === "compaction-stop-after-start") {
		response(id, "prompt", { agentInvoked: false });
		if (scenario === "compaction-stop-after-start") {
			setTimeout(() => emit({ type: "manual_compaction_start", sessionId }), 25);
		}
		return;
	}

	if (scenario === "autoresearch") {
		// The extension's local-only commands: the ack goes out first, its notify frames
		// stream afterwards, and `prompt_result agentInvoked:false` settles the run.
		if (message === "/autoresearch") {
			response(id, "prompt");
			setTimeout(() => emitAutoresearchNotifyTurn(id), 15);
			return;
		}
		if (message === "/autoresearch huge") {
			response(id, "prompt");
			setTimeout(() => emitAutoresearchHugeNotifyTurn(id), 15);
			return;
		}
		if (message === "/autoresearch legacy") {
			// Legacy OMP emits the local-only settle frame without a request id; it must still
			// count as the run's local completion.
			response(id, "prompt");
			setTimeout(() => {
				emit({ type: "prompt_result", agentInvoked: false });
				appendLog({ kind: "turn_complete", id, legacySettle: true });
			}, 15);
			return;
		}
		if (message === "/autoresearch quiet") {
			// A local-only completion without any notify traffic: its prompt_result carries the
			// request id, which the next goal replays as the stale late frame.
			staleReplayId = id;
			response(id, "prompt");
			setTimeout(() => {
				emit({ type: "prompt_result", id, agentInvoked: false });
				appendLog({ kind: "turn_complete", id, quietSettle: true });
			}, 15);
			return;
		}
		if (message === "run goal") {
			const replayId = staleReplayId;
			staleReplayId = undefined;
			response(id, "prompt", { agentInvoked: true });
			streaming = true;
			if (replayId !== undefined) {
				// The finished local run's `prompt_result` arrives late, mid-goal, together
				// with junk-id variants; none names this prompt, so none may settle it.
				setTimeout(() =>
					emitFrames([
						{ type: "prompt_result", id: replayId, agentInvoked: false },
						{ type: "prompt_result", id: 42, agentInvoked: false },
						{ type: "prompt_result", id: null, agentInvoked: false },
					]),
				10);
			}
			promptTimer = setTimeout(() => emitAgentTurn(id), 60);
			return;
		}
		// Anything else takes the stock agent-turn path below; the isolation test uses it
		// to prove earlier notifications never bleed into a later prompt.
	}

	if (scenario === "research" || scenario === "research-malformed" || scenario === "research-higher") {
		if (message === "run research") {
			response(id, "prompt", { agentInvoked: true });
			streaming = true;
			const emitScenario =
				scenario === "research"
					? emitResearchLoopScenario
					: scenario === "research-malformed"
						? async (promptId: string | undefined) => emitResearchMalformedScenario(promptId)
						: async (promptId: string | undefined) => emitResearchHigherScenario(promptId);
			promptTimer = setTimeout(() => void emitScenario(id), 35);
			return;
		}
		// Any other message takes the stock agent-turn path: the per-prompt isolation test
		// proves the follow-up prompt never inherits the research stream.
	}

	if (scenario === "same-chunk-error") {
		emitFrames([
			{ type: "response", id, command: "prompt", success: true, data: { agentInvoked: true } },
			{
				type: "response",
				id,
				command: "prompt",
				success: false,
				error: "fixture same-chunk prompt failure",
				code: "fixture_same_chunk_error",
			},
		]);
		return;
	}
	response(id, "prompt", { agentInvoked: true });
	streaming = true;
	if (scenario === "compaction-start") {
		emit({ type: "agent_start" });
		emit({ type: "manual_compaction_start" });
		emit({ type: "manual_compaction_start" });
		const firstEnd = {
			type: "manual_compaction_end",
			sessionId,
			aborted: false,
			result: { summary: "fixture-private-compaction-summary" },
		};
		emit(firstEnd);
		emit(firstEnd);
		emit({ type: "manual_compaction_start", sessionId });
		emit({ type: "manual_compaction_start", sessionId });
		emit({
			type: "manual_compaction_end",
			sessionId,
			aborted: false,
			result: { summary: "fixture-private-compaction-summary" },
		});
		emit({ type: "manual_compaction_end", sessionId, aborted: false, result: { summary: "fixture-private-compaction-summary" } });
		emit({ type: "agent_end", messages: [], willContinue: false });
		return;
	}
	if (scenario === "compaction-fallback") {
		emit({ type: "agent_start" });
		emit({ type: "auto_compaction_start", sessionId, reason: "threshold", action: "remote" });
		emit({
			type: "auto_compaction_end", sessionId, action: "remote", aborted: false, willRetry: true,
			errorMessage: "Auto-compaction failed: fixture-private-compaction-error; trying the next preferred compaction method.",
		});
		emit({ type: "auto_compaction_start", sessionId, reason: "threshold", action: "context-full" });
		emit({
			type: "auto_compaction_end", sessionId, action: "context-full", aborted: false, willRetry: false,
			result: { summary: "fixture-private-compaction-summary" },
		});
		emit({ type: "agent_end", messages: [], willContinue: false });
		return;
	}
	if (scenario === "compaction-auto") {
		emit({ type: "auto_compaction_start", sessionId: "fixture-other-session", reason: "threshold", action: "remote" });
		emit({
			type: "auto_compaction_end",
			sessionId: "fixture-other-session",
			action: "remote",
			aborted: false,
			willRetry: false,
			result: { summary: "fixture-private-other-session-summary" },
		});
		emit({ type: "agent_start" });
		const successStart = { type: "auto_compaction_start", sessionId, reason: "threshold", action: "context-full" };
		emit(successStart);
		emit(successStart);
		const successEnd = {
			type: "auto_compaction_end",
			sessionId,
			action: "context-full",
			aborted: false,
			willRetry: false,
			result: { summary: "fixture-private-compaction-summary" },
		};
		emit(successEnd);
		emit(successEnd);

		const skippedStart = { type: "auto_compaction_start", sessionId, reason: "idle", action: "remote" };
		emit(skippedStart);
		emit(skippedStart);
		const skippedEnd = {
			type: "auto_compaction_end",
			sessionId,
			action: "remote",
			aborted: false,
			willRetry: false,
			skipped: true,
			errorMessage: "fixture-private-compaction-error",
		};
		emit(skippedEnd);
		emit(skippedEnd);

		const abortedStart = { type: "auto_compaction_start", sessionId, reason: "overflow", action: "handoff" };
		emit(abortedStart);
		emit(abortedStart);
		const abortedEnd = {
			type: "auto_compaction_end",
			sessionId,
			action: "handoff",
			aborted: true,
			willRetry: false,
			result: { summary: "fixture-private-compaction-summary" },
			errorMessage: "fixture-private-compaction-error",
		};
		emit(abortedEnd);
		emit(abortedEnd);

		const failedStart = { type: "auto_compaction_start", sessionId, reason: "incomplete", action: "shake" };
		emit(failedStart);
		emit(failedStart);
		const failedEnd = {
			type: "auto_compaction_end",
			sessionId,
			action: "shake",
			aborted: false,
			willRetry: false,
			errorMessage: "fixture-private-compaction-error",
		};
		emit(failedEnd);
		emit(failedEnd);
		emit({ type: "auto_compaction_end", sessionId, action: "context-full", aborted: false, result: { summary: "fixture-private-orphan-result" } });
		emit({ type: "agent_end", messages: [], willContinue: false });
		return;
	}
	if (scenario === "session-settled-output") {
		promptTimer = setTimeout(() => void emitSessionSettledOutputScenario(id), 35);
		return;
	}
	if (scenario === "session-settled") {
		promptTimer = setTimeout(() => void emitSessionSettledScenario(id), 35);
		return;
	}
	if (scenario === "late-message-start") {
		const message = { role: "assistant", content: [] };
		emit({ type: "agent_start" });
		emit({ type: "message_update", message, assistantMessageEvent: { type: "text_delta", delta: "已" } });
		emit({ type: "message_start", message });
		emit({ type: "message_update", message, assistantMessageEvent: { type: "text_delta", delta: "发送" } });
		emit({ type: "message_start", message });
		emit({ type: "message_end", message: { ...message, content: [{ type: "text", text: "已发送" }] } });
		emitAssistantMessage("下一条", 2, false);
		emit({ type: "agent_end", messages: [], willContinue: false });
		return;
	}
	if (scenario === "continuation") {
		setTimeout(() => void emitContinuationScenario(id), 35);
		return;
	}
	if (scenario === "message-end-no-delta") {
		setTimeout(() => emitNoDeltaMessageEndScenario(id), 35);
		return;
	}
	if (scenario === "message-end-empty") {
		setTimeout(() => emitEmptyMessageEndScenario(id), 35);
		return;
	}
	if (scenario === "todo-progress") {
		setTimeout(() => emitTodoScenario(id), 35);
		return;
	}
	if (scenario === "todo-failed") {
		setTimeout(() => emitTodoScenario(id, true), 35);
		return;
	}
	if (scenario === "generated-message-id") {
		setTimeout(() => emitGeneratedMessageIdScenario(id), 35);
		return;
	}
	if (scenario === "tool-progress") {
		setTimeout(() => emitToolProgressScenario(id), 35);
		return;
	}
	if (scenario === "tool-summary") {
		setTimeout(() => emitToolSummaryScenario(id), 35);
		return;
	}
	if (scenario === "hub-summary") {
		setTimeout(() => emitSpecialToolSummaryScenario(id), 35);
		return;
	}
	if (scenario === "command-summary") {
		setTimeout(() => emitCommandSummaryScenario(id), 35);
		return;
	}
	if (scenario === "message-end") {
		setTimeout(() => emitMessageEndScenario(id), 35);
		return;
	}
	if (scenario === "multi-message" || scenario === "same-message-text") {
		setTimeout(() => emitMultiMessageScenario(id, scenario === "same-message-text"), 35);
		return;
	}
	if (scenario === "model-error") {
		setTimeout(() => emitModelErrorScenario(id), 35);
		return;
	}
	if (
		scenario === "host-tool-retry-both"
		|| scenario === "host-tool-retry-first-only"
		|| scenario === "host-tool-retry-second-only"
		|| scenario === "host-tool-retry-reverse-order"
		|| scenario === "host-tool-retry-unmatched"
		|| scenario === "host-tool-retry-identical-null-id"
	) {
		emitHostToolRetryCalls();
		return;
	}
	if (scenario === "host-tool" || scenario === "host-unknown" || scenario === "host-cancel" || scenario === "host-cancel-gated" || scenario === "host-stop") {
		emitHostToolCall();
		return;
	}
	if (scenario === "error") {
		promptTimer = setTimeout(() => {
			failure(id, "prompt", "fixture delayed prompt failure", "fixture_delayed_error");
		}, 40);
		return;
	}
	if (scenario === "ui") {
		setTimeout(() => {
			emit({
				type: "extension_ui_request",
				id: "fixture-ui-1",
				method: "confirm",
				title: "Fixture confirmation",
				message: "No UI host is configured",
			});
		}, 15);
		return;
	}
	if (scenario === "steer" || scenario === "steer-session-settled") {
		// The run stays open until a steering frame arrives; only that frame ends it.
		emit({ type: "agent_start" });
		emitAssistantMessage("fixture first turn", 1, true);
		promptTimer = setTimeout(() => {
			if (!streaming) return;
			failure(id, "prompt", "fixture steer scenario never received a steering frame", "fixture_steer_timeout");
		}, numberFlag("--fixture-steer-timeout", 5_000));
		return;
	}
	if (scenario === "interrupt") {
		// A partial turn with no end frame: the host must abort it and keep the worker alive.
		setTimeout(() => {
			emit({ type: "agent_start" });
			emitAssistantMessage("fixture partial turn", 1, true);
		}, 10);
		return;
	}
	if (scenario === "cancel" || scenario === "crash") await spawnDescendantIfRequested();
	if (scenario === "crash") {
		setTimeout(() => process.exit(71), 35);
		return;
	}
	if (scenario === "agent-hub") {
		await emitAgentHubScenario(id);
		return;
	}
	if (scenario === "subagent-events" || scenario === "no-subagent-subscription") {
		await emitSubagentScenario(id);
		return;
	}
	if (scenario === "v2") {
		setTimeout(() => {
			if (!negotiated) {
				failure(id, "prompt", "fixture v2 prompt arrived before negotiation", "fixture_protocol");
				return;
			}
			emitV2AgentTurn(id);
		}, 35);
		return;
	}
	promptTimer = setTimeout(() => emitAgentTurn(id), scenario === "normal" ? 90 : 60);
}

async function emitAgentHubScenario(id: string | undefined): Promise<void> {
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 1_000 });
	const taskCallId = "fixture-agent-hub-task";
	emit({
		type: "tool_execution_start",
		toolCallId: taskCallId,
		toolName: "task",
		args: { tasks: [{ agent: "scout", task: "Inspect the live fixture" }] },
	});
	materializeAgentHubArtifacts();
	emit({
		type: "subagent_lifecycle",
		payload: {
			id: "live-agent",
			agent: "scout",
			agentSource: "bundled",
			status: "started",
			description: "Live scout",
			index: 0,
			parentToolCallId: taskCallId,
			sessionFile: agentHubChildSessionFile(),
			detached: true,
		},
	});
	emit({
		type: "subagent_progress",
		payload: {
			index: 0,
			agent: "scout",
			agentSource: "bundled",
			task: "Inspect the live fixture",
			parentToolCallId: taskCallId,
			detached: true,
			progress: {
				id: "live-agent",
				index: 0,
				agent: "scout",
				agentSource: "bundled",
				status: "running",
				task: "Inspect the live fixture",
				lastIntent: "reading the fixture transcript",
				currentTool: "read",
				toolCount: 1,
				recentTools: [{ tool: "read", args: "tests/fixtures/omp-rpc-worker.ts", endMs: 1_500 }],
			},
		},
	});
	const logPath = flag("--fixture-log");
	if (!logPath) throw new Error("agent-hub fixture needs a log path");
	appendLog({ kind: "agent_hub_ready", id, sessionFile, subagentSessionFile: agentHubChildSessionFile() });
	await holdFixtureGate(`${logPath}.agent-hub`);
	emitAssistantMessage("agent hub fixture complete", 1, true);
	emit({ type: "agent_end", messages: [], willContinue: false });
	response(id, "prompt", { agentInvoked: true });
	appendLog({ kind: "turn_complete", id, agentHub: true });
}

async function emitSubagentScenario(id: string | undefined): Promise<void> {
	emit({ type: "agent_start" });
	emit({ type: "turn_start", turnIndex: 0, timestamp: 1_000 });
	// The parent spawns one child through `task`; the child's own lifetime is only observable
	// through the subagent channels, never through that tool call's name or result.
	emit({
		type: "tool_execution_start",
		toolCallId: "fixture-task-call",
		toolName: "task",
		args: { tasks: [{ agent: "scout", task: "SECRET_CHILD_ASSIGNMENT" }] },
	});
	if (subagentSubscription !== "progress" && subagentSubscription !== "events") {
		emitAssistantMessage("fixture subagent turn", 1, true);
		emit({ type: "agent_end", messages: [], willContinue: false });
		appendLog({ kind: "turn_complete", id, subagentFrames: 0 });
		return;
	}
	emit({
		type: "subagent_lifecycle",
		payload: {
			id: "CountSrc",
			agent: "scout",
			agentSource: "bundled",
			status: "started",
			description: "统计源码文件",
			index: 0,
			parentToolCallId: "fixture-task-call",
			detached: true,
		},
	});
	emit({
		type: "subagent_progress",
		payload: {
			index: 0,
			agent: "scout",
			agentSource: "bundled",
			task: "SECRET_CHILD_ASSIGNMENT",
			parentToolCallId: "fixture-task-call",
			detached: true,
			progress: {
				id: "CountSrc",
				index: 0,
				agent: "scout",
				agentSource: "bundled",
				status: "running",
				task: "SECRET_CHILD_ASSIGNMENT",
				lastIntent: "扫描 src",
				currentTool: "glob",
				toolCount: 2,
				recentTools: [{ tool: "glob", args: "SECRET_CHILD_ARGS", endMs: 1_500 }],
			},
		},
	});
	await Bun.sleep(5);
	emit({
		type: "subagent_lifecycle",
		payload: {
			id: "CountSrc",
			agent: "scout",
			agentSource: "bundled",
			status: "completed",
			description: "统计源码文件",
			index: 0,
			parentToolCallId: "fixture-task-call",
			detached: true,
		},
	});
	emit({
		type: "tool_execution_end",
		toolCallId: "fixture-task-call",
		toolName: "task",
		result: { content: [{ type: "text", text: "Spawned 1 background agent" }] },
	});
	emitAssistantMessage("fixture subagent turn", 1, true);
	emit({ type: "agent_end", messages: [], willContinue: false });
	appendLog({ kind: "turn_complete", id, subagentFrames: 2 });
}

function goalResult(): Frame {
	if (!nativeGoal) return { goal: null, state: null };
	const goal = { ...nativeGoal };
	return {
		goal,
		state: {
			enabled: goal.status === "active",
			mode: goal.status === "complete" || goal.status === "dropped" ? "exiting" : "active",
			goal: { ...goal },
		},
	};
}

function emitGoalUpdated(): void {
	const result = goalResult();
	emit({ type: "goal_updated", goal: result.goal, state: result.state });
}

async function settleGoalSession(id: string | undefined, waitForGate: boolean): Promise<void> {
	if (waitForGate) {
		const logPath = flag("--fixture-log");
		if (!logPath) throw new Error("goal fixture needs a log path");
		await holdFixtureGate(`${logPath}.settled`);
	}
	streaming = false;
	sessionIsSettled = true;
	emit({ type: "session_settled" });
	appendLog({ kind: "goal_session_settled", id });
}

async function emitGoalRun(id: string | undefined): Promise<void> {
	streaming = true;
	emit({ type: "agent_start" });
	emitAssistantMessage("fixture native goal step", 0);
	emit({ type: "agent_end", messages: [], isTerminal: true });
	appendLog({ kind: "goal_turn_yielded", id });

	if (scenario === "goal-no-progress") {
		await settleGoalSession(id, false);
		return;
	}
	if (scenario === "goal-preflight-create" || scenario === "goal-preflight-resume") {
		await settleGoalSession(id, false);
		return;
	}
	if (scenario === "goal-recover-local") {
		if (nativeGoal) {
			nativeGoal.status = "complete";
			nativeGoal.updatedAt = Date.now();
			emitGoalUpdated();
		}
		await settleGoalSession(id, false);
		return;
	}

	const markerPath = flag("--fixture-marker");
	if (!markerPath) throw new Error("goal fixture needs a marker path");
	await holdFixtureGate(markerPath);
	if (scenario === "goal-run" && nativeGoal?.status === "active") {
		emitHostToolCall();
		return;
	}
	await settleGoalSession(id, false);
}

function handleGoalCommand(id: string | undefined, command: Frame): void {
	const op = typeof command.op === "string" ? command.op : "";
	if (scenario === "goal-unsupported") {
		failure(id, "goal", "Unknown RPC command: goal", "unknown_command");
		return;
	}
	if (scenario === "goal-invalid-response" && op === "get") {
		response(id, "goal", { goal: { id: "malformed-goal" }, state: null });
		return;
	}
	if (op === "get") {
		if (
			(scenario === "goal-preflight-create" || scenario === "goal-preflight-resume") &&
			!goalPreflightGateUsed
		) {
			goalPreflightGateUsed = true;
			const logPath = flag("--fixture-log");
			if (!logPath) throw new Error("goal preflight fixture needs a log path");
			void holdFixtureGate(`${logPath}.preflight`).then(() => response(id, "goal", goalResult()));
			return;
		}
		response(id, "goal", goalResult());
		return;
	}
	if (op === "create") {
		if (scenario === "goal-disabled") {
			failure(id, "goal", "Goal mode is disabled", "goal_disabled");
			return;
		}
		if (nativeGoal?.status === "active" || nativeGoal?.status === "paused") {
			failure(id, "goal", "A goal is already active or paused", "goal_already_exists");
			return;
		}
		if (typeof command.objective !== "string" || command.objective.trim().length === 0) {
			failure(id, "goal", "Goal objective is required", "invalid_goal");
			return;
		}
		if (scenario === "goal-create-tools-gated") {
			nativeGoal = makeFixtureGoal("active", "fixture-goal-1", command.objective);
			emitGoalUpdated();
			sessionIsSettled = true;
			response(id, "goal", goalResult());
			return;
		}
		if (scenario === "goal-create-empty-response") {
			nativeGoal = makeFixtureGoal("active", "fixture-goal-1", command.objective);
			sessionIsSettled = true;
			response(id, "goal", { goal: null, state: null });
			return;
		}
		const tokenBudget = typeof command.token_budget === "number" ? command.token_budget : undefined;
		nativeGoal = makeFixtureGoal("active", "fixture-goal-1", command.objective, tokenBudget);
		if (scenario === "goal-invalid-event") {
			emit({ type: "goal_updated", goal: { id: "malformed-goal" } });
		} else {
			emitGoalUpdated();
		}
		sessionIsSettled = scenario === "goal-no-generation";
		response(id, "goal", goalResult());
		if (!sessionIsSettled) setTimeout(() => void emitGoalRun(id), 5);
		return;
	}
	if (op === "resume") {
		if (nativeGoal?.status !== "paused") {
			failure(id, "goal", "Goal is not paused", "goal_not_paused");
			return;
		}
		nativeGoal.status = "active";
		nativeGoal.updatedAt = Date.now();
		emitGoalUpdated();
		sessionIsSettled = scenario === "goal-resume-tools-gated" || scenario === "goal-recover-gated";
		response(id, "goal", goalResult());
		if (!sessionIsSettled) setTimeout(() => void emitGoalRun(id), 5);
		return;
	}
	if (op === "pause") {
		if (nativeGoal?.status === "active") {
			nativeGoal.status = "paused";
			nativeGoal.updatedAt = Date.now();
			emitGoalUpdated();
		}
		response(id, "goal", goalResult());
		return;
	}
	if (op === "drop") {
		nativeGoal = null;
		emitGoalUpdated();
		response(id, "goal", goalResult());
		return;
	}
	failure(id, "goal", "Invalid goal operation", "invalid_goal_operation");
}

function makeBtwRecord(
	id: string,
	question: string,
	status: "running" | "complete" | "cancelled" | "error" | "interrupted",
	answer = "",
	error?: string,
): Frame {
	const timestamp = 1_800_000_000_000 + btwRequestCount;
	return {
		id,
		question,
		answer,
		status,
		createdAt: timestamp,
		updatedAt: timestamp,
		leafId: "fixture-session-leaf",
		...(error === undefined ? {} : { error }),
	};
}

function startBtw(commandId: string | undefined, question: string, recordId: string): void {
	btwQuestions.set(recordId, question);
	const record = makeBtwRecord(recordId, question, "running");
	emitFrames([
		{ type: "btw_record", record },
		{ type: "response", id: commandId, command: "btw", success: true, data: { record } },
	]);
}

function finishBtw(recordId: string, question: string, answer: string): Frame {
	const record = makeBtwRecord(recordId, question, "complete", answer);
	lastCompletedBtwRecord = record;
	emit({ type: "btw_record", record });
	return record;
}

function handleBtwCommand(commandId: string | undefined, command: Frame): void {
	const question = typeof command.question === "string" ? command.question : "";
	if (btwScenario === "btw-busy") {
		failure(commandId, "btw", "A /btw question is still running; cancel it first", "btw_busy");
		return;
	}

	const sequence = ++btwRequestCount;
	const recordId = `fixture-btw-${sequence}`;
	if (btwScenario === "btw-terminal-before-response") {
		btwQuestions.set(recordId, question);
		const running = makeBtwRecord(recordId, question, "running");
		const complete = makeBtwRecord(
			recordId,
			question,
			"complete",
			"fixture terminal-before-response answer",
		);
		emitFrames([
			{ type: "btw_record", record: running },
			{ type: "btw_delta", recordId, delta: "terminal preview before response" },
			{ type: "btw_record", record: complete },
			{ type: "response", id: commandId, command: "btw", success: true, data: { record: running } },
		]);
		return;
	}
	if (btwScenario === "btw-abort-before-response" && sequence === 1) {
		btwQuestions.set(recordId, question);
		if (commandId) btwStartCommandIds.set(recordId, commandId);
		emit({ type: "btw_record", record: makeBtwRecord(recordId, question, "running") });
		return;
	}
	startBtw(commandId, question, recordId);

	if (btwScenario === "btw-abort-before-response") {
		setTimeout(() => finishBtw(recordId, question, `fixture answer to: ${question}`), 0);
		return;
	}

	if (btwScenario === "btw-fast") {
		emit({ type: "btw_delta", recordId, delta: "partial BTW preview" });
		setTimeout(() => finishBtw(recordId, question, "fixture full authoritative answer"), 0);
		return;
	}
	if (btwScenario === "btw-delayed") {
		setTimeout(() => {
			emit({ type: "btw_delta", recordId, delta: "partial BTW preview" });
			finishBtw(recordId, question, "fixture delayed authoritative answer");
		}, 120);
		return;
	}
	if (btwScenario === "btw-isolation") {
		if (sequence === 1) {
			setTimeout(() => {
				emit({
					type: "btw_record",
					record: makeBtwRecord("fixture-btw-unrelated", "unrelated question", "complete", "unrelated answer"),
				});
				finishBtw(recordId, question, `fixture answer to: ${question}`);
			}, 0);
			return;
		}
		if (sequence === 2 && lastCompletedBtwRecord) {
			emit({
				type: "btw_record",
				record: { ...lastCompletedBtwRecord, answer: "stale duplicate terminal" },
			});
		}
		setTimeout(() => finishBtw(recordId, question, `fixture answer to: ${question}`), 0);
		return;
	}
	if (btwScenario === "btw-native-error") {
		emit({ type: "btw_delta", recordId, delta: "partial answer must not be returned" });
		emit({
			type: "btw_record",
			record: makeBtwRecord(
				recordId,
				question,
				"error",
				"partial answer must not be returned",
				"fixture native BTW provider failure",
			),
		});
		return;
	}
	if (btwScenario === "btw-interrupted") {
		emit({ type: "btw_delta", recordId, delta: "interrupted partial answer" });
		emit({
			type: "btw_record",
			record: makeBtwRecord(recordId, question, "interrupted", "interrupted partial answer"),
		});
		return;
	}
	if (btwScenario === "btw-abort-race") {
		emit({ type: "btw_delta", recordId, delta: "fixture partial BTW preview" });
		return;
	}
	if (btwScenario === "btw-hang") return;
	if (btwScenario === "btw-crash") {
		setTimeout(() => process.exit(71), 35);
		return;
	}
	failure(commandId, "btw", `fixture does not implement BTW scenario ${btwScenario}`, "fixture_btw_scenario");
}

async function handleBtwCancel(commandId: string | undefined, command: Frame): Promise<void> {
	const recordId = typeof command.recordId === "string" ? command.recordId : "";
	if (
		btwScenario === "btw-abort-before-response" &&
		recordId &&
		btwQuestions.has(recordId) &&
		btwStartCommandIds.has(recordId)
	) {
		const logPath = flag("--fixture-log");
		if (!logPath) throw new Error("pre-response abort fixture needs its log path");
		await holdFixtureGate(`${logPath}.btw-cancel`);
		const question = btwQuestions.get(recordId)!;
		emit({ type: "btw_record", record: makeBtwRecord(recordId, question, "cancelled") });
		response(commandId, "btw_cancel", { cancelled: true });
		failure(
			btwStartCommandIds.get(recordId),
			"btw",
			"fixture BTW was cancelled before its start response",
			"btw_cancelled",
		);
		return;
	}
	if (btwScenario !== "btw-abort-race" || !recordId || !btwQuestions.has(recordId)) {
		response(commandId, "btw_cancel", { cancelled: false });
		return;
	}
	const question = btwQuestions.get(recordId)!;
	const cancelled = makeBtwRecord(recordId, question, "cancelled", "fixture partial BTW preview");
	const lateCompletion = makeBtwRecord(recordId, question, "complete", "late answer after cancellation");
	emitFrames([
		{ type: "btw_record", record: cancelled },
		{ type: "btw_record", record: lateCompletion },
		{ type: "response", id: commandId, command: "btw_cancel", success: true, data: { cancelled: true } },
	]);
}

function handleCommand(command: Frame): void {
	appendLog({ kind: "command", command });
	const id = typeof command.id === "string" ? command.id : undefined;
	const type = typeof command.type === "string" ? command.type : "";
	if (type === "negotiate_protocol") {
		if (command.protocolVersion !== 2) {
			failure(id, type, "fixture only supports protocol version 2 negotiation", "fixture_protocol");
			return;
		}
		negotiated = true;
		response(id, type, { protocolVersion: 2 });
		return;
	}
	if (type === "new_session") {
		persistSessionHeader();
		appendLog({ kind: "session_materialized", sessionFile, sessionId });
		response(id, type, { cancelled: false });
		return;
	}
	if (type === "goal") {
		handleGoalCommand(id, command);
		return;
	}
	if (type === "get_state") {
		response(id, type, {
			model: { ...currentModel, name: currentModel.id, contextWindow: 8192 },
			thinkingLevel: currentLevel ?? "off",
			isStreaming: streaming,
			isSettled: sessionIsSettled,
			steeringMode: "one-at-a-time",
			followUpMode: "one-at-a-time",
			interruptMode: "immediate",
			sessionFile,
			sessionId,
			autoCompactionEnabled: true,
			...(scenario === "fast-unavailable" ? {} : {
				fastModeEnabled: scenario === "fast-on",
				fastModeActive: scenario === "fast-on",
			}),
			tokensPerSecond: null,
			contextUsage: scenario === "model-window-only"
				? {}
				: scenario === "context-partial"
					? { tokens: 4096, contextWindow: 8192 }
					: { tokens: 4096, contextWindow: 8192, percent: 50 },
			messageCount: 0,
			queuedMessageCount: 0,
			todoPhases: [],
		});
		return;
	}
	if (type === "get_available_models") {
		if (scenario === "no-models") {
			response(id, type, { models: [] });
			return;
		}
		response(id, type, { models: availableModels.map(model => ({ ...model })) });
		return;
	}
	if (type === "get_subagents") {
		const subagents =
			scenario === "agent-hub" && existsSync(agentHubChildSessionFile())
				? [agentHubSubagentSnapshot()]
				: [];
		response(id, type, { subagents });
		return;
	}
	if (type === "get_subagent_messages") {
		const subagentId = typeof command.subagentId === "string" ? command.subagentId : "";
		if (scenario !== "agent-hub" || subagentId !== "live-agent") {
			failure(id, type, `Unknown fixture subagent: ${subagentId}`, "fixture_subagent_unknown");
			return;
		}
		response(id, type, readAgentHubTranscript(
			agentHubChildSessionFile(),
			typeof command.fromByte === "number" ? command.fromByte : 0,
		));
		return;
	}
	if (type === "set_subagent_subscription") {
		if (scenario === "no-subagent-subscription") {
			failure(id, type, "fixture rejects subagent subscriptions", "fixture_subagent_unsupported");
			return;
		}
		subagentSubscription = typeof command.level === "string" ? command.level : "off";
		response(id, type, { level: subagentSubscription });
		return;
	}
	if (type === "set_ask_dialog") {
		askDialogEnabled = command.enabled === true;
		response(id, type, { enabled: askDialogEnabled });
		return;
	}
	if (type === "set_host_tools") {
		hostTools.clear();
		const tools = Array.isArray(command.tools) ? command.tools : [];
		for (const value of tools) {
			if (!value || typeof value !== "object" || Array.isArray(value)) continue;
			const tool = value as Frame;
			if (typeof tool.name !== "string") continue;
			hostTools.set(tool.name, { name: tool.name, parameters: tool.parameters });
		}
		if (
			(scenario === "goal-create-tools-gated" || scenario === "goal-resume-tools-gated") &&
			!goalToolsGateUsed &&
			hostTools.size > 0
		) {
			goalToolsGateUsed = true;
			const logPath = flag("--fixture-log");
			if (!logPath) throw new Error("goal tool fixture needs a log path");
			void holdFixtureGate(`${logPath}.tools`).then(() => response(id, type, { toolNames: [...hostTools.keys()] }));
			return;
		}
		response(id, type, { toolNames: [...hostTools.keys()] });
		return;
	}
	if (type === "host_tool_result") {
		if (
			scenario === "host-tool-retry-both"
			|| scenario === "host-tool-retry-first-only"
			|| scenario === "host-tool-retry-second-only"
			|| scenario === "host-tool-retry-reverse-order"
			|| scenario === "host-tool-retry-unmatched"
			|| scenario === "host-tool-retry-identical-null-id"
		) {
			handleHostToolRetryResult(id, command);
			return;
		}
		if (!pendingHostToolRequestId || id !== pendingHostToolRequestId) {
			appendLog({ kind: "unexpected_host_tool_result", id });
			return;
		}
		completeHostToolTurn(command);
		return;
	}
	if (type === "extension_ui_response") {
		if (scenario.startsWith("ratchet-")) handleRatchetUiResponse(command);
		else if (scenario.startsWith("native-ask")) handleNativeAskUiResponse(command);
		return;
	}
	if (type === "btw") {
		handleBtwCommand(id, command);
		return;
	}
	if (type === "btw_cancel") {
		void handleBtwCancel(id, command);
		return;
	}
	if (type === "prompt") {
		void handlePrompt(id, typeof command.message === "string" ? command.message : "");
		return;
	}
	if (type === "steer") {
		appendLog({ kind: "steer", id, message: command.message });
		if (!streaming) {
			failure(id, type, "fixture is not streaming a turn", "fixture_not_streaming");
			return;
		}
		response(id, type);
		clearTimeout(promptTimer);
		promptTimer = undefined;
		const steered = typeof command.message === "string" ? command.message : "";
		const persistedSteerText = `${steered}\n\nMEMBER_CONTEXT_SUFFIX_V1`;
		// Mirrors OMP: the queue drains at the next injection boundary, the message enters the
		// transcript, and only then does the model turn run.
		const steerMessage = {
			role: "user",
			content: [{ type: "text", text: persistedSteerText }],
			steering: true,
			attribution: "user",
			timestamp: Date.now(),
		};
		emit({ type: "turn_start", turnIndex: 1, timestamp: Date.now() });
		emit({ type: "message_start", message: steerMessage });
		emit({ type: "message_end", message: steerMessage });
		emitAssistantMessage(`fixture steered turn: ${steered}`, 2, true);
		emit({ type: "agent_end", messages: [], willContinue: false });
		if (scenario === "steer-session-settled") {
			emit({ type: "session_settled" });
			appendLog({ kind: "session_settled", id });
		}
		streaming = false;
		return;
	}
	if (type === "abort") {
		if (promptTimer) clearTimeout(promptTimer);
		promptTimer = undefined;
		response(id, type);
		if (scenario === "interrupt" && streaming) {
			streaming = false;
			emit({ type: "agent_end", messages: [], willContinue: false });
		}
		if (scenario === "cancel") {
			// Exit the RPC parent immediately.  The descendant intentionally
			// remains alive, so the host must stop the whole owned process group
			// instead of treating parent exit as successful termination.
			setTimeout(() => process.exit(0), 5);
		}
		return;
	}
	if (type === "abort_and_prompt") {
		if (promptTimer) clearTimeout(promptTimer);
		response(id, type);
		return;
	}
	if (type === "get_last_assistant_text") {
		response(id, type, { text: "fixture completed" });
		return;
	}
	failure(id, type || "unknown", `fixture does not implement command ${type || "<missing>"}`, "fixture_unknown_command");
}

let input = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string | Buffer) => {
	input += String(chunk);
	for (;;) {
		const newline = input.indexOf("\n");
		if (newline < 0) break;
		const line = input.slice(0, newline);
		input = input.slice(newline + 1);
		if (!line.trim()) continue;
		try {
			const value: unknown = JSON.parse(line);
			if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("command must be an object");
			handleCommand(value as Frame);
		} catch (error) {
			failure(undefined, "parse", error instanceof Error ? error.message : String(error), "fixture_parse");
		}
	}
});
process.stdin.on("end", () => {
	if (stdinClosed) return;
	stdinClosed = true;
	appendLog({ kind: "stdin_closed", descendantPid });
	clearTimeout(promptTimer);
	// Do not attempt to clean up the descendant here: a real worker must own
	// and terminate descendants via its process-group stop path.
	setTimeout(() => process.exit(0), 5);
});
process.stdin.resume();


