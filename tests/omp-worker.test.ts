import { mkdtemp, readFile, realpath, rename, rm, writeFile } from "node:fs/promises";
import { existsSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, test } from "bun:test";
import { createWorkerFactory } from "../src/omp/index.ts";
import { RESUME_CONTINUATION_PROMPT, TaskStartupError, WorkerGoalError } from "../src/contracts.ts";
import type {
	HostTool,
	OmpWorker,
	PromptContext,
	WorkerEvent,
	WorkerGoalResult,
	WorkerGoalRun,
	WorkerOptions,
	WorkerProcess,
} from "../src/contracts.ts";
import { groupAlive, queryProcess } from "../src/omp/process.ts";
import type { RpcChild } from "../src/omp/process.ts";
import { isRecord } from "../src/omp/rpc.ts";
import { formatAgentGuidance } from "../src/session/agent-context.ts";
import { FakeWorkerFactory } from "./fixtures/core-fakes";

const fixturePath = resolve(import.meta.dir, "fixtures/omp-rpc-worker.ts");
const watchdogParentFixturePath = resolve(import.meta.dir, "fixtures/omp-watchdog-parent.ts");
const goalRpcConfigPath = resolve(import.meta.dir, "../src/omp/goal-rpc.yml");
const ratchetRpcConfigPath = resolve(import.meta.dir, "../src/omp/ratchet-rpc.yml");

type LogEntry = Record<string, unknown>;

type Harness = {
	tempDir: string;
	logPath: string;
	markerPath: string;
	/** Environment the fixture child actually received; written only with `envReport`. */
	envPath: string;
	worker: OmpWorker;
	spawned: WorkerProcess | undefined;
	cleanup: () => Promise<void>;
};

const harnesses = new Set<Harness>();

afterEach(async () => {
	for (const harness of [...harnesses]) {
		await harness.cleanup();
	}
});

async function readLog(path: string): Promise<LogEntry[]> {
	try {
		const contents = await readFile(path, "utf8");
		return contents
			.split("\n")
			.filter(line => line.length > 0)
			.map(line => JSON.parse(line) as LogEntry);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
		throw error;
	}
}

async function waitUntil(predicate: () => boolean | Promise<boolean>, timeoutMs = 1500): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await predicate()) return;
		await Bun.sleep(10);
	}
	throw new Error(`condition was not met within ${timeoutMs}ms`);
}

function processIsAlive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ESRCH") return false;
		if ((error as NodeJS.ErrnoException).code === "EPERM") return true;
		throw error;
	}
}

async function waitForProcessExit(pid: number, timeoutMs = 1500): Promise<void> {
	await waitUntil(() => !processIsAlive(pid), timeoutMs);
}

async function withHarness<T>(
	scenario: string,
	run: (harness: Harness) => Promise<T>,
	options: {
		descendantDelayMs?: number;
		sessionFile?: string;
		contextScope?: WorkerOptions["contextScope"];
		envReport?: boolean;
		cliEnv?: () => Record<string, string> | undefined;
		model?: string;
		goalContinuation?: boolean;
		ratchetEnabled?: boolean;
		btwScenario?: string;
		userConfig?: string;
		/** Leaves the native tool-call identity off the frame, like a legacy host_tool_call. */
		hostToolNoCallId?: boolean;
	} = {},
): Promise<T> {
	const tempDir = await realpath(await mkdtemp(join(tmpdir(), "omp-rpc-worker-")));
	const logPath = join(tempDir, "fixture.log");
	const markerPath = join(tempDir, "descendant.alive");
	const envPath = join(tempDir, "child-env.json");
	const conflictingCwd = join(tempDir, "wrong-cwd");
	const conflictingSessionDir = join(tempDir, "wrong-session-dir");
	const userConfigPath = join(tempDir, "user-config.yml");
	if (options.userConfig !== undefined) await writeFile(userConfigPath, options.userConfig, "utf8");
	const extraArgs = [
		fixturePath,
		...(options.userConfig === undefined ? [] : ["--config", userConfigPath]),
		"--mode",
		"interactive",
		"--approval-mode",
		"always-ask",
		"--cwd",
		conflictingCwd,
		"--session-dir",
		conflictingSessionDir,
		"--fixture-scenario",
		scenario,
		...(options.btwScenario === undefined ? [] : ["--fixture-btw-scenario", options.btwScenario]),
		"--fixture-log",
		logPath,
		"--fixture-marker",
		markerPath,
		"--fixture-descendant-delay",
		String(options.descendantDelayMs ?? 0),
		...(options.envReport === true ? ["--env-out", envPath] : []),
		...(options.hostToolNoCallId === true ? ["--host-tool-no-call-id"] : []),
	];
	const requestedSessionFile =
		options.sessionFile && !options.sessionFile.startsWith("/") ? join(tempDir, options.sessionFile) : options.sessionFile;
	const factory = createWorkerFactory({
		ompCommand: process.execPath,
		extraArgs,
		startupTimeoutMs: 2_000,
		cancelTimeoutMs: 800,
		...(options.cliEnv === undefined ? {} : { cliEnv: options.cliEnv }),
	});
	let spawned: WorkerProcess | undefined;
	const workerOptions: WorkerOptions = {
		cwd: tempDir,
		sessionDir: tempDir,
		...(requestedSessionFile === undefined ? {} : { sessionFile: requestedSessionFile }),
		...(options.contextScope === undefined ? {} : { contextScope: options.contextScope }),
		...(options.model === undefined ? {} : { model: options.model }),
		...(options.goalContinuation === true ? { goalContinuation: true } : {}),
		...(options.ratchetEnabled === true ? { ratchetEnabled: true } : {}),
		onSpawn: processInfo => {
			spawned = processInfo;
		},
	};
	const worker = await factory.create(workerOptions);
	const harness: Harness = {
		tempDir,
		logPath,
		markerPath,
		envPath,
		worker,
		get spawned() {
			return spawned;
		},
		cleanup: async () => {
			try {
				await worker.stop();
			} catch {
				// Individual tests assert the stop result they care about.  Cleanup
				// must still remove the fixture after a crash-path assertion.
			}
			if (spawned) {
				await waitUntil(() => !processIsAlive(spawned!.pid), 1_500).catch(() => {});
			}
			try {
				await rm(tempDir, { recursive: true, force: true });
			} catch {
				// Best effort only; process assertions happen before cleanup.
			}
		},
	};
	harnesses.add(harness);
	try {
		return await run(harness);
	} finally {
		await harness.cleanup();
		harnesses.delete(harness);
	}
}

function commandTypes(entries: LogEntry[]): string[] {
	return entries
		.filter(entry => entry.kind === "command")
		.map(entry => {
			const command = entry.command;
			return command && typeof command === "object" && "type" in command && typeof command.type === "string"
				? command.type
				: "<invalid>";
		});
}
function rpcCommands(entries: LogEntry[], type: string): LogEntry[] {
	return entries.flatMap(entry => {
		const command = entry.command;
		return entry.kind === "command" && command && typeof command === "object" && !Array.isArray(command)
			&& (command as LogEntry).type === type
			? [command as LogEntry]
			: [];
	});
}



function rpcOutputFrames(entries: LogEntry[]): LogEntry[] {
	return entries.flatMap(entry => {
		const frame = entry.frame;
		return entry.kind === "out" && frame && typeof frame === "object" && !Array.isArray(frame)
			? [frame as LogEntry]
			: [];
	});
}
function matchesBtwRecord(frame: LogEntry, predicate: (record: LogEntry) => boolean): boolean {
	const record = frame.record;
	return frame.type === "btw_record" && isRecord(record) && predicate(record);
}

async function waitForBtwResponse(logPath: string): Promise<void> {
	await waitUntil(async () =>
		rpcOutputFrames(await readLog(logPath)).some(
			frame => frame.type === "response" && frame.command === "btw" && frame.success === true,
		),
	);
}


function goalOps(entries: LogEntry[]): unknown[] {
	return rpcCommands(entries, "goal").map(command => command.op);
}

async function expectGoalError(promise: Promise<unknown>, code: string): Promise<void> {
	const error = await promise.then(
		() => null,
		value => value,
	);
	expect(error).toBeInstanceOf(WorkerGoalError);
	expect(error).toMatchObject({ code });
}

function startupEntry(entries: LogEntry[]): LogEntry {
	const startup = entries.find(entry => entry.kind === "startup");
	if (!startup) throw new Error("fixture startup record was not written");
	return startup;
}

function argumentValue(argv: unknown, name: string): string | undefined {
	if (!Array.isArray(argv)) return undefined;
	for (let index = argv.length - 1; index >= 0; index--) {
		const value = argv[index];
		if (value === name && typeof argv[index + 1] === "string") return argv[index + 1] as string;
		if (typeof value === "string" && value.startsWith(`${name}=`)) return value.slice(name.length + 1);
	}
	return undefined;
}

function resultTextFromCommand(command: unknown): string {
	if (!command || typeof command !== "object" || Array.isArray(command)) return String(command ?? "");
	const result = (command as LogEntry).result;
	if (!result || typeof result !== "object" || Array.isArray(result)) return String(result ?? "");
	const content = (result as LogEntry).content;
	if (!Array.isArray(content)) return String(result);
	const text = content.find(
		value => value && typeof value === "object" && !Array.isArray(value) && (value as LogEntry).type === "text",
	);
	return text && typeof text === "object" && !Array.isArray(text) && typeof (text as LogEntry).text === "string"
		? (text as LogEntry).text as string
		: String(result);
}

function hasLoneSurrogate(text: string): boolean {
	for (let index = 0; index < text.length; index++) {
		const code = text.charCodeAt(index);
		if (code >= 0xd800 && code <= 0xdbff) {
			const next = text.charCodeAt(index + 1);
			if (!(next >= 0xdc00 && next <= 0xdfff)) return true;
			index++;
		} else if (code >= 0xdc00 && code <= 0xdfff) return true;
	}
	return false;
}

/**
 * Read-only views of the worker's `research_update` ExecutionEvent branch. The production
 * types are still being built (RED phase), so the tests pin the observable wire shape with
 * local views instead of importing a module that does not exist yet; the tag comparison
 * widens through a plain string constant, the boundary cast is named and local.
 */
type ResearchRunView = {
	runNumber: number | null;
	segment: number;
	metric: number;
	status: "keep" | "discard" | "crash" | "checks_failed";
	description: string;
	flagged: boolean;
};

type ResearchSnapshotView = {
	sessionId: number | null;
	name: string;
	goal: string;
	segment: number;
	metricName: string;
	metricUnit: string;
	direction: "lower" | "higher";
	baseline: number | null;
	best: number | null;
	completedRuns: number;
	maxExperiments: number | null;
	phase: "ready" | "running" | "awaiting_log" | "limit_reached";
	activeRun: number | null;
	latestMetric: number | null;
	recent: readonly ResearchRunView[];
	totalRuns: number;
};

type ResearchEventView = { type: string; atMs: number; research: ResearchSnapshotView; report?: string };

/**
 * RED-phase widening: the production WorkerEvent union does not name the research branch
 * yet, so the tag is a plain string and the comparison never fabricates a shape.
 */
const RESEARCH_UPDATE_TAG: string = "research_update";

function researchUpdates(events: readonly WorkerEvent[]): ResearchEventView[] {
	const updates: ResearchEventView[] = [];
	for (const event of events) {
		if (event.type !== RESEARCH_UPDATE_TAG) continue;
		// Same object, literal widening only; the test bodies assert every field of this
		// locally pinned wire view against hand-derived expectations.
		const viewed = event as unknown as ResearchEventView;
		updates.push(viewed);
	}
	return updates;
}

/**
 * The effective phase transitions, collapsing consecutive repeats: how often an identical
 * phase is re-notified is an implementation detail; the order of the real transitions is not.
 */
function researchPhases(events: readonly ResearchEventView[]): ResearchSnapshotView["phase"][] {
	const phases: ResearchSnapshotView["phase"][] = [];
	for (const event of events) {
		if (phases[phases.length - 1] !== event.research.phase) phases.push(event.research.phase);
	}
	return phases;
}
function compactionNotices(events: readonly WorkerEvent[]) {
	return events.filter((event): event is Extract<WorkerEvent, { type: "notice" }> & { compactionStatus: string } =>
		event.type === "notice" && "compactionStatus" in event && typeof event.compactionStatus === "string",
	);
}

/** Rows of the lower-is-better loop exactly as they must surface in `recent`. */
const legacyProbeView: ResearchRunView = {
	runNumber: null,
	segment: 1,
	metric: 1,
	status: "discard",
	description: "migrated regression probe",
	flagged: false,
};
const run8View: ResearchRunView = { runNumber: 8, segment: 1, metric: 10, status: "keep", description: "fresh baseline", flagged: false };
const run9View: ResearchRunView = { runNumber: 9, segment: 1, metric: 8, status: "keep", description: "cache-friendly layout", flagged: false };
const run10View: ResearchRunView = {
	runNumber: 10,
	segment: 1,
	metric: 0,
	status: "keep",
	description: "suspicious perfect score",
	flagged: true,
};

const run2BrokenView: ResearchRunView = { runNumber: 2, segment: 0, metric: 6, status: "keep", description: "first honest keep", flagged: false };

const run1HigherView: ResearchRunView = { runNumber: 1, segment: 0, metric: 0, status: "keep", description: "zero baseline", flagged: false };
const run2HigherView: ResearchRunView = { runNumber: 2, segment: 0, metric: 15, status: "discard", description: "discarded spike", flagged: false };
const run3HigherView: ResearchRunView = { runNumber: 3, segment: 0, metric: 7, status: "keep", description: "widened batch", flagged: false };

describe("OMP RPC worker", () => {
	test("starts a real child with enforced RPC/yolo/cwd flags and reads state after ready", async () => {
		await withHarness("normal", async harness => {
			expect(harness.spawned?.pid).toBeGreaterThan(0);
			expect(harness.spawned?.pgid).toBeGreaterThan(0);
			expect(harness.spawned?.cwd).toBe(harness.tempDir);
			expect(harness.spawned?.identity).toBeTruthy();
			expect(harness.worker.sessionId).toBe("fixture-session-normal");
			expect(harness.worker.sessionFile).toBe(join(harness.tempDir, "fixture-normal.jsonl"));

			await waitUntil(async () => (await readLog(harness.logPath)).some(entry => entry.kind === "command"));
			const entries = await readLog(harness.logPath);
			const startup = startupEntry(entries);
			expect(startup.cwd).toBe(harness.tempDir);
			expect(startup.cwdArg).toBe(harness.tempDir);
			expect(argumentValue(startup.argv, "--mode")).toBe("rpc");
			expect(argumentValue(startup.argv, "--approval-mode")).toBe("yolo");
			expect(argumentValue(startup.argv, "--cwd")).toBe(harness.tempDir);
			expect(argumentValue(startup.argv, "--session-dir")).toBe(harness.tempDir);
			expect(argumentValue(startup.argv, "--config")).toBeUndefined();
			expect(argumentValue(startup.argv, "--append-system-prompt")).toBeUndefined();
		});
	});
	test("forwards direct-message context scope to the real OMP child environment", async () => {
		const contextScope: NonNullable<WorkerOptions["contextScope"]> = {
			sidecarRoot: "/tmp/omp-context-sidecars/direct-message",
			botUid: "bot-context-direct-message",
			target: { channelType: 1, channelId: "owner-direct-message" },
			cliReady: true,
		};
		await withHarness("normal", async harness => {
			const childEnv = JSON.parse(await readFile(harness.envPath, "utf8")) as Record<string, string>;
			expect(childEnv["OMP_CHANNEL_OCTO_CONTEXT_ROOT"]).toBe(contextScope.sidecarRoot);
			expect(childEnv["OMP_CHANNEL_OCTO_CONTEXT_BOT_UID"]).toBe(contextScope.botUid);
			expect(childEnv["OMP_CHANNEL_OCTO_CONTEXT_CHANNEL_TYPE"]).toBe("1");
			expect(childEnv["OMP_CHANNEL_OCTO_CONTEXT_CHANNEL_ID"]).toBe("owner-direct-message");
		}, { envReport: true, contextScope });
	});
	test("layers an RPC-only continuation overlay after the user profile without setting goal.enabled", async () => {
		await withHarness(
			"normal",
			async harness => {
				const startup = startupEntry(await readLog(harness.logPath));
				const argv = startup.argv;
				if (!Array.isArray(argv)) throw new Error("fixture startup argv was missing");
				const configs = argv.flatMap((value, index) =>
					value === "--config" && typeof argv[index + 1] === "string" ? [argv[index + 1]] : [],
				);
				expect(configs).toEqual([join(harness.tempDir, "user-config.yml"), goalRpcConfigPath]);
				const overlay = readFileSync(goalRpcConfigPath, "utf8");
				expect(overlay.trimEnd()).toBe("goal:\n  continuationModes:\n    - rpc");
				expect(overlay).not.toContain("enabled");
			},
			{ goalContinuation: true, userConfig: "goal:\n  enabled: false\n" },
		);
	});
	test("carries the CLI credential names into the child and strips every other OCTO_ variable", async () => {
		const hostToken = Bun.env["OCTO_BOT_TOKEN"];
		Bun.env["OCTO_BOT_TOKEN"] = "host-secret-token";
		try {
			await withHarness(
				"normal",
				async harness => {
					const childEnv = JSON.parse(await readFile(harness.envPath, "utf8")) as Record<string, string>;
					expect(childEnv["OCTO_CONFIG_DIR"]).toBe("/tmp/oco-cred/bot-1");
					expect(childEnv["OCTO_API_BASE_URL"]).toBe("https://im.example.test");
					expect(childEnv["OCTO_BOT_ID"]).toBe("bot-1");
					// Both the host's token and anything a caller smuggles past the API stay out.
					expect(childEnv["OCTO_BOT_TOKEN"]).toBeUndefined();
					for (const name of Object.keys(childEnv)) {
						if (!name.startsWith("OCTO_")) continue;
						expect(["OCTO_CONFIG_DIR", "OCTO_API_BASE_URL", "OCTO_BOT_ID"]).toContain(name);
					}
				},
				{
					envReport: true,
					cliEnv: () => ({
						OCTO_CONFIG_DIR: "/tmp/oco-cred/bot-1",
						OCTO_API_BASE_URL: "https://im.example.test",
						OCTO_BOT_ID: "bot-1",
						OCTO_BOT_TOKEN: "smuggled-token",
					}),
				},
			);
		} finally {
			if (hostToken === undefined) delete Bun.env["OCTO_BOT_TOKEN"];
			else Bun.env["OCTO_BOT_TOKEN"] = hostToken;
		}
	});

	test("materializes a valid fresh session before returning the worker", async () => {
		await withHarness("normal", async harness => {
			expect(existsSync(harness.worker.sessionFile)).toBe(true);
			const firstLine = (await readFile(harness.worker.sessionFile, "utf8")).trim().split("\n")[0];
			if (firstLine === undefined) throw new Error("fixture session file is empty");
			const header = JSON.parse(firstLine) as LogEntry;
			expect(header).toMatchObject({
				type: "session",
				version: 3,
				id: "fixture-session-normal",
				cwd: harness.tempDir,
			});
		});
	});

	test("passes an explicit session file for recovery instead of selecting a recent session", async () => {
		await withHarness("normal", async harness => {
			expect(harness.worker.sessionFile).toBe(join(harness.tempDir, "resume.jsonl"));
			expect(existsSync(harness.worker.sessionFile)).toBe(true);
			const entries = await readLog(harness.logPath);
			const startup = startupEntry(entries);
			expect(argumentValue(startup.argv, "--resume")).toBe(join(harness.tempDir, "resume.jsonl"));
			expect(commandTypes(entries)).not.toContain("new_session");
		}, { sessionFile: "resume.jsonl" });
	});

	test("starts with the chat's model and reads the model catalog for /switch", async () => {
		await withHarness(
			"normal",
			async harness => {
				const catalog = await harness.worker.models();
				expect(catalog.current).toBe("deepminer/tencent/glm-5.3");
				expect(catalog.level).toBe("xhigh");
				// Malformed entries are skipped; an empty name is not reported as one.
				expect(catalog.available).toEqual([
					{ provider: "fixture", id: "default", name: "Fixture Default" },
					{ provider: "fixture", id: "fast" },
					{ provider: "fixture", id: "nested/model", name: "Nested" },
					{ provider: "other", id: "fast", name: "Other Fast" },
				]);
				const entries = await readLog(harness.logPath);
				expect(argumentValue(startupEntry(entries).argv, "--model")).toBe("deepminer/tencent/glm-5.3");
				expect(commandTypes(entries)).toContain("get_available_models");
			},
			{ model: "deepminer/tencent/glm-5.3" },
		);
	});
	test("reads the native context estimate while a prompt is active without dispatching another prompt", async () => {
		await withHarness("interrupt-hang", async harness => {
			let promptSettled = false;
			const heldPrompt = harness.worker.prompt("hold context for status", () => {}).then(
				() => {
					promptSettled = true;
				},
				() => {
					promptSettled = true;
				},
			);
			await waitUntil(async () => (await readLog(harness.logPath)).some(entry => entry.kind === "prompt"));

			const context = await Promise.race([
				harness.worker.contextUsage(),
				Bun.sleep(1_000).then(() => {
					throw new Error("live get_state did not return while the prompt was held");
				}),
			]);

			expect(context).toEqual({
				sessionId: harness.worker.sessionId,
				sessionFile: harness.worker.sessionFile,
				tokens: 4_096,
				contextWindow: 8_192,
				percent: 50,
				model: "fixture/default:xhigh",
				fastMode: { enabled: false, active: false },
			});
			expect(promptSettled).toBe(false);
			const entries = await readLog(harness.logPath);
			expect(commandTypes(entries).filter(type => type === "get_state")).toHaveLength(2);
			expect(entries.filter(entry => entry.kind === "prompt")).toHaveLength(1);

			await harness.worker.stop();
			await heldPrompt;
		});
	});

	test("preserves available native context fields when OMP omits part of the estimate", async () => {
		await withHarness("context-partial", async harness => {
			const context = await harness.worker.contextUsage();

			expect(context).toEqual({
				sessionId: harness.worker.sessionId,
				sessionFile: harness.worker.sessionFile,
				tokens: 4_096,
				contextWindow: 8_192,
				percent: null,
				model: "fixture/default:xhigh",
				fastMode: { enabled: false, active: false },
			});
		});
	});

	test("keeps model contextWindow when OMP omits every contextUsage metric", async () => {
		await withHarness("model-window-only", async harness => {
			expect(await harness.worker.contextUsage()).toEqual({
				sessionId: harness.worker.sessionId,
				sessionFile: harness.worker.sessionFile,
				tokens: null,
				contextWindow: 8_192,
				percent: null,
				model: "fixture/default:xhigh",
				fastMode: { enabled: false, active: false },
			});
		});
	});
	test("reports fast state only when the live OMP state supplies both fields", async () => {
		await withHarness("fast-on", async harness => {
			expect((await harness.worker.contextUsage()).fastMode).toEqual({ enabled: true, active: true });
		});
		await withHarness("fast-unavailable", async harness => {
			expect((await harness.worker.contextUsage()).fastMode).toBeUndefined();
		});
	});


	test("keeps --model together with --resume so a resumed turn keeps the chat's model", async () => {
		await withHarness(
			"normal",
			async harness => {
				const catalog = await harness.worker.models();
				expect(catalog.current).toBe("fixture/fast");
				const startup = startupEntry(await readLog(harness.logPath));
				expect(argumentValue(startup.argv, "--resume")).toBe(join(harness.tempDir, "resumed.jsonl"));
				expect(argumentValue(startup.argv, "--model")).toBe("fixture/fast");
			},
			{ sessionFile: "resumed.jsonl", model: "fixture/fast" },
		);
	});

	test("reports an empty catalog when the deployment offers no models", async () => {
		await withHarness("no-models", async harness => {
			const catalog = await harness.worker.models();
			expect(catalog.current).toBe("fixture/default");
			expect(catalog.available).toEqual([]);
		});
	});

	test("switchModel hands the selector to OMP's own /switch and reports the resolved model", async () => {
		await withHarness("normal", async harness => {
			// A model selector keeps the session's level when it names none.
			await expect(harness.worker.switchModel("nested/model")).resolves.toEqual({
				ok: true,
				model: "fixture/nested/model",
				level: "xhigh",
			});
			// A role alias resolves through OMP's own role mapping, level included.
			await expect(harness.worker.switchModel("@fast")).resolves.toEqual({
				ok: true,
				model: "other/fast",
				level: "max",
			});
			const catalog = await harness.worker.models();
			expect(catalog.current).toBe("other/fast");
			expect(catalog.level).toBe("max");
			// A selector OMP cannot resolve leaves the session as it was.
			await expect(harness.worker.switchModel("nope")).resolves.toEqual({ ok: false });
			expect((await harness.worker.models()).current).toBe("other/fast");
			const prompts = (await readLog(harness.logPath)).filter(entry => entry.kind === "prompt");
			expect(prompts.map(entry => entry.message)).toEqual(["/switch nested/model", "/switch @fast", "/switch nope"]);
		});
	});

	test("switchModel works while a turn is streaming and leaves that turn running", async () => {
		await withHarness("steer", async harness => {
			const events: WorkerEvent[] = [];
			const prompt = harness.worker.prompt("start work", event => events.push(event));
			await waitUntil(() => events.some(event => event.type === "text" && event.text === "fixture first turn"));

			await expect(harness.worker.switchModel("@fast")).resolves.toEqual({
				ok: true,
				model: "other/fast",
				level: "max",
			});
			expect((await harness.worker.models()).current).toBe("other/fast");

			// The run itself is untouched: it still takes the steering frame and ends normally.
			await harness.worker.steer("also check the logs");
			await prompt;
			const finals = events
				.filter((event): event is Extract<WorkerEvent, { type: "text" }> => event.type === "text" && event.final)
				.map(event => event.text);
			expect(finals).toEqual(["fixture first turn", "fixture steered turn: also check the logs"]);
			expect(events.filter(event => event.type === "notice")).toEqual([]);
		});
	});

	test("steer injects a message into the streaming turn until that run ends", async () => {
		await withHarness("steer", async harness => {
			const events: WorkerEvent[] = [];
			const prompt = harness.worker.prompt("start work", event => events.push(event));
			await waitUntil(() => events.some(event => event.type === "text" && event.text === "fixture first turn"));

			await harness.worker.steer("also check the logs");

			await prompt;
			const finals = events
				.filter((event): event is Extract<WorkerEvent, { type: "text" }> => event.type === "text" && event.final)
				.map(event => event.text);
			expect(finals).toEqual(["fixture first turn", "fixture steered turn: also check the logs"]);
			const consumed = events.filter(
				(event): event is Extract<WorkerEvent, { type: "steer_consumed" }> => event.type === "steer_consumed",
			);
			expect(consumed).toHaveLength(1);
			expect(consumed[0]?.text).toBe("also check the logs\n\nMEMBER_CONTEXT_SUFFIX_V1");
			expect(consumed[0]?.originalText).toBe("also check the logs");
			const steered = (await readLog(harness.logPath)).filter(entry => entry.kind === "steer");
			expect(steered).toHaveLength(1);
			expect(steered[0]?.message).toBe("also check the logs");
		});
	});

	test("steer fails without an accepted streaming turn instead of parking the message", async () => {
		await withHarness("normal", async harness => {
			await expect(harness.worker.steer("too early")).rejects.toThrow();

			await harness.worker.prompt("run", () => {});
			await expect(harness.worker.steer("too late")).rejects.toThrow();

			const entries = await readLog(harness.logPath);
			expect(entries.some(entry => entry.kind === "steer")).toBe(false);
		});
	});

	test("abortTurn aborts the streaming turn while the worker keeps running", async () => {
		await withHarness("interrupt", async harness => {
			const events: WorkerEvent[] = [];
			const prompt = harness.worker.prompt("long work", event => events.push(event));
			await waitUntil(() => events.some(event => event.type === "text"));

			await harness.worker.abortTurn();

			await prompt;
			expect(commandTypes(await readLog(harness.logPath))).toContain("abort");
			expect(harness.spawned).toBeDefined();
			expect(processIsAlive(harness.spawned!.pid)).toBe(true);
		});
	});

	test("an acknowledged interrupt leaves the hanging turn in flight until the worker dies", async () => {
		await withHarness("interrupt-hang", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			const prompt = harness.worker.prompt("run forever", event => events.push(event)).then(
				() => {
					settled = true;
				},
				() => {
					settled = true;
				},
			);
			await waitUntil(async () => (await readLog(harness.logPath)).some(entry => entry.kind === "prompt"));
			// The live turn boundary arrives before any interrupt: only then can the service have
			// durably recorded the task as accepted by OMP.
			await waitUntil(() => events.some(event => event.type === "prompt_accepted"), 1_000);

			await harness.worker.abortTurn();
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => entry.kind === "command" && (entry.command as LogEntry)?.type === "abort"),
			);
			// The abort is acknowledged, but OMP keeps the turn open: nothing terminal arrives and
			// the prompt must not settle while the worker is alive.
			expect(settled).toBe(false);
			expect(events.some(event => event.type === "text" && event.final)).toBe(false);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);
			expect(processIsAlive(harness.spawned!.pid)).toBe(true);
			// Exactly one dispatch: the hang is not a retry loop, and a restart regression can
			// assert the original input is never replayed from here.
			expect((await readLog(harness.logPath)).filter(entry => entry.kind === "prompt").map(entry => entry.message)).toEqual([
				"run forever",
			]);

			// Only stopping the worker ends the hanging prompt.
			await harness.worker.stop();
			await prompt;
			expect(settled).toBe(true);
		});
	});


	test("does not treat the prompt acknowledgement as completion", async () => {
		await withHarness("normal", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			const prompt = harness.worker.prompt("run", event => events.push(event)).then(
				() => {
					settled = true;
				},
				(error: unknown) => {
					settled = true;
					throw error;
				},
			);
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => {
					if (entry.kind !== "out" || !entry.frame || typeof entry.frame !== "object") return false;
					const frame = entry.frame as Record<string, unknown>;
					return frame.type === "response" && frame.command === "prompt" && frame.success === true;
				}),
			);
			// The fixture records the immediate acknowledgement before scheduling
			// its terminal events; no wall-clock sleep is needed to expose the
			// distinction between acceptance and completion.
			expect(settled).toBe(false);
			await prompt;
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents).toHaveLength(2);
			expect(textEvents[0]).toMatchObject({ type: "text", text: "fixture completed", final: false });
			expect(textEvents[1]).toMatchObject({ type: "text", text: "fixture completed", final: true });
			expect(textEvents[0]?.messageId).toEqual(expect.any(String));
			expect(textEvents[0]?.messageId).toBe(textEvents[1]?.messageId);
		});
	});

	test("keeps a prompt open across terminal agent_end frames until session_settled", async () => {
		await withHarness("session-settled", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			let toolExecutions = 0;
			const tool: HostTool = {
				name: "fixture_echo",
				description: "Echo a fixture value",
				parameters: { type: "object", properties: {} },
				execute: async () => {
					toolExecutions += 1;
					return "goal host tool ran";
				},
			};
			const prompt = harness.worker.prompt("run the objective", event => events.push(event), { tools: [tool] }).then(
				() => {
					settled = true;
				},
				(error: unknown) => {
					settled = true;
					throw error;
				},
			);

			await waitUntil(() => existsSync(harness.markerPath));
			// Round-trip through the live RPC process after its first terminal agent_end. The
			// modern session is still running: its second turn must retain the installed tool.
			await harness.worker.models();
			expect(settled).toBe(false);
			await rm(harness.markerPath, { force: true });

			const finalGatePath = `${harness.logPath}.settled`;
			await waitUntil(() => existsSync(finalGatePath));
			// The second terminal agent_end is not the session boundary either.
			await harness.worker.models();
			expect(settled).toBe(false);
			expect(toolExecutions).toBe(1);
			await rm(finalGatePath, { force: true });

			await prompt;
			expect(
				events.some(event => event.type === "text" && event.text === "fixture first objective step"),
			).toBe(true);
			expect(
				events.some(event => event.type === "text" && event.text === "fixture tool returned: goal host tool ran"),
			).toBe(true);
		});
	});
	test("structured goal creation owns host tools until the native session settles", async () => {
		await withHarness(
			"goal-run",
			async harness => {
				const events: WorkerEvent[] = [];
				let toolCalls = 0;
				let settled = false;
				const tool: HostTool = {
					name: "fixture_echo",
					description: "Echo a fixture value",
					parameters: { type: "object", properties: {} },
					execute: async () => {
						toolCalls += 1;
						return "goal host tool ran";
					},
				};
				const request: WorkerGoalRun = { op: "create", objective: "finish the fixture objective", tokenBudget: 40 };
				const running: Promise<WorkerGoalResult> = harness.worker
					.runGoal(request, event => events.push(event), { tools: [tool] })
					.then(result => {
						settled = true;
						return result;
					});
				void running.catch(() => undefined);

				const settledGate = `${harness.logPath}.settled`;
				try {
					await waitUntil(() => existsSync(harness.markerPath));
					await harness.worker.models();
					expect(settled).toBe(false);
					expect(events.some(event => event.type === "goal_updated" && event.goal?.status === "active")).toBe(true);
					const acceptedIndex = events.findIndex(
						event => event.type === "goal_accepted" && event.goalId === "fixture-goal-1",
					);
					const generationAcceptedIndex = events.findIndex(event => event.type === "prompt_accepted");
					const firstTextIndex = events.findIndex(event => event.type === "text");
					expect(acceptedIndex).toBeGreaterThanOrEqual(0);
					expect(generationAcceptedIndex).toBeGreaterThan(acceptedIndex);
					expect(generationAcceptedIndex).toBeLessThan(firstTextIndex);
					expect(events.filter(event => event.type === "prompt_accepted")).toHaveLength(1);
					await rm(harness.markerPath, { force: true });

					await waitUntil(() => existsSync(settledGate));
					await harness.worker.models();
					expect(settled).toBe(false);
					expect(toolCalls).toBe(1);
					await rm(settledGate, { force: true });

					const result = await running;
					expect(result.goal).toMatchObject({
						id: "fixture-goal-1",
						objective: "finish the fixture objective",
						status: "complete",
						tokenBudget: 40,
					});
					expect(result.state?.enabled).toBe(false);
					const entries = await readLog(harness.logPath);
					const commands = entries.filter(entry => entry.kind === "command");
					const toolsIndex = commands.findIndex(
						entry => (entry.command as LogEntry | undefined)?.type === "set_host_tools",
					);
					const createIndex = commands.findIndex(entry => {
						const command = entry.command as LogEntry | undefined;
						return command?.type === "goal" && command.op === "create";
					});
					expect(toolsIndex).toBeGreaterThanOrEqual(0);
					expect(toolsIndex).toBeLessThan(createIndex);
					expect(goalOps(entries)).toContain("create");
					expect(rpcCommands(entries, "prompt")).toEqual([]);
					expect(
						events.some(event => event.type === "text" && event.text === "fixture tool returned: goal host tool ran"),
					).toBe(true);
				} finally {
					await rm(harness.markerPath, { force: true });
					if (!settled) {
						await waitUntil(() => existsSync(settledGate) || settled, 1_500).catch(() => {});
						await rm(settledGate, { force: true });
						await waitUntil(() => settled, 1_500).catch(() => {});
						if (!settled) await harness.worker.stop().catch(() => false);
					}
					await running.catch(() => undefined);
				}
			},
			{ goalContinuation: true },
		);
	});

	test("a goal control during preflight or host-tool installation prevents a later structured create/resume", async () => {
		const tool: HostTool = {
			name: "fixture_echo",
			description: "Echo a fixture value",
			parameters: { type: "object", properties: {} },
			execute: async () => "unused fixture tool",
		};
		const cases: Array<{
			scenario: string;
			request: WorkerGoalRun;
			gate: "preflight" | "tools";
			operation: "create" | "resume";
			expectedStatus: "paused" | null;
		}> = [
			{
				scenario: "goal-preflight-create",
				request: { op: "create", objective: "fixture objective" },
				gate: "preflight",
				operation: "create",
				expectedStatus: null,
			},
			{
				scenario: "goal-preflight-resume",
				request: { op: "resume" },
				gate: "preflight",
				operation: "resume",
				expectedStatus: "paused",
			},
			{
				scenario: "goal-create-tools-gated",
				request: { op: "create", objective: "fixture objective" },
				gate: "tools",
				operation: "create",
				expectedStatus: null,
			},
			{
				scenario: "goal-resume-tools-gated",
				request: { op: "resume" },
				gate: "tools",
				operation: "resume",
				expectedStatus: "paused",
			},
		];
		for (const scenario of cases) {
			await withHarness(
				scenario.scenario,
				async harness => {
					const context = scenario.gate === "tools" ? { tools: [tool] } : undefined;
					const running = harness.worker.runGoal(scenario.request, () => {}, context);
					const gatePath = `${harness.logPath}.${scenario.gate}`;
					await waitUntil(() => existsSync(gatePath));

					const control = await harness.worker.goal("pause");
					expect(control.goal?.status ?? null).toBe(scenario.expectedStatus);
					await rm(gatePath, { force: true });

					const result = await running;
					expect(result.goal?.status ?? null).toBe(scenario.expectedStatus);
					expect(goalOps(await readLog(harness.logPath))).not.toContain(scenario.operation);
				},
				{ goalContinuation: true },
			);
		}
	});

	test("settled goal creation without a generated turn returns and pauses instead of hanging", async () => {
		await withHarness(
			"goal-no-generation",
			async harness => {
				const result = await harness.worker.runGoal({ op: "create", objective: "fixture objective" }, () => {});
				expect(result.goal?.status).toBe("paused");
				const entries = await readLog(harness.logPath);
				expect(goalOps(entries)).toContain("pause");
				expect(rpcCommands(entries, "prompt")).toEqual([]);
				expect(
					entries.some(entry => entry.kind === "out" && (entry.frame as LogEntry | undefined)?.type === "agent_start"),
				).toBe(false);
			},
			{ goalContinuation: true },
		);
	});

	test("a no-progress native goal settles truthfully and pauses while retaining its fixed CLI guide", async () => {
		const contextScope: NonNullable<WorkerOptions["contextScope"]> = {
			sidecarRoot: join(tmpdir(), "omp-context-sidecars", "native-goal"),
			botUid: "bot-native-goal",
			target: { channelType: 1, channelId: "owner-native-goal" },
			cliReady: true,
		};
		await withHarness(
			"goal-no-progress",
			async harness => {
				const events: WorkerEvent[] = [];
				const result = await harness.worker.runGoal(
					{ op: "create", objective: "fixture objective" },
					event => events.push(event),
				);
				expect(result.goal?.status).toBe("paused");
				expect(result.goal?.status).not.toBe("complete");
				expect(events.some(event => event.type === "goal_accepted")).toBe(true);
				expect(events.some(event => event.type === "text" && event.text === "fixture native goal step")).toBe(true);
				const logs = await readLog(harness.logPath);
				expect(rpcCommands(logs, "prompt")).toEqual([]);
				expect(argumentValue(startupEntry(logs).argv, "--append-system-prompt")).toBe(
					formatAgentGuidance(contextScope.botUid, contextScope.target, contextScope.cliReady),
				);
			},
			{ goalContinuation: true, contextScope },
		);
	});

	test("goal get, pause, and drop remain available without enabling continuation", async () => {
		await withHarness("goal-control", async harness => {
			const current = await harness.worker.goal("get");
			expect(current.goal?.status).toBe("active");
			expect((await harness.worker.goal("pause")).goal?.status).toBe("paused");
			expect(await harness.worker.goal("drop")).toEqual({ goal: null, state: null });
			expect(argumentValue(startupEntry(await readLog(harness.logPath)).argv, "--config")).toBeUndefined();
		});
	});

	test("pause or drop can control an active goal run without waiting for it to settle", async () => {
		for (const scenario of ["goal-pause-during-run", "goal-drop-during-run"] as const) {
			await withHarness(
				scenario,
				async harness => {
					let settled = false;
					const running = harness.worker
						.runGoal({ op: "create", objective: "fixture objective" }, () => {})
						.then(result => {
							settled = true;
							return result;
						});
					await waitUntil(() => existsSync(harness.markerPath));
					const control = scenario === "goal-pause-during-run"
						? await harness.worker.goal("pause")
						: await harness.worker.goal("drop");
					expect(settled).toBe(false);
					if (scenario === "goal-pause-during-run") {
						expect(control.goal?.status).toBe("paused");
					} else {
						expect(control).toEqual({ goal: null, state: null });
					}
					await rm(harness.markerPath, { force: true });
					const result = await running;
					if (scenario === "goal-pause-during-run") {
						expect(result.goal?.status).toBe("paused");
					} else {
						expect(result).toEqual({ goal: null, state: null });
					}
					const entries = await readLog(harness.logPath);
					expect(
						entries.some(
							entry => entry.kind === "out" && (entry.frame as LogEntry | undefined)?.type === "host_tool_call",
						),
					).toBe(false);
				},
				{ goalContinuation: true },
			);
		}
	});

	test("native goal protocol errors are classified and malformed updates fail closed", async () => {
		const cases: Array<{ scenario: string; request: WorkerGoalRun; code: string }> = [
			{ scenario: "goal-disabled", request: { op: "create", objective: "fixture objective" }, code: "disabled" },
			{ scenario: "goal-unsupported", request: { op: "create", objective: "fixture objective" }, code: "unsupported" },
			{ scenario: "goal-invalid-response", request: { op: "create", objective: "fixture objective" }, code: "invalid-response" },
			{ scenario: "goal-create-empty-response", request: { op: "create", objective: "fixture objective" }, code: "invalid-response" },
			{ scenario: "goal-invalid-event", request: { op: "create", objective: "fixture objective" }, code: "invalid-response" },
			{ scenario: "goal-already-exists", request: { op: "create", objective: "fixture objective" }, code: "already-exists" },
			{ scenario: "goal-already-active", request: { op: "resume" }, code: "already-active" },
		];
		for (const { scenario, request, code } of cases) {
			await withHarness(
				scenario,
				async harness => {
					await expectGoalError(harness.worker.runGoal(request, () => {}), code);
					if (scenario === "goal-invalid-event" || scenario === "goal-create-empty-response") {
						expect(goalOps(await readLog(harness.logPath))).toContain("pause");
					}
					if (scenario === "goal-already-exists" || scenario === "goal-already-active") {
						expect(goalOps(await readLog(harness.logPath))).not.toContain(
							scenario === "goal-already-exists" ? "create" : "resume",
						);
					}
				},
				{ goalContinuation: true },
			);
		}
	});

	test("invalid goal requests are rejected before any native RPC is dispatched", async () => {
		await withHarness(
			"goal-control",
			async harness => {
				await expectGoalError(harness.worker.runGoal({ op: "create", objective: "  " }, () => {}), "invalid-request");
				await expectGoalError(
					harness.worker.runGoal({ op: "create", objective: "fixture objective", tokenBudget: 0 }, () => {}),
					"invalid-request",
				);
				expect(goalOps(await readLog(harness.logPath))).toEqual([]);
			},
			{ goalContinuation: true },
		);
	});
	test("structured goal execution requires an opted-in continuation worker", async () => {
		await withHarness("goal-control", async harness => {
			await expectGoalError(
				harness.worker.runGoal({ op: "create", objective: "fixture objective" }, () => {}),
				"continuation-disabled",
			);
			expect(goalOps(await readLog(harness.logPath))).toEqual([]);
		});
	});

	test("budget-limited goals are returned without sending a native resume", async () => {
		await withHarness(
			"goal-budget-limited",
			async harness => {
				const result = await harness.worker.runGoal({ op: "resume" }, () => {});
				expect(result.goal?.status).toBe("budget-limited");
				expect(goalOps(await readLog(harness.logPath))).toEqual(["get"]);
				expect(rpcCommands(await readLog(harness.logPath), "prompt")).toEqual([]);
			},
			{ goalContinuation: true },
		);
	});

	test("goal recovery checks exact identity before retrying and returns terminal goals untouched", async () => {
		await withHarness(
			"goal-recover-mismatch",
			async harness => {
				await expectGoalError(
					harness.worker.runGoal({ op: "recover", goalId: "fixture-goal-1" }, () => {}),
					"identity-mismatch",
				);
				const entries = await readLog(harness.logPath);
				expect(rpcCommands(entries, "prompt")).toEqual([]);
				expect(goalOps(entries)).toEqual(["get"]);
			},
			{ goalContinuation: true },
		);
		await withHarness(
			"goal-recover-complete",
			async harness => {
				const result = await harness.worker.runGoal(
					{ op: "recover", goalId: "fixture-goal-1" },
					() => {},
				);
				expect(result.goal?.status).toBe("complete");
				const entries = await readLog(harness.logPath);
				expect(rpcCommands(entries, "prompt")).toEqual([]);
				expect(goalOps(entries)).toEqual(["get"]);
			},
			{ goalContinuation: true },
		);
	});

	test("pause or interrupt during local retry recovery cannot reactivate the goal", async () => {
		for (const control of ["pause", "interrupt"] as const) {
			await withHarness(
				"goal-recover-gated",
				async harness => {
					const running = harness.worker.runGoal({ op: "recover", goalId: "fixture-goal-1" }, () => {});
					const retryGate = `${harness.logPath}.retry`;
					await waitUntil(() => existsSync(retryGate));

					if (control === "pause") {
						expect((await harness.worker.goal("pause")).goal?.status).toBe("paused");
					} else {
						await harness.worker.abortTurn();
					}
					await rm(retryGate, { force: true });

					const result = await running;
					expect(result.goal?.status).toBe("paused");
					expect(goalOps(await readLog(harness.logPath))).not.toContain("resume");
				},
				{ goalContinuation: true },
			);
		}
	});

	test("local retry recovery resumes the same native goal without a generic continuation prompt", async () => {
		await withHarness(
			"goal-recover-local",
			async harness => {
				const events: WorkerEvent[] = [];
				const result = await harness.worker.runGoal(
					{ op: "recover", goalId: "fixture-goal-1" },
					event => events.push(event),
				);
				expect(result.goal?.id).toBe("fixture-goal-1");
				expect(result.goal?.status).toBe("complete");
				const entries = await readLog(harness.logPath);
				expect(rpcCommands(entries, "prompt").map(command => command.message)).toEqual(["/retry"]);
				expect(goalOps(entries)).toContain("resume");
				expect(events.filter(event => event.type === "prompt_accepted")).toHaveLength(1);
				expect(events.filter(event => event.type === "local_command")).toEqual([]);
				expect(events.some(event => event.type === "goal_accepted" && event.goalId === "fixture-goal-1")).toBe(true);
				expect(rpcCommands(entries, "prompt").map(command => command.message)).not.toContain(RESUME_CONTINUATION_PROMPT);
			},
			{ goalContinuation: true },
		);
	});

	test("/context removes terminal escape sequences without losing native metrics", async () => {
		await withHarness("context-card", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/context", event => events.push(event));
			const notice = events.find(event => event.type === "notice");
			expect(notice?.text).toContain("3094 tokens");
			expect(notice?.text).toContain("16217 tokens");
			expect(notice?.text).not.toMatch(/\x1b|\[38;5;243m|\[39m|\[22m/u);
		});
	});

	test("completes a local-only prompt from the ack's agentInvoked false with one local command event", async () => {
		await withHarness("local", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/help", event => events.push(event));
			// The ack settles the run; the fixture's same-id prompt_result replay 1ms later is a
			// completion replay on a settled run and must not open a second local command.
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(events).toHaveLength(1);
		});
	});

	test("/retry delivers its native receipt and waits for regenerated output, or completes locally when empty", async () => {
		await withHarness("retry", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/retry", event => events.push(event));
			expect(events.filter(event => event.type === "notice")).toEqual([
				{ type: "notice", messageId: expect.any(String), text: "Retrying the last failed turn.", level: "info" },
			]);
			expect(events.some(event => event.type === "text" && event.final && event.text === "fixture completed")).toBe(true);
			expect(events.some(event => event.type === "local_command")).toBe(false);

			const empty: WorkerEvent[] = [];
			await harness.worker.prompt("/retry", event => empty.push(event));
			expect(empty).toEqual([
				{ type: "notice", messageId: expect.any(String), text: "Nothing to retry.", level: "info" },
				{ type: "local_command" },
			]);
			const first = events.find(event => event.type === "notice")!;
			const second = empty.find(event => event.type === "notice")!;
			expect(first.messageId).not.toBe(second.messageId);
		});
	});

	test("resume keeps the fixed CLI guide while continuing the interrupted session through native /retry", async () => {
		const contextScope: NonNullable<WorkerOptions["contextScope"]> = {
			sidecarRoot: join(tmpdir(), "omp-context-sidecars", "native-retry"),
			botUid: "bot-native-retry",
			target: { channelType: 1, channelId: "owner-native-retry" },
			cliReady: true,
		};
		await withHarness("retry-resume", async harness => {
			const events: WorkerEvent[] = [];
			const tool: HostTool = {
				name: "fixture_resume_tool",
				description: "fixture resume tool",
				parameters: { type: "object", properties: {} },
				execute: async () => "ok",
			};
			await harness.worker.resume(event => events.push(event), { tools: [tool] });
			// The resume context reaches the child before its retry dispatch, exactly like a
			// first prompt's host tools.
			const logs = await readLog(harness.logPath);
			expect(argumentValue(startupEntry(logs).argv, "--append-system-prompt")).toBe(
				formatAgentGuidance(contextScope.botUid, contextScope.target, contextScope.cliReady),
			);
			const registrationIndex = logs.findIndex(entry => {
				if (entry.kind !== "command") return false;
				const command = entry.command as LogEntry | undefined;
				if (command?.type !== "set_host_tools" || !Array.isArray(command.tools)) return false;
				return command.tools.some(value => (value as LogEntry | undefined)?.name === "fixture_resume_tool");
			});
			const retryIndex = logs.findIndex(entry => entry.kind === "prompt" && entry.message === "/retry");
			expect(registrationIndex).toBeGreaterThanOrEqual(0);
			expect(retryIndex).toBeGreaterThan(registrationIndex);
			// The regenerated turn's live boundary is reported first: the resumed task is
			// durably accepted before any of its output reaches the caller.
			expect(events[0]).toEqual({ type: "prompt_accepted" });
			expect(events.filter(event => event.type === "text").map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "fixture resumed work", final: false },
				{ text: "fixture resumed work", final: true },
			]);
			// The native retry receipt is control traffic: no disruption notice may reach the
			// chat, and the resumed run never counts as a local-only completion.
			expect(events.filter(event => event.type === "notice")).toEqual([]);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);

			expect(logs.filter(entry => entry.kind === "prompt").map(entry => entry.message)).toEqual(["/retry"]);
			expect(logs.some(entry => entry.kind === "turn_complete" && entry.retryResume === true)).toBe(true);

			// Resume keeps the same live worker and session: the next ordinary turn still works.
			const followUp: WorkerEvent[] = [];
			await harness.worker.prompt("follow up", event => followUp.push(event));
			expect(followUp.some(event => event.type === "text" && event.text === "fixture completed" && event.final)).toBe(true);
		}, { contextScope });
	});

	test("resume sends one same-session continuation when OMP reports nothing to retry", async () => {
		await withHarness("retry-resume-empty", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.resume(event => events.push(event));
			// The local-only retry dispatch reports no acceptance of its own; the continuation
			// turn's live boundary is the one the caller sees, ahead of its output.
			expect(events[0]).toEqual({ type: "prompt_accepted" });
			expect(events.filter(event => event.type === "text").map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "fixture continued recorded work", final: false },
				{ text: "fixture continued recorded work", final: true },
			]);
			// Neither the "Nothing to retry." receipt nor the retry dispatch's internal local
			// completion may surface, and the stale local completion replay must not settle the
			// continuation before its own turn ends.
			expect(events.filter(event => event.type === "notice")).toEqual([]);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);

			const prompts = (await readLog(harness.logPath)).filter(entry => entry.kind === "prompt");
			expect(prompts.map(entry => entry.message)).toEqual(["/retry", RESUME_CONTINUATION_PROMPT]);
			// The fallback continues the recorded work instead of replaying the original request,
			// and it warns about uncertain tool outcomes before anything is repeated.
			expect(RESUME_CONTINUATION_PROMPT).not.toBe("/retry");
			expect(RESUME_CONTINUATION_PROMPT).toMatch(/continue/i);
			expect(RESUME_CONTINUATION_PROMPT).toMatch(/uncertain/i);
		});
	});

	test("resume rejects a native retry failure without sending any fallback", async () => {
		await withHarness("retry-resume-failure", async harness => {
			await expect(harness.worker.resume(() => {})).rejects.toThrow("fixture retry failed natively");
			const logs = await readLog(harness.logPath);
			expect(logs.filter(entry => entry.kind === "prompt").map(entry => entry.message)).toEqual(["/retry"]);
			// The rejected resume leaves no half-open run behind: the next turn still works.
			const followUp: WorkerEvent[] = [];
			await harness.worker.prompt("follow up", event => followUp.push(event));
			expect(followUp.some(event => event.type === "text" && event.final)).toBe(true);
		});
	});

	test("resume rejects a model error raised by the retried turn without falling back", async () => {
		await withHarness("retry-resume-model-error", async harness => {
			await expect(harness.worker.resume(() => {})).rejects.toThrow(/OMP model reported an error: fixture model failure/);
			const logs = await readLog(harness.logPath);
			expect(logs.filter(entry => entry.kind === "prompt").map(entry => entry.message)).toEqual(["/retry"]);
		});
	});

	test("a late local completion replay cannot settle a retried turn or trigger a fallback", async () => {
		await withHarness("retry-resume-late-completion", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.resume(event => events.push(event));
			// The replayed `prompt_result agentInvoked:false` arrives while the regenerated turn
			// streams: the turn's real output must still be delivered in full.
			expect(events.filter(event => event.type === "text").map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "fixture resumed work", final: false },
				{ text: "fixture resumed work", final: true },
			]);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);
			const logs = await readLog(harness.logPath);
			expect(logs.filter(entry => entry.kind === "prompt").map(entry => entry.message)).toEqual(["/retry"]);
		});
	});

	test("reports prompt_accepted once at the live turn boundary and never for a local-only completion", async () => {
		await withHarness("normal", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run", event => events.push(event));
			expect(events.filter(event => event.type === "prompt_accepted")).toEqual([{ type: "prompt_accepted" }]);
			// The acceptance is the turn's first event: it is reported before any output.
			expect(events[0]).toEqual({ type: "prompt_accepted" });
		});
		await withHarness("local", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/help", event => events.push(event));
			// A local-only command never opens a generating turn, so nothing is marked accepted.
			expect(events.filter(event => event.type === "prompt_accepted")).toEqual([]);
		});
	});

	test("reports distinct manual compactions once during ordinary work", async () => {
		await withHarness("compaction-start", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("start work", event => events.push(event));
			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual([
				"started", "completed", "started", "completed",
			]);
			expect(compactionNotices(events).map(event => event.text)).toEqual([
				"会话压缩已开始。",
				"会话压缩已完成。",
				"会话压缩已开始。",
				"会话压缩已完成。",
			]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-summary");
		});
	});
	test("suppresses untrusted output from native inline compact", async () => {
		await withHarness("compaction-manual-inline", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/compact", event => events.push(event));

			expect(compactionNotices(events)).toHaveLength(2);
			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual(["started", "completed"]);
			expect(compactionNotices(events).map(event => event.text)).toEqual(["会话压缩已开始。", "会话压缩已完成。"]);
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-summary");
			expect(JSON.stringify(events)).not.toContain("fixture-private-command-output");
		});
	});

	test("reports manual compaction failure without exposing native details", async () => {
		await withHarness("compaction-manual-failure", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/compact remote", event => events.push(event));

			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual(["started", "failed"]);
			expect(compactionNotices(events).map(event => event.text)).toEqual([
				"会话压缩已开始。",
				"会话压缩失败。",
			]);
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-manual-compaction-error");
		});
	});

	test("waits for native compaction across modes and focus instructions", async () => {
		await withHarness("compaction-manual", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			const prompt = harness.worker.prompt("/compact remote preserve the important decisions", event => events.push(event)).then(() => {
				settled = true;
			});

			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => {
					const frame = entry.frame as Record<string, unknown> | undefined;
					return entry.kind === "out"
						&& frame?.type === "response"
						&& frame.command === "prompt"
						&& typeof frame.data === "object"
						&& frame.data !== null
						&& (frame.data as Record<string, unknown>).agentInvoked === false;
				}),
			);
			expect(settled).toBe(false);
			await waitUntil(async () => (await readLog(harness.logPath)).some(entry =>
				entry.kind === "out" && (entry.frame as Record<string, unknown> | undefined)?.type === "manual_compaction_start"));
			expect(settled).toBe(false);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);
			await prompt;

			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual(["started", "completed"]);
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(events.filter(event => event.type === "prompt_accepted")).toEqual([]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-summary");
			expect(JSON.stringify(events)).not.toContain("fixture-private-other-session-summary");
			expect(JSON.stringify(events)).not.toContain("fixture-private-command-output");
			const softEvents: WorkerEvent[] = [];
			let softSettled = false;
			const softPrompt = harness.worker.prompt("/compact:soft preserve the important decisions", event => softEvents.push(event)).then(() => {
				softSettled = true;
			});
			await waitUntil(async () => (await readLog(harness.logPath)).filter(entry =>
				entry.kind === "out" && (entry.frame as Record<string, unknown> | undefined)?.type === "manual_compaction_start").length >= 2);
			expect(softSettled).toBe(false);
			expect(softEvents.filter(event => event.type === "local_command")).toEqual([]);
			await softPrompt;
			expect(compactionNotices(softEvents).map(event => event.compactionStatus)).toEqual(["started", "completed"]);
			expect(softEvents.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);

			const snapEvents: WorkerEvent[] = [];
			let snapSettled = false;
			const snapPrompt = harness.worker.prompt("/compact snapcompact", event => snapEvents.push(event)).then(() => {
				snapSettled = true;
			});
			await waitUntil(async () => (await readLog(harness.logPath)).filter(entry =>
				entry.kind === "out" && (entry.frame as Record<string, unknown> | undefined)?.type === "manual_compaction_start").length >= 3);
			expect(snapSettled).toBe(false);
			expect(snapEvents.filter(event => event.type === "local_command")).toEqual([]);
			await snapPrompt;
			expect(compactionNotices(snapEvents).map(event => event.compactionStatus)).toEqual(["started", "completed"]);
			expect(snapEvents.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);

			const followingEvents: WorkerEvent[] = [];
			await harness.worker.prompt("ordinary prompt\n/compact remote is not the first-line command", event => followingEvents.push(event));
			expect(followingEvents.filter(event => event.type === "prompt_accepted")).toEqual([{ type: "prompt_accepted" }]);
			expect(followingEvents.some(event => event.type === "text")).toBe(true);
		});
	});

	test("reports automatic compaction fallback without exposing native details", async () => {
		await withHarness("compaction-fallback", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run automatic compaction", event => events.push(event));
			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual([
				"started", "failed", "started", "completed",
			]);
			expect(compactionNotices(events).map(event => event.text)).toEqual([
				"会话压缩已开始。",
				"本次压缩方式失败，正在尝试其他方式。",
				"会话压缩已开始。",
				"会话压缩已完成。",
			]);
			expect(events.filter(event => event.type === "prompt_accepted")).toEqual([{ type: "prompt_accepted" }]);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-summary");
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-error");
			expect(JSON.stringify(events)).not.toContain("fixture-private-command-output");
		});
	});
	test("reports distinct automatic compaction outcomes once and ignores another session", async () => {
		await withHarness("compaction-auto", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run automatic compactions", event => events.push(event));

			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual([
				"started", "completed", "started", "skipped", "started", "cancelled", "started", "failed",
			]);
			expect(compactionNotices(events).map(event => event.text)).toEqual([
				"会话压缩已开始。",
				"会话压缩已完成。",
				"会话压缩已开始。",
				"会话压缩已跳过。",
				"会话压缩已开始。",
				"会话压缩已取消。",
				"会话压缩已开始。",
				"会话压缩失败。",
			]);
			expect(events.filter(event => event.type === "prompt_accepted")).toEqual([{ type: "prompt_accepted" }]);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-summary");
			expect(JSON.stringify(events)).not.toContain("fixture-private-compaction-error");
			expect(JSON.stringify(events)).not.toContain("fixture-private-other-session-summary");
		});
	});
	test("reports an explicit native failure without a compaction start", async () => {
		await withHarness("compaction-no-start", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/compact remote", event => events.push(event));

			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual(["failed"]);
			expect(compactionNotices(events).map(event => event.text)).toEqual(["会话压缩失败。"]);
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-native-error");
		});
	});


	test("settles native compact usage errors without waiting for compaction events", async () => {
		await withHarness("compaction-invalid-usage", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/compact snapcompact focus instructions", event => events.push(event));

			expect(events).toEqual([
				{ type: "local_command" },
			]);
			expect(JSON.stringify(events)).not.toContain("does not take focus instructions");
		});
	});

	test("does not report success from native command output without a native result", async () => {
		await withHarness("compaction-output-without-result", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/compact remote", event => events.push(event));

			expect(compactionNotices(events)).toEqual([]);
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(JSON.stringify(events)).not.toContain("fixture-private-command-output");
		});
	});

	test("handles manual compaction cancellation before and after native start without inventing results", async () => {
		await withHarness("compaction-abort-before-start", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			const prompt = harness.worker.prompt("/compact remote", event => events.push(event)).then(() => {
				settled = true;
			});
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => {
					const frame = entry.frame as Record<string, unknown> | undefined;
					return entry.kind === "out" && frame?.type === "response" && frame.command === "prompt";
				}),
			);
			expect(compactionNotices(events)).toEqual([]);
			await harness.worker.abortTurn();
			await prompt;
			expect(events).toEqual([{ type: "local_command" }]);
		});

		await withHarness("compaction-abort-start-race", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			const prompt = harness.worker.prompt("/compact remote", event => events.push(event)).then(() => {
				settled = true;
			});
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => entry.kind === "prompt" && entry.message === "/compact remote"),
			);
			await harness.worker.abortTurn();
			await waitUntil(async () => (await readLog(harness.logPath)).some(entry =>
				entry.kind === "out" && (entry.frame as Record<string, unknown> | undefined)?.type === "manual_compaction_start"));
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => {
					const frame = entry.frame as Record<string, unknown> | undefined;
					return entry.kind === "out"
						&& frame?.type === "response"
						&& frame.command === "prompt"
						&& typeof frame.data === "object"
						&& frame.data !== null
						&& (frame.data as Record<string, unknown>).agentInvoked === false;
				}),
			);
			expect(settled).toBe(false);
			expect(events.filter(event => event.type === "local_command")).toEqual([]);
			await prompt;
			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual(["started", "cancelled"]);
			expect(compactionNotices(events).map(event => event.text)).toEqual(["会话压缩已开始。", "会话压缩已取消。"]);
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
		});

		await withHarness("compaction-stop-after-start", async harness => {
			const events: WorkerEvent[] = [];
			const prompt = harness.worker.prompt("/compact remote", event => events.push(event)).then(
				() => "resolved",
				() => "rejected",
			);
			await waitUntil(async () => (await readLog(harness.logPath)).some(entry =>
				entry.kind === "out" && (entry.frame as Record<string, unknown> | undefined)?.type === "manual_compaction_start"));
			expect(await harness.worker.stop()).toBe(true);
			expect(await prompt).toBe("rejected");
			expect(compactionNotices(events).map(event => event.compactionStatus)).toEqual(["started"]);
		});
	});

	test("surfaces /autoresearch notify frames as levelled worker notice events with preserved ids", async () => {
		await withHarness("autoresearch", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/autoresearch", event => events.push(event));
			const enabledText = "Autoresearch enabled—describe what to optimize in your next message.";
			expect(events.filter(event => event.type === "notice")).toEqual([
				{ type: "notice", messageId: "fixture-autoresearch-notify-enabled", text: enabledText, level: "info" },
				{
					type: "notice",
					messageId: "fixture-autoresearch-notify-warn-1",
					text: "Autoresearch worktree is dirty — commit or stash these changes first.",
					level: "warning",
				},
				{
					type: "notice",
					messageId: "fixture-autoresearch-notify-error-1",
					text: "Autoresearch run failed — offline score regressed, baseline kept.",
					level: "error",
				},
				{ type: "notice", messageId: "fixture-autoresearch-notify-plain", text: "Autoresearch heartbeat is still running.", level: "info" },
				{
					type: "notice",
					messageId: "fixture-autoresearch-notify-odd-level",
					text: "Autoresearch level tokens are advisory only.",
					level: "info",
				},
				{
					type: "notice",
					messageId: "fixture-autoresearch-notify-padded",
					text: "Autoresearch pads this notice with whitespace.",
					level: "info",
				},
				{
					type: "notice",
					messageId: "fixture-autoresearch-notify-multiline",
					text: "Autoresearch step one done.\nStep two pending.\tQueued at 09:00.",
					level: "info",
				},
				{
					type: "notice",
					messageId: "n".repeat(200),
					text: "the 200-unit id boundary stays usable",
					level: "info",
				},
				// The HUD re-broadcast surfaces again with the same id; the service stream
				// dedup, not the worker, collapses the duplicate downstream.
				{ type: "notice", messageId: "fixture-autoresearch-notify-enabled", text: enabledText, level: "info" },
			]);
			// A local-only command produces notices only: no assistant text joins the stream.
			expect(events.filter(event => event.type === "text")).toEqual([]);
			// The id-carrying prompt_result is the second real local completion path; it counts
			// the run once exactly.
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(events).toHaveLength(10);
		});
	});

	test("ignores startup and post-settlement notifications and keeps them out of the next prompt", async () => {
		await withHarness("autoresearch", async harness => {
			const firstEvents: WorkerEvent[] = [];
			await harness.worker.prompt("/autoresearch", event => firstEvents.push(event));
			// Wait until the fixture's post-settlement re-broadcast has been offered to the host.
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => entry.kind === "turn_complete" && entry.notifyTurn === true),
			);
			const firstNotices = firstEvents.filter(event => event.type === "notice");
			expect(firstNotices.length).toBeGreaterThan(0);
			expect(firstNotices.some(notice => notice.messageId === "fixture-autoresearch-notify-startup-1")).toBe(false);
			expect(firstNotices.some(notice => notice.messageId === "fixture-autoresearch-notify-late-1")).toBe(false);
			expect(firstEvents.filter(event => event.type === "local_command")).toHaveLength(1);

			const secondEvents: WorkerEvent[] = [];
			await harness.worker.prompt("run normally", event => secondEvents.push(event));
			expect(secondEvents.filter(event => event.type === "notice")).toEqual([]);
			// A real generation turn is not a local command and must not inherit one.
			expect(secondEvents.filter(event => event.type === "local_command")).toEqual([]);
			expect(secondEvents.filter(event => event.type === "text").map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "fixture completed", final: false },
				{ text: "fixture completed", final: true },
			]);
			// Re-broadcasts after settlement never reopen the settled run either.
			expect(firstEvents.filter(event => event.type === "notice")).toEqual(firstNotices);
		});
	});

	test("bounds an oversized unicode notification without split surrogates or control characters", async () => {
		await withHarness("autoresearch", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/autoresearch huge", event => events.push(event));
			const notices = events.filter(event => event.type === "notice");
			expect(notices).toHaveLength(1);
			const notice = notices[0]!;
			expect(notice.messageId).toBe("fixture-autoresearch-notify-huge-1");
			expect(notice.level).toBe("warning");
			// The bounded contract: at most 4,000 UTF-16 code units of sanitized text.
			expect(notice.text.length).toBeLessThanOrEqual(4_000);
			expect(hasLoneSurrogate(notice.text)).toBe(false);
			// C0 controls other than \n \r \t, and DEL, are stripped before delivery.
			expect(/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/.test(notice.text)).toBe(false);
			expect(notice.text.startsWith("alphabravocharliedelta")).toBe(true);
			expect(notice.text.includes("字")).toBe(true);
			// The only other event on this local-only run is its local completion.
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(events).toHaveLength(2);
		});
	});

	test("a stale prompt_result replay cannot terminate the next goal prompt", async () => {
		await withHarness("autoresearch", async harness => {
			const quietEvents: WorkerEvent[] = [];
			await harness.worker.prompt("/autoresearch quiet", event => quietEvents.push(event));

			const goalEvents: WorkerEvent[] = [];
			await harness.worker.prompt("run goal", event => goalEvents.push(event));
			// The finished local run's prompt_result replayed mid-goal is stale: it must not
			// settle the new prompt, whose own agent turn still completes it.
			expect(goalEvents.filter(event => event.type === "text").map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "fixture completed", final: false },
				{ text: "fixture completed", final: true },
			]);
			// A generation turn carries no notification and no local completion of its own.
			expect(goalEvents.filter(event => event.type === "notice")).toEqual([]);
			expect(goalEvents.filter(event => event.type === "local_command")).toEqual([]);
		});
	});

	test("accepts a legacy prompt_result without a request id as the local completion", async () => {
		await withHarness("autoresearch", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("/autoresearch legacy", event => events.push(event));
			expect(events.filter(event => event.type === "local_command")).toEqual([{ type: "local_command" }]);
			expect(events).toHaveLength(1);
		});
	});

	test("derives the authoritative research snapshot from native init/run/log details across continued turns", async () => {
		await withHarness("research", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run research", event => events.push(event));
			const research = researchUpdates(events);

			// Effective phase transitions only: how often a phase is re-notified is an
			// implementation detail; the order of the real transitions is the contract.
			expect(researchPhases(research)).toEqual([
				"ready",
				"running",
				"awaiting_log",
				"ready",
				"running",
				"awaiting_log",
				"ready",
				"running",
				"awaiting_log",
				"ready",
			]);

			// Init boundary: another segment's keep 5 must not leak into baseline/best/recent,
			// and the legacy unnumbered discard stays a valid (null run number) row.
			expect(research[0]?.research).toMatchObject({
				sessionId: 42,
				name: "offline-score",
				goal: "tune the offline score until it stops improving",
				segment: 1,
				metricName: "score",
				metricUnit: "ms",
				direction: "lower",
				maxExperiments: 8,
				baseline: null,
				best: null,
				completedRuns: 1,
				totalRuns: 2,
				phase: "ready",
				activeRun: null,
				latestMetric: null,
				recent: [legacyProbeView],
			});

			// Pending runs never append history: awaiting run 9 the counts are still 2 of 3.
			const pendingRun9 = research.find(event => event.research.phase === "awaiting_log" && event.research.activeRun === 9);
			expect(pendingRun9?.research).toMatchObject({
				latestMetric: 8,
				baseline: 10,
				best: 10,
				completedRuns: 2,
				totalRuns: 3,
				recent: [legacyProbeView, run8View],
			});

			// Final authoritative state: baseline stays the first unflagged keep (10) even
			// though every log served state.bestMetric 10 — the upstream baseline — while the
			// real best moved to 8; the flagged keep 0 counts but changes neither; the
			// unnumbered discard keeps its null id.
			expect(research.at(-1)?.research).toEqual({
				sessionId: 42,
				name: "offline-score",
				goal: "tune the offline score until it stops improving",
				segment: 1,
				metricName: "score",
				metricUnit: "ms",
				direction: "lower",
				baseline: 10,
				best: 8,
				completedRuns: 4,
				maxExperiments: 8,
				phase: "ready",
				activeRun: null,
				latestMetric: 0,
				recent: [legacyProbeView, run8View, run9View, run10View],
				totalRuns: 5,
			});

			// Duplicate and ghost replays after the last log must never roll the state back.
			const finalIndex = research.findIndex(event => event.research.completedRuns === 4);
			expect(finalIndex).toBeGreaterThan(0);
			for (const event of research.slice(finalIndex)) {
				expect(event.research.phase).toBe("ready");
				expect(event.research).toMatchObject({ baseline: 10, best: 8, completedRuns: 4, totalRuns: 5, activeRun: null });
			}

			// Only init/log updates carry the sanitized full-history report; pending never does.
			for (const event of research) {
				if (event.research.phase === "running" || event.research.phase === "awaiting_log") {
					expect(event.report).toBeUndefined();
				} else {
					expect(typeof event.report).toBe("string");
				}
			}
			expect(Number.isFinite(research.at(-1)?.atMs)).toBe(true);

			// No leak vector in the native payloads (ASI blobs, raw harness output, the
			// harness command line, notes, host paths) may reach an event or the report.
			const serialized = JSON.stringify(research);
			for (const marker of [
				"SECRET_ASI",
				"SECRET_RAW_OUTPUT",
				"SECRET_HARNESS_COMMAND",
				"SECRET_NOTES",
				"SECRET_HOST_PATH",
				"SECRET_MODIFIED_PATH",
			]) {
				expect(serialized).not.toContain(marker);
			}

			// The report is the sanitized full record: every recorded run across all
			// segments (the /autoresearch-history payload), their safe fields, nothing else.
			const finalReport = research.at(-1)?.report ?? "";
			for (const description of [
				"fresh baseline",
				"cache-friendly layout",
				"suspicious perfect score",
				"migrated regression probe",
				"pre-migration segment champion",
			]) {
				expect(finalReport).toContain(description);
			}
			expect(finalReport).not.toContain("SECRET");
			expect(Buffer.byteLength(finalReport, "utf8")).toBeLessThanOrEqual(1024 * 1024);

			// The research cache is per-prompt: a follow-up task never inherits this stream.
			const followUps: WorkerEvent[] = [];
			await harness.worker.prompt("run normally", event => followUps.push(event));
			expect(researchUpdates(followUps)).toEqual([]);
		});
	});

	test("never fabricates research events from missing, malformed, errored or stale tool results", async () => {
		await withHarness("research-malformed", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run research", event => events.push(event));
			const research = researchUpdates(events);

			// The errored run end reverts the phase instead of leaving the loop running
			// forever; the run started before the log completes reports running with the
			// pre-log history; every other junk shape is invisible to the stream.
			expect(researchPhases(research)).toEqual(["ready", "running", "ready", "running", "awaiting_log", "running", "ready"]);

			// The matched isError end reverts to ready with the numbers it had before the
			// crash: no history, no pending run, and the exploded run's details are not
			// fabricated into a metric, a report, or a run id.
			const reverted = research.find((event, index) => index > 0 && event.research.phase === "ready");
			expect(reverted?.research).toMatchObject({
				sessionId: 7,
				segment: 0,
				phase: "ready",
				activeRun: null,
				latestMetric: null,
				baseline: null,
				best: null,
				completedRuns: 0,
				totalRuns: 0,
				recent: [],
			});
			expect(reverted?.report).toBeUndefined();

			// The honest run is the only pending run the stream ever sees: the args-only
			// keep (metric 88), the shapeless state, the isError'd log payload, the poisoned
			// enum/Infinity rows (one bad row rejects the whole state), the bash state
			// dump, the string/null/Infinity metrics — none opened an awaiting_log.
			const pending = research.find(event => event.research.phase === "awaiting_log");
			expect(pending?.research).toMatchObject({
				activeRun: 2,
				latestMetric: 6,
				baseline: null,
				best: null,
				completedRuns: 0,
				totalRuns: 0,
				recent: [],
			});

			// The run started before the log completes and reports running against the
			// pre-log history; its late completion must never reopen awaiting_log on top
			// of the landed log nor lend the stream its run number or metric.
			const lateRunning = research.filter(event => event.research.phase === "running").at(-1);
			expect(lateRunning?.research).toMatchObject({ activeRun: null, latestMetric: 6, completedRuns: 0, totalRuns: 0, recent: [] });

			expect(research.at(-1)?.research).toEqual({
				sessionId: 7,
				name: "shiny-latency",
				goal: "drive the checkout latency down",
				segment: 0,
				metricName: "latency",
				metricUnit: "ms",
				direction: "lower",
				baseline: 6,
				best: 6,
				completedRuns: 1,
				maxExperiments: null,
				phase: "ready",
				activeRun: null,
				latestMetric: 6,
				recent: [run2BrokenView],
				totalRuns: 1,
			});

			// Reports ride only on authoritative updates: the init and the final log.
			expect(typeof research[0]?.report).toBe("string");
			expect(typeof research.at(-1)?.report).toBe("string");
			for (const event of research) {
				if (event === reverted || event.research.phase !== "ready") expect(event.report).toBeUndefined();
			}

			// Nothing in the gauntlet may leak: not the forged description, not the notes,
			// not the raw output or harness command smuggled inside the errored payloads.
			const serialized = JSON.stringify(research);
			for (const marker of [
				"SECRET_FORGED_DESCRIPTION",
				"SECRET_TOOL_NAME",
				"SECRET_NOTES",
				"SECRET_ASI",
				"SECRET_RAW_OUTPUT",
				"SECRET_HOST_PATH",
				"SECRET_MODIFIED_PATH",
				"SECRET_HARNESS_COMMAND",
			]) {
				expect(serialized).not.toContain(marker);
			}
		});
	});

	test("keeps a zero baseline, tracks best upward for higher-is-better, and reports limit_reached at the cap", async () => {
		await withHarness("research-higher", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run research", event => events.push(event));
			const research = researchUpdates(events);

			expect(researchPhases(research)).toEqual([
				"ready",
				"running",
				"awaiting_log",
				"ready",
				"running",
				"awaiting_log",
				"ready",
				"running",
				"awaiting_log",
				"limit_reached",
			]);

			// The model never stated a goal: upstream serves goal:null, which normalizes to an
			// empty goal instead of rejecting the whole state.
			expect(research[0]?.research).toMatchObject({
				sessionId: 9,
				name: "throughput-drive",
				goal: "",
				segment: 0,
				metricName: "throughput",
				metricUnit: "rps",
				direction: "higher",
				maxExperiments: 3,
				baseline: null,
				best: null,
				completedRuns: 0,
				totalRuns: 0,
				phase: "ready",
				activeRun: null,
				latestMetric: null,
				recent: [],
			});

			// A zero pending metric is a real measurement, never "missing".
			const firstPending = research.find(event => event.research.phase === "awaiting_log");
			expect(firstPending?.research).toMatchObject({ activeRun: 1, completedRuns: 0, totalRuns: 0, recent: [] });
			expect(firstPending?.research.latestMetric).toBe(0);

			// The zero-metric first keep is both baseline and best — zero, not null.
			const firstLog = research.find(event => event.research.completedRuns === 1);
			expect(firstLog?.research.baseline).toBe(0);
			expect(firstLog?.research.best).toBe(0);
			expect(firstLog?.research).toMatchObject({ completedRuns: 1, totalRuns: 1, latestMetric: 0, phase: "ready", recent: [run1HigherView] });

			// The larger discard counts toward progress, never toward the best.
			const discardLog = research.find(event => event.research.completedRuns === 2);
			expect(discardLog?.research).toMatchObject({
				baseline: 0,
				best: 0,
				totalRuns: 2,
				latestMetric: 15,
				recent: [run1HigherView, run2HigherView],
			});

			// The third completed run hits max_iterations: limit_reached, zero baseline kept,
			// the keep 7 (not the discard 15) is the best.
			expect(research.at(-1)?.research).toEqual({
				sessionId: 9,
				name: "throughput-drive",
				goal: "",
				segment: 0,
				metricName: "throughput",
				metricUnit: "rps",
				direction: "higher",
				baseline: 0,
				best: 7,
				completedRuns: 3,
				maxExperiments: 3,
				phase: "limit_reached",
				activeRun: null,
				latestMetric: 7,
				recent: [run1HigherView, run2HigherView, run3HigherView],
				totalRuns: 3,
			});

			for (const event of research) {
				if (event.research.phase === "running" || event.research.phase === "awaiting_log") {
					expect(event.report).toBeUndefined();
				} else {
					expect(typeof event.report).toBe("string");
				}
			}
		});
	});

	test("rejects a delayed asynchronous prompt error after the initial ack", async () => {
		await withHarness("error", async harness => {
			await expect(harness.worker.prompt("run", () => {})).rejects.toThrow("fixture delayed prompt failure");
		});
	});
	test("rejects a prompt failure sharing the acknowledgement stdout chunk", async () => {
		await withHarness("same-chunk-error", async harness => {
			await expect(harness.worker.prompt("same chunk", () => {})).rejects.toThrow("fixture same-chunk prompt failure");
		});
	});

	test("emits cumulative text snapshots and one authoritative final while filtering non-assistant events", async () => {
		await withHarness("message-end", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("message boundaries", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents.map(event => ({ type: event.type, text: event.text, final: event.final }))).toEqual([
				{ type: "text", text: "prefix `in", final: false },
				{ type: "text", text: "prefix `inline\nco", final: false },
				{ type: "text", text: "prefix `inline\ncode` suffix\n\n", final: false },
				{ type: "text", text: "prefix `inline\ncode` suffix\n\nlast", final: false },
				{ type: "text", text: "prefix `inline\ncode` suffix\n\nlast (authoritative)", final: true },
			]);
			expect(textEvents[0]?.messageId).toEqual(expect.any(String));
			expect(textEvents.every(event => event.messageId === textEvents[0]?.messageId)).toBe(true);
			expect(textEvents.some(event => event.text.includes("secret user message"))).toBe(false);
			expect(textEvents.some(event => event.text.includes("SECRET_THINKING"))).toBe(false);
			expect(textEvents.some(event => event.text.includes("SECRET_TOOL_RESULT"))).toBe(false);
			expect(textEvents.some(event => event.text.includes("turn_start"))).toBe(false);
			expect(textEvents.some(event => event.text.includes("turn_end"))).toBe(false);
			// A user message the host did not steer into the queue is not a steering receipt.
			expect(events.some(event => event.type === "steer_consumed")).toBe(false);
		});
	});
	test("emits an assistant message_end body even when no text delta arrived", async () => {
		await withHarness("message-end-no-delta", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("message without deltas", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents).toHaveLength(1);
			expect(textEvents[0]).toMatchObject({ type: "text", text: "message without deltas", final: true });
			expect(textEvents[0]?.messageId).toEqual(expect.any(String));
		});
	});
	test("emits an empty final text event so an assistant message can close", async () => {
		await withHarness("message-end-empty", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("empty assistant message", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents).toHaveLength(1);
			expect(textEvents[0]).toMatchObject({ type: "text", text: "", final: true });
			expect(textEvents[0]?.messageId).toEqual(expect.any(String));
		});
	});

	test("waits for a terminal agent end across a continuation round", async () => {
		await withHarness("continuation", async harness => {
			const events: WorkerEvent[] = [];
			let settled = false;
			const prompt = harness.worker.prompt("continue this turn", event => events.push(event)).then(() => {
				settled = true;
			});
			await waitUntil(async () => (await readLog(harness.logPath)).some(entry => entry.kind === "continue_pending"));
			expect(settled).toBe(false);
			// Nothing of the unfinished round leaks before its terminal agent_end; only the live
			// turn boundary may have been reported by then.
			expect(events.filter(event => event.type !== "prompt_accepted")).toEqual([]);
			await prompt;
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents.map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "continued body", final: false },
				{ text: "continued body", final: true },
			]);
			expect(textEvents[0]?.messageId).toEqual(expect.any(String));
			expect(textEvents[0]?.messageId).toBe(textEvents[1]?.messageId);
		});
	});
	test("emits each assistant message body without artificial separators", async () => {
		await withHarness("multi-message", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("multiple assistant messages", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents.map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "first body", final: false },
				{ text: "first body", final: true },
				{ text: "second body", final: false },
				{ text: "second body", final: true },
			]);
			expect(textEvents[0]?.messageId).toBe(textEvents[1]?.messageId);
			expect(textEvents[2]?.messageId).toBe(textEvents[3]?.messageId);
			expect(textEvents[0]?.messageId).not.toBe(textEvents[2]?.messageId);
			expect(events.filter(event => event.type !== "prompt_accepted").every(event => event.type === "text")).toBe(true);
		});
	});

	test("does not suppress identical text from distinct assistant messages", async () => {
		await withHarness("same-message-text", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("same assistant messages", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents.map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "same body", final: false },
				{ text: "same body", final: true },
				{ text: "same body", final: false },
				{ text: "same body", final: true },
			]);
			expect(textEvents[0]?.messageId).toBe(textEvents[1]?.messageId);
			expect(textEvents[2]?.messageId).toBe(textEvents[3]?.messageId);
			expect(textEvents[0]?.messageId).not.toBe(textEvents[2]?.messageId);
			expect(events.filter(event => event.type !== "prompt_accepted").every(event => event.type === "text")).toBe(true);
		});
	});

	test("allocates a stable unique message ID when assistant messages have no upstream ID", async () => {
		await withHarness("generated-message-id", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("generate message IDs", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents.map(event => ({ text: event.text, final: event.final }))).toEqual([
				{ text: "generated first", final: false },
				{ text: "generated first", final: true },
				{ text: "generated second", final: false },
				{ text: "generated second", final: true },
			]);
			const firstMessageId = textEvents[0]?.messageId;
			const secondMessageId = textEvents[2]?.messageId;
			expect(firstMessageId).toEqual(expect.any(String));
			expect(secondMessageId).toEqual(expect.any(String));
			expect(firstMessageId).toBe(textEvents[1]?.messageId);
			expect(secondMessageId).toBe(textEvents[3]?.messageId);
			expect(firstMessageId).not.toBe(secondMessageId);
		});
	});

	test("keeps a streamed prefix on the same message across late and repeated starts", async () => {
		await withHarness("late-message-start", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("message identity", event => events.push(event));
			const text = events.filter(event => event.type === "text");
			expect(text.map(event => event.text)).toEqual(["已", "已发送", "已发送", "下一条", "下一条"]);
			expect(new Set(text.slice(0, 3).map(event => event.messageId)).size).toBe(1);
			expect(text[3]?.messageId).not.toBe(text[0]?.messageId);
		});
	});

	test("maps real turn and tool lifecycle events without leaking tool payloads", async () => {
		const startedAt = Date.now();
		await withHarness("tool-progress", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("show tool progress", event => events.push(event));
			const executionEvents = events.filter(event => event.type !== "text" && event.type !== "prompt_accepted");
			expect(executionEvents.map(event => event.type)).toEqual(["turn_start", "tool_start", "tool_end", "turn_end"]);
			expect(executionEvents[0]).toMatchObject({ type: "turn_start", turnId: 0, atMs: 2_000 });
			expect(executionEvents[1]).toMatchObject({
				type: "tool_start",
				toolCallId: "fixture-progress-call-1",
				toolName: "fixture_echo",
				intent: "检查执行进度",
			});
			expect(executionEvents[2]).toMatchObject({
				type: "tool_end",
				toolCallId: "fixture-progress-call-1",
				status: "succeeded",
			});
			expect(executionEvents[3]).toMatchObject({ type: "turn_end", turnId: 0 });
			for (const event of executionEvents.slice(1)) {
				if ("atMs" in event) {
					expect(event.atMs).toBeGreaterThanOrEqual(startedAt - 1_000);
					expect(event.atMs).toBeLessThanOrEqual(Date.now() + 1_000);
				}
			}
			const serializedExecution = JSON.stringify(executionEvents);
			expect(serializedExecution).not.toContain("SECRET_TOOL_ARGUMENTS");
			expect(serializedExecution).not.toContain("SECRET_TOOL_RESULT");
			expect(serializedExecution).not.toContain("SECRET_THINKING");
			expect(executionEvents[1]).not.toHaveProperty("args");
			expect(executionEvents[2]).not.toHaveProperty("result");

			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents.some(event => event.text.includes("SECRET_TOOL_ARGUMENTS"))).toBe(false);
			expect(textEvents.some(event => event.text.includes("SECRET_TOOL_RESULT"))).toBe(false);
			expect(textEvents.some(event => event.text.includes("SECRET_THINKING"))).toBe(false);
		});
	});

	test("subscribes to subagent frames and maps their lifecycle without leaking child payloads", async () => {
		await withHarness("subagent-events", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run a subagent", event => events.push(event));
			const log = await readLog(harness.logPath);
			const commands = log
				.filter(entry => entry.kind === "command")
				.map(entry => entry.command as Record<string, unknown> | undefined)
				.filter((command): command is Record<string, unknown> => command !== undefined);
			// The registry defaults to `off`, so the worker has to ask for the frames it renders.
			const subscription = commands.filter(command => command.type === "set_subagent_subscription");
			expect(subscription).toHaveLength(1);
			expect(subscription[0]?.level).toBe("progress");

			type SubagentReport = Record<string, unknown> & { readonly subagentId: string };
			const subagentEvents: SubagentReport[] = [];
			for (const event of events) {
				if (event.type === "subagent_start") {
					subagentEvents.push({
						type: event.type,
						subagentId: event.subagentId,
						agent: event.agent,
						state: event.state,
						summary: event.summary,
					});
					continue;
				}
				if (event.type === "subagent_update") {
					subagentEvents.push({
						type: event.type,
						subagentId: event.subagentId,
						state: event.state,
						summary: event.summary,
						currentTool: event.currentTool,
						toolCount: event.toolCount,
					});
					continue;
				}
				if (event.type === "subagent_end") {
					subagentEvents.push({
						type: event.type,
						subagentId: event.subagentId,
						state: event.state,
						summary: event.summary,
					});
				}
			}
			expect(subagentEvents).toEqual([
				{ type: "subagent_start", subagentId: "CountSrc", agent: "scout", state: "running", summary: "统计源码文件" },
				{
					type: "subagent_update",
					subagentId: "CountSrc",
					state: "running",
					summary: "扫描 src",
					currentTool: "glob",
					toolCount: 2,
				},
				{ type: "subagent_end", subagentId: "CountSrc", state: "completed", summary: "统计源码文件" },
			]);
			for (const event of subagentEvents) {
				expect(typeof event.subagentId).toBe("string");
			}
			// The child's own prompt and tool arguments stay in its transcript.
			const serialized = JSON.stringify(subagentEvents);
			expect(serialized).not.toContain("SECRET_CHILD_ASSIGNMENT");
			expect(serialized).not.toContain("SECRET_CHILD_ARGS");
		});
	});

	test("reads a live OMP subagent and its transcript through the owning worker RPC", async () => {
		await withHarness("agent-hub", async harness => {
			type AgentHubWorker = typeof harness.worker & {
				getSubagents(signal?: AbortSignal): Promise<LogEntry[]>;
				getSubagentMessages(subagentId: string, signal?: AbortSignal): Promise<LogEntry>;
			};
			const worker = harness.worker as AgentHubWorker;
			const prompt = harness.worker.prompt("run an agent hub fixture", () => {});
			const gatePath = `${harness.logPath}.agent-hub`;
			try {
				await waitUntil(() => existsSync(gatePath));
				const subagents = await worker.getSubagents();
				expect(subagents).toEqual([
					expect.objectContaining({
						id: "live-agent",
						index: 0,
						agent: "scout",
						agentSource: "bundled",
						description: "Live scout",
						status: "running",
						sessionFile: expect.stringContaining("live-agent.jsonl"),
					}),
				]);

				const transcript = await worker.getSubagentMessages("live-agent");
				expect(transcript).toMatchObject({
					sessionFile: expect.stringContaining("live-agent.jsonl"),
					fromByte: 0,
					reset: false,
					messages: [
						{ id: "hub-live-user", role: "user", content: [{ type: "text", text: "live child input" }] },
						{ id: "hub-live-assistant", role: "assistant", content: [{ type: "text", text: "live child reply" }] },
					],
				});
				expect(transcript.entries).toContainEqual(
					expect.objectContaining({ type: "session_init", agent: "scout", task: "Inspect the live fixture" }),
				);

				const commands = await readLog(harness.logPath);
				expect(rpcCommands(commands, "get_subagents")).toHaveLength(1);
				const messageRequests = rpcCommands(commands, "get_subagent_messages");
				expect(messageRequests).toHaveLength(1);
				expect(messageRequests[0]).toMatchObject({ subagentId: "live-agent" });
				expect(messageRequests[0]).not.toHaveProperty("sessionFile");
			} finally {
				await rm(gatePath, { force: true });
				await prompt;
			}
		});
	});

	test("keeps the worker usable when the deployment offers no subagent subscription", async () => {
		await withHarness("no-subagent-subscription", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run a subagent", event => events.push(event));
			expect(events.some(event => event.type === "subagent_start" || event.type === "subagent_end")).toBe(false);
			// The parent's own tool lifecycle still arrives, so only the subagent band is missing.
			expect(events.some(event => event.type === "tool_start" && event.toolName === "task")).toBe(true);
			expect(events.some(event => event.type === "text" && event.text.includes("fixture subagent turn"))).toBe(true);
		});
	});

	test("publishes only a safe skill name as a read tool summary", async () => {
		await withHarness("tool-summary", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("show a skill file", event => events.push(event));
			const toolStart = events.find(event => event.type === "tool_start");
			expect(toolStart).toMatchObject({
				type: "tool_start",
				toolCallId: "fixture-summary-read-1",
				toolName: "read",
				summary: "spec-design",
			});
			expect(toolStart).not.toHaveProperty("args");
			const toolEnd = events.find(event => event.type === "tool_end");
			expect(toolEnd).toMatchObject({
				type: "tool_end",
				toolCallId: "fixture-summary-read-1",
				status: "succeeded",
				summary: "spec-design",
			});
			expect(toolEnd).not.toHaveProperty("result");
			const serialized = JSON.stringify(events);
			expect(serialized).not.toContain("Authorization");
			expect(serialized).not.toContain("SECRET_AUTHORIZATION");
			expect(serialized).not.toContain("SECRET_SUMMARY_SECRET");
			expect(serialized).not.toContain("SECRET_SUMMARY_RESULT");
		});
	});
	test("publishes semantic summaries for special tools without leaking payloads", async () => {
		await withHarness("hub-summary", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("show special tool summaries", event => events.push(event));
			const toolEvents = events.filter(event => event.type === "tool_start" || event.type === "tool_end");
			const summaries = toolEvents.map(event => {
				if (event.type === "tool_start") {
					return { type: event.type, toolName: event.toolName, summary: event.summary };
				}
				return { type: event.type, summary: event.summary };
			});
			expect(summaries).toEqual([
				{ type: "tool_start", toolName: "hub", summary: "IRC → agent-a · 等待回复" },
				{ type: "tool_end", summary: "IRC → agent-a · 等待回复" },
				{ type: "tool_start", toolName: "hub", summary: "IRC ← agent-b" },
				{ type: "tool_end", summary: "IRC ← agent-b" },
				{ type: "tool_start", toolName: "hub", summary: "IRC 收件箱 · 预览" },
				{ type: "tool_end", summary: "IRC 收件箱 · 预览" },
				{ type: "tool_start", toolName: "hub", summary: "IRC 协作代理" },
				{ type: "tool_end", summary: "IRC 协作代理" },
				{ type: "tool_start", toolName: "task", summary: "子代理 · scout" },
				{ type: "tool_end", summary: "子代理 · scout" },
				{ type: "tool_start", toolName: "todo", summary: "任务清单 · 完成" },
				{ type: "tool_end", summary: "任务清单 · 完成" },
				{ type: "tool_start", toolName: "ask", summary: "等待用户回答 · 1 个问题" },
				{ type: "tool_end", summary: "等待用户回答 · 1 个问题" },
			]);
			for (const event of toolEvents) {
				expect(event).not.toHaveProperty("args");
				expect(event).not.toHaveProperty("result");
			}
			const serialized = JSON.stringify(events);
			expect(serialized).not.toContain("SECRET_IRC_MESSAGE");
			expect(serialized).not.toContain("SECRET_IRC_RESULT");
			expect(serialized).not.toContain("SECRET_TASK_PROMPT");
			expect(serialized).not.toContain("SECRET_TASK_RESULT");
			expect(serialized).not.toContain("SECRET_TODO_TASK");
			expect(serialized).not.toContain("SECRET_TODO_RESULT");
			expect(serialized).not.toContain("SECRET_QUESTION");
			expect(serialized).not.toContain("SECRET_ASK_RESULT");
		});
	});

	test("publishes a bounded command summary for command tools without leaking payloads", async () => {
		await withHarness("command-summary", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("run two commands", event => events.push(event));
			const toolEvents = events.filter(event => event.type === "tool_start" || event.type === "tool_end");
			expect(toolEvents.map(event => {
				if (event.type === "tool_start") {
					return { type: event.type, toolName: event.toolName, summary: event.summary };
				}
				return { type: event.type, summary: event.summary };
			})).toEqual([
				{
					type: "tool_start",
					toolName: "bash",
					summary: "set -a && . ./.envrc && set +a && bun run src/cli.ts serve --config…",
				},
				{ type: "tool_end", summary: "set -a && . ./.envrc && set +a && bun run src/cli.ts serve --config…" },
				{
					type: "tool_start",
					toolName: "bash",
					summary: 'grep -rn "tool_execution_start" tests/ | head -20',
				},
				{ type: "tool_end", summary: 'grep -rn "tool_execution_start" tests/ | head -20' },
			]);
			for (const event of toolEvents) {
				expect(event).not.toHaveProperty("args");
				expect(event).not.toHaveProperty("result");
				if (event.summary === undefined) throw new Error("command tool summary was not published");
				expect(event.summary).not.toContain("\n");
			}
			const serialized = JSON.stringify(events);
			expect(serialized).not.toContain("SECRET_COMMAND_CWD");
			expect(serialized).not.toContain("SECRET_COMMAND_ENV");
			expect(serialized).not.toContain("SECRET_COMMAND_RESULT");
		});
	});

	test("maps only successful todo tool details to a typed update", async () => {
		await withHarness("todo-progress", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("show todo progress", event => events.push(event));
			const todoEvents = events.filter(event => event.type === "todo_update");
			const turnStart = events.find(event => event.type === "turn_start");
			const turnEnd = events.find(event => event.type === "turn_end");
			expect(turnStart).toMatchObject({ type: "turn_start", atMs: 3_000 });
			expect(turnEnd).toMatchObject({ type: "turn_end", atMs: expect.any(Number) });
			if (turnStart?.type === "turn_start" && turnEnd?.type === "turn_end") {
				expect(turnStart.turnId).toEqual(expect.anything());
				expect(turnEnd.turnId).toBe(turnStart.turnId);
			}
			expect(todoEvents).toHaveLength(1);
			expect(todoEvents[0]).toEqual({
				type: "todo_update",
				atMs: expect.any(Number),
				op: "init",
				phases: [
					{
						name: "Planning",
						tasks: [
							{ content: "draft plan", status: "completed" },
							{ content: "ship plan", status: "cancelled" },
							{ content: "wait for review", status: "blocked", blocker: "waiting on review" },
						],
					},
				],
			});
			const toolEnd = events.find(event => event.type === "tool_end");
			expect(toolEnd).toMatchObject({
				type: "tool_end",
				toolCallId: "fixture-todo-call-1",
				status: "succeeded",
			});
			const serialized = JSON.stringify(events);
			expect(serialized).not.toContain("SECRET_TODO_ARGUMENTS");
			expect(serialized).not.toContain("SECRET_TODO_TEXT");
			expect(serialized).not.toContain("result");
			expect(serialized).not.toContain("thinking");
			expect(events.some(event => event.type === "run_end")).toBe(false);
		});
	});

	test("does not publish todo phases from a failed todo tool result", async () => {
		await withHarness("todo-failed", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("failed todo progress", event => events.push(event));
			expect(events.filter(event => event.type === "todo_update")).toEqual([]);
			const toolEnd = events.find(event => event.type === "tool_end");
			expect(toolEnd).toMatchObject({
				type: "tool_end",
				toolCallId: "fixture-todo-call-1",
				status: "failed",
				errorCategory: "unknown",
			});
			const serialized = JSON.stringify(events);
			expect(serialized).not.toContain("SECRET_TODO_ARGUMENTS");
			expect(serialized).not.toContain("SECRET_TODO_TEXT");
		});
	});

	test("rejects a terminal agent turn with model stopReason error", async () => {
		await withHarness("model-error", async harness => {
			await expect(harness.worker.prompt("model failure", () => {})).rejects.toThrow(/model.*error|model failure/i);
		});
	});

	test("reassembles a lossless v2 frame larger than the v1 physical limit", async () => {
		await withHarness("v2", async harness => {
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("large output", event => events.push(event));
			const textEvents = events.filter(event => event.type === "text");
			expect(textEvents).toHaveLength(2);
			expect(textEvents[0]?.text.startsWith("fixture-v2-")).toBe(true);
			expect(textEvents[0]?.text.length).toBeGreaterThan(1_000_000);
			expect(textEvents[0]?.final).toBe(false);
			expect(textEvents[1]?.final).toBe(true);
			expect(textEvents[1]?.text).toBe(textEvents[0]?.text);
			expect(textEvents[0]?.messageId).toEqual(expect.any(String));
			expect(textEvents[0]?.messageId).toBe(textEvents[1]?.messageId);
		});
	});

	test("registers host tools as essential before prompting and acknowledges accepted tool results", async () => {
		await withHarness("host-tool", async harness => {
			let receivedArgs: Record<string, unknown> | undefined;
			let receivedToolCallId: string | undefined;
			let acceptedToolCallId: string | undefined;
			const tool: HostTool = {
				name: "fixture_echo",
				description: "Echo a fixture value",
				parameters: { type: "object", properties: { message: { type: "string" } } },
				execute: async (args, _signal, toolCallId) => {
					receivedArgs = args;
					receivedToolCallId = toolCallId;
					return `host result: ${String(args.message)}`;
				},
				onResultAccepted: toolCallId => {
					acceptedToolCallId = toolCallId;
				},
			};
			const context: PromptContext = { tools: [tool] };
			const events: WorkerEvent[] = [];
			await harness.worker.prompt("use host tool", event => events.push(event), context);
			expect(events.some(event => event.type === "text" && event.text.includes("host result:"))).toBe(true);
			const entries = await readLog(harness.logPath);
			const setToolsEntry = entries.find(entry => entry.kind === "command" && (entry.command as LogEntry)?.type === "set_host_tools");
			expect(setToolsEntry).toBeDefined();
			const setTools = setToolsEntry!.command as LogEntry;
			expect(Array.isArray(setTools.tools)).toBe(true);
			expect((setTools.tools as LogEntry[])[0]?.loadMode).toBe("essential");
			expect(commandTypes(entries).indexOf("set_host_tools")).toBeLessThan(commandTypes(entries).indexOf("prompt"));
			const hostResult = entries.find(
				entry => entry.kind === "command" && (entry.command as LogEntry)?.type === "host_tool_result",
			);
			expect(hostResult).toBeDefined();
			expect((hostResult!.command as LogEntry).isError).toBe(false);
			expect(resultTextFromCommand(hostResult!.command)).toContain("host result: hello from fixture");
			// OMP's own call identity rides the frame next to the RPC request id, so a consumer
			// that must survive a restart can key durable state on it.
			expect(receivedToolCallId).toBe("fixture-tool-call-1");
			expect(acceptedToolCallId).toBe(receivedToolCallId);
		});
	});

	test("bridges native rpc-ui ask fields through stable active QuestionDesk identities", async () => {
		await withHarness("native-ask", async harness => {
			const askCalls: Record<string, unknown>[] = [];
			const askCallIds: string[] = [];
			const answers = ["3", "2", "1", "3", "  keep\n the exact text  ", "", "2", "3"];
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user one or more questions",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async (args, _signal, toolCallId) => {
					askCalls.push(args);
					askCallIds.push(toolCallId ?? "");
					const questions = args.questions;
					if (!Array.isArray(questions) || !questions[0] || typeof questions[0] !== "object") {
						throw new Error("ask received no questions");
					}
					const question = questions[0] as LogEntry;
					const answer = answers.shift();
					if (answer === undefined) throw new Error("fixture asked too many questions");
					return JSON.stringify({
						answers: [{
							id: question.id,
							questionId: `stored-${String(question.id)}`,
							answer,
							answeredBy: "member-17",
						}],
					});
				},
			};
			await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });

			expect(askCalls).toHaveLength(8);
			const radio = askCalls[0]?.questions as LogEntry[];
			expect(radio[0]).toMatchObject({
				question: "Choose a numeric value\n\n初始焦点：3. 007",
				multi: false,
				allowFreeText: false,
				options: [
					{ label: "1. 1", description: "first duplicate" },
					{ label: "2. 1", description: "second duplicate" },
					{ label: "3. 007（初始焦点）" },
					{ label: "4. Other（操作）" },
				],
			});
			const checkbox = askCalls[1]?.questions as LogEntry[];
			expect(checkbox[0]).toMatchObject({ multi: false, allowFreeText: false });
			expect(checkbox[0]?.question).toContain("当前勾选：1. A");
			expect((checkbox[0]?.options as LogEntry[]).map(option => option.label)).toEqual([
				"1. A（已选）",
				"2. B",
				"3. Done selecting（操作）",
				"4. Other（操作）",
			]);
			expect(askCalls[4]?.questions).toMatchObject([{
				question: "Enter text",
				defaultValue: "prefilled",
				allowEmpty: true,
			}]);
			expect(askCalls[5]?.questions).toMatchObject([{
				question: "Legacy input\n\nType exact",
				allowEmpty: true,
			}]);
			expect(askCallIds.slice(0, 6)).not.toContain("");
			expect(new Set(askCallIds.slice(0, 6)).size).toBe(6);
			expect(askCallIds[0]).toContain("fixture-native-ask-call-1");
			expect(askCallIds[0]).not.toContain("fixture-native-ui-1");
			expect(askCallIds[0]).not.toBe(askCallIds[6]);
			expect(askCallIds[0]).toBe(askCallIds[7]);
			const entries = await readLog(harness.logPath);
			expect(rpcCommands(entries, "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-1", value: "007" },
				{ type: "extension_ui_response", id: "fixture-native-ui-2", value: "B" },
				{ type: "extension_ui_response", id: "fixture-native-ui-3", value: "A" },
				{ type: "extension_ui_response", id: "fixture-native-ui-4", value: "Done selecting" },
				{ type: "extension_ui_response", id: "fixture-native-ui-5", value: "  keep\n the exact text  " },
				{ type: "extension_ui_response", id: "fixture-native-ui-6", value: "" },
				{ type: "extension_ui_response", id: "fixture-native-ui-7", value: "same" },
				{ type: "extension_ui_response", id: "fixture-native-ui-8", value: "007" },
			]);
		}, { ratchetEnabled: true });
	});
	test("waits for the matching native ask tool start when its first UI request arrives early", async () => {
		await withHarness("native-ask-start-after-ui", async harness => {
			const askCallIds: string[] = [];
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async (args, _signal, toolCallId) => {
					askCallIds.push(toolCallId ?? "");
					const question = (args.questions as LogEntry[])[0]!;
					return JSON.stringify({
						answers: [{ id: question.id, questionId: "stored-race", answer: "1" }],
					});
				},
			};
			await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });

			expect(askCallIds).toEqual(['omp-native-ask:["fixture-native-ask-race-call",0]']);
			const entries = await readLog(harness.logPath);
			expect(rpcCommands(entries, "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-before-start", value: "Production" },
			]);
			const frames = rpcOutputFrames(entries);
			expect(frames.findIndex(frame => frame.type === "extension_ui_request"))
				.toBeLessThan(frames.findIndex(frame => frame.type === "tool_execution_start"));
		}, { ratchetEnabled: true });
	});
	test("binds a resumed native ask UI request without message_end to the subsequent ask start", async () => {
		await withHarness("native-ask-resume-start-after-ui", async harness => {
			const askCallIds: string[] = [];
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async (args, _signal, toolCallId) => {
					askCallIds.push(toolCallId ?? "");
					const question = (args.questions as LogEntry[])[0]!;
					return JSON.stringify({
						answers: [{ id: question.id, questionId: "stored-resume", answer: "1" }],
					});
				},
			};
			await harness.worker.resume(() => {}, { tools: [ask] });

			expect(askCallIds).toEqual(['omp-native-ask:["fixture-native-ask-resume-call",0]']);
			const entries = await readLog(harness.logPath);
			expect(rpcCommands(entries, "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-resume-before-start", value: "Production" },
			]);
			const frames = rpcOutputFrames(entries);
			const startIndex = frames.findIndex(frame => frame.type === "tool_execution_start");
			expect(frames.findIndex(frame => frame.type === "extension_ui_request")).toBeLessThan(startIndex);
			expect(frames.slice(0, startIndex).some(frame => frame.type === "message_end")).toBe(false);
		}, { ratchetEnabled: true });
	});
	test("binds a resumed native ask input without message_end to its subsequent ask start", async () => {
		await withHarness("native-ask-input-resume-start-after-ui", async harness => {
			const exactValue = "  keep this input exactly\n";
			let receivedQuestion: LogEntry | undefined;
			let receivedToolCallId: string | undefined;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async (args, _signal, toolCallId) => {
					receivedQuestion = (args.questions as LogEntry[])[0]!;
					receivedToolCallId = toolCallId;
					return JSON.stringify({
						answers: [{
							id: receivedQuestion.id,
							questionId: "stored-resume-input",
							answer: exactValue,
						}],
					});
				},
			};
			await harness.worker.resume(() => {}, { tools: [ask] });

			expect(receivedQuestion).toMatchObject({
				question: "What should change?",
				defaultValue: "existing value",
				allowEmpty: true,
			});
			expect(receivedToolCallId).toBe('omp-native-ask:["fixture-native-ask-input-resume-call",0]');
			const entries = await readLog(harness.logPath);
			expect(rpcCommands(entries, "extension_ui_response")).toEqual([
				{
					type: "extension_ui_response",
					id: "fixture-native-ui-input-resume-before-start",
					value: exactValue,
				},
			]);
			const frames = rpcOutputFrames(entries);
			const startIndex = frames.findIndex(frame => frame.type === "tool_execution_start");
			expect(frames.findIndex(frame => frame.type === "extension_ui_request")).toBeLessThan(startIndex);
			expect(frames.slice(0, startIndex).some(frame => frame.type === "message_end")).toBe(false);
		}, { ratchetEnabled: true });
	});
	test("binds a resumed input-first ask to the ask call after a sibling read", async () => {
		await withHarness("native-ask-input-multi-start-after-ui", async harness => {
			const exactValue = "  keep this input exactly\n";
			let receivedQuestion: LogEntry | undefined;
			let receivedToolCallId: string | undefined;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async (args, _signal, toolCallId) => {
					receivedQuestion = (args.questions as LogEntry[])[0]!;
					receivedToolCallId = toolCallId;
					return JSON.stringify({
						answers: [{
							id: receivedQuestion.id,
							questionId: "stored-multi-input-resume",
							answer: exactValue,
						}],
					});
				},
			};
			await harness.worker.resume(() => {}, { tools: [ask] });

			expect(receivedQuestion).toMatchObject({
				question: "What should change?",
				defaultValue: "existing value",
				allowEmpty: true,
			});
			expect(receivedToolCallId).toBe('omp-native-ask:["fixture-native-ask-multi-call",0]');
			const entries = await readLog(harness.logPath);
			expect(rpcCommands(entries, "extension_ui_response")).toEqual([
				{
					type: "extension_ui_response",
					id: "fixture-native-ui-input-multi-before-start",
					value: exactValue,
				},
			]);
			const frames = rpcOutputFrames(entries);
			const readStart = frames.findIndex(frame =>
				frame.type === "tool_execution_start" && frame.toolCallId === "fixture-native-read-before-ask-call",
			);
			const readEnd = frames.findIndex(frame =>
				frame.type === "tool_execution_end" && frame.toolCallId === "fixture-native-read-before-ask-call",
			);
			const uiRequest = frames.findIndex(frame =>
				frame.type === "extension_ui_request" && frame.id === "fixture-native-ui-input-multi-before-start",
			);
			const askStart = frames.findIndex(frame =>
				frame.type === "tool_execution_start" && frame.toolName === "ask",
			);
			expect(readStart).toBeGreaterThanOrEqual(0);
			expect(readStart).toBeLessThan(readEnd);
			expect(readEnd).toBeLessThan(uiRequest);
			expect(uiRequest).toBeLessThan(askStart);
		}, { ratchetEnabled: true });
	});
	test("routes early editor and input requests through the matching native ask identity", async () => {
		const cases = [
			{
				scenario: "native-ask-editor-start-after-ui",
				requestId: "fixture-native-editor-before-start",
				toolCallId: "fixture-native-ask-editor-race-call",
				answer: "  edited notes\nexactly  ",
				defaultValue: "existing notes",
			},
			{
				scenario: "native-ask-input-start-after-ui",
				requestId: "fixture-native-input-before-start",
				toolCallId: "fixture-native-ask-input-race-call",
				answer: "",
				defaultValue: "existing notes",
			},
		] as const;
		for (const example of cases) {
			await withHarness(example.scenario, async harness => {
				let receivedQuestion: LogEntry | undefined;
				let receivedToolCallId: string | undefined;
				const ask: HostTool = {
					name: "ask",
					description: "Ask the user",
					parameters: { type: "object", properties: { questions: { type: "array" } } },
					execute: async (args, _signal, toolCallId) => {
						receivedQuestion = (args.questions as LogEntry[])[0]!;
						receivedToolCallId = toolCallId;
						return JSON.stringify({
							answers: [{
								id: receivedQuestion.id,
								questionId: "stored-early-input",
								answer: example.answer,
							}],
						});
					},
				};
				await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });

				expect(receivedToolCallId).toBe(`omp-native-ask:${JSON.stringify([example.toolCallId, 0])}`);
				expect(receivedQuestion).toMatchObject({ defaultValue: example.defaultValue, allowEmpty: true });
				expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
					{ type: "extension_ui_response", id: example.requestId, value: example.answer },
				]);
			}, { ratchetEnabled: true });
		}
	});

	test("routes checkbox Other free text into the following input", async () => {
		await withHarness("native-ask-other", async harness => {
			const askCalls: Record<string, unknown>[] = [];
			const answers = ["custom target", "custom target with edits"];
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async args => {
					askCalls.push(args);
					const questions = args.questions;
					if (!Array.isArray(questions) || !questions[0] || typeof questions[0] !== "object") {
						throw new Error("ask received no questions");
					}
					const answer = answers.shift();
					if (answer === undefined) throw new Error("fixture asked too many questions");
					return JSON.stringify({ answers: [{ id: (questions[0] as LogEntry).id, questionId: "stored", answer }] });
				},
			};
			await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });

			expect(askCalls).toHaveLength(2);
			expect(askCalls[0]?.questions).toMatchObject([{
				multi: false,
				question: "Choose a deployment target\n\n当前勾选：无",
				options: [
					{ label: "1. Production" },
					{ label: "2. Other (type your own)" },
				],
			}]);
			expect((askCalls[0]?.questions as LogEntry[])[0]?.allowFreeText).toBeUndefined();
			expect(askCalls[1]?.questions).toMatchObject([{
				question: "Enter the target",
				defaultValue: "custom target",
				allowEmpty: true,
			}]);
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-other", value: "Other (type your own)" },
				{ type: "extension_ui_response", id: "fixture-native-ui-other-input", value: "custom target with edits" },
			]);
		}, { ratchetEnabled: true });
	});

	test("maps only OMP's disambiguated radio Other row and preserves its custom input", async () => {
		await withHarness("native-ask-radio-other", async harness => {
			const askCalls: Record<string, unknown>[] = [];
			const answers = ["custom target", "custom target with edits"];
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async args => {
					askCalls.push(args);
					const question = (args.questions as LogEntry[])[0]!;
					const answer = answers.shift();
					if (answer === undefined) throw new Error("fixture asked too many questions");
					return JSON.stringify({ answers: [{ id: question.id, questionId: "stored", answer }] });
				},
			};
			await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });

			const question = (askCalls[0]?.questions as LogEntry[])[0]!;
			expect(question.options).toMatchObject([
				{ label: "1. Production（初始焦点）" },
				{ label: "2. Other (type your own) (2)" },
				{ label: "3. Other (type your own)" },
			]);
			expect(question.allowFreeText).toBeUndefined();
			expect(askCalls[1]?.questions).toMatchObject([{
				question: "Enter the target",
				defaultValue: "custom target",
				allowEmpty: true,
			}]);
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-radio-other", value: "Other (type your own)" },
				{ type: "extension_ui_response", id: "fixture-native-ui-radio-other-input", value: "custom target with edits" },
			]);
		}, { ratchetEnabled: true });
	});

	test("requires unchecking an already checked checkbox Other row before entering new custom text", async () => {
		await withHarness("native-ask-other-checked", async harness => {
			const askCalls: Record<string, unknown>[] = [];
			const answers = ["2", "custom target", "final target"];
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async args => {
					askCalls.push(args);
					const question = (args.questions as LogEntry[])[0]!;
					const answer = answers.shift();
					if (answer === undefined) throw new Error("fixture asked too many questions");
					return JSON.stringify({ answers: [{ id: question.id, questionId: "stored", answer }] });
				},
			};
			await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });

			const checked = (askCalls[0]?.questions as LogEntry[])[0]!;
			expect(checked.allowFreeText).toBe(false);
			expect(checked.options).toMatchObject([
				{ label: "1. Production" },
				{ label: "2. Other (type your own)（已选）" },
				{ label: "3. Done selecting（操作）" },
			]);
			expect((askCalls[1]?.questions as LogEntry[])[0]?.allowFreeText).toBeUndefined();
			expect(askCalls[2]?.questions).toMatchObject([{
				question: "Enter the custom value",
				defaultValue: "custom target",
				allowEmpty: true,
			}]);
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-other-checked", value: "Other (type your own)" },
				{ type: "extension_ui_response", id: "fixture-native-ui-other-unchecked", value: "Other (type your own)" },
				{ type: "extension_ui_response", id: "fixture-native-ui-other-reentered", value: "final target" },
			]);
		}, { ratchetEnabled: true });
	});

	test("fails closed for native ask UI requests without a stable tool-call identity", async () => {
		await withHarness("native-ask-unidentified", async harness => {
			let called = false;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async () => {
					called = true;
					return JSON.stringify({ answers: [] });
				},
			};
			await expect(harness.worker.prompt("/native ask", () => {}, { tools: [ask] })).rejects.toThrow();
			expect(called).toBe(false);
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-no-id", cancelled: true },
			]);
		}, { ratchetEnabled: true });
	});
	test("rejects native secret input without exposing it to QuestionDesk", async () => {
		await withHarness("native-ask-secret", async harness => {
			let called = false;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async () => {
					called = true;
					return JSON.stringify({ answers: [] });
				},
			};
			await expect(harness.worker.prompt("/native ask", () => {}, { tools: [ask] })).rejects.toThrow();
			expect(called).toBe(false);
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-secret", cancelled: true },
			]);
		}, { ratchetEnabled: true });
	});

	test("fails closed rather than returning free text when a native select has no Other option", async () => {
		await withHarness("native-ask-no-other", async harness => {
			let receivedQuestion: LogEntry | undefined;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async args => {
					const questions = args.questions as LogEntry[];
					receivedQuestion = questions[0];
					return JSON.stringify({
						answers: [{ id: receivedQuestion?.id, questionId: "stored", answer: "custom value" }],
					});
				},
			};
			await expect(harness.worker.prompt("/native ask", () => {}, { tools: [ask] })).rejects.toThrow();
			expect(receivedQuestion?.allowFreeText).toBe(false);
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-no-other", cancelled: true },
			]);
		}, { ratchetEnabled: true });
	});


	test("native ask cancellation never becomes a value or an approval", async () => {
		await withHarness("native-ask-cancel", async harness => {
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async () => { throw new Error("question cancelled"); },
			};
			await harness.worker.prompt("/native ask", () => {}, { tools: [ask] });
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "fixture-native-ui-cancel", cancelled: true },
			]);
		}, { ratchetEnabled: true });
	});

	test("bridges native ratchet ask and input dialogs through the registered ask tool", async () => {
		await withHarness("ratchet-ask", async harness => {
			const askCalls: Record<string, unknown>[] = [];
			let invocation = 0;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user one or more questions",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async args => {
					askCalls.push(args);
					const questions = args.questions;
					if (!Array.isArray(questions) || !questions[0] || typeof questions[0] !== "object") {
						throw new Error("ask received no questions");
					}
					const question = questions[0] as LogEntry;
					const questionId = typeof question.id === "string" ? question.id : "ratchet-input-revision";
					const answer = invocation++ === 0 ? "3" : "Revise the input to include the dataset context.";
					return JSON.stringify({
						answers: [{
							id: questionId,
							questionId: `stored-${questionId}`,
							answer,
							answeredBy: "member-17",
						}],
					});
				},
			};
			await harness.worker.prompt("/ratchet optimize the evaluation flow", () => {}, { tools: [ask] });

			expect(askCalls).toHaveLength(2);
			const firstQuestions = askCalls[0]?.questions;
			expect(Array.isArray(firstQuestions)).toBe(true);
			expect((firstQuestions as LogEntry[])[0]).toMatchObject({
				id: "ratchet-input",
				question: "Ratchet approval\n\nUse this input for the evaluation?\n\nApprove:\nCurrent input preview\n\nReject:\nRejected input preview",
				options: [
					{ label: "Approve", description: "Continue with the current input." },
					{ label: "Reject", description: "Do not continue with the current input." },
					{ label: "Revise" },
				],
			});
			expect(askCalls[1]).toMatchObject({
				questions: [{ question: "What should change about the input?" }],
			});

			const entries = await readLog(harness.logPath);
			const startup = entries.find(entry => entry.kind === "startup");
			expect(argumentValue(startup?.argv, "--mode")).toBe("rpc-ui");
			expect(argumentValue(startup?.argv, "--config")).toEndWith("/src/omp/ratchet-rpc.yml");
			const registeredTools = rpcCommands(entries, "set_host_tools");
			expect(registeredTools.some(command =>
				Array.isArray(command.tools) && (command.tools as LogEntry[]).some(tool => tool.name === "ask"),
			)).toBe(false);
			const askDialog = rpcCommands(entries, "set_ask_dialog").find(command => command.enabled === true);
			expect(askDialog).toMatchObject({ type: "set_ask_dialog", enabled: true });
			const dialogResponse = rpcOutputFrames(entries).find(frame =>
				frame.type === "response" && frame.command === "set_ask_dialog",
			);
			expect(dialogResponse).toMatchObject({
				success: true,
				data: { enabled: true },
			});
			expect(commandTypes(entries).indexOf("set_host_tools")).toBeLessThan(commandTypes(entries).indexOf("set_ask_dialog"));
			expect(commandTypes(entries).indexOf("set_ask_dialog")).toBeLessThan(commandTypes(entries).indexOf("prompt"));
			expect(entries.find(entry => entry.kind === "prompt")?.message).toBe("/ratchet optimize the evaluation flow");
			expect(rpcCommands(entries, "extension_ui_response")).toEqual([
				{
					type: "extension_ui_response",
					id: "fixture-ratchet-ui-1",
					answers: [{ id: "ratchet-input", selectedOptions: ["Revise"] }],
				},
				{
					type: "extension_ui_response",
					id: "fixture-ratchet-ui-2",
					value: "Revise the input to include the dataset context.",
				},
			]);
		}, { ratchetEnabled: true });
		expect(await readFile(ratchetRpcConfigPath, "utf8")).toContain("ask:\n  timeout: 0");
	});
	test("keeps the ratchet Revise input associated after a passive notify", async () => {
		await withHarness("ratchet-revise-notify", async harness => {
			const askCalls: Record<string, unknown>[] = [];
			let invocation = 0;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object", properties: { questions: { type: "array" } } },
				execute: async args => {
					askCalls.push(args);
					const questions = args.questions;
					if (!Array.isArray(questions) || !questions[0] || typeof questions[0] !== "object") {
						throw new Error("ask received no questions");
					}
					const question = questions[0] as LogEntry;
					return JSON.stringify({
						answers: [{
							id: question.id,
							questionId: `stored-revise-${invocation}`,
							answer: invocation++ === 0 ? "3" : "Revised input",
						}],
					});
				},
			};
			await harness.worker.resume(() => {}, { tools: [ask] });

			expect(askCalls).toHaveLength(2);
			expect(askCalls[1]).toMatchObject({
				questions: [{ question: "What should change about the input?" }],
			});
			expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([
				{
					type: "extension_ui_response",
					id: "fixture-ratchet-ui-1",
					answers: [{ id: "ratchet-input", selectedOptions: ["Revise"] }],
				},
				{
					type: "extension_ui_response",
					id: "fixture-ratchet-ui-2",
					value: "Revised input",
				},
			]);
		}, { ratchetEnabled: true });
	});

	test("does not treat Approve text, Reject, or a cancelled ask as approval", async () => {
		const cases: Array<{
			prompt: string;
			questionId: string;
			answer?: string;
			cancel?: boolean;
			expected: LogEntry;
		}> = [
			{
				prompt: "/ratchet text-approve",
				questionId: "ratchet-text-approval",
				answer: "Approve",
				expected: {
					type: "extension_ui_response",
					id: "fixture-ratchet-ui-1",
					answers: [{ id: "ratchet-text-approval", selectedOptions: [], customInput: "Approve" }],
				},
			},
			{
				prompt: "/ratchet reject",
				questionId: "ratchet-rejection",
				answer: "2",
				expected: {
					type: "extension_ui_response",
					id: "fixture-ratchet-ui-1",
					answers: [{ id: "ratchet-rejection", selectedOptions: ["Reject"] }],
				},
			},
			{
				prompt: "/ratchet cancel",
				questionId: "ratchet-cancellation",
				cancel: true,
				expected: { type: "extension_ui_response", id: "fixture-ratchet-ui-1", cancelled: true },
			},
		];
		for (const example of cases) {
			await withHarness("ratchet-ask", async harness => {
				let askedQuestions: LogEntry[] = [];
				const ask: HostTool = {
					name: "ask",
					description: "Ask the user one or more questions",
					parameters: { type: "object", properties: { questions: { type: "array" } } },
					execute: async args => {
						const questions = args.questions;
						if (!Array.isArray(questions) || !questions[0] || typeof questions[0] !== "object") {
							throw new Error("ask received no questions");
						}
						askedQuestions = questions as LogEntry[];
						if (example.cancel) throw new Error("question cancelled");
						return JSON.stringify({
							answers: [{
								id: example.questionId,
								questionId: `stored-${example.questionId}`,
								answer: example.answer,
								answeredBy: "member-17",
							}],
						});
					},
				};
				const prompt = harness.worker.prompt(example.prompt, () => {}, { tools: [ask] });
				if (example.cancel) await prompt.catch(() => undefined);
				else await prompt;
				expect(askedQuestions[0]?.id).toBe(example.questionId);
				expect(rpcCommands(await readLog(harness.logPath), "extension_ui_response")).toEqual([example.expected]);
			}, { ratchetEnabled: true });
		}
	});

	test("does not send native secret inputs to the chat ask tool", async () => {
		await withHarness("ratchet-ask", async harness => {
			let called = false;
			const ask: HostTool = {
				name: "ask",
				description: "Ask the user",
				parameters: { type: "object" },
				execute: async () => { called = true; return ""; },
			};
			await expect(harness.worker.prompt("/ratchet secret", () => {}, { tools: [ask] })).rejects.toThrow();
			expect(called).toBe(false);
		}, { ratchetEnabled: true });
	});


	test("runs a host tool without a call identity when the native frame carries none", async () => {
		await withHarness(
			"host-tool",
			async harness => {
				let receivedToolCallId: string | undefined | "unset" = "unset";
				const tool: HostTool = {
					name: "fixture_echo",
					description: "Echo a fixture value",
					parameters: { type: "object", properties: { message: { type: "string" } } },
					execute: async (_args, _signal, toolCallId) => {
						receivedToolCallId = toolCallId;
						return "host result: legacy";
					},
				};
				const events: WorkerEvent[] = [];
				await harness.worker.prompt("use host tool", event => events.push(event), { tools: [tool] });
				expect(events.some(event => event.type === "text" && event.text.includes("host result: legacy"))).toBe(true);
				expect(receivedToolCallId).toBeUndefined();
			},
			{ hostToolNoCallId: true },
		);
	});

	test("fails an unknown host tool through an error result instead of hanging", async () => {
		await withHarness("host-unknown", async harness => {
			const prompt = harness.worker.prompt(
				"use missing host tool",
				() => {},
				{ tools: [] },
			);
			await prompt;
			const entries = await readLog(harness.logPath);
			const hostResult = entries.find(
				entry => entry.kind === "command" && (entry.command as LogEntry)?.type === "host_tool_result",
			);
			expect(hostResult).toBeDefined();
			expect((hostResult!.command as LogEntry).isError).toBe(true);
			expect(resultTextFromCommand(hostResult!.command)).toMatch(/unknown|missing|not found/i);
		});
	});

	test("aborts an in-flight host tool when the RPC side cancels it", async () => {
		await withHarness("host-cancel", async harness => {
			let aborted = false;
			const tool: HostTool = {
				name: "fixture_echo",
				description: "Wait until cancelled",
				parameters: { type: "object" },
				execute: async (_args, signal) =>
					await new Promise<string>((_resolve, reject) => {
						if (signal.aborted) {
							aborted = true;
							reject(new Error("host tool cancelled"));
							return;
						}
						signal.addEventListener(
							"abort",
							() => {
								aborted = true;
								reject(new Error("host tool cancelled"));
							},
							{ once: true },
						);
					}),
			};
			const promptResult = harness.worker.prompt("cancel host tool", () => {}, { tools: [tool] }).catch(() => undefined);
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => {
					if (entry.kind !== "out" || !entry.frame || typeof entry.frame !== "object") return false;
					return (entry.frame as LogEntry).type === "host_tool_cancel";
				}),
			);
			await promptResult;
			expect(aborted).toBe(true);
			const entries = await readLog(harness.logPath);
			const hostResult = entries.find(
				entry => entry.kind === "command" && (entry.command as LogEntry)?.type === "host_tool_result",
			);
			expect(hostResult).toBeDefined();
			expect((hostResult!.command as LogEntry).isError).toBe(true);
		});
	});

	test("aborts a host tool signal during worker stop and does not leave the prompt pending", async () => {
		await withHarness("host-stop", async harness => {
			let aborted = false;
			const tool: HostTool = {
				name: "fixture_echo",
				description: "Wait for worker stop",
				parameters: { type: "object" },
				execute: async (_args, signal) =>
					await new Promise<string>((_resolve, reject) => {
						signal.addEventListener(
							"abort",
							() => {
								aborted = true;
								reject(new Error("worker stopped"));
							},
							{ once: true },
						);
					}),
			};
			const prompt = harness.worker.prompt("stop host tool", () => {}, { tools: [tool] }).catch(() => undefined);
			await waitUntil(async () =>
				(await readLog(harness.logPath)).some(entry => {
					if (entry.kind !== "out" || !entry.frame || typeof entry.frame !== "object") return false;
					return (entry.frame as LogEntry).type === "host_tool_call";
				}),
			);
			const stopped = await harness.worker.stop();
			await prompt;
			expect(stopped).toBe(true);
			expect(aborted).toBe(true);
		});
	});

	test("fails closed when a prompt asks for unsupported extension UI", async () => {
		await withHarness("ui", async harness => {
			const result = await Promise.race([
				harness.worker.prompt("interactive operation", () => {}).then(
					() => ({ kind: "resolved" as const }),
					error => ({ kind: "rejected" as const, error }),
				),
				Bun.sleep(500).then(() => ({ kind: "timeout" as const })),
			]);
			expect(result.kind).toBe("rejected");
			if (result.kind === "rejected") expect(result.error).toBeInstanceOf(Error);
		});
	});

	test("stops the whole process group after abort instead of releasing on parent exit", async () => {
		await withHarness("cancel", async harness => {
			const prompt = harness.worker.prompt("long running operation", () => {}).catch(() => undefined);
			await waitUntil(() => existsSync(harness.markerPath));
			const descendantPid = Number(readFileSync(harness.markerPath, "utf8").trim());
			expect(descendantPid).toBeGreaterThan(0);
			expect(processIsAlive(descendantPid)).toBe(true);

			const stopped = await harness.worker.stop();
			expect(stopped).toBe(true);
			await prompt;
			await waitForProcessExit(descendantPid);
			expect(processIsAlive(descendantPid)).toBe(false);
		});
	}, 5_000);

	test("reaps managed descendants when the RPC parent crashes", async () => {
		await withHarness("crash", async harness => {
			const promptResult = harness.worker.prompt("crash now", () => {}).then(
				() => ({ ok: true as const }),
				error => ({ ok: false as const, error }),
			);
			await waitUntil(() => existsSync(harness.markerPath));
			const descendantPid = Number(readFileSync(harness.markerPath, "utf8").trim());
			const result = await promptResult;
			expect(result.ok).toBe(false);
			await waitForProcessExit(descendantPid);
			expect(processIsAlive(descendantPid)).toBe(false);
		});
	}, 5_000);
	test("watchdog reaps the worker group after the actual channel parent dies", async () => {
		const tempDir = await realpath(await mkdtemp(join(tmpdir(), "omp-watchdog-parent-")));
		const markerPath = join(tempDir, "descendant.alive");
		const readyPath = join(tempDir, "parent.ready");
		const processInfoPath = join(tempDir, "worker-process.json");
		const parent = Bun.spawn(
			[
				process.execPath,
				watchdogParentFixturePath,
				"--temp-dir",
				tempDir,
				"--marker",
				markerPath,
				"--ready",
				readyPath,
				"--process-info",
				processInfoPath,
			],
			{ stdin: "ignore", stdout: "ignore", stderr: "ignore" },
		);
		try {
			await waitUntil(() => existsSync(readyPath), 5_000);
			const workerProcess = JSON.parse(readFileSync(processInfoPath, "utf8")) as WorkerProcess;
			const descendantPid = Number(readFileSync(markerPath, "utf8").trim());
			expect(workerProcess.pid).toBeGreaterThan(0);
			expect(workerProcess.pgid).toBeGreaterThan(0);
			expect(descendantPid).toBeGreaterThan(0);
			expect(processIsAlive(workerProcess.pid)).toBe(true);
			expect(processIsAlive(descendantPid)).toBe(true);

			parent.kill("SIGKILL");
			await parent.exited;
			await waitForProcessExit(workerProcess.pid, 5_000);
			await waitForProcessExit(descendantPid, 5_000);
			expect(processIsAlive(workerProcess.pid)).toBe(false);
			expect(processIsAlive(descendantPid)).toBe(false);
			// A failed watchdog argument mapping must not signal this host test
			// process or release an unverified/unknown PID.
			expect(processIsAlive(process.pid)).toBe(true);
		} finally {
			try {
				parent.kill("SIGKILL");
			} catch {
				// The parent may already have been reaped after the assertion.
			}
			await parent.exited.catch(() => {});
			await rm(tempDir, { recursive: true, force: true });
		}
	}, 10_000);

	test("a watchdog that never becomes ready stops the OMP child and fails with bounded detail", async () => {
		// Real clock by design: the worker factory must stop a real OMP child it just spawned once
		// the real watchdog handshake budget expires; fake timers cannot drive a real child.
		const tempDir = await realpath(await mkdtemp(join(tmpdir(), "omp-watchdog-fail-")));
		const logPath = join(tempDir, "fixture.log");
		const pidPath = join(tempDir, "child.pid");
		try {
			let watchdogPid = 0;
			const factory = createWorkerFactory({
				ompCommand: process.execPath,
				extraArgs: [fixturePath, "--fixture-scenario", "normal", "--fixture-log", logPath, "--fixture-pid-out", pidPath],
				startupTimeoutMs: 400,
				cancelTimeoutMs: 500,
				spawnWatchdog: () => {
					const child = Bun.spawn([process.execPath, "-e", "setInterval(() => {}, 1_000);"], {
						stdin: "ignore",
						stdout: "pipe",
						stderr: "pipe",
						detached: true,
					}) as unknown as RpcChild;
					watchdogPid = child.pid;
					return child;
				},
			});
			let failure: unknown;
			try {
				await factory.create({ cwd: tempDir, sessionDir: tempDir, onSpawn: () => {} });
			} catch (error) {
				failure = error;
			}
			expect(failure).toBeInstanceOf(TaskStartupError);
			const startup = failure as TaskStartupError;
			expect(startup.code).toBe("watchdog-unavailable");
			expect(startup.message).toContain("Could not start the OMP parent-death watchdog");
			expect(startup.message).toContain("no ready marker within 400ms");
			// The just-spawned OMP child and the failed watchdog are both reaped.
			await waitUntil(() => existsSync(pidPath), 5_000);
			const workerPid = Number(readFileSync(pidPath, "utf8").trim());
			expect(workerPid).toBeGreaterThan(0);
			await waitForProcessExit(workerPid, 5_000);
			expect(processIsAlive(workerPid)).toBe(false);
			expect(watchdogPid).toBeGreaterThan(0);
			await waitForProcessExit(watchdogPid, 3_000);
			expect(processIsAlive(watchdogPid)).toBe(false);
			const entries = await readLog(logPath);
			expect(entries.some(entry => entry.kind === "prompt")).toBe(false);
		} finally {
			await rm(tempDir, { recursive: true, force: true });
		}
	}, 15_000);

	test("kills a child when durable onSpawn persistence fails and never prompts it", async () => {
		const tempDir = await mkdtemp(join(tmpdir(), "omp-rpc-spawn-failure-"));
		const logPath = join(tempDir, "fixture.log");
		let spawned: WorkerProcess | undefined;
		try {
			const factory = createWorkerFactory({
				ompCommand: process.execPath,
				extraArgs: [fixturePath, "--fixture-scenario", "normal", "--fixture-log", logPath],
				startupTimeoutMs: 2_000,
				cancelTimeoutMs: 500,
			});
			await expect(
				factory.create({
					cwd: tempDir,
					sessionDir: tempDir,
					onSpawn: processInfo => {
						spawned = processInfo;
						throw new Error("fixture persistence failed");
					},
				}),
			).rejects.toThrow("fixture persistence failed");
			expect(spawned?.pid).toBeGreaterThan(0);
			await waitForProcessExit(spawned!.pid);
			const entries = await readLog(logPath);
			expect(entries.some(entry => entry.kind === "prompt")).toBe(false);
		} finally {
			await rm(tempDir, { recursive: true, force: true });
		}
	});

	test("refuses recovery with an unverified identity and leaves the PID untouched", async () => {
		const tempDir = await mkdtemp(join(tmpdir(), "omp-rpc-recover-"));
		try {
			const factory = createWorkerFactory({ ompCommand: process.execPath });
			const recovered = await factory.recover({
				pid: process.pid,
				pgid: process.pid,
				identity: "not-the-current-process-start-identity",
				cwd: tempDir,
			});
			expect(recovered).toBe(false);
			expect(processIsAlive(process.pid)).toBe(true);
		} finally {
			await rm(tempDir, { recursive: true, force: true });
		}
	});

	test("recovers and stops the same process group when its original cwd disappears", async () => {
		await withHarness("cancel", async harness => {
			expect(harness.spawned).toBeDefined();
			const processInfo = harness.spawned!;
			const prompt = harness.worker.prompt("long running operation", () => {}).catch(() => undefined);
			await waitUntil(() => existsSync(harness.markerPath));
			const descendantPid = Number(readFileSync(harness.markerPath, "utf8").trim());
			const movedCwd = `${harness.tempDir}-moved`;
			await rename(harness.tempDir, movedCwd);
			try {
				expect(existsSync(processInfo.cwd)).toBe(false);
				const factory = createWorkerFactory({ ompCommand: process.execPath, cancelTimeoutMs: 800 });
				await expect(factory.recover(processInfo)).resolves.toBe(true);
				await prompt;
				await waitForProcessExit(descendantPid);
				expect(processIsAlive(processInfo.pid)).toBe(false);
				expect(processIsAlive(descendantPid)).toBe(false);
				expect(groupAlive(processInfo.pgid)).toBe(false);
			} finally {
				await rename(movedCwd, harness.tempDir);
			}
		}, { descendantDelayMs: 2_000 });
	});

	test("confirms recovery after the recorded process group has exited", async () => {
		await withHarness("normal", async harness => {
			const processInfo = harness.spawned!;
			await harness.worker.stop();
			await waitForProcessExit(processInfo.pid);
			expect(groupAlive(processInfo.pgid)).toBe(false);
			const factory = createWorkerFactory({ ompCommand: process.execPath });
			await expect(factory.recover({
				...processInfo,
				cwd: join(harness.tempDir, "deleted-cwd"),
			})).resolves.toBe(true);
		});
	});

	test("does not signal a live group when the persisted leader identity differs", async () => {
		await withHarness("normal", async harness => {
			const processInfo = harness.spawned!;
			const factory = createWorkerFactory({ ompCommand: process.execPath });
			await expect(factory.recover({
				...processInfo,
				identity: "reused-pid-identity",
			})).resolves.toBe(false);
			expect(processIsAlive(processInfo.pid)).toBe(true);
			expect(groupAlive(processInfo.pgid)).toBe(true);
		});
	});

	test("confirms the old group is gone without signaling a PID with a different identity", async () => {
		await withHarness("normal", async harness => {
			const previous = harness.spawned!;
			await harness.worker.stop();
			await waitForProcessExit(previous.pid);
			expect(groupAlive(previous.pgid)).toBe(false);
			const factory = createWorkerFactory({ ompCommand: process.execPath });
			const currentProcess = await queryProcess(process.pid);
			expect(currentProcess).toBeDefined();
			await expect(factory.recover({
				...previous,
				pid: process.pid,
			})).resolves.toBe(true);
			expect(processIsAlive(process.pid)).toBe(true);
			await expect(factory.recover({
				...previous,
				pid: process.pid,
				pgid: currentProcess!.pgid,
			})).resolves.toBe(false);
			expect(processIsAlive(process.pid)).toBe(true);
		});
	});
	test("does not settle BTW from its acknowledgement and waits for the complete record answer", async () => {
		await withHarness(
			"normal",
			async harness => {
				let settled = false;
				const result = harness.worker.btw("what is the fixture answer?")
					.then(answer => {
						settled = true;
						return answer;
					})
					.catch(error => {
						settled = true;
						throw error;
					});

				await waitForBtwResponse(harness.logPath);
				expect(settled).toBe(false);
				const frames = rpcOutputFrames(await readLog(harness.logPath));
				const runningIndex = frames.findIndex(
					frame => matchesBtwRecord(frame, record => record.status === "running"),
				);
				const responseIndex = frames.findIndex(
					frame => frame.type === "response" && frame.command === "btw" && frame.success === true,
				);
				expect(runningIndex).toBeGreaterThanOrEqual(0);
				expect(runningIndex).toBeLessThan(responseIndex);
				await expect(result).resolves.toBe("fixture delayed authoritative answer");
				expect(rpcCommands(await readLog(harness.logPath), "btw")).toMatchObject([
					{ type: "btw", question: "what is the fixture answer?" },
				]);
			},
			{ btwScenario: "btw-delayed" },
		);
	});

	test("uses a complete BTW record that arrives before the initial response", async () => {
		await withHarness(
			"normal",
			async harness => {
				await expect(harness.worker.btw("complete before response")).resolves.toBe(
					"fixture terminal-before-response answer",
				);

				const frames = rpcOutputFrames(await readLog(harness.logPath));
				const terminalIndex = frames.findIndex(frame =>
					matchesBtwRecord(
						frame,
						record =>
							record.id === "fixture-btw-1" &&
							record.status === "complete" &&
							record.answer === "fixture terminal-before-response answer",
					),
				);
				const responseIndex = frames.findIndex(
					frame => frame.type === "response" && frame.command === "btw" && frame.success === true,
				);
				expect(terminalIndex).toBeGreaterThanOrEqual(0);
				expect(terminalIndex).toBeLessThan(responseIndex);
			},
			{ btwScenario: "btw-terminal-before-response" },
		);
	});

	test("aborting BTW before the initial response keeps its record correlated through cancellation", async () => {
		await withHarness(
			"normal",
			async harness => {
				const controller = new AbortController();
				const first = harness.worker.btw("abort before start acknowledgement", controller.signal);
				void first.catch(() => {});

				await waitUntil(async () => {
					const frames = rpcOutputFrames(await readLog(harness.logPath));
					return (
						frames.some(frame =>
							matchesBtwRecord(
								frame,
								record => record.id === "fixture-btw-1" && record.status === "running",
							),
						) &&
						!frames.some(frame => frame.type === "response" && frame.command === "btw")
					);
				});
				controller.abort();

				const cancelGatePath = `${harness.logPath}.btw-cancel`;
				await waitUntil(async () => {
					const entries = await readLog(harness.logPath);
					return (
						existsSync(cancelGatePath) &&
						rpcCommands(entries, "btw_cancel").some(command => command.recordId === "fixture-btw-1")
					);
				});
				const gatedEntries = await readLog(harness.logPath);
				expect(rpcCommands(gatedEntries, "btw")).toHaveLength(1);
				expect(
					rpcOutputFrames(gatedEntries).some(
						frame => frame.type === "response" && frame.command === "btw",
					),
				).toBe(false);

				await rm(cancelGatePath, { force: true });
				await expect(first).rejects.toThrow();
				await expect(harness.worker.btw("after cancellation closed")).resolves.toBe(
					"fixture answer to: after cancellation closed",
				);

				const entries = await readLog(harness.logPath);
				expect(rpcCommands(entries, "btw").map(command => command.question)).toEqual([
					"abort before start acknowledgement",
					"after cancellation closed",
				]);
				expect(rpcCommands(entries, "btw_cancel")).toMatchObject([
					{ type: "btw_cancel", recordId: "fixture-btw-1" },
				]);
				const frames = rpcOutputFrames(entries);
				expect(
					frames.some(
						frame =>
							frame.type === "response" &&
							frame.command === "btw" &&
							frame.success === false,
					),
				).toBe(true);
				expect(
					frames.some(frame =>
						matchesBtwRecord(
							frame,
							record => record.id === "fixture-btw-1" && record.status === "cancelled",
						),
					),
				).toBe(true);
			},
			{ btwScenario: "btw-abort-before-response" },
		);
	});
	test("returns a fast authoritative BTW answer without adding it to the active worker event stream", async () => {
		await withHarness(
			"steer",
			async harness => {
				const events: WorkerEvent[] = [];
				const prompt = harness.worker.prompt("start work", event => events.push(event));
				await waitUntil(() => events.some(event => event.type === "text" && event.text === "fixture first turn"));

				let answer: string;
				try {
					answer = await harness.worker.btw("ask beside the current turn");
				} finally {
					await harness.worker.steer("finish the primary turn");
					await prompt;
				}
				expect(answer).toBe("fixture full authoritative answer");

				const visibleText = events.flatMap(event => (event.type === "text" ? [event.text] : []));
				expect(visibleText.join("")).not.toContain(answer);
				expect(visibleText.some(text => text.includes("partial BTW preview"))).toBe(false);
				expect(events.map(event => String(event.type))).not.toContain("btw_record");
				expect(events.map(event => String(event.type))).not.toContain("btw_delta");
				expect(rpcCommands(await readLog(harness.logPath), "btw")).toMatchObject([
					{ type: "btw", question: "ask beside the current turn" },
				]);
			},
			{ btwScenario: "btw-fast" },
		);
	});

	test("ignores unrelated and repeated BTW terminal records while a later question is pending", async () => {
		await withHarness(
			"normal",
			async harness => {
				await expect(harness.worker.btw("first question")).resolves.toBe("fixture answer to: first question");
				await expect(harness.worker.btw("second question")).resolves.toBe("fixture answer to: second question");

				const frames = rpcOutputFrames(await readLog(harness.logPath));
				expect(
					frames.some(frame =>
						matchesBtwRecord(
							frame,
							record => record.id === "fixture-btw-unrelated" && record.status === "complete",
						),
					),
				).toBe(true);
				expect(
					frames.some(
						frame =>
							matchesBtwRecord(
								frame,
								record => record.id === "fixture-btw-1" && record.answer === "stale duplicate terminal",
							),
					),
				).toBe(true);
				expect(rpcCommands(await readLog(harness.logPath), "btw").map(command => command.question)).toEqual([
					"first question",
					"second question",
				]);
			},
			{ btwScenario: "btw-isolation" },
		);
	});

	test("rejects a native BTW busy response instead of returning an answer", async () => {
		await withHarness(
			"normal",
			async harness => {
				await expect(harness.worker.btw("a busy question")).rejects.toThrow();
				expect(rpcCommands(await readLog(harness.logPath), "btw")).toHaveLength(1);
			},
			{ btwScenario: "btw-busy" },
		);
	});

	test("rejects a native terminal BTW failure even after partial answer text", async () => {
		await withHarness(
			"normal",
			async harness => {
				await expect(harness.worker.btw("a question that fails")).rejects.toThrow();
				const frames = rpcOutputFrames(await readLog(harness.logPath));
				expect(
					frames.some(
						frame =>
							matchesBtwRecord(
								frame,
								record =>
									record.status === "error" &&
									record.answer === "partial answer must not be returned",
							),
					),
				).toBe(true);
			},
			{ btwScenario: "btw-native-error" },
		);
	});
	test("rejects an interrupted BTW record instead of returning its partial answer", async () => {
		await withHarness(
			"normal",
			async harness => {
				await expect(harness.worker.btw("an interrupted question")).rejects.toThrow();
				expect(
					rpcOutputFrames(await readLog(harness.logPath)).some(
						frame =>
							matchesBtwRecord(
								frame,
								record =>
									record.status === "interrupted" &&
									record.answer === "interrupted partial answer",
							),
					),
				).toBe(true);
			},
			{ btwScenario: "btw-interrupted" },
		);
	});

	test("aborting an in-flight BTW sends native cancellation and rejects a racing late completion", async () => {
		await withHarness(
			"normal",
			async harness => {
				const controller = new AbortController();
				const pending = harness.worker.btw("cancel this side question", controller.signal);
				void pending.catch(() => {});
				await waitForBtwResponse(harness.logPath);
				controller.abort();

				await expect(pending).rejects.toThrow();
				const commands = rpcCommands(await readLog(harness.logPath), "btw_cancel");
				expect(commands).toHaveLength(1);
				expect(commands[0]).toMatchObject({ type: "btw_cancel", recordId: "fixture-btw-1" });
			},
			{ btwScenario: "btw-abort-race" },
		);
	});

	test("stopping the RPC child rejects its pending BTW waiter", async () => {
		await withHarness(
			"normal",
			async harness => {
				const pending = harness.worker.btw("wait until worker shutdown");
				void pending.catch(() => {});
				await waitForBtwResponse(harness.logPath);
				await harness.worker.stop();

				await expect(pending).rejects.toThrow();
				expect(rpcCommands(await readLog(harness.logPath), "btw")).toHaveLength(1);
				await waitForProcessExit(harness.spawned!.pid);
			},
			{ btwScenario: "btw-hang" },
		);
	});

	test("a crashed RPC child rejects its pending BTW waiter", async () => {
		await withHarness(
			"normal",
			async harness => {
				const pending = harness.worker.btw("wait until worker crash");
				void pending.catch(() => {});
				await waitForBtwResponse(harness.logPath);
				await waitForProcessExit(harness.spawned!.pid);

				await expect(pending).rejects.toThrow();
			},
			{ btwScenario: "btw-crash" },
		);
	});
});

describe("fixture worker resume", () => {
	test("retries through the existing prompt callback and forwards the continued turn", async () => {
		const workers = new FakeWorkerFactory(async ({ emit, text }) => {
			if (text !== "/retry") return;
			emit({ type: "text", messageId: "fixture-resumed", text: "fixture fake resumed", final: true });
		});
		const worker = await workers.create({ cwd: tmpdir(), sessionDir: tmpdir(), onSpawn: () => {} });
		const events: WorkerEvent[] = [];
		await worker.resume(event => events.push(event));
		expect(workers.prompts.map(record => record.text)).toEqual(["/retry"]);
		expect(events).toEqual([
			{ type: "prompt_accepted" },
			{ type: "text", messageId: "fixture-resumed", text: "fixture fake resumed", final: true },
		]);
	});

	test("sends one same-session continuation when the fake retry completes locally", async () => {
		const workers = new FakeWorkerFactory(async ({ emit, text }) => {
			if (text === "/retry") {
				emit({ type: "local_command" });
				return;
			}
			emit({ type: "text", messageId: "fixture-continuation", text: "fixture fake continued", final: true });
		});
		const worker = await workers.create({ cwd: tmpdir(), sessionDir: tmpdir(), onSpawn: () => {} });
		const events: WorkerEvent[] = [];
		await worker.resume(event => events.push(event));
		expect(workers.prompts.map(record => record.text)).toEqual(["/retry", RESUME_CONTINUATION_PROMPT]);
		// The retry dispatch's internal local completion stays internal; only the continuation
		// turn reports its own acceptance and output.
		expect(events).toEqual([
			{ type: "prompt_accepted" },
			{ type: "prompt_accepted" },
			{ type: "text", messageId: "fixture-continuation", text: "fixture fake continued", final: true },
		]);
	});

	test("works with the default handler that never scripts /retry", async () => {
		const cwd = await mkdtemp(join(tmpdir(), "fixture-worker-resume-"));
		try {
			const workers = new FakeWorkerFactory();
			const worker = await workers.create({ cwd, sessionDir: cwd, onSpawn: () => {} });
			const events: WorkerEvent[] = [];
			await worker.resume(event => events.push(event));
			expect(workers.prompts.map(record => record.text)).toEqual(["/retry"]);
			expect(events).toEqual([{ type: "prompt_accepted" }]);
		} finally {
			await rm(cwd, { recursive: true, force: true });
		}
	});
});
