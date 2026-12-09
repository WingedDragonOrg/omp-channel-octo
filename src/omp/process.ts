/**
 * 进程与看门狗:OMP 子进程的身份探测(/bin/ps 快照)、进程组信号、有界等待与强制回收,
 * 以及父进程死亡时终止子进程组的看门狗脚本。这里不解析协议,也不组装 worker。
 */

import { realpathSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { IS_AOT_BINARY } from "../runtime/aot-runtime.ts";
import { workerEnv } from "./profile.ts";
import { failureText } from "../errors.ts";

export type RpcChild = {
	readonly pid: number;
	readonly stdin: {
		write(data: string | Uint8Array): unknown;
		end?: () => unknown;
	};
	readonly stdout: ReadableStream<Uint8Array>;
	readonly stderr: ReadableStream<Uint8Array>;
	readonly exited: Promise<number>;
	kill(signal?: NodeJS.Signals): void;
};

export type ProcessSnapshot = {
	identity: string;
	pgid: number;
};

export type ProcessQueryResult =
	| { readonly kind: "present"; readonly snapshot: ProcessSnapshot }
	| { readonly kind: "absent" }
	| { readonly kind: "unknown" };

export type ProcessGroupMember = {
	pid: number;
	identity: string;
	pgid: number;
};

export const PROCESS_POLL_INTERVAL_MS = 20;
export const PROCESS_QUERY_TIMEOUT_MS = 1_000;
export const SAFE_MIN_PID = 2;

export function isSafeGroupId(pgid: number): boolean {
	return Number.isSafeInteger(pgid) && pgid >= SAFE_MIN_PID && pgid !== process.pid;
}

async function queryPs(args: string[]): Promise<{ output: string; stderr: string; exitCode: number } | undefined> {
	if (process.platform === "win32") return undefined;
	let child: RpcChild;
	try {
		child = Bun.spawn(["/bin/ps", ...args], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		}) as unknown as RpcChild;
	} catch {
		return undefined;
	}
	const query = Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited.catch(() => -1),
	]).then(([output, stderr, exitCode]) => ({ output, stderr, exitCode }), () => undefined);
	const { promise: timedOut, resolve: resolveTimedOut } = Promise.withResolvers<undefined>();
	const timer = setTimeout(() => resolveTimedOut(undefined), PROCESS_QUERY_TIMEOUT_MS);
	const result = await Promise.race([query, timedOut]);
	clearTimeout(timer);
	if (!result) {
		try {
			child.kill("SIGKILL");
		} catch {
			// A timed-out ps process may have exited concurrently.
		}
		await waitForExit(child, 100);
		return undefined;
	}
	return result;
}

export async function queryProcessState(pid: number): Promise<ProcessQueryResult> {
	if (!Number.isSafeInteger(pid) || pid < SAFE_MIN_PID) return { kind: "unknown" };
	const result = await queryPs(["-p", String(pid), "-o", "lstart=", "-o", "pgid="]);
	if (!result || result.stderr.trim().length > 0) return { kind: "unknown" };
	const output = result.output.trim();
	if (output.length === 0) {
		return result.exitCode === 0 || result.exitCode === 1
			? { kind: "absent" }
			: { kind: "unknown" };
	}
	if (result.exitCode !== 0) return { kind: "unknown" };
	const match = output.match(/^(.*?)\s+(\d+)$/s);
	if (!match) return { kind: "unknown" };
	const startTime = match[1];
	const pgidText = match[2];
	if (startTime === undefined || pgidText === undefined) return { kind: "unknown" };
	const pgid = Number(pgidText);
	if (!Number.isSafeInteger(pgid) || pgid < SAFE_MIN_PID) return { kind: "unknown" };
	return { kind: "present", snapshot: { identity: `pid=${pid};start=${startTime.trim()}`, pgid } };
}

export async function queryProcess(pid: number): Promise<ProcessSnapshot | undefined> {
	const result = await queryProcessState(pid);
	return result.kind === "present" ? result.snapshot : undefined;
}

export async function queryProcessGroup(pgid: number): Promise<readonly ProcessGroupMember[] | undefined> {
	if (!isSafeGroupId(pgid)) return undefined;
	const result = await queryPs(["-Ax", "-o", "pid=", "-o", "lstart=", "-o", "pgid="]);
	if (!result || result.exitCode !== 0 || result.stderr.trim().length > 0) return undefined;
	const members: ProcessGroupMember[] = [];
	for (const line of result.output.split(/\r?\n/)) {
		const match = line.trim().match(/^(\d+)\s+(.+?)\s+(\d+)$/);
		if (!match) continue;
		const pid = Number(match[1]);
		const startTime = match[2];
		const memberPgid = Number(match[3]);
		if (
			!Number.isSafeInteger(pid) ||
			pid < SAFE_MIN_PID ||
			startTime === undefined ||
			!Number.isSafeInteger(memberPgid) ||
			memberPgid !== pgid
		) continue;
		members.push({
			pid,
			identity: `pid=${pid};start=${startTime.trim()}`,
			pgid: memberPgid,
		});
	}
	return members;
}

export function processAlive(pid: number): boolean {
	if (!Number.isSafeInteger(pid) || pid < SAFE_MIN_PID) return false;
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		if (error && typeof error === "object" && "code" in error && error.code === "EPERM") return true;
		return false;
	}
}

export function groupAlive(pgid: number): boolean {
	if (!isSafeGroupId(pgid)) return false;
	try {
		process.kill(-pgid, 0);
		return true;
	} catch (error) {
		return typeof error === "object" && error !== null && "code" in error && error.code === "EPERM";
	}
}

export function signalGroup(pgid: number, signal: NodeJS.Signals): boolean {
	if (process.platform === "win32" || !isSafeGroupId(pgid)) return false;
	try {
		process.kill(-pgid, signal);
		return true;
	} catch {
		return false;
	}
}

export async function waitForExit(child: RpcChild, timeoutMs: number): Promise<boolean> {
	let timer: NodeJS.Timeout;
	const timeout = new Promise<boolean>(resolve => {
		timer = setTimeout(() => resolve(false), Math.max(0, timeoutMs));
	});
	const exited = child.exited.then(
		() => true,
		() => true,
	);
	const result = await Promise.race([exited, timeout]);
	clearTimeout(timer!);
	return result;
}

export async function waitForGroupGone(pgid: number, timeoutMs: number): Promise<boolean> {
	if (!isSafeGroupId(pgid)) return false;
	const deadline = Date.now() + Math.max(0, timeoutMs);
	while (groupAlive(pgid) && Date.now() < deadline) await Bun.sleep(PROCESS_POLL_INTERVAL_MS);
	return !groupAlive(pgid);
}

export async function terminateProcessGroup(pgid: number, cancelTimeoutMs: number): Promise<boolean> {
	if (process.platform === "win32" || !isSafeGroupId(pgid)) return false;
	signalGroup(pgid, "SIGTERM");
	if (await waitForGroupGone(pgid, cancelTimeoutMs)) return true;
	signalGroup(pgid, "SIGKILL");
	return waitForGroupGone(pgid, Math.min(1_000, cancelTimeoutMs));
}
/**
 * Terminates a recovered group only while a process observed in its initial membership snapshot
 * still proves that this is the same group. This also permits escalation after the leader exits.
 */
export async function terminateVerifiedProcessGroup(
	pid: number,
	pgid: number,
	identity: string,
	cancelTimeoutMs: number,
): Promise<boolean> {
	if (process.platform === "win32" || !Number.isSafeInteger(pid) || pid < SAFE_MIN_PID || !isSafeGroupId(pgid)) {
		return false;
	}
	const initialMembers = await queryProcessGroup(pgid);
	if (!initialMembers?.some(member => member.pid === pid && member.identity === identity)) return false;
	const originalMemberRemains = async (): Promise<boolean> => {
		const currentMembers = await queryProcessGroup(pgid);
		return currentMembers?.some(current =>
			initialMembers.some(original => original.pid === current.pid && original.identity === current.identity),
		) ?? false;
	};
	const groupAndOwnerGone = async (): Promise<boolean> => {
		if (groupAlive(pgid)) return false;
		const snapshot = await queryProcess(pid);
		if (snapshot) return snapshot.identity !== identity;
		return !processAlive(pid);
	};
	if (!(await originalMemberRemains())) return groupAndOwnerGone();
	signalGroup(pgid, "SIGTERM");
	if (await waitForGroupGone(pgid, cancelTimeoutMs)) return groupAndOwnerGone();
	if (!(await originalMemberRemains())) return groupAndOwnerGone();
	signalGroup(pgid, "SIGKILL");
	if (!(await waitForGroupGone(pgid, Math.min(1_000, cancelTimeoutMs)))) return false;
	return groupAndOwnerGone();
}
export async function terminateOwnedProcess(child: RpcChild, pgid: number, cancelTimeoutMs: number): Promise<boolean> {
	const safeGroup = process.platform !== "win32" && isSafeGroupId(pgid);
	if (safeGroup) signalGroup(pgid, "SIGTERM");
	else {
		try {
			child.kill("SIGTERM");
		} catch {
			// The child may have exited between the identity check and this call.
		}
	}
	await waitForExit(child, cancelTimeoutMs);
	let groupStopped = safeGroup ? await waitForGroupGone(pgid, cancelTimeoutMs) : process.platform === "win32" && !processAlive(child.pid);
	if (!groupStopped) {
		if (safeGroup) signalGroup(pgid, "SIGKILL");
		try {
			child.kill("SIGKILL");
		} catch {
			// Already exited is acceptable; group verification below is decisive.
		}
		await waitForExit(child, Math.min(1_000, cancelTimeoutMs));
		groupStopped = safeGroup
			? await waitForGroupGone(pgid, Math.min(1_000, cancelTimeoutMs))
			: process.platform === "win32" && !processAlive(child.pid);
	}
	return groupStopped;
}

/** Line the watchdog writes once it is running; the parent waits for it after spawn. */
export const WATCHDOG_READY_MARKER = "__omp_watchdog_ready__";
/**
 * How long the watchdog may take to write its ready marker. The factory passes the worker
 * startup budget through, so a loaded host that slows a cold Bun start gets the same allowance
 * for the watchdog as for the OMP child; the wait is still bounded and a real timeout fails.
 */
export const DEFAULT_WATCHDOG_READY_TIMEOUT_MS = 30_000;
/** Head of stderr kept for a failed watchdog start; the drain keeps reading so the pipe never backpressures. */
const WATCHDOG_STDERR_CAPTURE_CHARS = 1_024;
/** Rolling stdout window; the marker is short, so a doubled window cannot cut a split marker. */
const READY_TAIL_CHARS = WATCHDOG_READY_MARKER.length * 2;
/** Bounded wait for a killed watchdog to actually exit, so a failure leaves no child behind. */
const WATCHDOG_SHUTDOWN_GRACE_MS = 1_000;
/** After the watchdog's stdout closes, its exit status almost always settles immediately. */
const WATCHDOG_EXIT_SETTLE_MS = 500;

export type WatchdogFailureReason = "unsupported-platform" | "spawn-failed" | "exited" | "read-failed" | "timeout";

export type WatchdogStartResult =
	| { readonly ok: true; readonly watchdog: RpcChild }
	| { readonly ok: false; readonly reason: WatchdogFailureReason; readonly detail: string };

function spawnWatchdogProcess(
  childPid: number,
  workerPgid: number,
  parentIdentity: string,
  killGraceMs: number,
  terminateOnWorkerExit: boolean,
): RpcChild {
  const env = workerEnv();
  // The watchdog must outlive its parent to terminate the guarded process group.
  delete env.BUN_FEATURE_FLAG_NO_ORPHANS;
  const watchdogArgs = [
    String(process.pid),
    String(childPid),
    String(workerPgid),
    parentIdentity,
    String(killGraceMs),
    String(terminateOnWorkerExit),
  ];
  const command = IS_AOT_BINARY
    ? [resolve(dirname(realpathSync(process.execPath)), "oco-watchdog"), ...watchdogArgs]
    : [process.execPath, resolve(import.meta.dir, "watchdog-entry.ts"), ...watchdogArgs];
  return Bun.spawn(command, {
    stdin: "ignore",
    env,
    stdout: "pipe",
    stderr: "pipe",
    detached: true,
  }) as unknown as RpcChild;
}

/**
 * Drains a child stream to EOF keeping at most `maxChars` head characters. The stream is read
 * to completion regardless, so a chatty failing child can never wedge on a full pipe.
 */
async function drainBounded(stream: ReadableStream<Uint8Array>, maxChars: number): Promise<string> {
	const reader = stream.getReader();
	const decoder = new TextDecoder();
	let text = "";
	try {
		for (;;) {
			const { done, value } = await reader.read();
			if (done) break;
			if (value && text.length < maxChars) {
				text = (text + decoder.decode(value, { stream: true })).slice(0, maxChars);
			}
		}
	} catch {
		// Diagnostic capture is best effort; whatever was collected before the error is used.
	}
	return text;
}

export async function createWatchdog(
  childPid: number,
  workerPgid: number,
  parentIdentity: string,
  readyTimeoutMs: number = DEFAULT_WATCHDOG_READY_TIMEOUT_MS,
  spawnWatchdog?: () => RpcChild,
  killGraceMs: number = 10_000,
  /** Worktrunk cleanup outlives its leader, so only its watchdog disables this check. */
  terminateOnWorkerExit: boolean = true,
): Promise<WatchdogStartResult> {
	if (process.platform === "win32") {
		return { ok: false, reason: "unsupported-platform", detail: "parent-death watchdog is not available on this platform" };
	}
	let watchdog: RpcChild;
	try {
    watchdog =
      spawnWatchdog === undefined
        ? spawnWatchdogProcess(childPid, workerPgid, parentIdentity, killGraceMs, terminateOnWorkerExit)
        : spawnWatchdog();
	} catch (error) {
		return { ok: false, reason: "spawn-failed", detail: `spawn failed: ${failureText(error, "unknown spawn error")}` };
	}
	const stderrDrain = drainBounded(watchdog.stderr, WATCHDOG_STDERR_CAPTURE_CHARS);
	const fail = async (reason: WatchdogFailureReason, detail: string): Promise<WatchdogStartResult> => {
		try {
			watchdog.kill("SIGKILL");
		} catch {
			// The watchdog may have exited between the observation and this cleanup.
		}
		await waitForExit(watchdog, WATCHDOG_SHUTDOWN_GRACE_MS);
		const stderr = failureText(await Promise.race([stderrDrain, Bun.sleep(150).then(() => "")]), "");
		return { ok: false, reason, detail: stderr.length > 0 ? `${detail}; stderr: ${stderr}` : detail };
	};
	const stdoutReader = watchdog.stdout.getReader();
	const decoder = new TextDecoder();
	let tail = "";
	const readyLoop = (async (): Promise<"ready" | "ended" | "read-failed"> => {
		try {
			for (;;) {
				const { done, value } = await stdoutReader.read();
				if (done) return "ended";
				if (value && value.byteLength > 0) {
					tail = (tail + decoder.decode(value, { stream: true })).slice(-READY_TAIL_CHARS);
					if (tail.includes(WATCHDOG_READY_MARKER)) return "ready";
				}
			}
		} catch {
			return "read-failed";
		}
	})();
	const readyObservation = readyLoop.then(kind => ({ kind }));
	const exitObservation = watchdog.exited.then(
		code => ({ kind: "exited" as const, code }),
		() => ({ kind: "exited" as const, code: -1 }),
	);
	let timer: NodeJS.Timeout | undefined;
	const timeoutObservation = new Promise<{ kind: "timeout" }>(resolve => {
		timer = setTimeout(() => resolve({ kind: "timeout" }), Math.max(1, readyTimeoutMs));
	});
	const observation = await Promise.race([readyObservation, exitObservation, timeoutObservation]);
	clearTimeout(timer);
	switch (observation.kind) {
		case "ready":
			await stdoutReader.cancel().catch(() => {});
			return { ok: true, watchdog };
		case "exited":
			return fail("exited", `exited with code ${observation.code} before ready`);
		case "ended": {
			if (await waitForExit(watchdog, WATCHDOG_EXIT_SETTLE_MS)) {
				const code = await watchdog.exited.catch(() => -1);
				return fail("exited", `stdout closed before ready (exit code ${code})`);
			}
			return fail("exited", "stdout closed before ready");
		}
		case "read-failed":
			return fail("read-failed", "stdout read failed");
		case "timeout":
			return fail("timeout", `no ready marker within ${Math.max(1, readyTimeoutMs)}ms`);
	}
}
export function stopWatchdog(watchdog: RpcChild | undefined): void {
	if (!watchdog) return;
	try {
		watchdog.kill("SIGTERM");
	} catch {
		// The watchdog normally exits itself when the worker group is gone.
	}
}
