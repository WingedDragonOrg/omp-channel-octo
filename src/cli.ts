#!/usr/bin/env bun
import { Database } from "bun:sqlite";
import { constants as fsConstants, existsSync, realpathSync } from "node:fs";
import { access, mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, normalize, relative, resolve, sep } from "node:path";
import { createOctoTransport } from "./octo/index.ts";
import { createDiscoveryRemote } from "./discovery/remote.ts";
import { createOctoCliCredentialProvisioner } from "./runtime/octo-cli.ts";
import { createWorkerFactory } from "./omp/index.ts";
import { IS_AOT_BINARY } from "./runtime/aot-runtime.ts";
import { DEFAULT_WATCHDOG_READY_TIMEOUT_MS } from "./omp/process.ts";
import { createLoopReadPort } from "./loop/api.ts";
import {
  DEFAULT_CONFIG_PATH,
  ensureStateDirectory,
  loadConfig,
  parseConfig,
  ocoLogsDir,
  resolveConfigPath,
  toCoreConfig,
} from "./runtime/config.ts";
import { createAllowlistWriteback } from "./runtime/config-writeback.ts";
import {
  DEFAULT_LAUNCHD_LABEL,
  DEFAULT_LAUNCHD_PLIST_PATH,
  installLaunchdPlist,
  uninstallLaunchdPlist,
} from "./runtime/launchd.ts";
import {
  DEFAULT_LOG_TAIL_LINES,
  ensureLogsDirectory,
  followLog,
  installLogTee,
  newestLogFile,
  pruneLogFiles,
  readLogTail,
  type LogTee,
} from "./runtime/logs.ts";
import { prepareStateMigration } from "./runtime/state-migration.ts";
import {
  quiesceLegacyChannels,
  type LegacyContenderScanInput,
  type LegacyContenderScanResult,
  type LegacyTakeoverDependencies,
  type LegacySupervisorProgramResolution,
} from "./runtime/legacy-takeover.ts";
import { createBotRegistrationGuard, registrationFingerprint } from "./runtime/registration-guard.ts";
import { createSupervisorClient, type SupervisorClient, type SupervisorProgram, type SupervisorTarget } from "./runtime/supervisor.ts";
import { startStatusServer, type StatusServer } from "./status/server.ts";
import { createChannelService } from "./service.ts";
import { createWorktreePort } from "./workspace/worktree.ts";
import type { BotRegistrationLock, ChannelService, OmpWorker } from "./contracts.ts";

/** The checkout this CLI runs from; supervisor detection is scoped to it. */
const CHECKOUT_ROOT = IS_AOT_BINARY ? dirname(realpathSync(process.execPath)) : dirname(import.meta.dir);
const PROGRAM_NAMES: Record<string, true> = { oco: true, "omp-channel-octo": true };
const AOT_CLI_PATH = IS_AOT_BINARY ? realpathSync(process.execPath) : undefined;
type LegacyProcessRecord = {
  uid: number;
  pid: number;
  identity: string;
  command: string;
};
type LegacyContenderScanner = (
  input: LegacyContenderScanInput,
) => Promise<LegacyContenderScanResult>;

type PsExecution =
  | { kind: "completed"; code: number; stdout: string; stderr: string }
  | { kind: "timeout"; timeoutMs: number }
  | { kind: "spawn-error" }
  | { kind: "unsupported" };

type PsChild = {
  stdout: ReadableStream<Uint8Array>;
  stderr: ReadableStream<Uint8Array>;
  exited: Promise<number>;
  exitCode: number | null;
  signalCode: string | null;
  kill(signal: "SIGKILL"): void;
};

type PsSpawner = (args: readonly string[]) => PsChild;

const DEFAULT_PROCESS_SCAN_TIMEOUT_MS = DEFAULT_WATCHDOG_READY_TIMEOUT_MS;
const LEGACY_APP_VERBS: Record<string, true> = {
  check: true,
  run: true,
  serve: true,
  start: true,
};
const SHELL_INTERPRETERS: Record<string, true> = {
  bash: true,
  dash: true,
  sh: true,
  zsh: true,
};

const spawnPs: PsSpawner = args => Bun.spawn(["/bin/ps", ...args], {
  stdin: "ignore",
  stdout: "pipe",
  stderr: "pipe",
});

export async function runPs(
  args: readonly string[],
  timeoutMs = DEFAULT_PROCESS_SCAN_TIMEOUT_MS,
  spawn: PsSpawner = spawnPs,
): Promise<PsExecution> {
  if (process.platform === "win32") return { kind: "unsupported" };
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) return { kind: "timeout", timeoutMs };
  let child: PsChild | undefined;
  try {
    child = spawn(args);
    const output = Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ]).then(([stdout, stderr, code]) => ({ stdout, stderr, code }));
    const { promise: timeout, resolve: resolveTimeout } = Promise.withResolvers<undefined>();
    const timer = setTimeout(() => resolveTimeout(undefined), timeoutMs);
    try {
      const result = await Promise.race([output, timeout]);
      if (result === undefined) {
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        await child.exited;
        return { kind: "timeout", timeoutMs };
      }
      return { kind: "completed", code: result.code, stdout: result.stdout, stderr: result.stderr };
    } finally {
      clearTimeout(timer);
    }
  } catch {
    if (child !== undefined && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await child.exited;
    }
    return { kind: "spawn-error" };
  }
}

function parseProcessTable(output: string): LegacyProcessRecord[] | undefined {
  const effectiveUid = typeof process.geteuid === "function" ? process.geteuid() : undefined;
  if (effectiveUid === undefined) return undefined;
  const records: LegacyProcessRecord[] = [];
  const seenPids = new Set<number>();
  let current: LegacyProcessRecord | undefined;
  for (const line of output.split(/\r?\n/u)) {
    if (line.length === 0) {
      if (current !== undefined) current.command += "\n";
      continue;
    }
    const match = /^\s*(\d+)\s+(\d+)\s+(\S+\s+\S+\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+\d{4})\s+(.*)$/u.exec(line);
    if (match !== null) {
      if (current !== undefined) records.push(current);
      const uid = Number(match[1]);
      const pid = Number(match[2]);
      const start = match[3]?.trim();
      if (!Number.isSafeInteger(uid) || !Number.isSafeInteger(pid) || start === undefined || start.length === 0) {
        return undefined;
      }
      if (seenPids.has(pid)) return undefined;
      seenPids.add(pid);
      current = { uid, pid, identity: `pid=${pid};start=${start}`, command: match[4] ?? "" };
      continue;
    }
    if (current === undefined) {
      if (line.trim().length > 0) return undefined;
      continue;
    }
    current.command += `\n${line}`;
  }
  if (current !== undefined) records.push(current);
  return records.filter(record => record.uid === effectiveUid);
}

function splitCommandLine(command: string, allowIncomplete = false): string[] | undefined {
  const words: string[] = [];
  let word = "";
  let quote: "'" | '"' | undefined;
  let escaped = false;
  for (const character of command) {
    if (escaped) {
      word += character;
      escaped = false;
      continue;
    }
    if (character === "\\" && quote !== "'") {
      escaped = true;
      continue;
    }
    if (quote !== undefined) {
      if (character === quote) quote = undefined;
      else word += character;
      continue;
    }
    if (character === "'" || character === '"') {
      quote = character;
      continue;
    }
    if (/\s/u.test(character)) {
      if (word.length > 0) words.push(word);
      word = "";
    } else {
      word += character;
    }
  }
  if ((quote !== undefined || escaped) && !allowIncomplete) return undefined;
  if (word.length > 0) words.push(word);
  return words;
}

const BUN_VALUE_OPTIONS = new Set([
  "--conditions",
  "--cwd",
  "--define",
  "--env-file",
  "--external",
  "--package",
  "--preload",
  "--target",
  "--tsconfig-override",
  "-r",
]);
const BUN_FLAG_OPTIONS = new Set([
  "--bun",
  "--development",
  "--frozen-lockfile",
  "--hot",
  "--no-clear-screen",
  "--no-install",
  "--no-save",
  "--prefer-offline",
  "--production",
  "--silent",
  "--smol",
  "--watch",
]);

function commandExecutableIndex(words: string[]): number | undefined {
  let index = 0;
  while (index < words.length) {
    const word = words[index]!;
    const name = basename(word);
    if (name === "env") {
      index += 1;
      while (index < words.length) {
        const option = words[index]!;
        if (/^[A-Za-z_][A-Za-z0-9_]*=/u.test(option)) {
          index += 1;
          continue;
        }
        if (["-i", "-0", "--ignore-environment", "--null"].includes(option)) {
          index += 1;
          continue;
        }
        if (option === "-u" || option === "--unset") {
          index += 2;
          continue;
        }
        if (option.startsWith("--unset=")) {
          index += 1;
          continue;
        }
        if (option === "--") {
          index += 1;
          break;
        }
        if (option.startsWith("-")) return undefined;
        break;
      }
      continue;
    }
    if (word === "exec") {
      index += 1;
      while (index < words.length) {
        const option = words[index]!;
        if (option === "--") {
          index += 1;
          break;
        }
        if (option === "-a" || option === "--argv0") {
          index += 2;
          continue;
        }
        if (option.startsWith("-")) {
          index += 1;
          continue;
        }
        break;
      }
      continue;
    }
    if (name === "nohup" || name === "command") {
      index += 1;
      if (words[index] === "--") index += 1;
      continue;
    }
    if (/^[A-Za-z_][A-Za-z0-9_]*=/u.test(word)) {
      index += 1;
      continue;
    }
    return index;
  }
  return undefined;
}

function shellCommandArgument(words: string[], executableIndex: number): string | undefined {
  for (let index = executableIndex + 1; index < words.length; index += 1) {
    const argument = words[index]!;
    if (argument === "--command") return words[index + 1];
    if (argument.startsWith("--command=")) return argument.slice("--command=".length);
    if (/^-[A-Za-z]*c[A-Za-z]*$/u.test(argument)) return words[index + 1];
  }
  return undefined;
}

function commandWordSets(command: string): string[][] | undefined {
  const first = splitCommandLine(command);
  if (first === undefined) return undefined;
  const sets = [first];
  for (let index = 0; index < sets.length; index += 1) {
    const words = sets[index]!;
    const executableIndex = commandExecutableIndex(words);
    if (executableIndex === undefined || SHELL_INTERPRETERS[basename(words[executableIndex]!)] !== true) {
      continue;
    }
    const commandArgument = shellCommandArgument(words, executableIndex);
    if (commandArgument === undefined) continue;
    const nested = splitCommandLine(commandArgument);
    if (nested === undefined) return undefined;
    sets.push(nested);
  }
  return sets;
}

function isChannelAotExecutable(path: string): boolean {
  if (!isAbsolute(path)) return false;
  try {
    const executable = realpathSync(path);
    const versionDirectory = dirname(executable);
    const versionId = basename(versionDirectory);
    return basename(dirname(versionDirectory)) === "versions"
      && /^[a-f0-9]{64}$/u.test(versionId)
      && existsSync(join(versionDirectory, "aot-manifest.json"))
      && existsSync(join(versionDirectory, "oco-agent-runtime"))
      && existsSync(join(versionDirectory, "oco-watchdog"));
  } catch {
    return false;
  }
}

function isAotExecutableWithinHome(path: string, home: string): boolean {
  if (!isChannelAotExecutable(path)) return false;
  try {
    const relativePath = relative(realpathSync(home), realpathSync(path));
    return relativePath === ""
      || (
        !isAbsolute(relativePath)
        && relativePath !== ".."
        && !relativePath.startsWith(`..${sep}`)
      );
  } catch {
    return false;
  }
}
function isChannelProgram(token: string): boolean {
  return token === "src/cli.ts"
    || token.endsWith("/src/cli.ts")
    || token === AOT_CLI_PATH
    || PROGRAM_NAMES[basename(token)] === true
    || isChannelAotExecutable(token);
}

function isBunExecutable(token: string): boolean {
  return ["bun", "bunx"].includes(basename(token));
}

function bunScriptIndex(words: string[], executableIndex: number): number | undefined {
  for (let index = executableIndex + 1; index < words.length;) {
    const argument = words[index]!;
    if (argument === "run" || argument === "x") {
      index += 1;
      continue;
    }
    if (["-e", "--eval", "-p", "--print"].includes(argument)) return undefined;
    if (argument === "--") return index + 1 < words.length ? index + 1 : undefined;
    if (argument.startsWith("-")) {
      const option = argument.includes("=") ? argument.slice(0, argument.indexOf("=")) : argument;
      if (BUN_VALUE_OPTIONS.has(option)) {
        index += argument.includes("=") ? 1 : 2;
        continue;
      }
      if (BUN_FLAG_OPTIONS.has(argument)) {
        index += 1;
        continue;
      }
      return undefined;
    }
    return index;
  }
  return undefined;
}

function isBunChannelEntry(token: string): boolean {
  return token === "src/cli.ts"
    || token.endsWith("/src/cli.ts")
    || PROGRAM_NAMES[basename(token)] === true;
}

function shellScriptIndex(words: string[], executableIndex: number): number | undefined {
  if (SHELL_INTERPRETERS[basename(words[executableIndex]!)] !== true) return undefined;
  for (let index = executableIndex + 1; index < words.length; index += 1) {
    const argument = words[index]!;
    if (
      argument === "--command"
      || argument.startsWith("--command=")
      || /^-[A-Za-z]*c[A-Za-z]*$/u.test(argument)
    ) {
      return undefined;
    }
    if (!argument.startsWith("-")) return index;
  }
  return undefined;
}

function findChannelInvocation(
  sets: string[][],
): { words: string[]; programIndex: number } | undefined | null {
  const matches: Array<{ words: string[]; programIndex: number }> = [];
  for (const words of sets) {
    const executableIndex = commandExecutableIndex(words);
    if (executableIndex === undefined) continue;
    const executable = words[executableIndex]!;
    let programIndex: number | undefined;
    if (isChannelProgram(executable)) {
      programIndex = executableIndex;
    } else if (isBunExecutable(executable)) {
      const scriptIndex = bunScriptIndex(words, executableIndex);
      if (scriptIndex !== undefined && isBunChannelEntry(words[scriptIndex]!)) {
        programIndex = scriptIndex;
      }
    } else {
      const scriptIndex = shellScriptIndex(words, executableIndex);
      if (scriptIndex !== undefined && isChannelProgram(words[scriptIndex]!)) {
        programIndex = scriptIndex;
      }
    }
    if (programIndex === undefined) continue;
    let verb: string | undefined;
    for (let argumentIndex = programIndex + 1; argumentIndex < words.length; argumentIndex += 1) {
      const argument = words[argumentIndex]!;
      if (argument === "--config") {
        argumentIndex += 1;
        continue;
      }
      if (argument.startsWith("-")) continue;
      verb = argument;
      break;
    }
    if (verb !== undefined && LEGACY_APP_VERBS[verb] === true) {
      matches.push({ words, programIndex });
    }
  }
  if (matches.length > 1) return null;
  return matches[0];
}

function fixtureCliInvocation(
  sets: string[][],
  processHomeScope: string,
): { words: string[]; programIndex: number } | undefined | null {
  const runnerPath = normalize(join(CHECKOUT_ROOT, "tests", "fixtures", "cli-runner.ts"));
  const expectedHome = normalize(processHomeScope);
  for (const words of sets) {
    const executableIndex = commandExecutableIndex(words);
    if (executableIndex === undefined || !isBunExecutable(words[executableIndex]!)) continue;
    const scriptIndex = bunScriptIndex(words, executableIndex);
    if (scriptIndex === undefined) continue;
    const script = words[scriptIndex]!;
    const scriptPath = normalize(isAbsolute(script) ? script : resolve(CHECKOUT_ROOT, script));
    if (scriptPath !== runnerPath || normalize(words[scriptIndex + 1] ?? "") !== expectedHome) continue;
    const appWords = [
      ...words.slice(0, scriptIndex),
      join(CHECKOUT_ROOT, "src", "cli.ts"),
      ...words.slice(scriptIndex + 2),
    ];
    const invocation = findChannelInvocation([appWords]);
    if (invocation !== undefined) return invocation;
  }
  return undefined;
}

function channelInvocation(
  command: string,
  processHomeScope?: string,
): { words: string[]; programIndex: number } | undefined | null {
  const sets = commandWordSets(command);
  if (sets !== undefined) {
    const invocation = findChannelInvocation(sets);
    if (invocation !== undefined || processHomeScope === undefined) return invocation;
    return fixtureCliInvocation(sets, processHomeScope);
  }
  const partial = splitCommandLine(command, true);
  if (partial === undefined) return undefined;
  const invocation = findChannelInvocation([partial]);
  if (invocation !== undefined) return null;
  return processHomeScope === undefined
    ? undefined
    : fixtureCliInvocation([partial], processHomeScope) === undefined ? undefined : null;
}

function parseProcessHome(command: string): string | undefined {
  const matches = [...command.matchAll(/(?:^|\s)HOME=([\s\S]*?)(?=\s[A-Za-z_][A-Za-z0-9_]*=|$)/gu)];
  const home = matches.at(-1)?.[1]?.trim();
  if (home === undefined || !isAbsolute(home) || /[\r\n]/u.test(home)) return undefined;
  return normalize(home);
}

async function readProcessHomes(
  pids: readonly number[],
  deadline: number,
  psReader: typeof runPs,
): Promise<{ homes: Map<number, string> } | { reason: string }> {
  if (pids.length === 0) return { homes: new Map() };
  const result = await psReader(
    ["-wwE", "-p", pids.join(","), "-o", "pid=,command="],
    Math.max(0, Math.ceil(deadline - performance.now())),
  );
  const failure = psFailureMessage(result, "读取 channel CLI 进程环境");
  if (failure !== undefined) return { reason: failure };
  if (result.kind !== "completed") return { reason: "读取 channel CLI 进程环境失败" };
  const requested = new Set(pids);
  const homes = new Map<number, string>();
  for (const line of result.stdout.split(/\r?\n/u)) {
    if (line.trim().length === 0) continue;
    const match = /^\s*(\d+)\s+(.*)$/u.exec(line);
    if (match === null) return { reason: "channel CLI 进程环境格式不完整" };
    const pid = Number(match[1]);
    const home = parseProcessHome(match[2] ?? "");
    if (!requested.has(pid) || homes.has(pid) || home === undefined) {
      return { reason: "无法确定 channel CLI 进程 HOME" };
    }
    homes.set(pid, home);
  }
  if (homes.size !== requested.size) return { reason: "channel CLI 进程在扫描期间退出或环境不可读" };
  return { homes };
}

function psFailureMessage(result: PsExecution, operation: string): string | undefined {
  if (result.kind === "timeout") return `${operation}超时（${result.timeoutMs}ms 启动预算）`;
  if (result.kind === "spawn-error") return `${operation}命令无法启动`;
  if (result.kind === "unsupported") return `${operation}在当前平台不可用`;
  if (result.code !== 0 || result.stderr.trim().length > 0) {
    return `${operation}失败（退出码 ${result.code}${result.stderr.trim().length > 0 ? "，stderr 非空" : ""}）`;
  }
  return undefined;
}

async function readBotUidFromState(path: string): Promise<string | undefined> {
  let database: Database | undefined;
  try {
    database = new Database(path, { readonly: true });
    const row = database.query("SELECT value FROM meta WHERE key = 'bot_uid'").get() as
      | { value?: unknown }
      | null;
    return typeof row?.value === "string" && row.value.length > 0 ? row.value : undefined;
  } catch {
    return undefined;
  } finally {
    database?.close();
  }
}

async function resolveCandidateStatePaths(
  invocation: { words: string[]; programIndex: number },
  candidateHome: string | undefined,
): Promise<string[] | undefined> {
  const arguments_ = invocation.words.slice(invocation.programIndex + 1);
  const configValues: string[] = [];
  for (let index = 0; index < arguments_.length; index += 1) {
    const argument = arguments_[index]!;
    if (argument === "--config") {
      const value = arguments_[index + 1];
      if (value === undefined) return undefined;
      configValues.push(value);
      index += 1;
    } else if (argument.startsWith("--config=")) {
      configValues.push(argument.slice("--config=".length));
    }
  }
  if (configValues.length > 1) return undefined;

  const configuredPath = configValues[0];
  if (configuredPath === undefined && candidateHome === undefined) return undefined;
  let configPath: string | undefined;
  if (configuredPath !== undefined) {
    if (configuredPath.startsWith("~/")) {
      if (candidateHome === undefined) return undefined;
      configPath = join(candidateHome, configuredPath.slice(2));
    } else if (isAbsolute(configuredPath)) {
      configPath = normalize(configuredPath);
    } else {
      return undefined;
    }
  }

  const defaultConfigPaths = configPath === undefined
    ? [join(candidateHome!, ".config", "omp-channel-octo", "config.json")]
    : [configPath];
  const statePaths = new Set<string>();
  let foundConfig = false;
  for (const path of defaultConfigPaths) {
    let text: string;
    try {
      text = await readFile(path, "utf8");
    } catch (error) {
      if (error instanceof Error && "code" in error && error.code === "ENOENT") continue;
      return undefined;
    }
    foundConfig = true;
    let document: unknown;
    try {
      document = JSON.parse(text);
    } catch {
      return undefined;
    }
    if (typeof document !== "object" || document === null || Array.isArray(document)) return undefined;
    const configDocument = document as { stateDir?: unknown };
    if (configDocument.stateDir === undefined) {
      if (candidateHome === undefined) return undefined;
      statePaths.add(join(candidateHome, ".local", "state", "omp-channel-octo", "channel.sqlite"));
      continue;
    }
    if (typeof configDocument.stateDir !== "string") return undefined;
    const stateDirText = configDocument.stateDir;
    if (stateDirText.startsWith("~/")) {
      if (candidateHome === undefined) return undefined;
      statePaths.add(join(candidateHome, stateDirText.slice(2), "channel.sqlite"));
    } else if (isAbsolute(stateDirText)) {
      statePaths.add(join(normalize(stateDirText), "channel.sqlite"));
    } else {
      return undefined;
    }
  }
  if (configPath !== undefined && !foundConfig) return undefined;
  if (!foundConfig) {
    if (candidateHome === undefined) return undefined;
    statePaths.add(join(candidateHome, ".local", "state", "omp-channel-octo", "channel.sqlite"));
  }
  return [...statePaths];
}
function invocationConfigPath(
  invocation: { words: string[]; programIndex: number },
  candidateHome: string | undefined,
): string | undefined {
  const arguments_ = invocation.words.slice(invocation.programIndex + 1);
  const values: string[] = [];
  for (let index = 0; index < arguments_.length; index += 1) {
    const argument = arguments_[index]!;
    if (argument === "--config") {
      const value = arguments_[index + 1];
      if (value === undefined) return undefined;
      values.push(value);
      index += 1;
    } else if (argument.startsWith("--config=")) {
      values.push(argument.slice("--config=".length));
    }
  }
  if (values.length > 1) return undefined;
  const configured = values[0];
  if (configured === undefined) {
    return candidateHome === undefined
      ? undefined
      : join(candidateHome, ".config", "omp-channel-octo", "config.json");
  }
  if (configured.startsWith("~/")) {
    return candidateHome === undefined ? undefined : join(candidateHome, configured.slice(2));
  }
  return isAbsolute(configured) ? normalize(configured) : undefined;
}

async function readRegistrationFingerprintFromConfig(
  invocation: { words: string[]; programIndex: number },
  candidateHome: string | undefined,
): Promise<string | undefined> {
  const configPath = invocationConfigPath(invocation, candidateHome);
  if (configPath === undefined) return undefined;
  try {
    const value: unknown = JSON.parse(await readFile(configPath, "utf8"));
    const config = parseConfig(value, { homeDir: candidateHome ?? homedir(), env: {} });
    return registrationFingerprint(config.apiUrl, config.botToken);
  } catch {
    return undefined;
  }
}


function shellQuoteArgument(argument: string): string {
  return `'${argument.replaceAll("'", "'\\''")}'`;
}

function supervisorProgramHome(words: readonly string[], programIndex: number): string | undefined {
  let home: string | undefined;
  for (const word of words.slice(0, programIndex)) {
    if (!word.startsWith("HOME=")) continue;
    if (home !== undefined) return undefined;
    const value = word.slice("HOME=".length);
    if (!isAbsolute(value) || /[\r\n]/u.test(value)) return undefined;
    home = normalize(value);
  }
  return home ?? normalize(homedir());
}

type SupervisorProgramResolution = LegacySupervisorProgramResolution;

async function resolveSupervisorProgram(input: {
  program: SupervisorProgram;
  botUid?: string;
  registrationFingerprint?: string;
  statePath: string;
}): Promise<SupervisorProgramResolution> {
  const command = [input.program.command, ...input.program.args].map(shellQuoteArgument).join(" ");
  const invocation = channelInvocation(command);
  if (invocation === undefined) return { kind: "not-channel" };
  if (invocation === null) return { kind: "unknown", reason: "无法解析监督器中 OCO channel 的 executable argv" };

  const candidateHome = supervisorProgramHome(invocation.words, invocation.programIndex);
  const statePaths = await resolveCandidateStatePaths(invocation, candidateHome);
  if (statePaths === undefined || statePaths.length === 0) {
    return { kind: "unknown", reason: "无法从监督器中 OCO channel 的配置定位 state 数据库" };
  }
  const uids = new Set<string>();
  for (const statePath of statePaths) {
    const uid = await readBotUidFromState(statePath);
    if (uid !== undefined) uids.add(uid);
  }
  const candidateFingerprint = await readRegistrationFingerprintFromConfig(invocation, candidateHome);
  if (uids.size === 1) {
    return {
      kind: "channel",
      botUid: uids.values().next().value!,
      ...(candidateFingerprint === undefined ? {} : { registrationFingerprint: candidateFingerprint }),
    };
  }
  if (uids.size === 0 && candidateFingerprint !== undefined) {
    return { kind: "channel", registrationFingerprint: candidateFingerprint };
  }
  return { kind: "unknown", reason: "监督器中的 OCO channel state 身份缺失或冲突" };
}

export async function scanLegacyContenders(
  input: LegacyContenderScanInput,
  processHomeScope?: string,
  timeoutMs = DEFAULT_PROCESS_SCAN_TIMEOUT_MS,
  psReader: typeof runPs = runPs,
): Promise<LegacyContenderScanResult> {
  const deadline = performance.now() + timeoutMs;
  const table = await psReader(
    ["-Ax", "-ww", "-o", "uid=,pid=,lstart=,command="],
    Math.max(0, Math.ceil(deadline - performance.now())),
  );
  const tableFailure = psFailureMessage(table, "读取本机进程表");
  if (tableFailure !== undefined) return { complete: false, reason: tableFailure };
  if (table.kind !== "completed") return { complete: false, reason: "无法完整读取本机进程表" };
  const records = parseProcessTable(table.stdout);
  if (records === undefined) return { complete: false, reason: "本机进程表格式不完整" };
  const scopedHome = processHomeScope === undefined ? undefined : normalize(processHomeScope);
  const candidates: Array<{
    record: LegacyProcessRecord;
    invocation: { words: string[]; programIndex: number };
    scopedAotHome?: string;
  }> = [];
  for (const record of records) {
    if (record.pid === input.currentPid) continue;
    const invocation = channelInvocation(record.command, processHomeScope);
    if (invocation === undefined) continue;
    if (invocation === null) {
      return {
        complete: false,
        reason: "发现命令身份不明确的 channel CLI 进程",
        evidence: { pid: record.pid },
      };
    }
    // The isolated CLI fixture keeps its validated AOT bundle under the injected HOME.
    const scopedAotHome = scopedHome !== undefined
      && isAotExecutableWithinHome(invocation.words[invocation.programIndex]!, scopedHome)
      ? scopedHome
      : undefined;
    candidates.push({ record, invocation, ...(scopedAotHome === undefined ? {} : { scopedAotHome }) });
  }
  const homeRead = await readProcessHomes(
    candidates.filter(candidate => candidate.scopedAotHome === undefined).map(candidate => candidate.record.pid),
    deadline,
    psReader,
  );
  if ("reason" in homeRead) return { complete: false, reason: homeRead.reason };
  const pids = new Set<number>();
  const identities = new Map<number, string>();
  for (const candidate of candidates) {
    const { record, invocation, scopedAotHome } = candidate;
    const candidateHome = scopedAotHome ?? homeRead.homes.get(record.pid);
    if (candidateHome === undefined) {
      return {
        complete: false,
        reason: "无法确定 channel CLI 进程 HOME",
        evidence: { pid: record.pid },
      };
    }
    if (scopedHome !== undefined && candidateHome !== scopedHome) continue;
    const statePaths = await resolveCandidateStatePaths(invocation, candidateHome);
    if (statePaths === undefined || statePaths.length === 0) {
      return {
        complete: false,
        reason: "无法从运行中 channel CLI 的配置定位 state 数据库",
        evidence: { pid: record.pid },
      };
    }
    const uids = new Set<string>();
    for (const statePath of statePaths) {
      const uid = await readBotUidFromState(statePath);
      if (uid !== undefined) uids.add(uid);
    }
    if (uids.size === 0 || uids.size > 1) {
      return {
        complete: false,
        reason: "运行中 channel CLI 的 state 身份缺失或相互冲突",
        evidence: { pid: record.pid },
      };
    }
    const candidateFingerprint = await readRegistrationFingerprintFromConfig(invocation, candidateHome);
    if (
      input.botUid === undefined
      || uids.has(input.botUid)
      || (input.registrationFingerprint !== undefined && candidateFingerprint === input.registrationFingerprint)
    ) {
      pids.add(record.pid);
      identities.set(record.pid, record.identity);
    }
  }
  const sortedPids = [...pids].sort((left, right) => left - right);
  return {
    complete: true,
    pids: sortedPids,
    processes: sortedPids.map(pid => ({ pid, identity: identities.get(pid)! })),
  };
}
async function assertNoLegacyActivity(
  botUid: string | undefined,
  currentFingerprint: string,
  statePath: string,
  processHomeScope?: string,
  consultSupervisor = true,
  processScanTimeoutMs = DEFAULT_PROCESS_SCAN_TIMEOUT_MS,
  legacyContenderScanner?: LegacyContenderScanner,
): Promise<void> {
  const supervisor = consultSupervisor ? await supervisorClient() : undefined;
  const supervisorPrograms = supervisor === undefined ? [] : await supervisor.listPrograms();
  const scanInput: LegacyContenderScanInput = {
    ...(botUid === undefined ? {} : { botUid }),
    statePath,
    checkoutRoot: CHECKOUT_ROOT,
    currentPid: process.pid,
    lockPaths: [],
    supervisorPrograms,
    registrationFingerprint: currentFingerprint,
  };
  const scan = legacyContenderScanner === undefined
    ? await scanLegacyContenders(scanInput, processHomeScope, processScanTimeoutMs)
    : await legacyContenderScanner(scanInput);
  if (!scan.complete) throw new Error(`无法只读核验旧版 channel 活动：${scan.reason}`);
  if (scan.pids.length > 0) {
    const subject = botUid === undefined ? "Bot UID 未知的注册" : `目标 Bot ${botUid}`;
    throw new Error(`${subject}发现旧版 channel 进程（PID ${scan.pids.join(", ")}），run/check 不会停止它`);
  }
  if (supervisor === undefined) return;
  for (const program of supervisorPrograms) {
    const resolution = await resolveSupervisorProgram({
      program,
      ...(botUid === undefined ? {} : { botUid }),
      registrationFingerprint: currentFingerprint,
      statePath,
    });
    if (resolution.kind === "not-channel") continue;
    let info: Awaited<ReturnType<SupervisorClient["info"]>>;
    try {
      info = await supervisor.info(program.name);
    } catch (error) {
      throw new Error(`无法核验监督器程序 ${program.name} 的运行状态`, { cause: error });
    }
    if (info.pid === undefined && info.state.trim().toLowerCase() === "stopped") continue;
    if (resolution.kind === "unknown") {
      throw new Error(`无法核验活动监督器程序 ${program.name} 是否属于目标 Bot：${resolution.reason}`);
    }
    if (botUid === undefined || resolution.botUid === undefined) {
      throw new Error(`活动监督器程序 ${program.name} 无法证明属于其他 Bot，拒绝 POST；不会停止该 source`);
    }
    if (
      resolution.botUid === botUid
      || resolution.registrationFingerprint === currentFingerprint
    ) {
      throw new Error(`目标 Bot 仍有监督器 channel source ${program.name}，run/check 不会停止它`);
    }
  }
}

function legacyDefaultStatePath(home: string): string {
  return join(home, ".local", "state", "omp-channel-octo", "channel.sqlite");
}


/**
 * Bun resolves the symlink before the script sees `argv`, so the invoked name only survives in
 * the shell's `_`. Any other value (a direct `bun run src/cli.ts`, the launcher, a supervisor
 * stack) falls back to the short name.
 */
function programName(): string {
  const invoked = basename(process.env._ ?? "");
  return PROGRAM_NAMES[invoked] === true ? invoked : "oco";
}

function helpText(name: string): string {
  return `用法：
  ${name} start [--config PATH] [--omp-command PATH]      前台运行（守护进程托管）
  ${name} run [--config PATH] [--omp-command PATH]        调试运行（不探测守护进程）
  ${name} check [--config PATH]                           校验配置与 fresh worker
  ${name} restart [--program NAME] [--timeout SECONDS]    经守护进程重启
  ${name} status                                          守护进程状态与路径
  ${name} logs [--tail N] [--follow|-f]                   服务日志
  ${name} test --card                                     发送真实预览卡

配置 ${resolveConfigPath(DEFAULT_CONFIG_PATH)} · 日志 ${ocoLogsDir()} · 凭证 botToken/OCTO_BOT_TOKEN
`;
}

const TEST_USAGE = "用法：test --card；目前只有预览卡验收测试。";

interface ParsedArgs {
  readonly values: ReadonlyMap<string, string>;
  readonly flags: ReadonlySet<string>;
}

/** Strict option parsing: unknown flags and stray positionals are refused, not ignored. */
function parseArgs(
  args: readonly string[],
  options: { values?: readonly string[]; flags?: readonly string[] } = {},
): ParsedArgs {
  const valueNames = new Set(options.values ?? []);
  const flagNames = new Set(options.flags ?? []);
  const values = new Map<string, string>();
  const flags = new Set<string>();
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index]!;
    if (argument === "--help" || argument === "-h") continue;
    if (!argument.startsWith("-")) throw new Error(`不支持的参数：${argument}`);
    const equals = argument.indexOf("=");
    const flag = equals >= 0 ? argument.slice(0, equals) : argument;
    if (flagNames.has(flag)) {
      if (equals >= 0) throw new Error(`${flag} 不接受取值`);
      flags.add(flag);
      continue;
    }
    if (!valueNames.has(flag)) throw new Error(`不支持的参数：${argument}`);
    if (values.has(flag)) throw new Error(`${flag} 只能指定一次`);
    const inline = equals >= 0 ? argument.slice(equals + 1) : undefined;
    const value = inline ?? args[index + 1];
    if (value === undefined || value.length === 0 || (inline === undefined && value.startsWith("-"))) {
      throw new Error(`${flag} 需要参数`);
    }
    if (inline === undefined) index += 1;
    values.set(flag, value);
  }
  return { values, flags };
}

function positiveInteger(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) return undefined;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed <= 0) throw new Error(`${flag} 必须是正整数`);
  return parsed;
}

function resolvePath(path: string): string {
  if (path === "~") return homedir();
  if (path.startsWith("~/")) return normalize(join(homedir(), path.slice(2)));
  if (path.startsWith("~")) throw new Error("路径不支持其他用户的 ~name");
  return isAbsolute(path) ? normalize(path) : resolve(path);
}

async function isExecutable(path: string): Promise<boolean> {
  try {
    const info = await stat(path);
    if (!info.isFile()) return false;
    await access(path, fsConstants.X_OK);
    return true;
  } catch {
    return false;
  }
}

export async function resolveExecutable(command: string, environment: NodeJS.ProcessEnv = process.env): Promise<string> {
  if (typeof command !== "string" || command.trim().length === 0 || command.includes("\u0000")) {
    throw new Error("可执行文件配置无效");
  }
  const requested = command.trim();
  const candidates: string[] = [];
  if (isAbsolute(requested) || requested.includes("/")) {
    candidates.push(isAbsolute(requested) ? requested : resolve(requested));
  } else {
    for (const directory of (environment.PATH ?? "").split(":").filter((entry) => entry.length > 0)) {
      candidates.push(join(directory, requested));
    }
  }
  for (const candidate of candidates) {
    if (await isExecutable(candidate)) return normalize(candidate);
  }
  throw new Error(`可执行文件不可用：${requested}`);
}

/** Supervisor client for the CLI commands; missing `super` is reported, never guessed around. */
async function supervisorClient(): Promise<SupervisorClient> {
  let command: string;
  try {
    command = await resolveExecutable("super");
  } catch {
    throw new Error("未找到 super 可执行文件：restart/status 需要本机的 Super 守护进程");
  }
  return createSupervisorClient({ command });
}

/** Best-effort detection for the running service: no supervisor must never block startup. */
async function detectSelfTarget(): Promise<{ supervisor: SupervisorClient; target: SupervisorTarget } | undefined> {
  try {
    const supervisor = await supervisorClient();
    const target = await supervisor.detectSelf(process.pid);
    return target === undefined ? undefined : { supervisor, target };
  } catch (error) {
    console.error(`[restart] 守护进程探测失败：${error instanceof Error ? error.message : String(error)}`);
    return undefined;
  }
}

const UNCONFIGURED_OWNER_NOTICE =
  "配置未提供 owner；若状态中尚无持久 owner，将等待首次有效私聊绑定。";

async function runCheck(
  configPath: string | undefined,
  registrationGuardFactory: typeof createBotRegistrationGuard,
  processHomeScope?: string,
  legacyContenderScanner?: LegacyContenderScanner,
): Promise<void> {
  const config = await loadConfig(configPath);
  const processScanTimeoutMs = config.startupTimeoutMs ?? DEFAULT_PROCESS_SCAN_TIMEOUT_MS;
  const ompCommand = await resolveExecutable(config.ompCommand);
  const transport = createOctoTransport({
    apiUrl: config.apiUrl,
    ...(config.wsUrl === undefined ? {} : { wsUrl: config.wsUrl }),
    botToken: config.botToken,
    logger: (message) => console.error(message),
  });
  const workerFactory = createWorkerFactory({
    ompCommand,
    extraArgs: config.ompExtraArgs,
    ...(config.startupTimeoutMs === undefined ? {} : { startupTimeoutMs: config.startupTimeoutMs }),
    ...(config.cancelTimeoutMs === undefined ? {} : { cancelTimeoutMs: config.cancelTimeoutMs }),
  });
  const registrationGuard = await registrationGuardFactory({
    apiUrl: config.apiUrl,
    botToken: config.botToken,
  });
  let worker: OmpWorker | undefined;
  let botLock: BotRegistrationLock | undefined;
  let registrationAttempted = false;
  let registrationComplete = false;
  let checkDirectory: string | undefined;
  try {
    const legacyCheck = (botUid: string | undefined, fingerprint: string) =>
      assertNoLegacyActivity(
        botUid,
        fingerprint,
        legacyDefaultStatePath(config.homeDir ?? homedir()),
        processHomeScope,
        true,
        processScanTimeoutMs,
        legacyContenderScanner,
      );
    botLock = await registrationGuard.prepareRegistration(undefined, undefined, legacyCheck);
    await registrationGuard.beginRegistration();
    registrationAttempted = true;
    const identity = await transport.initialize();
    botLock = await registrationGuard.acquireBotLock(identity.uid);
    await registrationGuard.rememberBotUid(identity.uid);
    await registrationGuard.releaseGate();
    registrationComplete = true;
    if (identity.uid.trim().length === 0 || identity.name.trim().length === 0) {
      throw new Error("Octo User Bot 身份无效");
    }
    checkDirectory = await mkdtemp(join(tmpdir(), "oco-check-"));
    worker = await workerFactory.create({
      cwd: checkDirectory,
      sessionDir: checkDirectory,
      onSpawn: () => {},
    });
    const stopped = await worker.stop();
    if (!stopped) throw new Error("OMP RPC worker 未能可靠停止");
    worker = undefined;
    console.log("检查通过：Octo User Bot 注册成功，OMP RPC fresh worker 已启动并停止（未调用模型）。");
    if (config.ownerId === undefined) console.log(UNCONFIGURED_OWNER_NOTICE);
  } finally {
    if (worker) await worker.stop().catch(() => false);
    if (checkDirectory) await rm(checkDirectory, { recursive: true, force: true }).catch(() => {});
    if (botLock !== undefined && (!registrationAttempted || registrationComplete)) {
      await botLock.release().catch(() => {});
    }
    await registrationGuard.releaseGate().catch(() => {});
    await transport.stop().catch(() => {});
  }
}

const RESTART_WATCHDOG_MS = 15_000;

type ServiceMode = "start" | "run";

/**
 * The channel process itself. `start` is what a supervisor hosts: it detects the daemon that
 * runs it and exposes the restart port, so a turn can make its own edits live. `run` is the
 * debugging entry point and stays out of the daemon's way.
 */
async function runService(
  configPath: string | undefined,
  ompCommandOverride: string | undefined,
  mode: ServiceMode,
  registrationGuardFactory: typeof createBotRegistrationGuard,
  legacyQuiesce: typeof quiesceLegacyChannels,
  legacyQuiesceDependencies: LegacyTakeoverDependencies | undefined,
  processHomeScope?: string,
  legacyContenderScanner?: LegacyContenderScanner,
): Promise<void> {
  const config = await loadConfig(configPath);
  const processScanTimeoutMs = config.startupTimeoutMs ?? DEFAULT_PROCESS_SCAN_TIMEOUT_MS;
  const supervised = mode === "start" ? await detectSelfTarget() : undefined;
  const registrationGuard = await registrationGuardFactory({
    apiUrl: config.apiUrl,
    botToken: config.botToken,
    ...(mode === "start" ? { deferLegacyGateRecovery: true } : {}),
  });
  let registrationPrelock: BotRegistrationLock | undefined;
  let registrationPrepared = false;
  let stateMigrationBotUid: string | undefined;
  let service: ChannelService | undefined;
  try {
    stateMigrationBotUid = await prepareStateMigration(
      { ...config, allowLegacyMigration: mode === "start" },
      {
        trustedBotUid: registrationGuard.trustedBotUid,
        deferredLegacyGateRecovery: registrationGuard.requiresLegacyGateTakeover === true,
        prepareRegistration: async (candidateBotUid, legacyLockTakeover, legacyBotLockCheck) => {
          registrationPrelock = await registrationGuard.prepareRegistration(
            candidateBotUid,
            legacyLockTakeover,
            legacyBotLockCheck,
          );
          registrationPrepared = true;
          return registrationPrelock;
        },
        legacyCheck: (botUid: string | undefined, fingerprint: string, statePath: string) =>
          assertNoLegacyActivity(
            botUid,
            fingerprint,
            statePath,
            processHomeScope,
            mode === "start",
            processScanTimeoutMs,
            legacyContenderScanner,
          ),
        ...(mode === "start"
          ? {
              legacyTakeover: async ({ botUid, statePath, lockPaths }) => {
                const result = await legacyQuiesce(
                  {
                    mode: "upgrade",
                    botUid,
                    registrationFingerprint: registrationFingerprint(config.apiUrl, config.botToken),
                    statePath,
                    lockPaths: lockPaths.map(lock => lock.path),
                    checkoutRoot: CHECKOUT_ROOT,
                    currentProcess: {
                      pid: process.pid,
                      ...(supervised === undefined ? {} : { supervisorTarget: supervised.target }),
                    },
                  },
                  legacyQuiesceDependencies
                    ?? {
                      supervisor: supervised?.supervisor ?? await supervisorClient(),
                      scanLegacyContenders: legacyContenderScanner
                        ?? (input => scanLegacyContenders(input, processHomeScope, processScanTimeoutMs)),
                      resolveSupervisorProgram,
                    },
                );
                if (!result.ok) throw new Error(`旧版 channel 受控接管失败：${result.reason}`);
                if (result.verified !== true || result.botUid !== botUid) {
                  throw new Error("旧版 channel 接管未能证明与迁移数据库身份一致");
                }
                return result.lockPaths;
              },
            }
          : {}),
      }
    );
    if (!registrationPrepared) {
      registrationPrelock = await registrationGuard.prepareRegistration(
        undefined,
        undefined,
        mode === "run" || registrationGuard.trustedBotUid === undefined
          ? (botUid, fingerprint) =>
              assertNoLegacyActivity(
                botUid,
                fingerprint,
                legacyDefaultStatePath(config.homeDir ?? homedir()),
                processHomeScope,
                mode === "start",
                processScanTimeoutMs,
                legacyContenderScanner,
              )
          : undefined,
      );
    }
    await ensureStateDirectory(config);
    const ompCommand = await resolveExecutable(ompCommandOverride ?? config.ompCommand);
  let logTee: LogTee | undefined;
  try {
    await ensureLogsDirectory();
    logTee = installLogTee();
    const removed = await pruneLogFiles();
    if (removed.length > 0) console.log(`[logs] 已清理 ${removed.length} 个超过保留期的日志文件`);
  } catch (error) {
    console.error(`[logs] 无法准备日志目录：${error instanceof Error ? error.message : String(error)}`);
  }
  const transport = createOctoTransport({
    apiUrl: config.apiUrl,
    ...(config.wsUrl === undefined ? {} : { wsUrl: config.wsUrl }),
    botToken: config.botToken,
    logger: (message) => console.error(message),
  });
  const cliCredentials = createOctoCliCredentialProvisioner({
    botToken: config.botToken,
    apiUrl: config.apiUrl,
    ...(config.homeDir === undefined ? {} : { homeDir: config.homeDir }),
    logger: (message) => console.error(message),
  });
  const workerFactory = createWorkerFactory({
    ompCommand,
    extraArgs: config.ompExtraArgs,
    ...(config.startupTimeoutMs === undefined ? {} : { startupTimeoutMs: config.startupTimeoutMs }),
    ...(config.cancelTimeoutMs === undefined ? {} : { cancelTimeoutMs: config.cancelTimeoutMs }),
    cliEnv: () => cliCredentials.env(),
  });
  if (mode === "run") {
    console.log("[run] 调试运行：不探测守护进程，/restart 与 channel_control.restart 不可用。");
  } else if (supervised) {
    console.log(`[restart] 守护进程程序：${supervised.target.program}（super）`);
  } else {
    console.log("[restart] 未检测到守护进程：/restart 与 channel_control.restart 会明确拒绝。");
  }
  let statusServer: StatusServer | undefined;
  let startPromise: Promise<void> | undefined;
  const shutdown = Promise.withResolvers<void>();
  let shutdownRequested = false;
  const onSignal = () => {
    if (shutdownRequested) return;
    shutdownRequested = true;
    shutdown.resolve();
  };
  process.on("SIGINT", onSignal);
  process.on("SIGTERM", onSignal);
  try {
    const activeService = await createChannelService({
      config: toCoreConfig(config),
      transport,
      workerFactory,
      botRegistration: registrationGuard,
      ...(stateMigrationBotUid === undefined ? {} : { stateMigrationBotUid }),
      loop: createLoopReadPort({ apiUrl: config.apiUrl, botToken: config.botToken }),
      discovery: createDiscoveryRemote({ apiUrl: config.apiUrl, botToken: config.botToken }),
      loopWebOrigin: new URL(config.apiUrl).origin,
      worktrees: createWorktreePort({ command: ompCommand }),
      cliCredentials,
      agentRuntime: {
        ompCommand,
        ompExtraArgs: config.ompExtraArgs,
        ...(config.startupTimeoutMs === undefined ? {} : { startupTimeoutMs: config.startupTimeoutMs }),
        ...(config.cancelTimeoutMs === undefined ? {} : { cancelTimeoutMs: config.cancelTimeoutMs }),
      },
      // Only a config that came from a file can be written back; a hand-built config has no path.
      ...(config.configPath === undefined
        ? {}
        : { allowlistWriteback: createAllowlistWriteback(config.configPath) }),
      ...(supervised === undefined
        ? {}
        : {
            restart: {
              request: async (): Promise<void> => {
                try {
                  const argv = supervised.supervisor.detachedRestartArgv(supervised.target);
                  const child = Bun.spawn(argv, {
                    cwd: process.cwd(),
                    env: process.env,
                    detached: true,
                    stdio: ["ignore", "ignore", "inherit"],
                  });
                  child.unref();
                  console.error(`[restart] 已执行 ${argv.join(" ")}（pid ${child.pid}）`);
                  // The supervisor stops this process (it sends SIGTERM); warn when the command
                  // returns without doing so instead of tearing the service down unmanaged.
                  const watchdog = setTimeout(() => {
                    if (!shutdownRequested) {
                      console.error(
                        `[restart] ${argv.join(" ")} 未停止本进程，channel 继续运行；如需强制退出请发送 SIGTERM。`,
                      );
                    }
                  }, RESTART_WATCHDOG_MS);
                  watchdog.unref();
                } catch (error) {
                  console.error(
                    `[restart] 重启命令启动失败：${error instanceof Error ? error.message : String(error)}`,
                  );
                }
              },
            },
          }),
    });
    service = activeService;
    startPromise = activeService.start();
    const first = await Promise.race([
      startPromise.then(() => "started" as const),
      shutdown.promise.then(() => "shutdown" as const),
    ]);
    if (first === "shutdown") {
      await activeService.stop();
      await startPromise.catch(() => {});
      return;
    }
    // Publish snapshots only after CoreService is ready; shutdown closes HTTP before stopping it.
    if (!shutdownRequested && config.statusHttp !== undefined) {
      const statusHttp = config.statusHttp;
      if (statusHttp.token === undefined && statusHttp.tokenFile === undefined) {
        console.warn(
          "[status] HTTP 状态接口未启动：缺少 OMP_CHANNEL_OCTO_HTTP_TOKEN 或 OMP_CHANNEL_OCTO_HTTP_TOKEN_FILE",
        );
      } else {
        statusServer = await startStatusServer({
          ...statusHttp,
          statusSnapshot: () => activeService.statusSnapshot(),
          chatStatusSnapshot: target => activeService.chatStatusSnapshot(target),
          chatDetailsSnapshot: (target, signal) => activeService.chatDetailsSnapshot(target, signal),
          chatCommandsSnapshot: (target, signal) => activeService.chatCommandsSnapshot(target, signal),
          chatAgentsSnapshot: (target, signal) => activeService.chatAgentsSnapshot(target, signal),
          ...(config.fileLinks === undefined ? {} : { fileLinks: config.fileLinks }),
        });
        if (!shutdownRequested) {
          console.log(
            `[status] HTTP 状态接口已启动：${statusHttp.listenAddress}:${statusServer.port}`,
          );
        }
      }
    }
    if (config.ownerId === undefined) console.log(UNCONFIGURED_OWNER_NOTICE);
    await shutdown.promise;
  } finally {
    try {
      if (statusServer) await statusServer.stop();
    } finally {
      try {
        if (service) {
          await service.stop();
        } else {
          await transport.stop().catch(() => {});
        }
      } finally {
        process.removeListener("SIGINT", onSignal);
        process.removeListener("SIGTERM", onSignal);
        if (logTee) await logTee.close().catch(() => {});
      }
    }
  }
  } finally {
    if (service === undefined) await registrationPrelock?.release().catch(() => {});
    await registrationGuard.releaseGate().catch(() => {});
  }
}

async function runRestart(programFlag: string | undefined, timeoutSeconds: number | undefined): Promise<void> {
  const supervisor = await supervisorClient();
  let target: SupervisorTarget;
  if (programFlag !== undefined) {
    target = { kind: "super", program: programFlag };
  } else {
    const matches = IS_AOT_BINARY
      ? await supervisor.detectExecutable(process.execPath)
      : await supervisor.detectCheckout(CHECKOUT_ROOT);
    if (matches.length === 0) {
      throw new Error(`未检测到守护进程程序：确认 channel 由 Super 托管，或用 --program 指定程序名`);
    }
    if (matches.length > 1) {
      throw new Error(
        `检测到多个候选程序：${matches.map((entry) => entry.program).join("、")}；请用 --program 指定`,
      );
    }
    target = matches[0]!;
  }
  const timeout = timeoutSeconds ?? 60;
  const before = await supervisor.info(target.program).catch(() => undefined);
  const child = Bun.spawn(supervisor.restartArgv(target, timeout), {
    stdout: "inherit",
    stderr: "inherit",
    stdin: "ignore",
  });
  const code = await child.exited;
  if (code !== 0) throw new Error(`重启失败：super 退出码 ${code}`);
  const after = await supervisor.info(target.program).catch(() => undefined);
  console.log(`守护进程：super（程序 ${target.program}）`);
  if (after) console.log(`状态：${after.state}`);
  if (before?.pid !== undefined || after?.pid !== undefined) {
    console.log(`PID：${before?.pid ?? "未知"} → ${after?.pid ?? "未知"}`);
  }
  if (before?.pid !== undefined && after?.pid !== undefined && before.pid === after.pid) {
    console.error(`警告：PID 未变化（${after.pid}），进程可能没有真正重启。`);
  }
}

async function processUptime(pid: number): Promise<string | undefined> {
  try {
    const child = Bun.spawn(["ps", "-o", "etime=", "-p", String(pid)], {
      stdout: "pipe",
      stderr: "ignore",
      stdin: "ignore",
    });
    const [code, text] = await Promise.all([child.exited, new Response(child.stdout).text()]);
    if (code !== 0) return undefined;
    const value = text.trim();
    return value.length === 0 ? undefined : value;
  } catch {
    return undefined;
  }
}

async function runStatus(): Promise<void> {
  const configPath = resolveConfigPath(DEFAULT_CONFIG_PATH);
  const logFile = await newestLogFile();
  try {
    const supervisor = await supervisorClient();
    const matches = IS_AOT_BINARY
      ? await supervisor.detectExecutable(process.execPath)
      : await supervisor.detectCheckout(CHECKOUT_ROOT);
    const target = matches.length === 1 ? matches[0]! : undefined;
    if (target) {
      const info = await supervisor.info(target.program).catch(() => undefined);
      console.log(`守护进程：super（程序 ${target.program}）`);
      console.log(`状态：${info?.state ?? "未知"}`);
      if (info?.pid !== undefined) {
        const uptime = await processUptime(info.pid);
        console.log(`PID：${info.pid}${uptime === undefined ? "" : `（运行 ${uptime}）`}`);
      }
    } else if (matches.length > 1) {
      console.log(`守护进程：多个候选程序 ${matches.map((entry) => entry.program).join("、")}`);
    } else {
      console.log("守护进程：未检测到（前台运行或非 Super 托管）");
    }
  } catch (error) {
    console.log(`守护进程：未检测到（${error instanceof Error ? error.message : String(error)}）`);
  }
  console.log(`配置：${configPath}`);
  console.log(`日志：${logFile ?? `${ocoLogsDir()}（尚未产生日志）`}`);
}

async function runLogs(tail: number | undefined, follow: boolean): Promise<void> {
  const directory = ocoLogsDir();
  const file = await newestLogFile(directory);
  if (file === undefined) throw new Error(`尚未产生日志：${directory}`);
  const text = await readLogTail(file, tail ?? DEFAULT_LOG_TAIL_LINES);
  if (text.length > 0) process.stdout.write(`${text}\n`);
  if (!follow) return;
  const controller = new AbortController();
  const onSignal = () => controller.abort();
  process.on("SIGINT", onSignal);
  try {
    await followLog({ write: (chunk) => process.stdout.write(chunk), signal: controller.signal, directory });
  } finally {
    process.removeListener("SIGINT", onSignal);
  }
}

/**
 * The checkout's `.envrc` supplies the token and target. AOT uses the same file beside the
 * checkout's `dist` directory by default; relocated distributions can set
 * `OMP_CHANNEL_OCTO_ENV_FILE` to an explicit env file path.
 */
async function runTest(card: boolean): Promise<void> {
  if (!card) throw new Error(TEST_USAGE);
  const bun = await resolveExecutable("bun");
  const configuredEnvFile = process.env.OMP_CHANNEL_OCTO_ENV_FILE;
  const envFile = IS_AOT_BINARY
    ? configuredEnvFile
      ? resolvePath(configuredEnvFile)
      : join(dirname(CHECKOUT_ROOT), ".envrc")
    : join(CHECKOUT_ROOT, ".envrc");
  const testFile = join(
    CHECKOUT_ROOT,
    "tests",
    IS_AOT_BINARY ? "preview-card.acceptance.test.ts" : "preview-card.acceptance.ts",
  );
  const script = 'set -a; if [ -f "$1" ]; then . "$1"; fi; set +a; shift; exec "$@"';
  const child = Bun.spawn(
    ["/bin/sh", "-c", script, "oco-test", envFile, bun, "test", testFile],
    { cwd: CHECKOUT_ROOT, stdout: "inherit", stderr: "inherit", stdin: "inherit" },
  );
  const code = await child.exited;
  if (code !== 0) process.exitCode = code;
}

async function runLaunchdInstall(configPath: string | undefined, plistPath: string | undefined): Promise<void> {
  const selectedConfigPath = resolveConfigPath(configPath ?? DEFAULT_CONFIG_PATH);
  const config = await loadConfig(selectedConfigPath);
  const ompCommand = await resolveExecutable(config.ompCommand);
  const path = resolvePath(plistPath ?? DEFAULT_LAUNCHD_PLIST_PATH);
  const executable = resolve(process.execPath);
  const script = resolve(process.argv[1] ?? join(import.meta.dir, "cli.ts"));
  const logsDir = await ensureLogsDirectory();
  const environmentVariables = config.botTokenSource === "environment"
    ? { [config.botTokenEnv]: config.botToken }
    : undefined;
  const programArguments = IS_AOT_BINARY
    ? [executable, "start", "--config", selectedConfigPath, "--omp-command", ompCommand]
    : [executable, "run", script, "start", "--config", selectedConfigPath, "--omp-command", ompCommand];
  await installLaunchdPlist(path, {
    label: DEFAULT_LAUNCHD_LABEL,
    programArguments,
    workingDirectory: dirname(selectedConfigPath),
    stdoutPath: join(logsDir, "launchd.out.log"),
    stderrPath: join(logsDir, "launchd.err.log"),
    ...(environmentVariables === undefined ? {} : { environmentVariables }),
    runAtLoad: true,
    keepAlive: true,
  });
  console.log(`已写入 launchd plist：${path}`);
}

async function runLaunchdUninstall(plistPath: string | undefined): Promise<void> {
  const path = resolvePath(plistPath ?? DEFAULT_LAUNCHD_PLIST_PATH);
  await uninstallLaunchdPlist(path);
  console.log(`已删除 launchd plist（若存在）：${path}`);
}

export async function main(
  args: string[],
  dependencies: {
    registrationGuardFactory?: typeof createBotRegistrationGuard;
    legacyQuiesce?: typeof quiesceLegacyChannels;
    legacyQuiesceDependencies?: LegacyTakeoverDependencies;
    processHomeScope?: string;
    legacyContenderScanner?: LegacyContenderScanner;
  } = {},
): Promise<void> {
  const registrationGuardFactory = dependencies.registrationGuardFactory ?? createBotRegistrationGuard;
  const legacyQuiesce = dependencies.legacyQuiesce ?? quiesceLegacyChannels;
  const legacyQuiesceDependencies = dependencies.legacyQuiesceDependencies;
  const processHomeScope = dependencies.processHomeScope;
  const legacyContenderScanner = dependencies.legacyContenderScanner;
  const name = programName();
  const command = args[0] ?? "help";
  if (command === "help" || command === "--help" || command === "-h" || args.includes("--help") || args.includes("-h")) {
    console.log(helpText(name));
    return;
  }
  if (command === "check") {
    await runCheck(
      parseArgs(args.slice(1), { values: ["--config"] }).values.get("--config"),
      registrationGuardFactory,
      processHomeScope,
      legacyContenderScanner,
    );
    return;
  }
  if (command === "start" || command === "run") {
    const parsed = parseArgs(args.slice(1), { values: ["--config", "--omp-command"] });
    await runService(
      parsed.values.get("--config"),
      parsed.values.get("--omp-command"),
      command,
      registrationGuardFactory,
      legacyQuiesce,
      legacyQuiesceDependencies,
      processHomeScope,
      legacyContenderScanner,
    );
    return;
  }
  if (command === "restart") {
    const parsed = parseArgs(args.slice(1), { values: ["--program", "--timeout"] });
    await runRestart(parsed.values.get("--program"), positiveInteger(parsed.values.get("--timeout"), "--timeout"));
    return;
  }
  if (command === "status") {
    parseArgs(args.slice(1));
    await runStatus();
    return;
  }
  if (command === "logs") {
    const parsed = parseArgs(args.slice(1), { values: ["--tail"], flags: ["--follow", "-f"] });
    await runLogs(
      positiveInteger(parsed.values.get("--tail"), "--tail"),
      parsed.flags.has("--follow") || parsed.flags.has("-f"),
    );
    return;
  }
  if (command === "test") {
    await runTest(parseArgs(args.slice(1), { flags: ["--card"] }).flags.has("--card"));
    return;
  }
  if (command === "launchd") {
    const action = args[1];
    if (action === "install") {
      const parsed = parseArgs(args.slice(2), { values: ["--config", "--plist"] });
      await runLaunchdInstall(parsed.values.get("--config"), parsed.values.get("--plist"));
      return;
    }
    if (action === "uninstall") {
      const parsed = parseArgs(args.slice(2), { values: ["--plist"] });
      await runLaunchdUninstall(parsed.values.get("--plist"));
      return;
    }
  }
  throw new Error(`不支持的命令：${command}\n${helpText(name)}`);
}

if (import.meta.main) {
  await main(process.argv.slice(2)).catch((error) => {
    console.error(error instanceof Error ? error.message : "命令执行失败");
    process.exitCode = 1;
  });
}
