import { createHash, randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { expect, test } from "bun:test";
import { openChannelStore } from "../src/store/index.ts";
import {
  acquireBotLockStrict,
  botLockDatabasePath,
  legacyBotLockPath,
} from "../src/runtime/bot-lock.ts";
import { createBotRegistrationGuard } from "../src/runtime/registration-guard.ts";
import { scanLegacyContenders } from "../src/cli.ts";
import { PROCESS_QUERY_TIMEOUT_MS, queryProcessState } from "../src/omp/process.ts";
import { cliEnvironment, sourceCliCommand } from "./fixtures/cli-process.ts";
import {
  createFixtureRegistrationBarrier,
  createOctoProtocolFixture,
  waitForFixture,
  type FixtureRegistrationBarrier,
  type FixtureSentMessage,
  type OctoProtocolFixture,
} from "./fixtures/octo-protocol-server.ts";
import { createIsolatedHome, guardOptions, type IsolatedHome } from "./fixtures/registration-test-home.ts";

const CHECKOUT_ROOT = resolve(import.meta.dir, "..");
const RPC_FIXTURE_PATH = resolve(import.meta.dir, "fixtures/omp-rpc-worker.ts");
const REGISTRATION_GUARD_MODULE = new URL("../src/runtime/registration-guard.ts", import.meta.url).href;

type RunningCli = { child: Bun.Subprocess; output: Promise<[string, string]> };
const fixtureCliChildren = new Map<string, Map<number, Bun.Subprocess>>();
type LegacyPendingGateFixture = {
  path: string;
  text: string;
  attempt: string;
  fingerprint: string;
  holderPid: number;
};

type FakeSupervisorConfig = {
  service?: { name: string; command: string; args: string[]; cwd: string };
  pid?: number;
  stopPid?: number;
  stoppedFile?: string;
  exitConfirmedFile?: string;
  legacyScanProcesses?: Array<{ pid: number; identity: string }>;
};

function writeFakeSupervisor(
  temporaryDirectory: string,
  config: FakeSupervisorConfig = {},
): NodeJS.ProcessEnv {
  const directory = join(temporaryDirectory, `fake-super-${randomUUID()}`);
  mkdirSync(directory, { recursive: true });
  const exportJson = JSON.stringify({ services: config.service === undefined ? [] : [config.service] });
  const script = `#!/bin/sh
case "$1" in
  export)
    printf '%s\\n' '${exportJson.replaceAll("'", "'\\''")}'
    exit 0
    ;;
  info)
    if [ -n "$OCO_FAKE_SUPERVISOR_STOPPED_FILE" ] && [ -f "$OCO_FAKE_SUPERVISOR_STOPPED_FILE" ]; then
      printf 'State: Stopped\\n'
    elif [ -n "$OCO_FAKE_SUPERVISOR_PID" ]; then
      printf 'State: Running\\nPID: %s\\n' "$OCO_FAKE_SUPERVISOR_PID"
    else
      printf 'State: Stopped\\n'
    fi
    exit 0
    ;;
  -y)
    if [ "$2" = "stop" ]; then
      if [ -n "$OCO_FAKE_SUPERVISOR_STOP_PID" ]; then
        kill -TERM "$OCO_FAKE_SUPERVISOR_STOP_PID" 2>/dev/null || :
      fi
      if [ -n "$OCO_FAKE_SUPERVISOR_EXIT_CONFIRMED_FILE" ]; then
        i=0
        while [ ! -f "$OCO_FAKE_SUPERVISOR_EXIT_CONFIRMED_FILE" ]; do
          i=$((i + 1))
          if [ "$i" -ge 500 ]; then exit 1; fi
          /bin/sleep 0.02
        done
      fi
      if [ -n "$OCO_FAKE_SUPERVISOR_STOPPED_FILE" ]; then
        : > "$OCO_FAKE_SUPERVISOR_STOPPED_FILE"
      fi
      exit 0
    fi
    ;;
esac
exit 1
`;
  writeFileSync(join(directory, "super"), script, { mode: 0o700 });
  return {
    PATH: `${directory}:${process.env.PATH ?? ""}`,
    ...(config.pid === undefined ? {} : { OCO_FAKE_SUPERVISOR_PID: String(config.pid) }),
    ...(config.stopPid === undefined ? {} : { OCO_FAKE_SUPERVISOR_STOP_PID: String(config.stopPid) }),
    ...(config.stoppedFile === undefined ? {} : { OCO_FAKE_SUPERVISOR_STOPPED_FILE: config.stoppedFile }),
    ...(config.exitConfirmedFile === undefined
      ? {}
      : { OCO_FAKE_SUPERVISOR_EXIT_CONFIRMED_FILE: config.exitConfirmedFile }),
    OCO_TEST_LEGACY_CONTENDER_IDENTITIES: JSON.stringify(config.legacyScanProcesses ?? []),
  };
}


async function writeCliConfig(
  home: IsolatedHome,
  fixture: OctoProtocolFixture,
  options: { defaultStateDir?: boolean; stateDir?: string; botToken?: string; omitOwnerId?: boolean } = {},
): Promise<string> {
  const configPath = join(home.path, "config.json");
  await writeFile(configPath, JSON.stringify({
    apiUrl: fixture.apiUrl,
    botToken: options.botToken ?? fixture.botToken,
    ...(options.omitOwnerId === true ? {} : { ownerId: fixture.ownerUid }),
    allowedGroupIds: [],
    ...(options.defaultStateDir === true ? {} : { stateDir: options.stateDir ?? join(home.path, "state") }),
    ompCommand: process.execPath,
    ompExtraArgs: [RPC_FIXTURE_PATH],
    startupTimeoutMs: 5_000,
    cancelTimeoutMs: 2_000,
  }), { encoding: "utf8", mode: 0o600 });
  return configPath;
}

async function writeSupervisorConfig(
  home: IsolatedHome,
  fixture: OctoProtocolFixture,
  stateDir: string,
  label: string,
): Promise<string> {
  const configPath = join(home.path, `${label}-supervisor-config.json`);
  await writeFile(configPath, JSON.stringify({
    apiUrl: fixture.apiUrl,
    botToken: fixture.botToken,
    ownerId: fixture.ownerUid,
    allowedGroupIds: [],
    stateDir,
    ompCommand: process.execPath,
    ompExtraArgs: [RPC_FIXTURE_PATH],
    startupTimeoutMs: 5_000,
    cancelTimeoutMs: 2_000,
  }), { encoding: "utf8", mode: 0o600 });
  return configPath;
}

function spawnCli(
  home: IsolatedHome,
  args: string[],
  configPath: string,
  temporaryDirectory = home.temporaryDirectory,
  accountHome = home.path,
  supervisor: FakeSupervisorConfig = {},
): RunningCli {
  let children = fixtureCliChildren.get(accountHome);
  if (children === undefined) {
    children = new Map();
    fixtureCliChildren.set(accountHome, children);
  }
  for (const [pid, child] of children) {
    if (child.exitCode !== null) children.delete(pid);
  }
  const cliPids = [...children.keys()].join(",");
  const child = Bun.spawn(
    sourceCliCommand(accountHome, [...args, "--config", configPath]),
    {
      cwd: CHECKOUT_ROOT,
      env: cliEnvironment(home.path, {
        TMPDIR: temporaryDirectory,
        OCO_TEST_CLI_PIDS: cliPids,
        ...writeFakeSupervisor(temporaryDirectory, supervisor),
      }),
      stdout: "pipe",
      stderr: "pipe",
    },
  );
  children.set(child.pid, child);
  void child.exited.then(() => {
    if (children?.get(child.pid) === child) children.delete(child.pid);
  });
  const output = Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ]);
  return { child, output };
}
async function captureLegacyProcessIdentity(pid: number): Promise<{ pid: number; identity: string }> {
  const child = Bun.spawn(
    ["/bin/ps", "-p", String(pid), "-o", "lstart=", "-o", "pgid="],
    {
      env: { ...process.env, TZ: "UTC" },
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
    },
  );
  const query = Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited.catch(() => -1),
  ]);
  const { promise: timedOut, resolve: resolveTimedOut } = Promise.withResolvers<undefined>();
  const timer = setTimeout(() => resolveTimedOut(undefined), PROCESS_QUERY_TIMEOUT_MS);
  const result = await Promise.race([query, timedOut]);
  clearTimeout(timer);
  if (result === undefined) {
    child.kill("SIGKILL");
    await child.exited.catch(() => -1);
    throw new Error(`fixture process PID ${pid} identity query timed out`);
  }
  const [output, stderr, exitCode] = result;
  const match = output.trim().match(/^(.*?)\s+(\d+)$/s);
  if (
    exitCode !== 0
    || stderr.trim().length > 0
    || match?.[1] === undefined
    || match[1].trim().length === 0
    || match[2] === undefined
    || !Number.isSafeInteger(Number(match[2]))
    || Number(match[2]) < 2
  ) {
    throw new Error(`fixture process PID ${pid} is not verifiably running`);
  }
  return { pid, identity: `pid=${pid};start=${match[1].trim()}` };
}

async function createLegacyPendingGate(
  home: IsolatedHome,
  apiUrl: string,
  botToken: string,
): Promise<LegacyPendingGateFixture> {
  const gatePath = join(home.path, ".oco", "registration", "registration.gate");
  const readyPath = join(home.path, "legacy-pending-gate-ready");
  const childScript = `
    import { writeFile } from "node:fs/promises";
    import { createBotRegistrationGuard } from ${JSON.stringify(REGISTRATION_GUARD_MODULE)};
    const guard = await createBotRegistrationGuard({
      apiUrl: ${JSON.stringify(apiUrl)},
      botToken: ${JSON.stringify(botToken)},
      accountHome: ${JSON.stringify(home.path)},
      botLockDirectory: ${JSON.stringify(home.temporaryDirectory)},
    });
    await guard.prepareRegistration();
    await guard.beginRegistration();
    await writeFile(${JSON.stringify(readyPath)}, "ready");
    globalThis.__ocoRegistrationGuard = guard;
    process.stdin.resume();
  `;
  const child = Bun.spawn([process.execPath, "-e", childScript], {
    cwd: CHECKOUT_ROOT,
    env: cliEnvironment(home.path, { TMPDIR: home.temporaryDirectory }),
    stdin: "pipe",
    stdout: "ignore",
    stderr: "ignore",
  });
  try {
    await waitForFixture(() => {
      if (existsSync(readyPath)) return true;
      if (child.exitCode !== null) throw new Error("legacy pending gate holder exited before dispatch");
      return undefined;
    }, 5_000, "legacy pending gate holder did not reach dispatch");
    child.kill("SIGKILL");
    await child.exited;
    const gate = JSON.parse(await readFile(gatePath, "utf8")) as {
      phase: string;
      attempt: string;
      fingerprint: string;
      holderPid: number;
      processLease?: string;
    };
    expect(gate).toMatchObject({
      phase: "pending",
      holderPid: child.pid,
      processLease: "sqlite-exclusive-v1",
    });
    delete gate.processLease;
    const text = JSON.stringify(gate);
    await writeFile(gatePath, text, { encoding: "utf8", mode: 0o600 });
    return { path: gatePath, text, attempt: gate.attempt, fingerprint: gate.fingerprint, holderPid: gate.holderPid };
  } finally {
    if (subprocessIsRunning(child)) {
      child.kill("SIGKILL");
      await child.exited;
    }
  }
}

async function waitForExit(child: Bun.Subprocess, description: string, timeoutMs = 10_000): Promise<number> {
  return waitForFixture(
    () => child.exitCode === null ? undefined : child.exitCode,
    timeoutMs,
    description,
  );
}

function subprocessIsRunning(child: Bun.Subprocess): boolean {
  return child.exitCode === null && child.signalCode === null;
}

async function waitForSubprocessTermination(
  child: Bun.Subprocess,
  description: string,
  timeoutMs = 10_000,
): Promise<void> {
  await waitForFixture(
    () => child.exitCode !== null || child.signalCode !== null ? true : undefined,
    timeoutMs,
    description,
  );
  await child.exited;
}

type AotLegacyContender = {
  child: Bun.Subprocess;
  lockPath: string;
  stoppedFile: string;
  exitConfirmedFile: string;
  supervisor: FakeSupervisorConfig;
};

async function createAotLegacyContender(
  home: IsolatedHome,
  botUid: string,
  lockDirectory: string,
  label: string,
  configPath?: string,
): Promise<AotLegacyContender> {
  await mkdir(lockDirectory, { recursive: true });
  const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
    stdio: ["ignore", "ignore", "ignore"],
  });
  await dead.exited;
  const lockPath = legacyBotLockPath(botUid, lockDirectory);
  await writeFile(lockPath, JSON.stringify({ pid: dead.pid, botUid, token: "stale-owner" }), {
    encoding: "utf8",
    mode: 0o600,
  });
  const readyFile = join(home.path, `${label}-ready`);
  const continueFile = join(home.path, `${label}-continue`);
  const lockedFile = join(home.path, `${label}-locked`);
  const stoppedFile = join(home.path, `${label}-stopped`);
  const exitConfirmedFile = join(home.path, `${label}-exit-confirmed`);
  const version = "b".repeat(64);
  const aotDirectory = join(home.path, `${label}-checkout`, "versions", version);
  const competitorPath = join(aotDirectory, "custom-channel");
  await mkdir(aotDirectory, { recursive: true });
  await writeFile(join(aotDirectory, "aot-manifest.json"), JSON.stringify({ versionId: version }));
  await writeFile(join(aotDirectory, "oco-agent-runtime"), "fixture");
  await writeFile(join(aotDirectory, "oco-watchdog"), "fixture");
  const channelArgs = configPath === undefined ? ["serve"] : ["serve", "--config", configPath];
  const supervisorCommand = configPath === undefined ? "env" : competitorPath;
  const supervisorArgs = configPath === undefined
    ? [`HOME=${home.path}`, competitorPath, ...channelArgs]
    : channelArgs;
  await writeFile(competitorPath, `#!/bin/sh
test -r "$OCO_LEGACY_LOCK_PATH" || exit 2
if kill -0 "$OCO_LEGACY_OWNER_PID" 2>/dev/null; then exit 3; fi
: > "$OCO_COMPETITOR_READY"
while [ ! -f "$OCO_COMPETITOR_CONTINUE" ]; do /bin/sleep 0.02; done
rm -f "$OCO_LEGACY_LOCK_PATH"
printf '{"pid":%s,"botUid":"%s","token":"active-old-instance"}\\n' "$$" "$OCO_LEGACY_BOT_UID" > "$OCO_LEGACY_LOCK_PATH"
: > "$OCO_COMPETITOR_LOCKED"
while :; do /bin/sleep 1; done
`, { mode: 0o700 });

  let child: Bun.Subprocess | undefined;
  try {
    child = Bun.spawn([competitorPath, ...channelArgs], {
      cwd: CHECKOUT_ROOT,
      env: cliEnvironment(home.path, {
        TMPDIR: home.temporaryDirectory,
        OCO_LEGACY_LOCK_PATH: lockPath,
        OCO_LEGACY_OWNER_PID: String(dead.pid),
        OCO_LEGACY_BOT_UID: botUid,
        OCO_COMPETITOR_READY: readyFile,
        OCO_COMPETITOR_CONTINUE: continueFile,
        OCO_COMPETITOR_LOCKED: lockedFile,
      }),
      stdin: "ignore",
      stdout: "ignore",
      stderr: "ignore",
    });
    void child.exited.then(async () => {
      await writeFile(exitConfirmedFile, "");
    }).catch(() => {});
    await waitForFixture(
      () => existsSync(readyFile) ? true : undefined,
      5_000,
      `${label} legacy contender did not observe the stale lock`,
    );
    await writeFile(continueFile, "");
    await waitForFixture(
      () => existsSync(lockedFile) ? true : undefined,
      5_000,
      `${label} legacy contender did not replace the stale lock`,
    );
    const legacyScanProcess = await captureLegacyProcessIdentity(child.pid);
    return {
      child,
      lockPath,
      stoppedFile,
      exitConfirmedFile,
      supervisor: {
        service: {
          name: `${label}-legacy-channel`,
          command: supervisorCommand,
          args: supervisorArgs,
          cwd: CHECKOUT_ROOT,
        },
        pid: child.pid,
        stopPid: child.pid,
        stoppedFile,
        exitConfirmedFile,
        legacyScanProcesses: [legacyScanProcess],
      },
    };
  } catch (error) {
    if (child !== undefined && subprocessIsRunning(child)) {
      child.kill("SIGKILL");
      await child.exited;
    }
    throw error;
  }
}

async function cleanup(
  home: IsolatedHome | undefined,
  fixture: OctoProtocolFixture | undefined,
  ...processes: Array<RunningCli | undefined>
): Promise<void> {
  for (const process of processes) {
    if (process !== undefined && subprocessIsRunning(process.child)) {
      process.child.kill("SIGKILL");
      await process.child.exited;
    }
  }
  for (const process of processes) await process?.output.catch(() => undefined);
  await fixture?.close();
  if (home) await rm(home.path, { recursive: true, force: true });
}


async function rememberLocalRegistration(
  home: string,
  botLockDirectory: string,
  apiUrl: string,
  botToken: string,
  botUid: string,
): Promise<void> {
  const guard = await createBotRegistrationGuard(guardOptions(home, botLockDirectory, apiUrl, botToken));
  const stableDirectory = join(home, ".oco", "registration", "bot-locks");
  const stablePath = botLockDatabasePath(botUid, stableDirectory);
  const legacyPath = legacyBotLockPath(botUid, botLockDirectory);
  let lock: Awaited<ReturnType<typeof guard.acquireBotLock>> | undefined;
  try {
    expect(await guard.prepareRegistration()).toBeUndefined();
    await guard.beginRegistration();
    lock = await guard.acquireBotLock(botUid);
    expect(existsSync(stablePath)).toBe(true);
    expect(existsSync(legacyPath)).toBe(false);
    await expect(acquireBotLockStrict(botUid, stableDirectory)).rejects.toThrow(/独占锁|实例/u);
    await guard.rememberBotUid(botUid);
    await guard.releaseGate();
  } finally {
    if (lock !== undefined) await lock.release().catch(() => {});
    await guard.releaseGate().catch(() => {});
  }
  const releasedLease = await acquireBotLockStrict(botUid, stableDirectory);
  await releasedLease.release();
}



function sentText(message: FixtureSentMessage): string {
  const payload = message.body.payload;
  if (!payload || typeof payload !== "object") return "";
  if ("content" in payload && typeof payload.content === "string") return payload.content;
  if ("type" in payload && payload.type === 17 && "plain" in payload && typeof payload.plain === "string") {
    return payload.plain;
  }
  return "";
}

test("existing 0755 .oco remains unchanged while new registration directories stay private", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-directory-mode-"));
  const ocoDirectory = join(root, ".oco");
  const registrationDirectory = join(ocoDirectory, "registration");
  const botLockDirectory = join(root, "legacy-tmp");
  let guard: Awaited<ReturnType<typeof createBotRegistrationGuard>> | undefined;
  await mkdir(ocoDirectory);
  await chmod(ocoDirectory, 0o755);
  await mkdir(botLockDirectory);
  try {
    guard = await createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "directory-mode-fixture-token",
      accountHome: root,
      botLockDirectory,
    });
    expect((await lstat(ocoDirectory)).mode & 0o777).toBe(0o755);
    expect((await lstat(registrationDirectory)).mode & 0o777).toBe(0o700);
    expect((await lstat(join(registrationDirectory, "bot-locks"))).mode & 0o777).toBe(0o700);
  } finally {
    await guard?.releaseGate();
    await rm(root, { recursive: true, force: true });
  }
});

test("an existing group-writable .oco parent is rejected without changing its mode", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-unsafe-app-directory-"));
  const ocoDirectory = join(root, ".oco");
  const botLockDirectory = join(root, "legacy-tmp");
  await mkdir(ocoDirectory);
  await chmod(ocoDirectory, 0o775);
  await mkdir(botLockDirectory);
  try {
    await expect(createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "unsafe-app-directory-fixture-token",
      accountHome: root,
      botLockDirectory,
    })).rejects.toThrow(".oco 目录不安全");
    expect((await lstat(ocoDirectory)).mode & 0o777).toBe(0o775);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("an existing non-private registration root is rejected without changing its mode", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-unsafe-root-"));
  const ocoDirectory = join(root, ".oco");
  const registrationDirectory = join(ocoDirectory, "registration");
  const botLockDirectory = join(root, "legacy-tmp");
  await mkdir(registrationDirectory, { recursive: true });
  await chmod(ocoDirectory, 0o700);
  await chmod(registrationDirectory, 0o755);
  await mkdir(botLockDirectory);
  try {
    await expect(createBotRegistrationGuard({
      apiUrl: "http://127.0.0.1:12345",
      botToken: "unsafe-directory-fixture-token",
      accountHome: root,
      botLockDirectory,
    })).rejects.toThrow("权限不安全");
    expect((await lstat(registrationDirectory)).mode & 0o777).toBe(0o755);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("concurrent check and start with different HOME and TMPDIRs share one gate before the registration POST", async () => {
  let home: IsolatedHome | undefined;
  let secondHome: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let first: RunningCli | undefined;
  let second: RunningCli | undefined;
  let registrationBarrier: FixtureRegistrationBarrier | undefined;
  try {
    home = await createIsolatedHome("oco-registration-race-");
    secondHome = await createIsolatedHome("oco-registration-race-second-");
    registrationBarrier = createFixtureRegistrationBarrier();
    fixture = await createOctoProtocolFixture({ registrationBarrier });
    const configPath = await writeCliConfig(home, fixture);
    const sharedAccountHome = home.path;
    first = spawnCli(home, ["check"], configPath, home.temporaryDirectory, sharedAccountHome);
    await waitForFixture(
      () => fixture!.registerRequests.length === 1 ? true : undefined,
      5_000,
      "check did not reach the local registration fixture",
    );
    await registrationBarrier.entered;
    expect(fixture.registerRequests).toHaveLength(1);
    const secondConfigPath = await writeCliConfig(secondHome, fixture);
    second = spawnCli(
      secondHome,
      ["start"],
      secondConfigPath,
      secondHome.temporaryDirectory,
      sharedAccountHome,
    );
    const overlap = await waitForFixture(
      () => {
        if (fixture!.registerRequests.length > 1) return "duplicate-registration";
        return second!.child.exitCode === null ? undefined : "refused";
      },
      5_000,
      "concurrent start neither rejected nor reached registration",
    );
    expect(overlap).toBe("refused");
    expect(await waitForExit(second.child, "concurrent start did not reject")).toBe(1);
    const [, secondError] = await second.output;
    expect(secondError).toContain("注册门");
    expect(secondError).not.toContain(fixture.botToken);

    registrationBarrier.release();
    expect(await waitForExit(first.child, "check did not finish")).toBe(0);
    const [firstOutput, firstError] = await first.output;
    expect(firstOutput).toContain("检查通过");
    expect(`${firstOutput}\n${firstError}`).not.toContain(fixture.botToken);
    expect(fixture.registerRequests).toHaveLength(1);

    const bindingText = await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8");
    const binding = JSON.parse(bindingText) as {
      version: number;
      bindings: Record<string, string>;
      completion?: { attempt: string; fingerprint: string; botUid: string };
    };
    expect(binding.version).toBe(2);
    expect(Object.values(binding.bindings)).toContain(fixture.botUid);
    expect(binding.completion?.botUid).toBe(fixture.botUid);
    expect(binding.completion?.attempt).toMatch(/^[a-f0-9-]{36}$/u);
    expect(bindingText).not.toContain(fixture.botToken);
  } finally {
    await cleanup(home, fixture, second, first);
    if (secondHome) await rm(secondHome.path, { recursive: true, force: true });
  }
}, 20_000);

test("check ignores unrelated Bun processes whose arguments mention channel entry names", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let check: RunningCli | undefined;
  let unrelated: Bun.Subprocess | undefined;
  try {
    home = await createIsolatedHome("oco-unrelated-process-");
    fixture = await createOctoProtocolFixture();
    const configPath = await writeCliConfig(home, fixture);
    unrelated = Bun.spawn(
      [
        process.execPath,
        "-e",
        "setInterval(() => {}, 1000)",
        "oco",
        "start",
        join(home.path, "src", "cli.ts"),
        "run",
      ],
      {
        cwd: CHECKOUT_ROOT,
        env: cliEnvironment(home.path),
        stdin: "ignore",
        stdout: "ignore",
        stderr: "ignore",
      },
    );
    const processState = await queryProcessState(unrelated.pid);
    if (processState.kind !== "present") throw new Error("unrelated fixture process identity is unavailable");
    const identityPrefix = `pid=${unrelated.pid};start=`;
    if (!processState.snapshot.identity.startsWith(identityPrefix)) {
      throw new Error("unrelated fixture process identity format is unexpected");
    }
    const testUid = typeof process.geteuid === "function" ? process.geteuid() : undefined;
    if (testUid === undefined) throw new Error("this process platform does not expose an effective UID");
    const command = [
      process.execPath,
      "-e",
      "setInterval(() => {}, 1000)",
      "oco",
      "start",
      join(home.path, "src", "cli.ts"),
      "run",
    ].map(argument => JSON.stringify(argument)).join(" ");
    const processTable = `${testUid} ${unrelated.pid} ${processState.snapshot.identity.slice(identityPrefix.length)} ${command}\n`;
    const processTableCalls: string[][] = [];
    const scan = await scanLegacyContenders({
      botUid: fixture.botUid,
      statePath: join(home.path, "state", "channel.sqlite"),
      checkoutRoot: CHECKOUT_ROOT,
      currentPid: process.pid,
      lockPaths: [],
      supervisorPrograms: [],
    }, undefined, 5_000, async args => {
      processTableCalls.push([...args]);
      return { kind: "completed", code: 0, stdout: processTable, stderr: "" };
    });
    expect(scan).toEqual({ complete: true, pids: [], processes: [] });
    expect(processTableCalls).toEqual([["-Ax", "-ww", "-o", "uid=,pid=,lstart=,command="]]);
    check = spawnCli(home, ["check"], configPath);
    expect(await waitForExit(check.child, "check was blocked by an unrelated Bun process")).toBe(0);
    expect(fixture.registerRequests).toHaveLength(1);
  } finally {
    if (unrelated !== undefined && subprocessIsRunning(unrelated)) {
      unrelated.kill("SIGKILL");
      await unrelated.exited;
    }
    await cleanup(home, fixture, check);
  }
}, 20_000);

test("check refuses an online Bot from another HOME and TMPDIR", async () => {
  let home: IsolatedHome | undefined;
  let checkHome: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let service: RunningCli | undefined;
  let check: RunningCli | undefined;
  let unknownCheck: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-check-active-bot-");
    checkHome = await createIsolatedHome("oco-check-active-bot-second-");
    fixture = await createOctoProtocolFixture();
    const sharedAccountHome = home.path;
    const configPath = await writeCliConfig(home, fixture);
    service = spawnCli(home, ["run"], configPath);
    const started = await waitForFixture(
      () => {
        const connection = fixture!.connections.find(candidate => candidate.ready);
        if (connection !== undefined) return connection;
        return service!.child.exitCode === null ? undefined : "service-exited" as const;
      },
      10_000,
      "local Bot service did not connect",
    );
    if (started === "service-exited") {
      const [, stderr] = await service.output;
      throw new Error(
        `local Bot service exited before connecting: ${stderr.replaceAll(fixture.botToken, "[redacted]")}`,
      );
    }
    const connection = started;
    expect(fixture.registerRequests).toHaveLength(1);
    const alternateTemporaryDirectory = join(checkHome.path, "check-tmp");
    await mkdir(alternateTemporaryDirectory);
    const checkConfigPath = await writeCliConfig(checkHome, fixture);
    check = spawnCli(checkHome, ["check"], checkConfigPath, alternateTemporaryDirectory, sharedAccountHome);
    expect(await waitForExit(check.child, "check did not refuse the active Bot")).toBe(1);
    const [, checkError] = await check.output;
    expect(checkError).toContain("同一 Bot 已有 channel 实例运行");
    const unknownTemporaryDirectory = join(checkHome.path, "unknown-check-tmp");
    await mkdir(unknownTemporaryDirectory);
    const unknownConfigPath = await writeCliConfig(checkHome, fixture, {
      botToken: "unknown-local-fixture-token",
    });
    unknownCheck = spawnCli(
      checkHome,
      ["check"],
      unknownConfigPath,
      unknownTemporaryDirectory,
      sharedAccountHome,
    );
    expect(await waitForExit(unknownCheck.child, "unknown identity did not refuse registration")).toBe(1);
    expect(fixture.registerRequests).toHaveLength(1);
    expect(service.child.exitCode).toBeNull();
    expect(connection.ready).toBe(true);

    const previousMessages = fixture.sentMessages.length;
    fixture.sendInbound(connection, {
      fromUid: fixture.ownerUid,
      channelId: `${fixture.ownerUid}@${fixture.botUid}`,
      channelType: 1,
      text: "/status",
      messageId: "920000000000000001",
    });
    await waitForFixture(
      () => fixture!.sentMessages.slice(previousMessages).find(message =>
        message.body.channel_id === fixture!.ownerUid && sentText(message).includes("state=none")),
      5_000,
      "the running Bot stopped serving after check was refused",
    );
  } finally {
    await cleanup(home, fixture, unknownCheck, check, service);
    if (checkHome) await rm(checkHome.path, { recursive: true, force: true });
  }
}, 20_000);

test("the same token finds its stable UID lease even when TMPDIR differs", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-stable-lock-"));
  const firstTmp = join(root, "first-tmp");
  const secondTmp = join(root, "second-tmp");
  const apiUrl = "http://127.0.0.1:12345";
  await mkdir(firstTmp);
  await mkdir(secondTmp);
  try {
    const known = await createBotRegistrationGuard(guardOptions(root, firstTmp, apiUrl, "first-local-token"));
    expect(await known.prepareRegistration()).toBeUndefined();
    await known.beginRegistration();
    const lock = await known.acquireBotLock("stable-home-bot");
    await known.rememberBotUid("stable-home-bot");
    await known.releaseGate();

    const second = await createBotRegistrationGuard(guardOptions(root, secondTmp, apiUrl, "first-local-token"));
    expect(second.trustedBotUid).toBe("stable-home-bot");
    await expect(second.prepareRegistration()).rejects.toThrow("同一 Bot 已有 channel 实例运行");
    await second.releaseGate();
    await lock.release();
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a legacy state UID is not trusted as the current token's registration identity", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let service: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-legacy-registration-");
    fixture = await createOctoProtocolFixture();
    const legacyState = join(home.path, ".local", "state", "omp-channel-octo");
    const oldStore = await openChannelStore(legacyState);
    oldStore.setBotUid("legacy-untrusted-bot");
    oldStore.setOwnerId("legacy-untrusted-bot", "legacy-owner");
    oldStore.close();
    const configPath = await writeCliConfig(home, fixture, { defaultStateDir: true });

    service = spawnCli(home, ["start"], configPath);
    expect(await waitForExit(service.child, "service did not reject the migrated identity mismatch")).not.toBe(0);
    const [, serviceError] = await service.output;
    expect(serviceError).toContain("注册返回的 Bot 身份与迁移数据库不一致");
    expect(fixture.registerRequests).toHaveLength(1);
    expect(fixture.registerRequests[0]?.authorization).toBe(`Bearer ${fixture.botToken}`);
    expect(fixture.connections).toHaveLength(0);

    const migratedStore = await openChannelStore(join(home.path, ".oco", "state"));
    try {
      expect(migratedStore.getBotUid()).toBe("legacy-untrusted-bot");
      expect(migratedStore.getOwnerId("legacy-untrusted-bot")).toBe("legacy-owner");
    } finally {
      migratedStore.close();
    }

    const bindingText = await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8");
    expect(bindingText).not.toContain(fixture.botToken);
    expect(bindingText).toContain(fixture.botUid);
    expect(bindingText).not.toContain("legacy-untrusted-bot");
  } finally {
    await cleanup(home, fixture, service);
  }
}, 20_000);

test("completed state migration survives a SIGKILL restart and fences a different token identity", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let first: RunningCli | undefined;
  let restarted: RunningCli | undefined;
  let differentToken: RunningCli | undefined;
  let blockedRestart: RunningCli | undefined;
  let changedSource: RunningCli | undefined;
  const otherToken = "other-local-fixture-token";
  try {
    home = await createIsolatedHome("oco-migration-restart-");
    fixture = await createOctoProtocolFixture({
      registrationIdentities: {
        [otherToken]: { uid: "other-token-bot", name: "Other Token Bot" },
      },
    });
    const legacyState = join(home.path, ".local", "state", "omp-channel-octo");
    const oldStore = await openChannelStore(legacyState);
    oldStore.setBotUid(fixture.botUid);
    oldStore.setOwnerId(fixture.botUid, "legacy-owner");
    oldStore.close();

    const configPath = await writeCliConfig(home, fixture, { defaultStateDir: true });
    first = spawnCli(home, ["start"], configPath);
    await waitForFixture(
      () => fixture!.connections.find(connection => connection.ready),
      10_000,
      "service did not start after its first state migration",
    );
    expect(fixture.registerRequests).toHaveLength(1);

    first.child.kill("SIGKILL");
    await first.child.exited;
    await first.output;
    const stableLockPath = botLockDatabasePath(
      fixture.botUid,
      join(home.path, ".oco", "registration", "bot-locks"),
    );
    const compatibilityLockPath = legacyBotLockPath(
      fixture.botUid,
      join(home.temporaryDirectory, "omp-channel-octo-locks"),
    );
    const stableLockBefore = await lstat(stableLockPath);
    expect(existsSync(compatibilityLockPath)).toBe(false);
    const unknownLegacyLock = JSON.stringify({ pid: process.pid, botUid: fixture.botUid, token: "unknown-owner" });
    await mkdir(dirname(compatibilityLockPath), { recursive: true });
    await writeFile(compatibilityLockPath, unknownLegacyLock, { encoding: "utf8", mode: 0o600 });
    blockedRestart = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(blockedRestart.child, "unknown legacy lock was not refused")).not.toBe(0);
    const [, blockedRestartError] = await blockedRestart.output;
    expect(blockedRestartError).toContain("旧版 Bot 锁仍存在");
    expect(blockedRestartError).toContain(compatibilityLockPath);
    expect(fixture.registerRequests).toHaveLength(1);
    expect(await readFile(compatibilityLockPath, "utf8")).toBe(unknownLegacyLock);
    await expect(readFile(join(home.path, ".oco", "registration", "registration.gate"), "utf8"))
      .rejects.toThrow();
    const stableLockAfter = await lstat(stableLockPath);
    expect(stableLockAfter.dev).toBe(stableLockBefore.dev);
    expect(stableLockAfter.ino).toBe(stableLockBefore.ino);
    await rm(compatibilityLockPath);

    restarted = spawnCli(home, ["run"], configPath);
    await waitForFixture(
      () => fixture!.connections.slice(1).find(connection => connection.ready),
      10_000,
      "service could not validate and reopen completed migration after SIGKILL",
    );
    expect(fixture.registerRequests).toHaveLength(2);
    restarted.child.kill("SIGTERM");
    expect(await waitForExit(restarted.child, "restarted service did not stop")).toBe(0);
    await restarted.output;


    let ownerBeforeWrongToken: string | null = null;
    const preAttemptStore = await openChannelStore(join(home.path, ".oco", "state"));
    try {
      expect(preAttemptStore.getBotUid()).toBe(fixture.botUid);
      ownerBeforeWrongToken = preAttemptStore.getOwnerId(fixture.botUid);
    } finally {
      preAttemptStore.close();
    }
    expect(ownerBeforeWrongToken).not.toBeNull();

    const differentConfigPath = await writeCliConfig(home, fixture, {
      defaultStateDir: true,
      botToken: otherToken,
    });
    differentToken = spawnCli(home, ["run"], differentConfigPath);
    expect(await waitForExit(differentToken.child, "different token identity was not rejected")).not.toBe(0);
    const [, differentTokenError] = await differentToken.output;
    expect(differentTokenError).toContain("迁移");
    expect(fixture.registerRequests).toHaveLength(3);
    expect(fixture.registerRequests[2]?.authorization).toBe(`Bearer ${otherToken}`);
    expect(fixture.connections).toHaveLength(2);

    const migratedStore = await openChannelStore(join(home.path, ".oco", "state"));
    try {
      expect(migratedStore.getBotUid()).toBe(fixture.botUid);
      expect(migratedStore.getOwnerId(fixture.botUid)).toBe(ownerBeforeWrongToken);
    } finally {
      migratedStore.close();
    }
    const changedLegacyStore = await openChannelStore(legacyState);
    changedLegacyStore.setOwnerId(fixture.botUid, "modified-after-migration");
    changedLegacyStore.close();
    const originalTokenConfig = await writeCliConfig(home, fixture, { defaultStateDir: true });
    changedSource = spawnCli(home, ["run"], originalTokenConfig);
    expect(await waitForExit(changedSource.child, "changed legacy source was not rejected")).not.toBe(0);
    const [, changedSourceError] = await changedSource.output;
    expect(changedSourceError).toContain("旧数据库在迁移后发生变化");
    expect(fixture.registerRequests).toHaveLength(3);

    const persistedLockPath = botLockDatabasePath(
      fixture.botUid,
      join(home.path, ".oco", "registration", "bot-locks"),
    );
    const legacyLockPath = legacyBotLockPath(
      fixture.botUid,
      join(home.temporaryDirectory, "omp-channel-octo-locks"),
    );
    await expect(readFile(join(home.path, ".oco", "registration", "registration.gate"), "utf8"))
      .rejects.toThrow();
    expect(await lstat(persistedLockPath).then(info => info.isFile())).toBe(true);
    expect(existsSync(legacyLockPath)).toBe(false);
  } finally {
    await cleanup(home, fixture, changedSource, differentToken, restarted, blockedRestart, first);
  }
}, 60_000);

test("CLI automatically retries an unresolved new-protocol registration after holder exit", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let first: RunningCli | undefined;
  let retry: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-registration-unknown-cli-");
    fixture = await createOctoProtocolFixture({ registerStatus: 500 });
    await rememberLocalRegistration(
      home.path,
      home.temporaryDirectory,
      fixture.apiUrl,
      fixture.botToken,
      fixture.botUid,
    );
    const configPath = await writeCliConfig(home, fixture);
    const bindingPath = join(home.path, ".oco", "registration", "bindings.json");
    const bindingBefore = JSON.parse(await readFile(bindingPath, "utf8")) as {
      bindings: Record<string, string>;
      completion?: { attempt: string; fingerprint: string; botUid: string };
    };
    const previousCompletion = bindingBefore.completion;
    expect(previousCompletion).toBeDefined();

    first = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(first.child, "unknown registration result did not fail")).not.toBe(0);
    const [, firstError] = await first.output;
    expect(firstError).toContain("HTTP 500");
    expect(fixture.registerRequests).toHaveLength(1);

    const stablePath = botLockDatabasePath(
      fixture.botUid,
      join(home.path, ".oco", "registration", "bot-locks"),
    );
    const compatibilityPath = legacyBotLockPath(
      fixture.botUid,
      join(home.temporaryDirectory, "omp-channel-octo-locks"),
    );
    const gatePath = join(home.path, ".oco", "registration", "registration.gate");
    const firstGateText = await readFile(gatePath, "utf8");
    const firstGate = JSON.parse(firstGateText) as {
      phase: string;
      attempt: string;
      fingerprint: string;
      holderPid: number;
      processLease?: string;
    };
    expect(firstGate).toMatchObject({ phase: "pending", holderPid: first.child.pid, processLease: "sqlite-exclusive-v1" });
    expect(firstGate.attempt).not.toBe(previousCompletion!.attempt);
    const stableBefore = await lstat(stablePath);
    expect(existsSync(compatibilityPath)).toBe(false);

    retry = spawnCli(home, ["run"], configPath);
    expect(await waitForExit(retry.child, "recovered registration retry did not finish")).not.toBe(0);
    const [, retryError] = await retry.output;
    expect(retryError).toContain("HTTP 500");
    expect(fixture.registerRequests).toHaveLength(2);

    const retryGateText = await readFile(gatePath, "utf8");
    const retryGate = JSON.parse(retryGateText) as {
      phase: string;
      attempt: string;
      fingerprint: string;
      holderPid: number;
      processLease?: string;
    };
    expect(retryGate).toMatchObject({
      phase: "pending",
      fingerprint: firstGate.fingerprint,
      holderPid: retry.child.pid,
      processLease: "sqlite-exclusive-v1",
    });
    expect(retryGate.attempt).not.toBe(firstGate.attempt);
    expect(retryGateText).not.toBe(firstGateText);
    const bindingAfterRetry = JSON.parse(await readFile(bindingPath, "utf8")) as {
      bindings: Record<string, string>;
      completion?: { attempt: string; fingerprint: string; botUid: string };
    };
    expect(bindingAfterRetry.bindings[firstGate.fingerprint]).toBe(fixture.botUid);
    expect(bindingAfterRetry.completion).toEqual(previousCompletion);
    expect(bindingAfterRetry.completion?.attempt).not.toBe(retryGate.attempt);

    const stableAfter = await lstat(stablePath);
    expect(stableAfter.dev).toBe(stableBefore.dev);
    expect(stableAfter.ino).toBe(stableBefore.ino);
    expect(existsSync(compatibilityPath)).toBe(false);
  } finally {
    await cleanup(home, fixture, retry, first);
  }
}, 20_000);

test("legacy lock checks require an exact known UID and leave other Bot locks alone", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-stale-"));
  const botLockDirectory = join(root, "bot-locks");
  const uid = "legacy-residual-bot";
  const lockPath = legacyBotLockPath(uid, botLockDirectory);
  await mkdir(botLockDirectory, { recursive: true });
  const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
  await dead.exited;
  const lockContents = JSON.stringify({ pid: dead.pid, botUid: uid, token: "old-instance" });
  await writeFile(lockPath, lockContents, { encoding: "utf8", mode: 0o600 });
  try {
    const known = await createBotRegistrationGuard(guardOptions(root, botLockDirectory));
    await expect(known.prepareRegistration(uid)).rejects.toThrow("旧版 Bot 锁");
    await known.releaseGate();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);

    const unrelated = await createBotRegistrationGuard(
      guardOptions(root, botLockDirectory, "http://127.0.0.1:12345", "unrelated-local-token"),
    );
    expect(await unrelated.prepareRegistration()).toBeUndefined();
    await unrelated.beginRegistration();
    const lock = await unrelated.acquireBotLock("new-bot");
    await unrelated.rememberBotUid("new-bot");
    await unrelated.releaseGate();
    await lock.release();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);
    expect(await readFile(join(root, ".oco", "registration", "bindings.json"), "utf8")).toContain("new-bot");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a known API response survives a post-dispatch stale-lock refusal without wedging the gate", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-lock-after-response-"));
  const botLockDirectory = join(root, "legacy-tmp");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "post-response-local-token";
  const uid = "server-returned-bot";
  await mkdir(botLockDirectory, { recursive: true });
  try {
    const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory, apiUrl, botToken));
    expect(await guard.prepareRegistration()).toBeUndefined();
    await guard.beginRegistration();
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
    await dead.exited;
    const lockPath = legacyBotLockPath(uid, botLockDirectory);
    const lockContents = JSON.stringify({ pid: dead.pid, botUid: uid, token: "legacy-owner" });
    await writeFile(lockPath, lockContents, { encoding: "utf8", mode: 0o600 });

    await expect(guard.acquireBotLock(uid)).rejects.toThrow("旧版");
    await guard.releaseGate();
    expect(await readFile(join(root, ".oco", "registration", "bindings.json"), "utf8")).toContain(uid);
    await expect(readFile(join(root, ".oco", "registration", "registration.gate"), "utf8")).rejects.toThrow();

    const retry = await createBotRegistrationGuard(guardOptions(root, botLockDirectory, apiUrl, botToken));
    expect(retry.trustedBotUid).toBe(uid);
    await expect(retry.prepareRegistration()).rejects.toThrow("旧版");
    await retry.releaseGate();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("unknown CLI registration leaves another Bot's legacy lock untouched", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let check: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-unknown-other-bot-lock-");
    fixture = await createOctoProtocolFixture();
    const configPath = await writeCliConfig(home, fixture);
    const lockDirectory = join(home.temporaryDirectory, "omp-channel-octo-locks");
    await mkdir(lockDirectory, { recursive: true });
    const unrelatedUid = "unrelated-known-old-bot";
    const lockPath = legacyBotLockPath(unrelatedUid, lockDirectory);
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
    await dead.exited;
    const contents = JSON.stringify({ pid: dead.pid, botUid: unrelatedUid, token: "old-instance" });
    await writeFile(lockPath, contents, { encoding: "utf8", mode: 0o600 });

    check = spawnCli(home, ["check"], configPath);
    expect(await waitForExit(check.child, "unknown registration did not complete")).toBe(0);
    expect(fixture.registerRequests).toHaveLength(1);
    expect(fixture.registerRequests[0]?.authorization).toBe(`Bearer ${fixture.botToken}`);
    expect(fixture.botUid).not.toBe(unrelatedUid);
    expect(await readFile(lockPath, "utf8")).toBe(contents);
  } finally {
    await cleanup(home, fixture, check);
  }
}, 20_000);

test("unknown UID preflight refuses an active legacy Supervisor source despite a token fingerprint mismatch", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let check: RunningCli | undefined;
  try {
    home = await createIsolatedHome("oco-unknown-active-supervisor-");
    fixture = await createOctoProtocolFixture();
    const configPath = await writeCliConfig(home, fixture, { botToken: "new-token" });
    const currentConfig = JSON.parse(await readFile(configPath, "utf8")) as Record<string, unknown>;
    const legacyConfigPath = join(home.path, "legacy-config.json");
    await writeFile(legacyConfigPath, JSON.stringify({
      ...currentConfig,
      botToken: "rotated-legacy-token",
      stateDir: join(home.path, "legacy-state"),
    }), { encoding: "utf8", mode: 0o600 });
    const supervisor: FakeSupervisorConfig = {
      service: {
        name: "old-channel",
        command: process.execPath,
        args: [resolve(CHECKOUT_ROOT, "src", "cli.ts"), "start", "--config", legacyConfigPath],
        cwd: CHECKOUT_ROOT,
      },
      pid: process.pid,
    };

    check = spawnCli(home, ["check"], configPath, home.temporaryDirectory, home.path, supervisor);
    expect(await waitForExit(check.child, "unknown registration preflight did not finish")).not.toBe(0);
    const [, stderr] = await check.output;
    expect(stderr).toContain("无法证明");
    expect(stderr).toContain("old-channel");
    expect(fixture.registerRequests).toHaveLength(0);
  } finally {
    await cleanup(home, fixture, check);
  }
}, 20_000);

test("start quiesces a verified legacy contender and recovers a SIGKILL pending gate before migration", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let ordinaryRun: RunningCli | undefined;
  let ordinaryCheck: RunningCli | undefined;
  let service: RunningCli | undefined;
  let restarted: RunningCli | undefined;
  let oldCompetitor: Bun.Subprocess | undefined;
  let registrationBarrier: FixtureRegistrationBarrier | undefined;
  try {
    home = await createIsolatedHome("oco-legacy-migration-lock-");
    registrationBarrier = createFixtureRegistrationBarrier();
    fixture = await createOctoProtocolFixture({ registrationBarrier });
    const legacyState = join(home.path, ".local", "state", "omp-channel-octo");
    const oldStore = await openChannelStore(legacyState);
    oldStore.setBotUid(fixture.botUid);
    oldStore.setOwnerId(fixture.botUid, "legacy-owner");
    oldStore.close();
    const configPath = await writeCliConfig(home, fixture, { defaultStateDir: true, omitOwnerId: true });
    const oldConfigDirectory = join(home.path, ".config", "omp-channel-octo");
    await mkdir(oldConfigDirectory, { recursive: true });
    await writeFile(
      join(oldConfigDirectory, "config.json"),
      JSON.stringify({ stateDir: legacyState }),
      { mode: 0o600 },
    );
    const lockDirectory = join(home.temporaryDirectory, "omp-channel-octo-locks");
    await mkdir(lockDirectory, { recursive: true });
    const lockPath = legacyBotLockPath(fixture.botUid, lockDirectory);
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
    await dead.exited;
    const staleContents = JSON.stringify({ pid: dead.pid, botUid: fixture.botUid, token: "legacy-owner" });
    await writeFile(lockPath, staleContents, { encoding: "utf8", mode: 0o600 });

    const unrelatedUid = "unrelated-dead-legacy-bot";
    const unrelatedLockPath = legacyBotLockPath(unrelatedUid, lockDirectory);
    const unrelatedContents = JSON.stringify({ pid: dead.pid, botUid: unrelatedUid, token: "other-old-instance" });
    await writeFile(unrelatedLockPath, unrelatedContents, { encoding: "utf8", mode: 0o600 });

    const readyFile = join(home.path, "legacy-contender-ready");
    const continueFile = join(home.path, "legacy-contender-continue");
    const lockedFile = join(home.path, "legacy-contender-locked");
    const aotVersion = "a".repeat(64);
    const aotDirectory = join(home.path, "old-checkout", "versions", aotVersion);
    const competitorPath = join(aotDirectory, "custom-channel");
    await mkdir(aotDirectory, { recursive: true });
    await writeFile(join(aotDirectory, "aot-manifest.json"), JSON.stringify({ versionId: aotVersion }));
    await writeFile(join(aotDirectory, "oco-agent-runtime"), "fixture");
    await writeFile(join(aotDirectory, "oco-watchdog"), "fixture");
    await writeFile(competitorPath, `#!/bin/sh
test -r "$OCO_LEGACY_LOCK_PATH" || exit 2
if kill -0 "$OCO_LEGACY_OWNER_PID" 2>/dev/null; then exit 3; fi
: > "$OCO_COMPETITOR_READY"
while [ ! -f "$OCO_COMPETITOR_CONTINUE" ]; do /bin/sleep 0.02; done
rm -f "$OCO_LEGACY_LOCK_PATH"
printf '{"pid":%s,"botUid":"%s","token":"stale-contender"}\\n' "$$" "$OCO_LEGACY_BOT_UID" > "$OCO_LEGACY_LOCK_PATH"
: > "$OCO_COMPETITOR_LOCKED"
while :; do /bin/sleep 1; done
`, { mode: 0o700 });
    oldCompetitor = Bun.spawn([competitorPath, "serve"], {
      cwd: CHECKOUT_ROOT,
      env: cliEnvironment(home.path, {
        TMPDIR: home.temporaryDirectory,
        OCO_LEGACY_LOCK_PATH: lockPath,
        OCO_LEGACY_OWNER_PID: String(dead.pid),
        OCO_LEGACY_BOT_UID: fixture.botUid,
        OCO_COMPETITOR_READY: readyFile,
        OCO_COMPETITOR_CONTINUE: continueFile,
        OCO_COMPETITOR_LOCKED: lockedFile,
      }),
      stdin: "ignore",
      stdout: "ignore",
      stderr: "ignore",
    });
    await waitForFixture(
      () => existsSync(readyFile) ? true : undefined,
      5_000,
      "legacy contender did not observe the stale lock",
    );
    const legacyPendingGate = await createLegacyPendingGate(home, fixture.apiUrl, fixture.botToken);


    const legacyScanProcess = await captureLegacyProcessIdentity(oldCompetitor.pid);
    const stoppedFile = join(home.path, "legacy-supervisor-stopped");
    const supervisor: FakeSupervisorConfig = {
      service: {
        name: "legacy-channel",
        command: competitorPath,
        args: ["serve"],
        cwd: CHECKOUT_ROOT,
      },
      pid: oldCompetitor.pid,
      stopPid: oldCompetitor.pid,
      stoppedFile,
      legacyScanProcesses: [legacyScanProcess],
    };
    ordinaryRun = spawnCli(home, ["run"], configPath, home.temporaryDirectory, home.path, supervisor);
    expect(await waitForExit(ordinaryRun.child, "ordinary run unexpectedly migrated legacy state")).not.toBe(0);
    expect(fixture.registerRequests).toHaveLength(0);
    expect(await readFile(lockPath, "utf8")).toBe(staleContents);
    expect(existsSync(join(home.path, ".oco", "state", "channel.sqlite"))).toBe(false);
    expect(oldCompetitor.exitCode).toBe(null);
    expect(oldCompetitor.signalCode).toBe(null);
    expect(existsSync(stoppedFile)).toBe(false);
    expect(await readFile(legacyPendingGate.path, "utf8")).toBe(legacyPendingGate.text);

    await ordinaryRun.output;
    ordinaryRun = undefined;
    ordinaryCheck = spawnCli(home, ["check"], configPath, home.temporaryDirectory, home.path, supervisor);
    expect(await waitForExit(ordinaryCheck.child, "ordinary check unexpectedly recovered a legacy gate")).not.toBe(0);
    expect(fixture.registerRequests).toHaveLength(0);
    expect(oldCompetitor.exitCode).toBe(null);
    expect(existsSync(stoppedFile)).toBe(false);
    expect(oldCompetitor.signalCode).toBe(null);
    expect(await readFile(legacyPendingGate.path, "utf8")).toBe(legacyPendingGate.text);
    await ordinaryCheck.output;
    ordinaryCheck = undefined;

    await writeFile(continueFile, "");
    await waitForFixture(
      () => existsSync(lockedFile) ? true : undefined,
      5_000,
      "legacy contender did not replace the stale lock",
    );
    const competingContents = await readFile(lockPath, "utf8");
    expect(JSON.parse(competingContents)).toMatchObject({ pid: oldCompetitor.pid, botUid: fixture.botUid });

    service = spawnCli(home, ["start"], configPath, home.temporaryDirectory, home.path, supervisor);
    let registrationWait: "entered" | "service-exited";
    try {
      registrationWait = await waitForFixture(
        () => {
          if (fixture!.registerRequests.length > 0) return "entered" as const;
          return subprocessIsRunning(service!.child) ? undefined : "service-exited" as const;
        },
        10_000,
        "upgraded service did not reach registration before exit",
      );
    } catch (error) {
      if (subprocessIsRunning(service.child)) {
        service.child.kill("SIGKILL");
        await service.child.exited;
      }
      const [, stderr] = await service.output;
      throw new Error(
        `${error instanceof Error ? error.message : String(error)}\n${stderr.replaceAll(fixture.botToken, "[redacted]")}`,
      );
    }
    if (registrationWait === "service-exited") {
      const [, stderr] = await service.output;
      throw new Error(
        `upgraded service exited before reaching registration: ${stderr.replaceAll(fixture.botToken, "[redacted]")}`,
      );
    }
    // The fixture records the request before its handler resolves the barrier's entered promise.
    expect(fixture.registerRequests).toHaveLength(1);
    const recoveredGate = JSON.parse(await readFile(legacyPendingGate.path, "utf8")) as {
      phase: string;
      attempt: string;
      fingerprint: string;
      holderPid: number;
      processLease?: string;
    };
    expect(recoveredGate).toMatchObject({
      phase: "pending",
      fingerprint: legacyPendingGate.fingerprint,
      holderPid: service.child.pid,
      processLease: "sqlite-exclusive-v1",
    });
    expect(recoveredGate.attempt).not.toBe(legacyPendingGate.attempt);
    expect(existsSync(stoppedFile)).toBe(true);
    await oldCompetitor.exited;
    oldCompetitor = undefined;
    const stableLockPath = botLockDatabasePath(
      fixture.botUid,
      join(home.path, ".oco", "registration", "bot-locks"),
    );
    await expect(acquireBotLockStrict(
      fixture.botUid,
      join(home.path, ".oco", "registration", "bot-locks"),
    )).rejects.toThrow();
    expect(existsSync(stableLockPath)).toBe(true);
    await expect(readFile(lockPath, "utf8")).rejects.toThrow();
    expect(await readFile(unrelatedLockPath, "utf8")).toBe(unrelatedContents);
    await expect(readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8"))
      .rejects.toThrow();

    const retiredName = (await readdir(lockDirectory)).find(name => name.startsWith(`${basename(lockPath)}.retired-`));
    expect(retiredName).toBeDefined();
    expect(await readFile(join(lockDirectory, retiredName!), "utf8")).toBe(competingContents);
    registrationBarrier.release();
    await waitForFixture(
      () => fixture!.connections.find(connection => connection.ready),
      10_000,
      "CLI did not migrate and start after verified legacy quiescence",
    );
    expect(fixture.registerRequests).toHaveLength(1);
    const binding = JSON.parse(await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8")) as {
      bindings: Record<string, string>;
    };
    const fingerprint = createHash("sha256")
      .update("oco-registration-v1\0", "utf8")
      .update(fixture.apiUrl, "utf8")
      .update("\0", "utf8")
      .update(fixture.botToken, "utf8")
      .digest("hex");
    expect(binding.bindings[fingerprint]).toBe(fixture.botUid);

    const migrated = await openChannelStore(join(home.path, ".oco", "state"));
    expect(migrated.getOwnerId(fixture.botUid)).toBe("legacy-owner");
    migrated.close();
    const preserved = await openChannelStore(legacyState);
    expect(preserved.getOwnerId(fixture.botUid)).toBe("legacy-owner");
    preserved.close();

    service.child.kill("SIGTERM");
    expect(await waitForExit(service.child, "first upgraded service did not stop")).toBe(0);
    await service.output;
    service = undefined;
    restarted = spawnCli(home, ["start"], configPath, home.temporaryDirectory, home.path, supervisor);
    await waitForFixture(
      () => fixture!.connections.slice(1).find(connection => connection.ready),
      10_000,
      "upgraded service did not restart using the persisted API identity binding",
    );
    expect(fixture.registerRequests).toHaveLength(2);
    restarted.child.kill("SIGTERM");
    expect(await waitForExit(restarted.child, "restarted upgraded service did not stop")).toBe(0);
    await restarted.output;
  } finally {
    if (oldCompetitor && subprocessIsRunning(oldCompetitor)) {
      oldCompetitor.kill("SIGKILL");
      await oldCompetitor.exited;
    }
    registrationBarrier?.release();
    await cleanup(home, fixture, restarted, service, ordinaryCheck, ordinaryRun);
  }
}, 60_000);


test("unknown bootstrap refuses live or unrecognizable locks", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-active-"));
  const botLockDirectory = join(root, "bot-locks");
  const uid = "live-legacy-bot";
  const lockPath = legacyBotLockPath(uid, botLockDirectory);
  await mkdir(botLockDirectory, { recursive: true });
  try {
    for (const contents of [JSON.stringify({ pid: process.pid, botUid: uid, token: "old-instance" }), "{"]) {
      await writeFile(lockPath, contents, { encoding: "utf8", mode: 0o600 });
      const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory));
      await expect(guard.prepareRegistration(uid)).rejects.toThrow("旧版");
      await guard.releaseGate();
      expect(await readFile(lockPath, "utf8")).toBe(contents);
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a stale legacy UID lock is not reclaimed without new-protocol ownership proof", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-trusted-stale-"));
  const botLockDirectory = join(root, "bot-locks");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "trusted-local-fixture-token";
  const uid = "trusted-residual-bot";
  await mkdir(botLockDirectory, { recursive: true });
  try {
    await rememberLocalRegistration(root, botLockDirectory, apiUrl, botToken, uid);
    const trusted = await createBotRegistrationGuard(guardOptions(root, botLockDirectory, apiUrl, botToken));
    expect(trusted.trustedBotUid).toBe(uid);
    await trusted.releaseGate();
    const differentToken = await createBotRegistrationGuard(
      guardOptions(root, botLockDirectory, apiUrl, "different-local-fixture-token"),
    );
    expect(differentToken.trustedBotUid).toBeUndefined();
    await differentToken.releaseGate();
    const differentSource = await createBotRegistrationGuard(
      guardOptions(root, botLockDirectory, "http://127.0.0.1:12346", botToken),
    );
    expect(differentSource.trustedBotUid).toBeUndefined();
    await differentSource.releaseGate();
    expect(await readFile(join(root, ".oco", "registration", "bindings.json"), "utf8")).not.toContain(botToken);
    const dead = Bun.spawn([process.execPath, "-e", "process.exit(0)"], { stdio: ["ignore", "ignore", "ignore"] });
    await dead.exited;
    const lockPath = legacyBotLockPath(uid, botLockDirectory);
    const lockContents = JSON.stringify({ pid: dead.pid, botUid: uid });
    await writeFile(lockPath, lockContents, { encoding: "utf8", mode: 0o600 });

    const guard = await createBotRegistrationGuard(guardOptions(root, botLockDirectory, apiUrl, botToken));
    expect(guard.trustedBotUid).toBe(uid);
    await expect(guard.prepareRegistration()).rejects.toThrow("旧版 Bot 锁仍存在");
    await guard.releaseGate();
    expect(await readFile(lockPath, "utf8")).toBe(lockContents);

    const stableDirectory = join(root, ".oco", "registration", "bot-locks");
    const lease = await acquireBotLockStrict(uid, stableDirectory);
    await lease.release();
    expect(existsSync(botLockDatabasePath(uid, stableDirectory))).toBe(true);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a live legacy lock is preserved and prevents the new pre-register lock", async () => {
  const root = await mkdtemp(join(tmpdir(), "oco-registration-legacy-active-"));
  const legacyDirectory = join(root, "legacy-tmp");
  const apiUrl = "http://127.0.0.1:12345";
  const botToken = "legacy-active-local-token";
  const uid = "legacy-active-bot";
  await mkdir(legacyDirectory);
  try {
    await rememberLocalRegistration(root, legacyDirectory, apiUrl, botToken, uid);
    const legacyPath = legacyBotLockPath(uid, legacyDirectory);
    const legacyContents = JSON.stringify({ pid: process.pid, botUid: uid, token: "old-instance" });
    await writeFile(legacyPath, legacyContents, { encoding: "utf8", mode: 0o600 });

    const guard = await createBotRegistrationGuard(guardOptions(root, legacyDirectory, apiUrl, botToken));
    await expect(guard.prepareRegistration()).rejects.toThrow("旧版 Bot 锁仍存在");
    await guard.releaseGate();
    expect(await readFile(legacyPath, "utf8")).toBe(legacyContents);
    expect(existsSync(botLockDatabasePath(uid, join(root, ".oco", "registration", "bot-locks")))).toBe(true);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});









test("start quiesces existing custom and source-less default state without migrating it", async () => {
  for (const scenario of [
    { label: "custom", defaultStateDir: false },
    { label: "default-current", defaultStateDir: true },
  ] as const) {
    let home: IsolatedHome | undefined;
    let fixture: OctoProtocolFixture | undefined;
    let service: RunningCli | undefined;
    let old: AotLegacyContender | undefined;
    let barrier: FixtureRegistrationBarrier | undefined;
    try {
      home = await createIsolatedHome(`oco-${scenario.label}-state-takeover-`);
      barrier = createFixtureRegistrationBarrier();
      fixture = await createOctoProtocolFixture({ registrationBarrier: barrier });
      const stateDir = scenario.defaultStateDir
        ? join(home.path, ".oco", "state")
        : join(home.path, "custom-state");
      const state = await openChannelStore(stateDir);
      state.setBotUid(fixture.botUid);
      state.setOwnerId(fixture.botUid, `${scenario.label}-owner`);
      state.close();

      const configPath = await writeCliConfig(home, fixture, {
        defaultStateDir: scenario.defaultStateDir,
        stateDir,
        omitOwnerId: true,
      });
      const lockDirectory = join(home.temporaryDirectory, "omp-channel-octo-locks");
      const oldConfigPath = await writeSupervisorConfig(home, fixture, stateDir, scenario.label);
      const contender = await createAotLegacyContender(
        home,
        fixture.botUid,
        lockDirectory,
        scenario.label,
        oldConfigPath,
      );
      old = contender;
      const archivedContents = await readFile(contender.lockPath, "utf8");
      expect(JSON.parse(archivedContents)).toMatchObject({ pid: contender.child.pid, botUid: fixture.botUid });
      expect(contender.supervisor.pid).toBe(contender.child.pid);
      expect(contender.supervisor.stopPid).toBe(contender.child.pid);
      const unrelatedUid = `unrelated-${scenario.label}-bot`;
      const unrelatedPath = legacyBotLockPath(unrelatedUid, lockDirectory);
      const unrelatedContents = JSON.stringify({ pid: process.pid, botUid: unrelatedUid, token: "untouched" });
      await writeFile(unrelatedPath, unrelatedContents, { encoding: "utf8", mode: 0o600 });
      const oldGate = await createLegacyPendingGate(home, fixture.apiUrl, fixture.botToken);

      service = spawnCli(home, ["start"], configPath, home.temporaryDirectory, home.path, contender.supervisor);
      const registrationReached = await waitForFixture(
        () => {
          if (fixture!.registerRequests.length > 0) {
            const oldProcessExited = existsSync(contender.exitConfirmedFile)
              && !subprocessIsRunning(contender.child);
            return oldProcessExited ? "request-after-exit" as const : "request-before-exit" as const;
          }
          return subprocessIsRunning(service!.child) ? undefined : "exited" as const;
        },
        10_000,
        `${scenario.label} service did not reach registration`,
      );
      if (registrationReached === "exited") {
        const [, stderr] = await service.output;
        throw new Error(`${scenario.label} service exited before registration: ${stderr.replaceAll(fixture.botToken, "[redacted]")}`);
      }
      expect(registrationReached).toBe("request-after-exit");
      expect(fixture.registerRequests).toHaveLength(1);
      expect(existsSync(contender.stoppedFile)).toBe(true);
      await waitForSubprocessTermination(contender.child, `${scenario.label} exact old channel was not stopped`);
      expect(contender.child.signalCode).toBe("SIGTERM");
      await expect(readFile(contender.lockPath, "utf8")).rejects.toThrow();
      expect(await readFile(unrelatedPath, "utf8")).toBe(unrelatedContents);

      const recoveredGate = JSON.parse(await readFile(oldGate.path, "utf8")) as {
        phase: string;
        attempt: string;
        fingerprint: string;
        holderPid: number;
        processLease?: string;
      };
      expect(recoveredGate).toMatchObject({
        phase: "pending",
        fingerprint: oldGate.fingerprint,
        holderPid: service.child.pid,
        processLease: "sqlite-exclusive-v1",
      });
      expect(recoveredGate.attempt).not.toBe(oldGate.attempt);
      await expect(readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8")).rejects.toThrow();
      const retired = (await readdir(lockDirectory))
        .find(name => name.startsWith(`${basename(contender.lockPath)}.retired-`));
      expect(retired).toBeDefined();
      expect(await readFile(join(lockDirectory, retired!), "utf8")).toBe(archivedContents);

      const stableDirectory = join(home.path, ".oco", "registration", "bot-locks");
      await expect(acquireBotLockStrict(fixture.botUid, stableDirectory)).rejects.toThrow();
      barrier.release();
      await waitForFixture(
        () => fixture!.connections.find(connection => connection.ready),
        10_000,
        `${scenario.label} service did not start after registration`,
      );
      const fingerprint = createHash("sha256")
        .update("oco-registration-v1\0", "utf8")
        .update(fixture.apiUrl, "utf8")
        .update("\0", "utf8")
        .update(fixture.botToken, "utf8")
        .digest("hex");
      const binding = JSON.parse(await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8")) as {
        bindings: Record<string, string>;
      };
      expect(binding.bindings[fingerprint]).toBe(fixture.botUid);

      service.child.kill("SIGTERM");
      expect(await waitForExit(service.child, `${scenario.label} upgraded service did not stop`)).toBe(0);
      await service.output;
      service = undefined;
      const preserved = await openChannelStore(stateDir);
      expect(preserved.getOwnerId(fixture.botUid)).toBe(`${scenario.label}-owner`);
      preserved.close();
      if (scenario.defaultStateDir) {
        expect(existsSync(join(home.path, ".local", "state", "omp-channel-octo", "channel.sqlite"))).toBe(false);
        expect(existsSync(join(stateDir, ".state-migration.json"))).toBe(false);
      } else {
        expect(existsSync(join(home.path, ".oco", "state", "channel.sqlite"))).toBe(false);
      }

      const released = await acquireBotLockStrict(fixture.botUid, stableDirectory);
      await released.release();



    } finally {
      if (old !== undefined && subprocessIsRunning(old.child)) {
        old.child.kill("SIGKILL");
        await old.child.exited;
      }
      barrier?.release();
      await cleanup(home, fixture, service);
    }
  }
}, 60_000);

test("start validates a current state's UID against the real API identity before using its records", async () => {
  for (const scenario of [
    { label: "custom-mismatch", defaultStateDir: false },
    { label: "default-mismatch", defaultStateDir: true },
  ] as const) {
    let home: IsolatedHome | undefined;
    let fixture: OctoProtocolFixture | undefined;
    let service: RunningCli | undefined;
    try {
      home = await createIsolatedHome(`oco-${scenario.label}-`);
      fixture = await createOctoProtocolFixture();
      const stateDir = scenario.defaultStateDir
        ? join(home.path, ".oco", "state")
        : join(home.path, "custom-state");
      const candidateUid = `state-${scenario.label}-bot`;
      const state = await openChannelStore(stateDir);
      state.setBotUid(candidateUid);
      state.setOwnerId(candidateUid, "preserve-on-identity-error");
      state.close();
      const configPath = await writeCliConfig(home, fixture, {
        defaultStateDir: scenario.defaultStateDir,
        stateDir,
      });

      service = spawnCli(home, ["start"], configPath, home.temporaryDirectory, home.path);
      expect(await waitForExit(service.child, `${scenario.label} identity mismatch did not fail`)).not.toBe(0);
      const [, stderr] = await service.output;
      expect(stderr).toContain("迁移数据库不一致");
      expect(fixture.registerRequests).toHaveLength(1);
      const fingerprint = createHash("sha256")
        .update("oco-registration-v1\0", "utf8")
        .update(fixture.apiUrl, "utf8")
        .update("\0", "utf8")
        .update(fixture.botToken, "utf8")
        .digest("hex");
      const bindings = JSON.parse(await readFile(join(home.path, ".oco", "registration", "bindings.json"), "utf8")) as {
        bindings: Record<string, string>;
      };
      expect(bindings.bindings[fingerprint]).toBe(fixture.botUid);
      expect(bindings.bindings[fingerprint]).not.toBe(candidateUid);
      const preserved = await openChannelStore(stateDir);
      expect(preserved.getBotUid()).toBe(candidateUid);
      expect(preserved.getOwnerId(candidateUid)).toBe("preserve-on-identity-error");
      preserved.close();
      expect(fixture.connections).toHaveLength(0);
      if (scenario.defaultStateDir) {
        expect(existsSync(join(home.path, ".local", "state", "omp-channel-octo", "channel.sqlite"))).toBe(false);
        expect(existsSync(join(stateDir, ".state-migration.json"))).toBe(false);
      }
    } finally {
      await cleanup(home, fixture, service);
    }
  }
}, 60_000);

test("start does not stop a channel when the existing state UID conflicts with a trusted token binding", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let service: RunningCli | undefined;
  let old: AotLegacyContender | undefined;
  try {
    home = await createIsolatedHome("oco-current-state-trusted-mismatch-");
    fixture = await createOctoProtocolFixture();
    const stateDir = join(home.path, "custom-state");
    const stateUid = "another-bot-state";
    const state = await openChannelStore(stateDir);
    state.setBotUid(stateUid);
    state.setOwnerId(stateUid, "wrong-bot-owner");
    state.close();
    const configPath = await writeCliConfig(home, fixture, { stateDir });
    const lockDirectory = join(home.temporaryDirectory, "omp-channel-octo-locks");
    await rememberLocalRegistration(
      home.path,
      lockDirectory,
      fixture.apiUrl,
      fixture.botToken,
      fixture.botUid,
    );
    old = await createAotLegacyContender(home, stateUid, lockDirectory, "trusted-mismatch", configPath);
    const lockContents = await readFile(old.lockPath, "utf8");

    service = spawnCli(home, ["start"], configPath, home.temporaryDirectory, home.path, old.supervisor);
    expect(await waitForExit(service.child, "trusted UID mismatch did not reject start")).not.toBe(0);
    const [, stderr] = await service.output;
    expect(stderr).toContain("可信身份不一致");
    expect(fixture.registerRequests).toHaveLength(0);
    expect(old.child.signalCode).toBe(null);
    expect(existsSync(old.stoppedFile)).toBe(false);
    expect(await readFile(old.lockPath, "utf8")).toBe(lockContents);
    const preserved = await openChannelStore(stateDir);
    expect(preserved.getOwnerId(stateUid)).toBe("wrong-bot-owner");
    preserved.close();
  } finally {
    if (old !== undefined && subprocessIsRunning(old.child)) {
      old.child.kill("SIGKILL");
      await old.child.exited;
    }
    await cleanup(home, fixture, service);
  }
}, 30_000);

test("an arbitrary current state path is never treated as the supervisor's HOME without config evidence", async () => {
  let home: IsolatedHome | undefined;
  let fixture: OctoProtocolFixture | undefined;
  let service: RunningCli | undefined;
  let old: AotLegacyContender | undefined;
  try {
    home = await createIsolatedHome("oco-custom-state-without-source-config-");
    fixture = await createOctoProtocolFixture();
    const stateDir = join(home.path, "one", "two", "three");
    const state = await openChannelStore(stateDir);
    state.setBotUid(fixture.botUid);
    state.setOwnerId(fixture.botUid, "custom-path-owner");
    state.close();
    const configPath = await writeCliConfig(home, fixture, { stateDir });
    const lockDirectory = join(home.temporaryDirectory, "omp-channel-octo-locks");
    old = await createAotLegacyContender(home, fixture.botUid, lockDirectory, "custom-without-source-config");
    const lockContents = await readFile(old.lockPath, "utf8");

    service = spawnCli(home, ["start"], configPath, home.temporaryDirectory, home.path, old.supervisor);
    expect(await waitForExit(service.child, "unmapped supervisor state unexpectedly passed")).not.toBe(0);
    const [, stderr] = await service.output;
    expect(stderr).toContain("监督器中的 OCO channel state 身份缺失或冲突");
    expect(fixture.registerRequests).toHaveLength(0);
    expect(old.child.exitCode).toBe(null);
    expect(old.child.signalCode).toBe(null);
    expect(existsSync(old.stoppedFile)).toBe(false);
    expect(await readFile(old.lockPath, "utf8")).toBe(lockContents);
    const preserved = await openChannelStore(stateDir);
    expect(preserved.getOwnerId(fixture.botUid)).toBe("custom-path-owner");
    preserved.close();
  } finally {
    if (old !== undefined && subprocessIsRunning(old.child)) {
      old.child.kill("SIGKILL");
      await old.child.exited;
    }
    await cleanup(home, fixture, service);
  }
}, 30_000);
