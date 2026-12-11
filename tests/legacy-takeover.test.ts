import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  quiesceLegacyChannels,
  type LegacyContenderScanInput,
  type LegacyTakeoverDependencies,
  type LegacyTakeoverProcesses,
  type LegacyTakeoverResult,
} from "../src/runtime/legacy-takeover.ts";
import { queryProcessState } from "../src/omp/process.ts";
import type { ProcessQueryResult } from "../src/omp/process.ts";
import type {
  SupervisorClient,
  SupervisorInfo,
  SupervisorProgram,
  SupervisorTarget,
} from "../src/runtime/supervisor.ts";

const CHECKOUT = "/repo/omp-channel-octo";
const OLD_PID = 42_424;
const REGISTRATION_FINGERPRINT = "a".repeat(64);
const LEGACY_TARGET: SupervisorTarget = { kind: "super", program: "legacy-channel" };
const LEGACY_PROGRAM: SupervisorProgram = {
  name: LEGACY_TARGET.program,
  command: "oco",
  args: ["start"],
  cwd: CHECKOUT,
};

type FakeSupervisor = Pick<SupervisorClient, "listPrograms" | "info" | "stop">;

async function createState(path: string, botUid: string): Promise<void> {
  const database = new Database(path);
  try {
    database.run("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
    database.query("INSERT INTO meta (key, value) VALUES ('bot_uid', ?) ").run(botUid);
  } finally {
    database.close();
  }
}

async function writeLegacyLock(path: string, botUid: string, pid: number): Promise<void> {
  await writeFile(path, JSON.stringify({ pid, botUid, token: `legacy-${pid}` }), { mode: 0o600 });
}

function processStub(pid = OLD_PID, onTerminate: () => void = () => {}): LegacyTakeoverProcesses {
  let alive = true;
  const identity = `pid=${pid};start=legacy`;
  return {
    inspect: async (targetPid): Promise<ProcessQueryResult> => targetPid === pid && alive
      ? { kind: "present", snapshot: { identity, pgid: pid } }
      : { kind: "absent" },
    terminate: async (targetPid, expectedIdentity) => {
      if (targetPid !== pid || !alive || expectedIdentity !== identity) return false;
      onTerminate();
      alive = false;
      return true;
    },
    waitForExit: async (targetPid) => {
      if (targetPid === pid) alive = false;
      return true;
    },
  };
}

function fakeSupervisor(
  targets: readonly SupervisorTarget[],
  readInfo: (program: string) => SupervisorInfo,
  onStop: (target: SupervisorTarget) => void | Promise<void> = () => {},
): { readonly client: FakeSupervisor; readonly stopped: SupervisorTarget[] } {
  const stopped: SupervisorTarget[] = [];
  return {
    stopped,
    client: {
      listPrograms: async () => targets.map((target) => ({
        ...LEGACY_PROGRAM,
        name: target.program,
      })),
      info: async (program) => readInfo(program),
      stop: async (target) => {
        stopped.push(target);
        await onStop(target);
      },
    },
  };
}

function takeoverDependencies(
  supervisor: { readonly client: FakeSupervisor },
  processes: LegacyTakeoverProcesses | undefined,
  scanPids: readonly (readonly number[])[],
  resolveSupervisorProgram?: LegacyTakeoverDependencies["resolveSupervisorProgram"],
  identityForPid: (pid: number) => string = (pid) => `pid=${pid};start=legacy`,
) {
  let scanIndex = 0;
  return {
    supervisor: supervisor.client,
    scanLegacyContenders: async (_input: LegacyContenderScanInput) => {
      const pids = scanPids[Math.min(scanIndex, scanPids.length - 1)] ?? [];
      scanIndex += 1;
      return {
        complete: true as const,
        pids: [...pids],
        processes: pids.map((pid) => ({ pid, identity: identityForPid(pid) })),
      };
    },
    resolveSupervisorProgram: resolveSupervisorProgram ?? (async ({ program }) => ({
      kind: "channel" as const,
      botUid: program.name.includes("other-bot") ? "bot-other" : "bot-1",
    })),
    ...(processes === undefined ? {} : { processes }),
    get scanCount() {
      return scanIndex;
    },
  };
}

async function withRoot<T>(run: (root: string) => Promise<T>): Promise<T> {
  const root = await mkdtemp(join(tmpdir(), "oco-legacy-takeover-"));
  try {
    return await run(root);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

function takeoverInput(statePath: string, lockPaths: string[], overrides: Partial<Parameters<typeof quiesceLegacyChannels>[0]> = {}) {
  return {
    mode: "upgrade" as const,
    statePath,
    botUid: "bot-1",
    lockPaths,
    checkoutRoot: CHECKOUT,
    currentProcess: { pid: process.pid },
    ...overrides,
  };
}

function activeInfo(program: string): SupervisorInfo {
  return program === LEGACY_TARGET.program ? { state: "Healthy", pid: OLD_PID } : { state: "Stopped", pid: undefined };
}

test("quiesces only the source Bot's paired legacy locks and reports their inodes", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const stableLockPath = join(root, "stable.lock");
    const compatibilityLockPath = join(root, "compat.lock");
    const otherBotLockPath = join(root, "other-bot.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(stableLockPath, "bot-1", OLD_PID);
    await writeLegacyLock(compatibilityLockPath, "bot-1", OLD_PID);
    await writeLegacyLock(otherBotLockPath, "bot-2", OLD_PID + 1);

    let running = true;
    const supervisor = fakeSupervisor([LEGACY_TARGET], (program) => {
      return running && program === LEGACY_TARGET.program
        ? { state: "Healthy", pid: OLD_PID }
        : { state: "Stopped", pid: undefined };
    }, () => {
      running = false;
    });
    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [stableLockPath, compatibilityLockPath, otherBotLockPath]),
      takeoverDependencies(supervisor, processStub(), [[OLD_PID], []]),
    );

    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.verified).toBe(true);
    expect(result.botUid).toBe("bot-1");
    expect(result.ownerPid).toBe(OLD_PID);
    expect(result.supervisorDisposition).toBe("stopped");
    expect(result.supervisorTarget).toEqual(LEGACY_TARGET);
    expect(result.lockPaths.map(({ path }) => path).sort()).toEqual([stableLockPath, compatibilityLockPath].sort());
    expect(result.lockPaths.every(({ dev, ino }) => dev > 0 && ino > 0)).toBe(true);
    expect(supervisor.stopped).toEqual([LEGACY_TARGET]);
  });
});

test("refuses when the candidate Bot UID does not match the source database", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const supervisor = fakeSupervisor([LEGACY_TARGET], activeInfo);

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath], { botUid: "bot-2" }),
      takeoverDependencies(supervisor, processStub(), [[], []]),
    );

    expect(result).toMatchObject({ ok: false, code: "source-identity-unverified" });
    expect(supervisor.stopped).toEqual([]);
  });
});

test("stops a scanned unmanaged Bot PID but refuses ambiguous supervised mappings", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);

    const unmatched = fakeSupervisor([], activeInfo);
    let unmanagedStops = 0;
    const noMatch = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath]),
      takeoverDependencies(unmatched, processStub(OLD_PID, () => {
        unmanagedStops += 1;
      }), [[OLD_PID], []]),
    );
    expect(noMatch).toMatchObject({
      ok: true,
      verified: true,
      legacyPids: [OLD_PID],
      supervisorDisposition: "none",
    });
    expect(unmatched.stopped).toEqual([]);
    expect(unmanagedStops).toBe(1);

    const secondTarget: SupervisorTarget = { kind: "super", program: "legacy-channel-alias" };
    const ambiguous = fakeSupervisor([LEGACY_TARGET, secondTarget], () => ({ state: "Healthy", pid: OLD_PID }));
    const manyMatches = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath]),
      takeoverDependencies(ambiguous, processStub(), [[OLD_PID], []]),
    );
    expect(manyMatches).toMatchObject({ ok: false, code: "ambiguous-supervisor-target" });
    expect(ambiguous.stopped).toEqual([]);
  });
});

test("never stops the supervisor that owns the current new process", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const supervisor = fakeSupervisor([LEGACY_TARGET], activeInfo);

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath], {
        currentProcess: { pid: process.pid, supervisorTarget: LEGACY_TARGET },
      }),
      takeoverDependencies(supervisor, processStub(), [[OLD_PID], []]),
    );

    expect(result).toMatchObject({ ok: false, code: "current-supervisor-target" });
    expect(supervisor.stopped).toEqual([]);
  });
});

test("auto-takes over a stale legacy lock only after disabling its unique stopped program", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => ({ state: "Stopped", pid: undefined }));
    let inspections = 0;
    const staleProcesses: LegacyTakeoverProcesses = {
      inspect: async (): Promise<ProcessQueryResult> => {
        inspections += 1;
        return { kind: "absent" };
      },
      terminate: async () => false,
      waitForExit: async () => false,
    };

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath]),
      takeoverDependencies(supervisor, staleProcesses, [[], []]),
    );

    expect(result).toMatchObject({
      ok: true,
      verified: true,
      botUid: "bot-1",
      ownerPid: OLD_PID,
      supervisorDisposition: "stopped",
    });
    expect(supervisor.stopped).toEqual([LEGACY_TARGET]);
    expect(inspections).toBe(2);
  });
});

test("recognizes the current supervised process without stopping it", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => ({ state: "Healthy", pid: process.pid }));
    const staleProcesses: LegacyTakeoverProcesses = {
      inspect: async (): Promise<ProcessQueryResult> => ({ kind: "absent" }),
      terminate: async () => false,
      waitForExit: async () => false,
    };

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath], {
        currentProcess: { pid: process.pid, supervisorTarget: LEGACY_TARGET },
      }),
      takeoverDependencies(supervisor, staleProcesses, [[], []]),
    );

    expect(result).toMatchObject({
      ok: true,
      verified: true,
      botUid: "bot-1",
      ownerPid: OLD_PID,
      supervisorTarget: LEGACY_TARGET,
      supervisorDisposition: "current-process",
    });
    expect(supervisor.stopped).toEqual([]);
  });
});

test("refuses stale-lock recovery when owner liveness is unknown", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => ({ state: "Stopped", pid: undefined }));
    const unknownProcesses: LegacyTakeoverProcesses = {
      inspect: async (): Promise<ProcessQueryResult> => ({ kind: "unknown" }),
      terminate: async () => false,
      waitForExit: async () => false,
    };

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath]),
      takeoverDependencies(supervisor, unknownProcesses, [[], []]),
    );

    expect(result).toMatchObject({ ok: false, code: "process-state-unknown" });
    expect(supervisor.stopped).toEqual([]);
  });
});

test("leaves the current supervised process alone while stopping the exact scanned legacy PID", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => ({ state: "Healthy", pid: process.pid }));
    let terminateCalls = 0;
    const processes = processStub(OLD_PID, () => {
      terminateCalls += 1;
    });

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath], {
        currentProcess: { pid: process.pid, supervisorTarget: LEGACY_TARGET },
      }),
      takeoverDependencies(supervisor, processes, [[OLD_PID], []]),
    );

    expect(result).toMatchObject({
      ok: true,
      verified: true,
      ownerPid: OLD_PID,
      supervisorTarget: LEGACY_TARGET,
      supervisorDisposition: "current-process",
      legacyPids: [OLD_PID],
    });
    expect(supervisor.stopped).toEqual([]);
    expect(terminateCalls).toBe(1);
  });
});

test("stops and reaps a real legacy child through an injected fake supervisor", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    const child = Bun.spawn([process.execPath, "-e", `
      process.on("SIGTERM", () => process.exit(0));
      console.log("ready");
      // Keep the real child alive until the fake supervisor delivers its graceful stop.
      setInterval(() => {}, 1000);
    `], { stdout: "pipe", stderr: "ignore" });
    const reader = child.stdout.getReader();
    try {
      let output = "";
      while (!output.includes("ready")) {
        const { done, value } = await reader.read();
        if (done) throw new Error("legacy child exited before becoming ready");
        output += new TextDecoder().decode(value);
      }
      const childState = await queryProcessState(child.pid);
      if (childState.kind !== "present") throw new Error("legacy child process identity is unavailable");
      await writeLegacyLock(lockPath, "bot-1", child.pid);

      let running = true;
      const childTarget: SupervisorTarget = { kind: "super", program: "real-legacy-child" };
      const supervisor = fakeSupervisor([childTarget], () => running
        ? { state: "Healthy", pid: child.pid }
        : { state: "Stopped", pid: undefined }, async () => {
        running = false;
        child.kill("SIGTERM");
      });
      const result: LegacyTakeoverResult = await quiesceLegacyChannels(
        takeoverInput(statePath, [lockPath]),
        takeoverDependencies(supervisor, undefined, [[child.pid], []], undefined, (pid) => (
          pid === child.pid ? childState.snapshot.identity : `pid=${pid};start=legacy`
        )),
      );

      expect(result).toMatchObject({
        ok: true,
        verified: true,
        ownerPid: child.pid,
        supervisorDisposition: "stopped",
      });
      expect(supervisor.stopped).toEqual([childTarget]);
      expect(await child.exited).toBe(0);
    } finally {
      reader.releaseLock();
      if (child.exitCode === null) child.kill("SIGKILL");
      await child.exited;
    }
  });
});
test("finds and stops the target Bot's old channel when its lock is outside local TMPDIR", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    await createState(statePath, "bot-1");
    let running = true;
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => running
      ? { state: "Healthy", pid: OLD_PID }
      : { state: "Stopped", pid: undefined }, () => {
      running = false;
    });

    const dependencies = takeoverDependencies(supervisor, processStub(), [[OLD_PID], []]);
    const result = await quiesceLegacyChannels(takeoverInput(statePath, []), dependencies);

    expect(result).toMatchObject({
      ok: true,
      verified: true,
      botUid: "bot-1",
      lockPaths: [],
      legacyPids: [OLD_PID],
      stoppedSupervisorTargets: [LEGACY_TARGET],
    });
    expect(supervisor.stopped).toEqual([LEGACY_TARGET]);
    expect(dependencies.scanCount).toBe(2);
  });
});

test("does not stop a separately mapped other-Bot channel", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    const otherTarget: SupervisorTarget = { kind: "super", program: "other-bot-channel" };
    let legacyRunning = true;
    const supervisor = fakeSupervisor([LEGACY_TARGET, otherTarget], (program) => {
      if (program === LEGACY_TARGET.program) {
        return legacyRunning ? { state: "Healthy", pid: OLD_PID } : { state: "Stopped", pid: undefined };
      }
      return { state: "Healthy", pid: OLD_PID + 1 };
    }, (target) => {
      if (target.program === LEGACY_TARGET.program) legacyRunning = false;
    });

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath]),
      takeoverDependencies(supervisor, processStub(), [[OLD_PID], []]),
    );

    expect(result).toMatchObject({ ok: true, verified: true, botUid: "bot-1" });
    expect(supervisor.stopped).toEqual([LEGACY_TARGET]);
  });
});

test("does not verify or stop an unidentified real paused legacy contender", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    const child = Bun.spawn([process.execPath, "-e", `
      console.log("ready");
      // Simulates an old contender paused after observing a stale lock and before unlinking it.
      setInterval(() => {}, 1000);
    `], { stdout: "pipe", stderr: "ignore" });
    const reader = child.stdout.getReader();
    try {
      let output = "";
      while (!output.includes("ready")) {
        const { done, value } = await reader.read();
        if (done) throw new Error("paused legacy child exited before becoming ready");
        output += new TextDecoder().decode(value);
      }
      await writeLegacyLock(lockPath, "bot-1", child.pid);
      const supervisor = fakeSupervisor([], () => ({ state: "Stopped", pid: undefined }));

      const dependencies = {
        ...takeoverDependencies(supervisor, undefined, [[child.pid], []]),
        scanLegacyContenders: async () => ({
          complete: false as const,
          reason: "paused contender identity not verified",
        }),
      };
      const result = await quiesceLegacyChannels(
        takeoverInput(statePath, [lockPath]),
        dependencies,
      );
      expect(result).toMatchObject({ ok: false, code: "legacy-contenders-unverified" });
      expect(supervisor.stopped).toEqual([]);
      expect(child.exitCode).toBeNull();
    } finally {
      reader.releaseLock();
      if (child.exitCode === null) child.kill("SIGKILL");
      await child.exited;
    }
  });
});

test("rejects a different Bot UID with an exact registration-fingerprint match", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    await createState(statePath, "bot-1");
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => ({ state: "Stopped", pid: undefined }));

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [], { registrationFingerprint: REGISTRATION_FINGERPRINT }),
      takeoverDependencies(supervisor, undefined, [[], []], async () => ({
        kind: "channel",
        botUid: "bot-2",
        registrationFingerprint: REGISTRATION_FINGERPRINT,
      })),
    );

    expect(result).toMatchObject({ ok: false, code: "legacy-contenders-unverified" });
    expect(supervisor.stopped).toEqual([]);
  });
});

test("does not infer a missing Bot UID from an exact registration-fingerprint match", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    await createState(statePath, "bot-1");
    const supervisor = fakeSupervisor([LEGACY_TARGET], () => ({ state: "Stopped", pid: undefined }));

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [], { registrationFingerprint: REGISTRATION_FINGERPRINT }),
      takeoverDependencies(supervisor, undefined, [[], []], async () => ({
        kind: "channel",
        registrationFingerprint: REGISTRATION_FINGERPRINT,
      })),
    );

    expect(result).toMatchObject({ ok: false, code: "legacy-contenders-unverified" });
    expect(supervisor.stopped).toEqual([]);
  });
});

test("SIGTERMs only a scanned unmanaged legacy PID and leaves an unrelated process alive", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    const legacy = Bun.spawn([process.execPath, "-e", `
      process.on("SIGTERM", () => process.exit(0));
      console.log("ready");
      setInterval(() => {}, 1000);
    `], { stdout: "pipe", stderr: "ignore" });
    const unrelated = Bun.spawn([process.execPath, "-e", `
      console.log("ready");
      setInterval(() => {}, 1000);
    `], { stdout: "pipe", stderr: "ignore" });
    const legacyReader = legacy.stdout.getReader();
    const unrelatedReader = unrelated.stdout.getReader();
    try {
      for (const reader of [legacyReader, unrelatedReader]) {
        let output = "";
        while (!output.includes("ready")) {
          const { done, value } = await reader.read();
          if (done) throw new Error("fixture child exited before becoming ready");
          output += new TextDecoder().decode(value);
        }
      }
      const legacyState = await queryProcessState(legacy.pid);
      if (legacyState.kind !== "present") throw new Error("legacy child process identity is unavailable");
      await writeLegacyLock(lockPath, "bot-1", legacy.pid);
      const supervisor = fakeSupervisor([], () => ({ state: "Stopped", pid: undefined }));

      const result = await quiesceLegacyChannels(
        takeoverInput(statePath, [lockPath]),
        takeoverDependencies(
          supervisor,
          undefined,
          [[legacy.pid], []],
          undefined,
          (pid) => pid === legacy.pid ? legacyState.snapshot.identity : `pid=${pid};start=legacy`,
        ),
      );

      expect(result).toMatchObject({
        ok: true,
        verified: true,
        ownerPid: legacy.pid,
        supervisorDisposition: "none",
        legacyPids: [legacy.pid],
        stoppedSupervisorTargets: [],
      });
      expect(supervisor.stopped).toEqual([]);
      expect(await legacy.exited).toBe(0);
      expect(unrelated.exitCode).toBeNull();
    } finally {
      legacyReader.releaseLock();
      unrelatedReader.releaseLock();
      if (legacy.exitCode === null) legacy.kill("SIGKILL");
      if (unrelated.exitCode === null) unrelated.kill("SIGKILL");
      await Promise.all([legacy.exited, unrelated.exited]);
    }
  });
});

test("refuses to signal an unmanaged PID whose identity changed after the scan", async () => {
  await withRoot(async (root) => {
    const statePath = join(root, "legacy.sqlite");
    const lockPath = join(root, "legacy.lock");
    await createState(statePath, "bot-1");
    await writeLegacyLock(lockPath, "bot-1", OLD_PID);
    let terminateCalls = 0;
    const processes = processStub(OLD_PID, () => {
      terminateCalls += 1;
    });
    const supervisor = fakeSupervisor([], () => ({ state: "Stopped", pid: undefined }));

    const result = await quiesceLegacyChannels(
      takeoverInput(statePath, [lockPath]),
      takeoverDependencies(
        supervisor,
        processes,
        [[OLD_PID], []],
        undefined,
        (pid) => `pid=${pid};start=reused`,
      ),
    );

    expect(result).toMatchObject({ ok: false, code: "legacy-contenders-unverified" });
    expect(supervisor.stopped).toEqual([]);
    expect(terminateCalls).toBe(0);
  });
});
