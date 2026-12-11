import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { delimiter, join, resolve, sep } from "node:path";
import { main } from "../../src/cli.ts";
import { createBotRegistrationGuard } from "../../src/runtime/registration-guard.ts";
import { queryProcessState } from "../../src/omp/process.ts";
import type { LegacyContenderScanInput, LegacyContenderScanResult } from "../../src/runtime/legacy-takeover.ts";

async function ensureFixtureSupervisor(accountHome: string): Promise<void> {
  const roots = [accountHome, process.env.HOME, process.env.TMPDIR]
    .filter((root): root is string => root !== undefined);
  const hasFixtureSupervisor = (process.env.PATH ?? "").split(delimiter).some(directory => {
    if (!existsSync(join(directory, "super"))) return false;
    const candidate = resolve(directory);
    return roots.some(root => {
      const base = resolve(root);
      return candidate === base || candidate.startsWith(`${base}${sep}`);
    });
  });
  if (hasFixtureSupervisor) return;

  const directory = join(accountHome, ".oco-test-supervisor", "bin");
  await mkdir(directory, { recursive: true, mode: 0o700 });
  await writeFile(join(directory, "super"), `#!/bin/sh
case "$1" in
  export) printf '%s\\n' '{"services":[]}' ;;
  info) printf 'State: Stopped\\n' ;;
  *) exit 1 ;;
esac
`, { encoding: "utf8", mode: 0o700 });
  process.env.PATH = [directory, process.env.PATH].filter(Boolean).join(delimiter);
}

/** Test-only exact inventory; probe only listed PIDs and fail closed on identity drift. */
async function scanFixtureLegacyContenders(
  input: LegacyContenderScanInput,
): Promise<LegacyContenderScanResult> {
  const raw = process.env.OCO_TEST_LEGACY_CONTENDER_IDENTITIES;
  const cliPidsRaw = process.env.OCO_TEST_CLI_PIDS;
  if (raw === undefined || cliPidsRaw === undefined) {
    return { complete: false, reason: "fixture legacy PID 快照未提供" };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { complete: false, reason: "fixture legacy PID 快照格式无效" };
  }
  if (!Array.isArray(parsed)) return { complete: false, reason: "fixture legacy PID 快照格式无效" };
  const candidates: Array<{ pid: number; identity: string }> = [];
  const seen = new Set<number>();
  for (const value of parsed as unknown[]) {
    if (typeof value !== "object" || value === null) {
      return { complete: false, reason: "fixture legacy PID/identity 快照无效" };
    }
    const record = value as Record<string, unknown>;
    const pid = record.pid;
    const identity = record.identity;
    if (
      typeof pid !== "number"
      || !Number.isSafeInteger(pid)
      || pid < 2
      || pid === input.currentPid
      || typeof identity !== "string"
      || identity.length === 0
      || seen.has(pid)
    ) {
      return { complete: false, reason: "fixture legacy PID/identity 快照无效" };
    }
    seen.add(pid);
    candidates.push({ pid, identity });
  }
  const cliPids = cliPidsRaw.length === 0 ? [] : cliPidsRaw.split(",").map(Number);
  if (cliPids.some(pid =>
    !Number.isSafeInteger(pid)
    || pid < 2
    || pid === input.currentPid
  ) || new Set(cliPids).size !== cliPids.length) {
    return { complete: false, reason: "fixture CLI PID 快照无效" };
  }
  const processes: Array<{ pid: number; identity: string }> = [];
  for (const candidate of candidates) {
    const state = await queryProcessState(candidate.pid);
    if (state.kind === "unknown") {
      return { complete: false, reason: `无法核实 fixture legacy PID ${candidate.pid}` };
    }
    if (state.kind === "present") {
      if (state.snapshot.identity !== candidate.identity) {
        return {
          complete: false,
          reason: `fixture legacy PID ${candidate.pid} 的 identity 已变化（expected=${candidate.identity}; actual=${state.snapshot.identity}）`,
        };
      }
      processes.push(candidate);
    }
  }
  for (const pid of cliPids) {
    if (seen.has(pid)) continue;
    const state = await queryProcessState(pid);
    if (state.kind === "unknown") {
      return { complete: false, reason: `无法核实 fixture CLI PID ${pid}` };
    }
    if (state.kind === "present") {
      const candidate = { pid, identity: state.snapshot.identity };
      seen.add(pid);
      processes.push(candidate);
    }
  }
  return {
    complete: true,
    pids: processes.map(({ pid }) => pid),
    processes,
  };
}

const accountHome = process.argv[2];
if (accountHome === undefined) {
  console.error("Test CLI runner requires an isolated account home");
  process.exitCode = 1;
} else {
  await ensureFixtureSupervisor(accountHome);
  await main(process.argv.slice(3), {
    registrationGuardFactory: (options) => createBotRegistrationGuard({ ...options, accountHome }),
    processHomeScope: accountHome,
    legacyContenderScanner: scanFixtureLegacyContenders,
  }).catch((error) => {
    console.error(error instanceof Error ? error.message : "命令执行失败");
    process.exitCode = 1;
  });
}
