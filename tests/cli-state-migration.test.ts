import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";
import { openChannelStore } from "../src/store/index.ts";
import { cliEnvironment, observeCli, sourceCliCommand, type ObservedCli } from "./fixtures/cli-process.ts";
import { createOctoProtocolFixture } from "./fixtures/octo-protocol-server.ts";

import { runPs, scanLegacyContenders } from "../src/cli.ts";

const FIXTURE_SCAN_INPUT = {
  botUid: "fixture-bot",
  statePath: "fixture-state.sqlite",
  checkoutRoot: process.cwd(),
  currentPid: process.pid,
  lockPaths: [],
  supervisorPrograms: [],
};

test("process scan accepts a table read slower than the former two-second cap within its startup budget", async () => {
  if (process.platform === "win32") return;
  let killed = false;
  const result = await scanLegacyContenders(FIXTURE_SCAN_INPUT, undefined, 5_000, (args, timeoutMs) => {
    expect(args).toEqual(["-Ax", "-ww", "-o", "uid=,pid=,lstart=,command="]);
    expect(timeoutMs).toBeGreaterThan(2_000);
    return runPs(args, timeoutMs, () => {
      let resolveExited!: (code: number) => void;
      const exited = new Promise<number>(resolve => {
        resolveExited = resolve;
      });
      let stop = () => {};
      const stdout = new ReadableStream<Uint8Array>({
        start(controller) {
          const timer = setTimeout(() => {
            controller.close();
            resolveExited(0);
          }, 2_100);
          stop = () => {
            clearTimeout(timer);
            controller.close();
            resolveExited(137);
          };
        },
      });
      const stderr = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.close();
        },
      });
      return {
        stdout,
        stderr,
        exited,
        exitCode: null,
        signalCode: null,
        kill() {
          killed = true;
          stop();
        },
      };
    });
  });
  expect(result).toEqual({ complete: true, pids: [], processes: [] });
  expect(killed).toBe(false);
}, 10_000);

test("process scan fails closed when its process-table read times out", async () => {
  if (process.platform === "win32") return;
  let killed = false;
  const result = await scanLegacyContenders(FIXTURE_SCAN_INPUT, undefined, 10, (args, timeoutMs) => {
    expect(args).toEqual(["-Ax", "-ww", "-o", "uid=,pid=,lstart=,command="]);
    return runPs(args, timeoutMs, () => {
      let resolveExited!: (code: number) => void;
      const exited = new Promise<number>(resolve => {
        resolveExited = resolve;
      });
      let stop = () => {};
      const stdout = new ReadableStream<Uint8Array>({
        start(controller) {
          stop = () => {
            controller.close();
            resolveExited(137);
          };
        },
      });
      const stderr = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.close();
        },
      });
      return {
        stdout,
        stderr,
        exited,
        exitCode: null,
        signalCode: null,
        kill() {
          killed = true;
          stop();
        },
      };
    });
  });
  expect(result.complete).toBe(false);
  expect("reason" in result ? result.reason : "").toContain("超时");
  expect(killed).toBe(true);
}, 5_000);

test("CLI migrates the existing owner into the default state directory on startup", async () => {
  const home = await mkdtemp(join(tmpdir(), "oco-state-cli-"));
  const fixture = await createOctoProtocolFixture();
  let child: Bun.Subprocess | undefined;
  let observed: ObservedCli | undefined;
  try {
    const fakeBin = join(home, "fake-bin");
    await mkdir(fakeBin);
    await writeFile(
      join(fakeBin, "super"),
      `#!/bin/sh
case "$1" in
  export) printf '%s\\n' '{"services":[]}'; exit 0 ;;
esac
exit 1
`,
      { mode: 0o700 },
    );
    const oldState = join(home, ".local", "state", "omp-channel-octo");
    await mkdir(oldState, { recursive: true });
    const store = await openChannelStore(oldState);
    store.setBotUid(fixture.botUid);
    store.setOwnerId(fixture.botUid, fixture.ownerUid);
    store.close();
    const config = join(home, "config.json");
    await writeFile(config, JSON.stringify({
      apiUrl: fixture.apiUrl,
      botToken: fixture.botToken,
      allowedGroupIds: [],
      ompCommand: process.execPath,
    }), { mode: 0o600 });
    child = Bun.spawn(sourceCliCommand(home, ["start", "--config", config]), {
      env: cliEnvironment(home, { PATH: `${fakeBin}:${process.env.PATH ?? ""}` }),
      stdout: "pipe",
      stderr: "pipe",
    });
    observed = observeCli(child);
    await observed.waitFor(
      () => {
        const connection = fixture.connections[0];
        return connection?.ready ? connection : undefined;
      },
      10_000,
      "CLI did not connect",
    );
    const migrated = new Database(join(home, ".oco", "state", "channel.sqlite"), { readonly: true });
    try {
      expect(migrated.query("SELECT owner_id FROM owners WHERE bot_uid = ?").get(fixture.botUid))
        .toEqual({ owner_id: fixture.ownerUid });
    } finally {
      migrated.close();
    }
    child.kill("SIGTERM");
    const exitCode = await child.exited;
    const [stdout, stderr] = await observed.output;
    expect(exitCode, `${stdout}\n${stderr}`).toBe(0);
  } finally {
    if (child && child.exitCode === null) {
      child.kill("SIGKILL");
      await child.exited;
    }
    await observed?.output.catch(() => undefined);
    await fixture.close();
    await rm(home, { recursive: true, force: true });
  }
}, 30_000);
