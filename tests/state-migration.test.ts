import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireBotLock, acquireBotLockForMigration } from "../src/runtime/bot-lock.ts";
import { prepareStateMigration } from "../src/runtime/state-migration.ts";

const BOT_UID = `state-migration-${process.pid}`;

async function withHome(run: (home: string) => Promise<void>): Promise<void> {
  const home = await mkdtemp(join(tmpdir(), "oco-state-migration-"));
  try {
    await run(home);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
}

function legacyPaths(home: string): { legacyDir: string; sourceDb: string; stateDir: string; targetDb: string } {
  const legacyDir = join(home, ".local", "state", "omp-channel-octo");
  const stateDir = join(home, ".oco", "state");
  return { legacyDir, sourceDb: join(legacyDir, "channel.sqlite"), stateDir, targetDb: join(stateDir, "channel.sqlite") };
}

async function createLegacyDatabase(path: string, botUid = BOT_UID): Promise<Database> {
  await mkdir(join(path, ".."), { recursive: true });
  const db = new Database(path);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
  db.exec("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);");
  db.query("INSERT INTO meta(key, value) VALUES('bot_uid', ?)").run(botUid);
  db.exec("CREATE TABLE records(id INTEGER PRIMARY KEY, payload TEXT NOT NULL);");
  db.query("INSERT INTO records(payload) VALUES(?)").run("committed in WAL");
  return db;
}


test("migrates committed WAL rows without changing stored paths, and repeats without overwriting new state", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    const source = await createLegacyDatabase(paths.sourceDb);
    const storedPath = join(home, "sessions", "session.jsonl");
    source.query("CREATE TABLE paths(value TEXT NOT NULL)").run();
    source.query("INSERT INTO paths(value) VALUES(?)").run(storedPath);
    await expect(stat(join(paths.legacyDir, "channel.sqlite-wal"))).resolves.toBeDefined();

    const firstBotUid = await prepareStateMigration({
      stateDir: paths.stateDir,
      stateDirIsDefault: true,
      homeDir: home,
    });
    expect(firstBotUid).toBe(BOT_UID);
    const target = new Database(paths.targetDb, { readonly: true });
    try {
      expect(target.query("SELECT payload FROM records").get()).toEqual({ payload: "committed in WAL" });
      expect(target.query("SELECT value FROM paths").get()).toEqual({ value: storedPath });
    } finally {
      target.close();
    }
    // Closing a WAL connection may checkpoint/truncate the physical files without changing rows.
    source.close();

    const writer = new Database(paths.targetDb);
    writer.query("INSERT INTO records(payload) VALUES(?)").run("new target state");
    writer.close();

    const secondBotUid = await prepareStateMigration({
      stateDir: paths.stateDir,
      stateDirIsDefault: true,
      homeDir: home,
    });
    expect(secondBotUid).toBe(BOT_UID);
    const secondTarget = new Database(paths.targetDb, { readonly: true });
    try {
      expect(secondTarget.query("SELECT payload FROM records ORDER BY id").all()).toEqual([
        { payload: "committed in WAL" },
        { payload: "new target state" },
      ]);
    } finally {
      secondTarget.close();
    }
  });
});

test("does not trigger migration for explicit state directories or a missing legacy database", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    expect(await prepareStateMigration({ stateDir: paths.stateDir, stateDirIsDefault: false, homeDir: home })).toBeUndefined();
    expect(await prepareStateMigration({ stateDir: paths.stateDir, stateDirIsDefault: true, homeDir: home })).toBeUndefined();
  });
});

test("preflights existing state with absent identity metadata as unknown without changing records", async () => {
  await withHome(async home => {
    const fingerprint = "a".repeat(64);
    for (const scenario of [
      { label: "custom-no-meta-table", stateDirIsDefault: false, createMeta: false, trustedBotUid: undefined },
      { label: "default-no-bot-uid-row", stateDirIsDefault: true, createMeta: true, trustedBotUid: undefined },
      { label: "trusted-custom-no-meta-table", stateDirIsDefault: false, createMeta: false, trustedBotUid: BOT_UID },
    ] as const) {
      const stateDir = scenario.stateDirIsDefault ? join(home, ".oco", "state") : join(home, scenario.label);
      const databasePath = join(stateDir, "channel.sqlite");
      await mkdir(stateDir, { recursive: true });
      const state = new Database(databasePath);
      if (scenario.createMeta) {
        state.exec("CREATE TABLE meta(key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL)");
      }
      state.exec(`CREATE TABLE session_context_ledger (
        bot_uid TEXT NOT NULL,
        channel_type INTEGER NOT NULL,
        channel_id TEXT NOT NULL,
        session_id TEXT NOT NULL,
        version INTEGER NOT NULL,
        phase TEXT NOT NULL,
        attempt_id TEXT NOT NULL,
        previous_version INTEGER,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY(bot_uid, channel_type, channel_id, session_id)
      )`);
      state.query(`INSERT INTO session_context_ledger(
        bot_uid, channel_type, channel_id, session_id, version, phase, attempt_id, previous_version, updated_at
      ) VALUES(?, 5, 'thread', 'session', 0, 'committed', 'preserved', NULL, 1)`).run(BOT_UID);
      state.close();

      let prepared = false;
      let candidateBotUid: string | undefined;
      let checkedIdentity: { botUid: string | undefined; statePath: string } | undefined;
      const result = await prepareStateMigration({
        stateDir,
        stateDirIsDefault: scenario.stateDirIsDefault,
        allowLegacyMigration: true,
        homeDir: home,
      }, {
        trustedBotUid: scenario.trustedBotUid,
        prepareRegistration: async (candidate, takeover, check) => {
          prepared = true;
          candidateBotUid = candidate;
          expect(takeover).toBeUndefined();
          await check?.(scenario.trustedBotUid ?? candidate, fingerprint);
          return scenario.trustedBotUid === undefined ? undefined : { release: async () => {} };
        },
        legacyCheck: async (botUid, _registrationFingerprint, statePath) => {
          checkedIdentity = { botUid, statePath };
        },
      });

      expect(result).toBeUndefined();
      expect(prepared).toBe(true);
      expect(candidateBotUid).toBeUndefined();
      expect(checkedIdentity).toEqual({ botUid: scenario.trustedBotUid, statePath: databasePath });
      const preserved = new Database(databasePath, { readonly: true });
      try {
        expect(preserved.query(
          "SELECT bot_uid, channel_type, channel_id, session_id, version, phase, attempt_id, previous_version, updated_at FROM session_context_ledger",
        ).get()).toEqual({
          bot_uid: BOT_UID,
          channel_type: 5,
          channel_id: "thread",
          session_id: "session",
          version: 0,
          phase: "committed",
          attempt_id: "preserved",
          previous_version: null,
          updated_at: 1,
        });
        if (scenario.createMeta) {
          expect(preserved.query("SELECT value FROM meta WHERE key = 'bot_uid'").get()).toBeNull();
        } else {
          expect(preserved.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'meta'").get())
            .toBeNull();
        }
      } finally {
        preserved.close();
      }
    }
  });
});

test("rejects malformed identity metadata in an existing state database", async () => {
  await withHome(async home => {
    const stateDir = join(home, "current-state");
    const databasePath = join(stateDir, "channel.sqlite");
    await mkdir(stateDir, { recursive: true });
    const state = new Database(databasePath);
    state.exec("CREATE TABLE meta(key TEXT PRIMARY KEY NOT NULL, value INTEGER NOT NULL)");
    state.query("INSERT INTO meta(key, value) VALUES('bot_uid', 7)").run();
    state.close();

    let prepared = false;
    await expect(prepareStateMigration({
      stateDir,
      stateDirIsDefault: false,
      allowLegacyMigration: true,
      homeDir: home,
    }, {
      trustedBotUid: undefined,
      prepareRegistration: async () => {
        prepared = true;
        return { release: async () => {} };
      },
    })).rejects.toThrow(/meta 表结构无效/u);
    expect(prepared).toBe(false);
    const preserved = new Database(databasePath, { readonly: true });
    try {
      expect(preserved.query("SELECT value FROM meta WHERE key = 'bot_uid'").get()).toEqual({ value: 7 });
    } finally {
      preserved.close();
    }
  });
});

test("does not register an unknown current state without a read-only legacy activity check", async () => {
  await withHome(async home => {
    const stateDir = join(home, "current-state");
    const databasePath = join(stateDir, "channel.sqlite");
    await mkdir(stateDir, { recursive: true });
    const state = new Database(databasePath);
    state.exec("CREATE TABLE session_context_ledger(bot_uid TEXT NOT NULL)");
    state.close();

    let prepared = false;
    await expect(prepareStateMigration({
      stateDir,
      stateDirIsDefault: false,
      allowLegacyMigration: true,
      homeDir: home,
    }, {
      trustedBotUid: undefined,
      prepareRegistration: async () => {
        prepared = true;
        return undefined;
      },
    })).rejects.toThrow(/身份未知，缺少旧 channel 只读核验能力/u);
    expect(prepared).toBe(false);
  });
});

test("refuses to overwrite an independent target database", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    const source = await createLegacyDatabase(paths.sourceDb);
    await mkdir(paths.stateDir, { recursive: true });
    const target = new Database(paths.targetDb);
    target.exec("CREATE TABLE independent(value TEXT NOT NULL);");
    target.query("INSERT INTO independent(value) VALUES('keep')").run();
    target.close();
    try {
      await expect(prepareStateMigration({ stateDir: paths.stateDir, stateDirIsDefault: true, homeDir: home }))
        .rejects.toThrow(/目标状态数据库|冲突/u);
      const existing = new Database(paths.targetDb, { readonly: true });
      try {
        expect(existing.query("SELECT value FROM independent").get()).toEqual({ value: "keep" });
      } finally {
        existing.close();
      }
    } finally {
      source.close();
    }
  });
});

test("refuses migration when the legacy database has no persisted bot uid", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    await mkdir(paths.legacyDir, { recursive: true });
    const source = new Database(paths.sourceDb);
    source.exec("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);");
    source.exec("CREATE TABLE records(value TEXT);");
    source.close();
    await expect(prepareStateMigration({ stateDir: paths.stateDir, stateDirIsDefault: true, homeDir: home }))
      .rejects.toThrow(/bot_uid|身份/u);
  });
});

test("refuses migration while the same bot lock is held", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    const source = await createLegacyDatabase(paths.sourceDb);
    const active = await acquireBotLock(BOT_UID, join(home, "registration", "bot-locks"));
    try {
      await expect(prepareStateMigration(
        { stateDir: paths.stateDir, stateDirIsDefault: true, homeDir: home },
        {
          trustedBotUid: BOT_UID,
          prepareRegistration: uid => acquireBotLockForMigration(uid!, join(home, "registration", "bot-locks")),
        },
      )).rejects.toThrow(/锁|实例/u);
    } finally {
      await active.release();
      source.close();
    }
  });
});

test("migration SQLite lock files reopen after release while stale legacy PID files stay untouched", async () => {
  await withHome(async home => {
    const lockDirectory = join(home, "registration", "bot-locks");
    const oldLockDirectory = join(home, "old-locks");
    await mkdir(oldLockDirectory, { recursive: true });
    const oldLock = join(oldLockDirectory, "legacy.lock");
    await writeFile(oldLock, JSON.stringify({ pid: Number.MAX_SAFE_INTEGER, botUid: BOT_UID }), { mode: 0o600 });
    const lock = await acquireBotLock(BOT_UID, lockDirectory);
    const path = lock.path;
    await lock.release();
    expect(await stat(path)).toBeDefined();

    const restarted = await acquireBotLockForMigration(BOT_UID, lockDirectory);
    await restarted.release();
    expect(await stat(path)).toBeDefined();
    expect(await readFile(oldLock, "utf8")).toContain(BOT_UID);
  });
});

test("recovers an interrupted publish when the target matches the journaled snapshot", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    const source = await createLegacyDatabase(paths.sourceDb);
    try {
      await expect(stat(join(paths.legacyDir, "channel.sqlite-wal"))).resolves.toBeDefined();
      expect(await prepareStateMigration({
        stateDir: paths.stateDir,
        stateDirIsDefault: true,
        homeDir: home,
      })).toBe(BOT_UID);

      const markerPath = join(paths.stateDir, ".state-migration.json");
      const marker = JSON.parse(await readFile(markerPath, "utf8")) as { phase: string };
      marker.phase = "pending";
      await writeFile(markerPath, `${JSON.stringify(marker)}\n`, { mode: 0o600 });
      const snapshotHash = createHash("sha256").update(await readFile(paths.targetDb)).digest("hex");

      expect(await prepareStateMigration({
        stateDir: paths.stateDir,
        stateDirIsDefault: true,
        homeDir: home,
      })).toBe(BOT_UID);
      const completed = JSON.parse(await readFile(markerPath, "utf8")) as { phase: string; snapshotSha256: string };
      expect(completed.phase).toBe("complete");
      expect(completed.snapshotSha256).toBe(snapshotHash);
    } finally {
      source.close();
    }
  });
});

test("completed migration quiesces old channels only for a deferred legacy gate", async () => {
  await withHome(async home => {
    const paths = legacyPaths(home);
    let source: Database | undefined = await createLegacyDatabase(paths.sourceDb);
    let lease: Awaited<ReturnType<typeof acquireBotLock>> | undefined;
    const config = {
      stateDir: paths.stateDir,
      stateDirIsDefault: true,
      allowLegacyMigration: true,
      homeDir: home,
    };
    try {
      expect(await prepareStateMigration(config)).toBe(BOT_UID);
      source.close();
      source = undefined;

      let takeoverCalls = 0;
      lease = await acquireBotLock(BOT_UID, join(home, "registration", "bot-locks"));
      expect(await prepareStateMigration(config, {
        trustedBotUid: undefined,
        deferredLegacyGateRecovery: false,
        prepareRegistration: async (_uid, legacyLockTakeover) => {
          expect(legacyLockTakeover).toBeUndefined();
          return lease!;
        },
        legacyTakeover: async input => {
          takeoverCalls++;
          return input.lockPaths;
        },
      })).toBe(BOT_UID);
      expect(takeoverCalls).toBe(0);
      await lease.release();
      lease = undefined;

      lease = await acquireBotLock(BOT_UID, join(home, "registration", "bot-locks"));
      expect(await prepareStateMigration(config, {
        trustedBotUid: undefined,
        deferredLegacyGateRecovery: true,
        prepareRegistration: async (uid, legacyLockTakeover) => {
          expect(uid).toBe(BOT_UID);
          expect(legacyLockTakeover).toBeDefined();
          expect(await legacyLockTakeover!(uid!, [])).toEqual([]);
          return lease!;
        },
        legacyTakeover: async input => {
          takeoverCalls++;
          expect(input.botUid).toBe(BOT_UID);
          expect(input.statePath).toBe(paths.sourceDb);
          expect(input.lockPaths).toEqual([]);
          return input.lockPaths;
        },
      })).toBe(BOT_UID);
      expect(takeoverCalls).toBe(1);
    } finally {
      source?.close();
      await lease?.release();
    }
  });
});

test("start prelocks an existing configured database without copying or replacing it", async () => {
  await withHome(async home => {
    const cases = [
      { stateDir: join(home, "custom-state"), stateDirIsDefault: false },
      { stateDir: join(home, ".oco", "state"), stateDirIsDefault: true },
    ] as const;
    for (const entry of cases) {
      const databasePath = join(entry.stateDir, "channel.sqlite");
      const database = await createLegacyDatabase(databasePath);
      database.close();
      const before = createHash("sha256").update(await readFile(databasePath)).digest("hex");
      let takeoverCalls = 0;

      expect(await prepareStateMigration({
        ...entry,
        allowLegacyMigration: true,
        homeDir: home,
      }, {
        trustedBotUid: undefined,
        prepareRegistration: async (uid, takeover) => {
          expect(uid).toBe(BOT_UID);
          expect(takeover).toBeDefined();
          expect(await takeover!(uid!, [])).toEqual([]);
          return { release: async () => {} };
        },
        legacyTakeover: async input => {
          takeoverCalls++;
          expect(input.botUid).toBe(BOT_UID);
          expect(input.statePath).toBe(databasePath);
          expect(input.lockPaths).toEqual([]);
          return input.lockPaths;
        },
      })).toBe(BOT_UID);

      expect(takeoverCalls).toBe(1);
      expect(createHash("sha256").update(await readFile(databasePath)).digest("hex")).toBe(before);
      const unchanged = new Database(databasePath, { readonly: true });
      try {
        expect(unchanged.query("SELECT payload FROM records").get()).toEqual({ payload: "committed in WAL" });
      } finally {
        unchanged.close();
      }
      if (entry.stateDirIsDefault) {
        await expect(stat(join(entry.stateDir, ".state-migration.json"))).rejects.toThrow();
        await expect(stat(legacyPaths(home).sourceDb)).rejects.toThrow();
      }
    }
  });
});

test("a bound existing state avoids an empty legacy scan but still quiesces exact locks", async () => {
  await withHome(async home => {
    const stateDir = join(home, "custom-state");
    const databasePath = join(stateDir, "channel.sqlite");
    const database = await createLegacyDatabase(databasePath);
    database.close();
    let takeoverCalls = 0;
    const lease = { release: async () => {} };

    expect(await prepareStateMigration({
      stateDir,
      stateDirIsDefault: false,
      allowLegacyMigration: true,
      homeDir: home,
    }, {
      trustedBotUid: BOT_UID,
      prepareRegistration: async (uid, takeover) => {
        expect(uid).toBe(BOT_UID);
        expect(takeover).toBeDefined();
        expect(await takeover!(uid!, [])).toEqual([]);
        expect((await takeover!(uid!, [{ path: "legacy.lock", dev: 1, ino: 2 }])).map(lock => lock.path))
          .toEqual(["legacy.lock"]);
        return lease;
      },
      legacyTakeover: async input => {
        takeoverCalls++;
        expect(input.statePath).toBe(databasePath);
        return input.lockPaths;
      },
    })).toBe(BOT_UID);
    expect(takeoverCalls).toBe(1);
  });
});

test("existing state with a mismatched UID or missing preflight is never prelocked", async () => {
  await withHome(async home => {
    const stateDir = join(home, "custom-state");
    const databasePath = join(stateDir, "channel.sqlite");
    const database = await createLegacyDatabase(databasePath);
    database.close();
    let prepareCalls = 0;

    await expect(prepareStateMigration({
      stateDir,
      stateDirIsDefault: false,
      allowLegacyMigration: true,
      homeDir: home,
    }, {
      trustedBotUid: "different-bound-bot",
      prepareRegistration: async () => {
        prepareCalls++;
        return { release: async () => {} };
      },
    })).rejects.toThrow(/可信身份/u);
    expect(prepareCalls).toBe(0);

    const invalidDir = join(home, "invalid-state");
    await mkdir(invalidDir, { recursive: true });
    const invalid = new Database(join(invalidDir, "channel.sqlite"));
    invalid.exec("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);");
    invalid.close();
    await expect(prepareStateMigration({
      stateDir: invalidDir,
      stateDirIsDefault: false,
      allowLegacyMigration: true,
      homeDir: home,
    }, {
      trustedBotUid: undefined,
      prepareRegistration: async () => {
        prepareCalls++;
        return { release: async () => {} };
      },
    })).rejects.toThrow("缺少旧 channel 只读核验能力");
    expect(prepareCalls).toBe(0);
  });
});
