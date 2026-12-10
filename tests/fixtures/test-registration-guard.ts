import type { BotRegistrationGuard, BotRegistrationLock } from "../../src/contracts.ts";

const NOOP_LOCK: BotRegistrationLock = { release: async () => {} };

/** Explicit in-memory registration port for tests whose transport is wholly fake or local. */
export function createTestRegistrationGuard(): BotRegistrationGuard {
  let gateHeld = false;
  let prepared = false;
  let registrationStarted = false;
  let lockedBotUid: string | undefined;
  let bound = false;
  let released = false;

  return {
    trustedBotUid: undefined,
    async prepareRegistration() {
      if (gateHeld || released) throw new Error("test registration gate is unavailable");
      gateHeld = true;
      prepared = true;
      return undefined;
    },
    async beginRegistration() {
      if (!prepared || registrationStarted || released) throw new Error("test registration state is invalid");
      registrationStarted = true;
    },
    async acquireBotLock(botUid) {
      if (!registrationStarted || released || botUid.length === 0) throw new Error("test Bot lock is unavailable");
      lockedBotUid = botUid;
      return NOOP_LOCK;
    },
    async rememberBotUid(botUid) {
      if (!registrationStarted || lockedBotUid !== botUid) throw new Error("test Bot identity is not locked");
      bound = true;
    },
    async releaseGate() {
      if (!gateHeld || (registrationStarted && !bound)) throw new Error("test registration result is unresolved");
      gateHeld = false;
      released = true;
    },
  };
}
