import { chmod, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { beforeAll, expect, test } from "bun:test";

type StatusSnapshot = {
  version: 1;
  pid: number;
  botUid: string | null;
  ownerUid: string | null;
  runningSessions: number;
  queuedTasks: number;
  sampledAt: string;
};

type ChatTarget = { channelType: 1 | 2 | 5; channelId: string };

type ChatStatusSnapshot = {
  version: 1;
  sampledAt: string;
  channelType: 1 | 2 | 5;
  channelId: string;
  state: "none" | "idle" | "queued" | "running" | "completed" | "failed" | "cancelled" | "interrupted";
  model: string | null;
  cwd: string | null;
  workspaceCwds?: string[];
  queuedTasks: number;
  pendingQuestions: number;
};

type StatusResult =
  | { state: "online"; snapshot: StatusSnapshot }
  | { state: "unconfigured" | "offline" | "unauthorized" | "invalid"; lastSuccess?: StatusSnapshot };

type ChatStatusResult =
  | { state: "online"; snapshot: ChatStatusSnapshot }
  | { state: "unconfigured" | "offline" | "unauthorized" | "invalid"; lastSuccess?: ChatStatusSnapshot };

type ChatDetailsContext = {
  source: "live" | "persisted" | "unavailable";
  stale: boolean;
  usedTokens: number | null;
  contextWindow: number | null;
  percent: number | null;
  model: string | null;
  observedAt: string | null;
  note: string;
};

type ChatDetailsSnapshot = {
  version: 1;
  sampledAt: string;
  channelType: 1 | 2 | 5;
  channelId: string;
  context: ChatDetailsContext;
  references: { pr: string[]; mr: string[] };
  tasks: {
    workspaceId: string;
    taskId: string;
    title: string | null;
    status: string | null;
    url: string | null;
  }[];
};

type ChatDetailsResult =
  | { state: "online"; snapshot: ChatDetailsSnapshot }
  | { state: "unconfigured" | "offline" | "unauthorized" | "invalid"; lastSuccess?: ChatDetailsSnapshot };

type ChatDetailsTarget = ChatTarget;
type AgentHubSnapshot = {
  version: 1;
  channelType: 1 | 2 | 5;
  channelId: string;
  agents: {
    id: string;
    parentId: string | null;
    agent: string;
    status: string;
    description: string | null;
    activity: unknown[];
    messages: unknown[];
  }[];
};

type AgentHubResult =
  | { state: "online"; snapshot: AgentHubSnapshot }
  | { state: "unconfigured" | "offline" | "unauthorized" | "invalid"; lastSuccess?: AgentHubSnapshot };


type ChatCommandOption = { name: string; description?: string; valueHint?: string; values?: string[] };
type ChatCommandSuggestionMetadata = {
  acceptsText?: boolean;
  options?: ChatCommandOption[];
  values?: string[];
};
type ChatCommandSubcommand = ChatCommandSuggestionMetadata & { name: string; description?: string; hint?: string };
type ChatCommand = ChatCommandSuggestionMetadata & {
  name: string;
  source: "channel" | "omp";
  description?: string;
  hint?: string;
  aliases?: string[];
  subcommands?: ChatCommandSubcommand[];
};

type ChatCommandsSnapshot = {
  version: 1;
  channelType: 1 | 2 | 5;
  channelId: string;
  commands: ChatCommand[];
  omp: "available" | "unavailable";
  refreshing?: boolean;
};

type ChatCommandsResult =
  | { state: "online"; snapshot: ChatCommandsSnapshot }
  | { state: "unconfigured" | "offline" | "unauthorized" | "invalid"; lastSuccess?: ChatCommandsSnapshot }
  | { state: "not_found" };

type StatusClient = {
  get(signal?: AbortSignal): Promise<StatusResult>;
  getChat(target: ChatTarget, signal?: AbortSignal): Promise<ChatStatusResult>;
  getChatDetails(target: ChatDetailsTarget, signal?: AbortSignal): Promise<ChatDetailsResult>;
  getChatCommands(target: ChatTarget, signal?: AbortSignal): Promise<ChatCommandsResult>;
  getAgentHub(target: ChatTarget, signal?: AbortSignal): Promise<AgentHubResult>;
};

type StatusClientModule = {
  createStatusClient(options: { configPath: string }): StatusClient;
};

type LocalHttpFixture = {
  baseUrl: string;
  stop(): void;
};

const bearerToken = "test-channel-status-token-0123456789abcdef";
const envBearerToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const fileBearerToken = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

const statusEnvironmentNames = ["OCTOBUDDY_HTTP_BASE_URL", "OCTOBUDDY_HTTP_TOKEN"] as const;

// The client must see only the test process environment; never inherit the user's private values.
beforeAll(() => {
  for (const name of statusEnvironmentNames) delete process.env[name];
});

interface StatusEnvironment {
  baseUrl?: string;
  token?: string;
}

async function withStatusEnvironment<T>(
  values: StatusEnvironment,
  exercise: () => Promise<T>,
): Promise<T> {
  const previous = new Map<string, string | undefined>();
  for (const name of statusEnvironmentNames) {
    previous.set(name, process.env[name]);
    delete process.env[name];
  }
  if (values.baseUrl !== undefined) process.env.OCTOBUDDY_HTTP_BASE_URL = values.baseUrl;
  if (values.token !== undefined) process.env.OCTOBUDDY_HTTP_TOKEN = values.token;
  try {
    return await exercise();
  } finally {
    for (const name of statusEnvironmentNames) {
      const value = previous.get(name);
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}
const snapshot: StatusSnapshot = {
  version: 1,
  pid: 47291,
  botUid: "bot-17",
  ownerUid: "owner/17",
  runningSessions: 6,
  queuedTasks: 3,
  sampledAt: "2026-11-11T10:14:30.000Z",
};

const privateChatSnapshot: ChatStatusSnapshot = {
  version: 1,
  sampledAt: "2026-11-11T10:15:00.000Z",
  channelType: 1,
  channelId: "owner/17",
  state: "idle",
  model: "openai/gpt-6",
  cwd: "/Users/test/work/private",
  queuedTasks: 0,
  pendingQuestions: 2,
};

const groupChatSnapshot: ChatStatusSnapshot = {
  version: 1,
  sampledAt: "2026-11-11T10:15:05.000Z",
  channelType: 2,
  channelId: "group + 7",
  state: "running",
  model: "anthropic/claude-sonnet",
  cwd: "/Users/test/work/group",
  workspaceCwds: ["/Users/test/work/group", "/Users/test/work/thread"],
  queuedTasks: 2,
  pendingQuestions: 1,
};

const threadChatSnapshot: ChatStatusSnapshot = {
  version: 1,
  sampledAt: "2026-11-11T10:15:10.000Z",
  channelType: 5,
  channelId: "group + 7____thread/42",
  state: "queued",
  model: null,
  cwd: "/Users/test/work/thread",
  queuedTasks: 4,
  pendingQuestions: 0,
};

function chatDetailsSnapshotFor(target: ChatDetailsTarget): ChatDetailsSnapshot {
  return {
    version: 1,
    sampledAt: "2026-11-11T10:16:00.000Z",
    channelType: target.channelType,
    channelId: target.channelId,
    context: {
      source: "live",
      stale: false,
      usedTokens: 12_345,
      contextWindow: 200_000,
      percent: 6.17,
      model: "anthropic/claude-sonnet",
      observedAt: "2026-11-11T10:15:59.000Z",
      note: "Current live worker",
    },
    references: {
      pr: ["https://github.com/example/project/pull/42"],
      mr: ["https://gitlab.com/example/project/-/merge_requests/7"],
    },
    tasks: [{
      workspaceId: "workspace-17",
      taskId: "TASK-42",
      title: "Persist callback",
      status: "in_progress",
      url: "https://loop.example/tasks/TASK-42",
    }],
  };
}

function chatCommandsSnapshotFor(target: ChatTarget, commandCount = 3): ChatCommandsSnapshot {
  const commands: ChatCommand[] = Array.from({ length: commandCount }, (_, index) => ({
    name: `skill-${String(index + 1).padStart(3, "0")}`,
    source: index < 2 ? "channel" : "omp",
    description: `Catalog entry ${index + 1}`,
    ...(index === 0 ? {
      hint: "<path>",
      aliases: ["sk"],
      acceptsText: true,
      options: [
        { name: "--format", description: "Output format", values: ["json", "text"] },
        { name: "--budget", description: "Token budget", valueHint: "positive integer" },
      ],
      values: ["docs/overview.md"],
    } : {}),
    ...(index === 1 ? {
      subcommands: [
        {
          name: "model",
          description: "Switch model",
          hint: "<name>",
          acceptsText: true,
          options: [
            { name: "--thinking", description: "Thinking budget", values: ["low", "high"] },
            { name: "--max-tokens", valueHint: "positive integer" },
          ],
          values: ["gpt-5", "claude-3.7"],
        },
        { name: "memory mm list", description: "List memory", hint: "<scope>", acceptsText: false, values: ["user", "project"] },
      ],
    } : {}),
  }));
  return {
    version: 1,
    channelType: target.channelType,
    channelId: target.channelId,
    commands,
    omp: "available",
  };
}

function expectChatDetailsQuery(client: StatusClient): void {
  expect(typeof client.getChatDetails, "createStatusClient must expose getChatDetails(target, signal?)").toBe("function");
}

function expectChatCommandsQuery(client: StatusClient): void {
  expect(typeof client.getChatCommands, "createStatusClient must expose getChatCommands(target, signal?)").toBe("function");
}

function expectChatStatusQuery(client: StatusClient): void {
  expect(typeof client.getChat, "createStatusClient must expose getChat(target, signal?)").toBe("function");
}

function expectAgentHubQuery(client: StatusClient): void {
  expect(typeof client.getAgentHub, "createStatusClient must expose getAgentHub(target, signal?)").toBe("function");
}


// Intentionally dynamic so the acceptance test can assert the missing production module at runtime.
async function loadStatusClient(): Promise<StatusClientModule> {
  const moduleUrl = new URL("../src/host/status-client.ts", import.meta.url).href;
  const imported: unknown = await import(moduleUrl).catch((error: unknown) => {
    expect(error, "status-client.ts must exist and be dynamically importable").toBeUndefined();
    return undefined;
  });

  expect(imported, "status-client.ts must export the status client").toBeDefined();
  expect(typeof (imported as StatusClientModule).createStatusClient).toBe("function");
  return imported as StatusClientModule;
}

async function withTempDirectory(exercise: (directory: string) => Promise<void>): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), "octobuddy-status-client-"));
  try {
    await exercise(directory);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

async function withLocalHttpFixture(
  fetch: (request: Request) => Response | Promise<Response>,
  exercise: (fixture: LocalHttpFixture) => Promise<void>,
): Promise<void> {
  const server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch });
  let stopped = false;
  const fixture: LocalHttpFixture = {
    baseUrl: `http://127.0.0.1:${server.port}`,
    stop() {
      if (stopped) return;
      stopped = true;
      server.stop(true);
    },
  };

  try {
    await exercise(fixture);
  } finally {
    fixture.stop();
  }
}

async function writeConfig(configPath: string, baseUrl: string, mode = 0o600): Promise<void> {
  await writeFile(configPath, JSON.stringify({ baseUrl, token: bearerToken }), { encoding: "utf8", mode });
  await chmod(configPath, mode);
}

const FIFO_SUBPROCESS_TIMEOUT_MS = 3_000;
const FIFO_REJECTION_MAX_MS = 1_000;

interface IsolatedScriptResult {
  timedOut: boolean;
  exitCode: number;
  stdout: string;
  stderr: string;
}

async function runIsolatedScript(
  script: string,
  environment: NodeJS.ProcessEnv = process.env,
): Promise<IsolatedScriptResult> {
  const child = Bun.spawn([process.execPath, "-e", script], {
    env: environment,
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  const stdoutPromise = new Response(child.stdout).text();
  const stderrPromise = new Response(child.stderr).text();
  const { promise: timeoutPromise, resolve: resolveTimeout } = Promise.withResolvers<{ timedOut: true }>();
  // A real deadline is needed because a blocked FIFO open cannot be driven by fake timers.
  const timer = setTimeout(() => resolveTimeout({ timedOut: true }), FIFO_SUBPROCESS_TIMEOUT_MS);
  const outcome = await Promise.race([
    child.exited.then(exitCode => ({ timedOut: false as const, exitCode })),
    timeoutPromise,
  ]);
  clearTimeout(timer);

  let exitCode: number;
  if (outcome.timedOut) {
    if (child.exitCode === null) child.kill("SIGKILL");
    exitCode = await child.exited;
  } else {
    exitCode = outcome.exitCode;
  }
  const [stdout, stderr] = await Promise.all([stdoutPromise, stderrPromise]);
  return { timedOut: outcome.timedOut, exitCode, stdout, stderr };
}

function fifoConfigReportScript(configPath: string): string {
  const clientModule = new URL("../src/host/status-client.ts", import.meta.url).href;
  return `
    void (async () => {
      // Import the checked-out module inside the isolated process so a blocked FIFO open is killable.
      const { createStatusClient } = await import(${JSON.stringify(clientModule)});
      const originalFetch = globalThis.fetch;
      let requestCount = 0;
      globalThis.fetch = async () => {
        requestCount += 1;
        throw new Error("unexpected network request");
      };
      const startedAt = performance.now();
      let report;
      try {
        const result = await createStatusClient({ configPath: ${JSON.stringify(configPath)} }).get();
        report = { outcome: "returned", state: result.state, error: "" };
      } catch (caught) {
        const parts = [];
        let current = caught;
        while (current instanceof Error) {
          parts.push(current.message);
          current = "cause" in current ? current.cause : undefined;
        }
        if (current !== undefined) parts.push(String(current));
        report = { outcome: "threw", state: "", error: parts.join(" ") };
      } finally {
        globalThis.fetch = originalFetch;
      }
      report.requestCount = requestCount;
      report.elapsedMs = performance.now() - startedAt;
      process.stdout.write(JSON.stringify(report) + "\\n");
    })().catch(error => {
      console.error(error);
      process.exitCode = 1;
    });
  `;
}

function statusResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

test("returns a real localhost snapshot, then marks it stale after the connection drops", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      if (request.url !== `${new URL(request.url).origin}/v1/status`) return new Response(null, { status: 404 });
      if (request.headers.get("authorization") !== `Bearer ${bearerToken}`) {
        return statusResponse({ error: { code: "unauthorized" } }, 401);
      }
      return statusResponse(snapshot);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });

      expect(await client.get()).toEqual({ state: "online", snapshot });
      fixture.stop();
      expect(await client.get()).toEqual({ state: "offline", lastSuccess: snapshot });
    });
  });
}, 10_000);

test("queries exact chat identities and keeps snapshots separate while switching chats", async () => {
  const clientModule = await loadStatusClient();
  const chats: { target: ChatTarget; snapshot: ChatStatusSnapshot }[] = [
    { target: { channelType: 1, channelId: "owner/17" }, snapshot: privateChatSnapshot },
    { target: { channelType: 2, channelId: "group + 7" }, snapshot: groupChatSnapshot },
    { target: { channelType: 5, channelId: "group + 7____thread/42" }, snapshot: threadChatSnapshot },
  ];
  const requests: {
    method: string;
    pathname: string;
    channelType: string | null;
    channelId: string | null;
    authorization: string | null;
  }[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const url = new URL(request.url);
      requests.push({
        method: request.method,
        pathname: url.pathname,
        channelType: url.searchParams.get("channelType"),
        channelId: url.searchParams.get("channelId"),
        authorization: request.headers.get("authorization"),
      });
      if (request.headers.get("authorization") !== `Bearer ${bearerToken}`) {
        return statusResponse({ error: { code: "unauthorized" } }, 401);
      }
      if (request.method !== "GET" || url.pathname !== "/v1/chats/status") {
        return statusResponse({ error: { code: "not_found" } }, 404);
      }

      const chat = chats.find(({ target }) =>
        url.searchParams.get("channelType") === String(target.channelType) &&
        url.searchParams.get("channelId") === target.channelId
      );
      return chat
        ? statusResponse(chat.snapshot)
        : statusResponse({ error: { code: "invalid_request" } }, 400);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatStatusQuery(client);

      const results = [];
      for (const { target } of chats) {
        results.push(await client.getChat(target));
      }

      expect(results).toEqual(chats.map(({ snapshot }) => ({ state: "online", snapshot })));
      expect(requests).toEqual(chats.map(({ target }) => ({
        method: "GET",
        pathname: "/v1/chats/status",
        channelType: String(target.channelType),
        channelId: target.channelId,
        authorization: `Bearer ${bearerToken}`,
      })));
    });
  });
}, 10_000);

test("preserves the workspace URL supplied by the channel independently of the HTTP address", async () => {
  const clientModule = await loadStatusClient();
  const target = { channelType: 5, channelId: threadChatSnapshot.channelId } as const;
  const response = { ...threadChatSnapshot, zedWorkspaceUrl: "zed://ssh/dev@ssh-host:2222/work/shared%20space" };
  await withTempDirectory(async directory => {
    await withLocalHttpFixture(() => statusResponse(response), async fixture => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const result = await clientModule.createStatusClient({ configPath }).getChat(target);
      expect(result).toEqual({ state: "online", snapshot: response });
    });
  });
}, 10_000);

test("queries authenticated chat details from environment configuration and preserves exact target data", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatDetailsTarget = { channelType: 5, channelId: "group + 7____thread/42" };
  const detailsWithFast = { ...chatDetailsSnapshotFor(target), context: { ...chatDetailsSnapshotFor(target).context, fastMode: { enabled: true, active: true } } };
  const details = detailsWithFast;
  const requests: { method: string; pathname: string; channelType: string | null; channelId: string | null; authorization: string | null }[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const url = new URL(request.url);
      requests.push({
        method: request.method,
        pathname: url.pathname,
        channelType: url.searchParams.get("channelType"),
        channelId: url.searchParams.get("channelId"),
        authorization: request.headers.get("authorization"),
      });
      if (request.headers.get("authorization") !== `Bearer ${envBearerToken}`) {
        return statusResponse({ error: { code: "unauthorized" } }, 401);
      }
      return statusResponse(details);
    }, async (fixture) => {
      const configPath = join(directory, "missing-status.json");
      await withStatusEnvironment({ baseUrl: fixture.baseUrl, token: envBearerToken }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expectChatDetailsQuery(client);
        expect(await client.getChatDetails(target)).toEqual({ state: "online", snapshot: details });
      });
      expect(requests).toEqual([{
        method: "GET",
        pathname: "/v1/chats/details",
        channelType: "5",
        channelId: target.channelId,
        authorization: `Bearer ${envBearerToken}`,
      }]);
    });
  });
}, 10_000);

test("preserves fractional OMP context estimates in a consumed details snapshot", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatDetailsTarget = { channelType: 5, channelId: "group____fractional-context" };
  const baseSnapshot = chatDetailsSnapshotFor(target);
  const snapshot: ChatDetailsSnapshot = {
    ...baseSnapshot,
    context: {
      ...baseSnapshot.context,
      usedTokens: 12_345.5,
      contextWindow: 200_000.5,
      percent: 6.1725,
    },
  };

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => statusResponse(snapshot), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatDetailsQuery(client);
      expect(await client.getChatDetails(target)).toEqual({ state: "online", snapshot });
    });
  });
}, 10_000);

test("classifies chat details authentication, protocol errors, and offline cache accurately", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatDetailsTarget = { channelType: 2, channelId: "group-details-errors" };
  const details = chatDetailsSnapshotFor(target);
  let requestCount = 0;
  const authorizations: (string | null)[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      authorizations.push(request.headers.get("authorization"));
      requestCount += 1;
      if (requestCount === 1) return statusResponse({ error: { code: "unauthorized" } }, 401);
      if (requestCount === 2) {
        return statusResponse(chatDetailsSnapshotFor({ ...target, channelId: "another-group" }));
      }
      if (requestCount === 3) return statusResponse({ error: { code: "unavailable" } }, 503);
      return statusResponse(details);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatDetailsQuery(client);

      expect(await client.getChatDetails(target)).toEqual({ state: "unauthorized" });
      expect(await client.getChatDetails(target)).toEqual({ state: "invalid" });
      expect(await client.getChatDetails(target)).toEqual({ state: "offline" });
      expect(await client.getChatDetails(target)).toEqual({ state: "online", snapshot: details });
      fixture.stop();
      expect(await client.getChatDetails(target)).toEqual({ state: "offline", lastSuccess: details });
      expect(authorizations).toEqual(Array(4).fill(`Bearer ${bearerToken}`));
    });
  });
}, 10_000);

test("an older details response for the previous target cannot replace the current target cache", async () => {
  const clientModule = await loadStatusClient();
  const previousTarget: ChatDetailsTarget = { channelType: 2, channelId: "group-before-switch" };
  const currentTarget: ChatDetailsTarget = { channelType: 5, channelId: "group____thread-after-switch" };
  const previousDetails = chatDetailsSnapshotFor(previousTarget);
  const currentDetails = chatDetailsSnapshotFor(currentTarget);
  let previousRequestCount = 0;
  const olderResponse = Promise.withResolvers<Response>();
  const olderRequestStarted = Promise.withResolvers<void>();
  let currentRequestCount = 0;

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const url = new URL(request.url);
      const channelId = url.searchParams.get("channelId");
      if (channelId === previousTarget.channelId) {
        if (previousRequestCount++ === 0) {
          olderRequestStarted.resolve();
          return olderResponse.promise;
        }
        return statusResponse({ error: { code: "unavailable" } }, 503);
      }
      if (channelId === currentTarget.channelId && currentRequestCount++ === 0) return statusResponse(currentDetails);
      return statusResponse({ error: { code: "unavailable" } }, 503);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatDetailsQuery(client);

      const previousRequest = client.getChatDetails(previousTarget);
      await olderRequestStarted.promise;
      expect(await client.getChatDetails(currentTarget)).toEqual({ state: "online", snapshot: currentDetails });
      olderResponse.resolve(statusResponse(previousDetails));
      expect(await previousRequest).toEqual({ state: "online", snapshot: previousDetails });
      expect(await client.getChatDetails(currentTarget)).toEqual({ state: "offline", lastSuccess: currentDetails });
      expect(await client.getChatDetails(previousTarget)).toEqual({ state: "offline", lastSuccess: previousDetails });
    });
  });
}, 10_000);

test("aborting a pending chat details request cancels its HTTP fetch", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatDetailsTarget = { channelType: 5, channelId: "group____thread-abort" };
  const requestStarted = Promise.withResolvers<void>();
  const requestAborted = Promise.withResolvers<void>();

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      requestStarted.resolve();
      const response = Promise.withResolvers<Response>();
      request.signal.addEventListener("abort", () => {
        requestAborted.resolve();
        response.resolve(new Response(null, { status: 499 }));
      }, { once: true });
      return response.promise;
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatDetailsQuery(client);
      const controller = new AbortController();
      const pending = client.getChatDetails(target, controller.signal);
      await requestStarted.promise;
      const rejected = pending.then(() => undefined, (error: unknown) => error);
      controller.abort();
      expect(await rejected).toMatchObject({ name: "AbortError" });
      await requestAborted.promise;
    });
  });
}, 10_000);

test("does not treat non-success chat status responses as online", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "group-error" };
  const authorizationHeaders: (string | null)[] = [];
  let responseCount = 0;

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      authorizationHeaders.push(request.headers.get("authorization"));
      responseCount += 1;
      return responseCount === 1
        ? statusResponse({ error: { code: "unauthorized" } }, 401)
        : statusResponse({ error: { code: "unavailable" } }, 503);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatStatusQuery(client);

      expect(await client.getChat(target)).toEqual({ state: "unauthorized" });
      expect((await client.getChat(target)).state).not.toBe("online");
      expect(authorizationHeaders).toEqual([`Bearer ${bearerToken}`, `Bearer ${bearerToken}`]);
    });
  });
}, 10_000);

test("rejects a chat snapshot whose response identity differs from the requested chat", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "current-group" };
  const otherChatSnapshot: ChatStatusSnapshot = {
    ...groupChatSnapshot,
    channelType: 5,
    channelId: "different-group____thread",
  };

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => statusResponse(otherChatSnapshot), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatStatusQuery(client);

      expect(await client.getChat(target)).toEqual({ state: "invalid" });
    });
  });
}, 10_000);


test("classifies an HTTP 401 from the localhost status endpoint as unauthorized", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let authorization: string | null = null;
    await withLocalHttpFixture((request) => {
      authorization = request.headers.get("authorization");
      return statusResponse({ error: { code: "unauthorized" } }, 401);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });

      expect(await client.get()).toEqual({ state: "unauthorized" });
      expect(authorization).toBe(`Bearer ${bearerToken}`);
    });
  });
}, 10_000);

test("reports missing configuration without making an HTTP request", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let requestCount = 0;
    await withLocalHttpFixture(() => {
      requestCount += 1;
      return statusResponse(snapshot);
    }, async () => {
      const client = clientModule.createStatusClient({ configPath: join(directory, "missing.json") });

      expect(await client.get()).toEqual({ state: "unconfigured" });
      expect(requestCount).toBe(0);
    });
  });
}, 10_000);

test.skipIf(process.platform === "win32")("rejects a FIFO client configuration promptly without making a network request", async () => {
  await withTempDirectory(async directory => {
    const configPath = join(directory, "status-client.json");
    expect(Bun.spawnSync(["mkfifo", configPath]).exitCode).toBe(0);
    expect((await stat(configPath)).isFIFO()).toBe(true);
    await chmod(configPath, 0o600);
    expect((await stat(configPath)).mode & 0o777).toBe(0o600);

    const child = await runIsolatedScript(fifoConfigReportScript(configPath));
    expect(child.timedOut).toBe(false);
    expect(child.exitCode).toBe(0);
    expect(child.stderr).not.toContain(bearerToken);
    const report = JSON.parse(child.stdout.trim()) as {
      outcome: string;
      state: string;
      error: string;
      requestCount: number;
      elapsedMs: number;
    };
    expect(report.outcome).toBe("returned");
    expect(report.state).toBe("invalid");
    expect(report.error).not.toContain(bearerToken);
    expect(report.requestCount).toBe(0);
    expect(report.elapsedMs).toBeLessThan(FIFO_REJECTION_MAX_MS);
  });
}, 10_000);

test("does not follow a localhost redirect or forward the bearer token to its target", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let targetRequests = 0;
    let targetAuthorization: string | null = null;
    await withLocalHttpFixture((request) => {
      targetRequests += 1;
      targetAuthorization = request.headers.get("authorization");
      return statusResponse(snapshot);
    }, async (target) => {
      let sourceAuthorization: string | null = null;
      await withLocalHttpFixture((request) => {
        sourceAuthorization = request.headers.get("authorization");
        return Response.redirect(`${target.baseUrl}/v1/status`, 302);
      }, async (source) => {
        const configPath = join(directory, "status-client.json");
        await writeConfig(configPath, source.baseUrl);
        const client = clientModule.createStatusClient({ configPath });

        expect((await client.get()).state).not.toBe("online");
        expect(sourceAuthorization).toBe(`Bearer ${bearerToken}`);
        expect(targetRequests).toBe(0);
        expect(targetAuthorization).toBeNull();
      });
    });
  });
}, 10_000);

test("rejects a non-private configuration before connecting to its localhost endpoint", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let requestCount = 0;
    await withLocalHttpFixture(() => {
      requestCount += 1;
      return statusResponse(snapshot);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl, 0o644);
      expect((await stat(configPath)).mode & 0o777).toBe(0o644);
      const client = clientModule.createStatusClient({ configPath });

      expect(await client.get()).toEqual({ state: "invalid" });
      expect(requestCount).toBe(0);
    });
  });
}, 10_000);

test.skipIf(process.platform !== "darwin")("rejects a client configuration that grants other users access through an ACL", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async directory => {
    await withLocalHttpFixture(() => statusResponse(snapshot), async fixture => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const chmod = Bun.spawnSync(["/bin/chmod", "+a", "everyone allow read", configPath]);
      expect(chmod.exitCode).toBe(0);
      expect(await clientModule.createStatusClient({ configPath }).get()).toEqual({ state: "invalid" });
    });
  });
});

test("environment base URL and token override a private status file and authenticate over HTTP", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    const configPath = join(directory, "status-client.json");
    // The file points at an unreachable endpoint and uses a different token; both environment values must win.
    await writeFile(configPath, JSON.stringify({ baseUrl: "http://127.0.0.1:1", token: fileBearerToken }), {
      encoding: "utf8",
      mode: 0o600,
    });
    await chmod(configPath, 0o600);

    const authorizations: (string | null)[] = [];
    await withLocalHttpFixture((request) => {
      authorizations.push(request.headers.get("authorization"));
      if (request.headers.get("authorization") !== `Bearer ${envBearerToken}`) {
        return statusResponse({ error: { code: "unauthorized" } }, 401);
      }
      return statusResponse(snapshot);
    }, async (fixture) => {
      await withStatusEnvironment({ baseUrl: fixture.baseUrl, token: envBearerToken }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expect(await client.get()).toEqual({ state: "online", snapshot });
      });
      expect(authorizations).toEqual([`Bearer ${envBearerToken}`]);
    });
  });
}, 10_000);

test("falls back per field to a private status file when only one environment value is set", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    const configPath = join(directory, "status-client.json");
    const authorizations: (string | null)[] = [];

    await withLocalHttpFixture((request) => {
      authorizations.push(request.headers.get("authorization"));
      return statusResponse(snapshot);
    }, async (fixture) => {
      // Environment URL wins; the missing token comes from the private file.
      await writeFile(configPath, JSON.stringify({ baseUrl: "http://127.0.0.1:1", token: fileBearerToken }), {
        encoding: "utf8",
        mode: 0o600,
      });
      await chmod(configPath, 0o600);
      await withStatusEnvironment({ baseUrl: fixture.baseUrl }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expect(await client.get()).toEqual({ state: "online", snapshot });
      });

      // Environment token wins; the missing base URL comes from the private file.
      await writeFile(configPath, JSON.stringify({ baseUrl: fixture.baseUrl, token: fileBearerToken }), {
        encoding: "utf8",
        mode: 0o600,
      });
      await chmod(configPath, 0o600);
      await withStatusEnvironment({ token: envBearerToken }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expect(await client.get()).toEqual({ state: "online", snapshot });
      });
    });

    expect(authorizations).toEqual([`Bearer ${fileBearerToken}`, `Bearer ${envBearerToken}`]);
  });
}, 10_000);

test("reports unconfigured when environment and file together do not provide both values", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let requestCount = 0;
    await withLocalHttpFixture(() => {
      requestCount += 1;
      return statusResponse(snapshot);
    }, async (fixture) => {
      const configPath = join(directory, "missing.json");
      const cases: StatusEnvironment[] = [
        {},
        { baseUrl: fixture.baseUrl },
        { token: envBearerToken },
      ];
      for (const values of cases) {
        await withStatusEnvironment(values, async () => {
          expect(await clientModule.createStatusClient({ configPath }).get()).toEqual({ state: "unconfigured" });
        });
      }
    });
    expect(requestCount).toBe(0);
  });
}, 10_000);

test("does not fall back to an unsafe private file for a missing environment field", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    const configPath = join(directory, "status-client.json");
    let requestCount = 0;
    await withLocalHttpFixture(() => {
      requestCount += 1;
      return statusResponse(snapshot);
    }, async (fixture) => {
      await writeFile(configPath, JSON.stringify({ baseUrl: fixture.baseUrl, token: fileBearerToken }), {
        encoding: "utf8",
        mode: 0o644,
      });
      await chmod(configPath, 0o644);
      expect((await stat(configPath)).mode & 0o777).toBe(0o644);

      await withStatusEnvironment({ baseUrl: fixture.baseUrl }, async () => {
        expect(await clientModule.createStatusClient({ configPath }).get()).toEqual({ state: "invalid" });
      });
      await withStatusEnvironment({ token: envBearerToken }, async () => {
        expect(await clientModule.createStatusClient({ configPath }).get()).toEqual({ state: "invalid" });
      });
    });
    expect(requestCount).toBe(0);
  });
}, 10_000);

test("uses environment configuration without reading or creating a status file", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let authorizations: (string | null)[] = [];
    await withLocalHttpFixture((request) => {
      authorizations.push(request.headers.get("authorization"));
      return statusResponse(snapshot);
    }, async (fixture) => {
      const missingPath = join(directory, "absent-status.json");
      await withStatusEnvironment({ baseUrl: fixture.baseUrl, token: envBearerToken }, async () => {
        const client = clientModule.createStatusClient({ configPath: missingPath });
        expect(await client.get()).toEqual({ state: "online", snapshot });
      });
      expect(existsSync(missingPath)).toBe(false);

      const fifoPath = join(directory, "fifo-status.json");
      expect(Bun.spawnSync(["mkfifo", fifoPath]).exitCode).toBe(0);
      expect((await stat(fifoPath)).isFIFO()).toBe(true);
      await chmod(fifoPath, 0o600);

      const clientModuleUrl = new URL("../src/host/status-client.ts", import.meta.url).href;
      const child = await runIsolatedScript(`
        void (async () => {
          const { createStatusClient } = await import(${JSON.stringify(clientModuleUrl)});
          const result = await createStatusClient({ configPath: ${JSON.stringify(fifoPath)} }).get();
          process.stdout.write(JSON.stringify({ state: result.state }) + "\\n");
        })().catch(error => {
          console.error(error);
          process.exitCode = 1;
        });
      `, {
        ...process.env,
        OCTOBUDDY_HTTP_BASE_URL: fixture.baseUrl,
        OCTOBUDDY_HTTP_TOKEN: envBearerToken,
      });

      expect(child.timedOut).toBe(false);
      expect(child.exitCode).toBe(0);
      expect(child.stderr).not.toContain(envBearerToken);
      expect(JSON.parse(child.stdout.trim())).toEqual({ state: "online" });
      expect((await stat(fifoPath)).isFIFO()).toBe(true);
    });
    expect(authorizations).toEqual([`Bearer ${envBearerToken}`, `Bearer ${envBearerToken}`]);
  });
}, 10_000);

test("sends the environment bearer token over real HTTP and reports a 401 as unauthorized", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    let authorization: string | null = null;
    await withLocalHttpFixture((request) => {
      authorization = request.headers.get("authorization");
      return statusResponse({ error: { code: "unauthorized" } }, 401);
    }, async (fixture) => {
      const configPath = join(directory, "missing.json");
      await withStatusEnvironment({ baseUrl: fixture.baseUrl, token: envBearerToken }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expect(await client.get()).toEqual({ state: "unauthorized" });
      });
      expect(authorization).toBe(`Bearer ${envBearerToken}`);
    });
  });
}, 10_000);

test("validates the merged configuration instead of an environment-overridden invalid file field", async () => {
  const clientModule = await loadStatusClient();
  await withTempDirectory(async (directory) => {
    const configPath = join(directory, "status-client.json");
    const authorizations: (string | null)[] = [];
    await withLocalHttpFixture((request) => {
      authorizations.push(request.headers.get("authorization"));
      return statusResponse(snapshot);
    }, async (fixture) => {
      // The file base URL is invalid, but the environment URL replaces it; the file token remains valid.
      await writeFile(configPath, JSON.stringify({ baseUrl: "ftp://127.0.0.1", token: fileBearerToken }), {
        encoding: "utf8",
        mode: 0o600,
      });
      await chmod(configPath, 0o600);
      await withStatusEnvironment({ baseUrl: fixture.baseUrl }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expect(await client.get()).toEqual({ state: "online", snapshot });
      });

      // The file token is invalid, but the environment token replaces it; the file base URL remains valid.
      await writeFile(configPath, JSON.stringify({ baseUrl: fixture.baseUrl, token: "too-short" }), {
        encoding: "utf8",
        mode: 0o600,
      });
      await chmod(configPath, 0o600);
      await withStatusEnvironment({ token: envBearerToken }, async () => {
        const client = clientModule.createStatusClient({ configPath });
        expect(await client.get()).toEqual({ state: "online", snapshot });
      });
    });
    expect(authorizations).toEqual([`Bearer ${fileBearerToken}`, `Bearer ${envBearerToken}`]);
  });
}, 10_000);

test("queries authenticated chat commands with the exact identity and optional metadata", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 5, channelId: "group + 7____thread/42" };
  const commands = chatCommandsSnapshotFor(target, 4);
  const requests: {
    method: string;
    pathname: string;
    channelType: string | null;
    channelId: string | null;
    authorization: string | null;
  }[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const url = new URL(request.url);
      requests.push({
        method: request.method,
        pathname: url.pathname,
        channelType: url.searchParams.get("channelType"),
        channelId: url.searchParams.get("channelId"),
        authorization: request.headers.get("authorization"),
      });
      if (request.headers.get("authorization") !== `Bearer ${bearerToken}`) {
        return statusResponse({ error: { code: "unauthorized" } }, 401);
      }
      if (request.method !== "GET" || url.pathname !== "/v1/chats/commands") {
        return statusResponse({ error: { code: "not_found" } }, 404);
      }
      return statusResponse(commands);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: commands });
    });
  });

  expect(requests).toEqual([{
    method: "GET",
    pathname: "/v1/chats/commands",
    channelType: "5",
    channelId: target.channelId,
    authorization: `Bearer ${bearerToken}`,
  }]);
}, 10_000);

test("rejects invalid command suggestion metadata at command and subcommand levels", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "group-invalid-command-suggestions" };
  const commands = chatCommandsSnapshotFor(target, 2);
  const rootCommand = commands.commands[0]!;
  const subcommandParent = commands.commands[1]!;
  const modelSubcommand = subcommandParent.subcommands![0]!;
  const invalidSnapshots: unknown[] = [
    { ...commands, commands: [{ ...rootCommand, acceptsText: "yes" }] },
    { ...commands, commands: [{ ...rootCommand, options: "not-an-array" }] },
    { ...commands, commands: [{ ...rootCommand, options: [{ name: " " }] }] },
    { ...commands, commands: [{ ...rootCommand, options: [{ name: "--format", description: false }] }] },
    { ...commands, commands: [{ ...rootCommand, options: [{ name: "--format", values: ["json", 1] }] }] },
    { ...commands, commands: [{ ...rootCommand, options: [{ name: "--budget", valueHint: 1 }] }] },
    {
      ...commands,
      commands: [{
        ...subcommandParent,
        subcommands: [{ ...modelSubcommand, options: [{ name: "--budget", valueHint: null }] }],
      }],
    },
    { ...commands, commands: [{ ...rootCommand, values: Array.from({ length: 501 }, () => "value") }] },
    { ...commands, commands: [{ ...rootCommand, options: Array.from({ length: 101 }, (_, index) => ({ name: `--option-${index}` })) }] },
    {
      ...commands,
      commands: [{
        ...subcommandParent,
        subcommands: [{ ...modelSubcommand, acceptsText: 1 }],
      }],
    },
    {
      ...commands,
      commands: [{
        ...subcommandParent,
        subcommands: [{
          ...modelSubcommand,
          options: [{ name: "--thinking", values: "low" }],
        }],
      }],
    },
    {
      ...commands,
      commands: [{
        ...subcommandParent,
        subcommands: [{
          ...modelSubcommand,
          values: ["gpt-5", false],
        }],
      }],
    },
  ];
  const legacySnapshot: ChatCommandsSnapshot = {
    ...commands,
    commands: [{ name: "legacy", source: "channel" }],
  };
  const responses = [...invalidSnapshots, legacySnapshot];
  let responseIndex = 0;

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => statusResponse(responses[responseIndex++]!), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      for (const _ of invalidSnapshots) {
        expect(await client.getChatCommands(target)).toEqual({ state: "invalid" });
      }
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: legacySnapshot });
    });
  });
}, 10_000);

test("copies nested command suggestion metadata in returned and offline-cached snapshots", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 5, channelId: "group-command-suggestion-copy" };
  const commands = chatCommandsSnapshotFor(target, 2);
  let online = true;

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => online
      ? statusResponse(commands)
      : statusResponse({ error: { code: "unavailable" } }, 503), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);

      const result = await client.getChatCommands(target);
      expect(result).toEqual({ state: "online", snapshot: commands });
      if (result.state !== "online") return;
      result.snapshot.commands[0]!.values![0] = "mutated-positional";
      result.snapshot.commands[0]!.options![0]!.name = "--mutated";
      result.snapshot.commands[0]!.options![0]!.values![0] = "mutated-option";
      result.snapshot.commands[0]!.options![1]!.valueHint = "mutated-root-hint";
      result.snapshot.commands[1]!.subcommands![0]!.values![0] = "mutated-subcommand";
      result.snapshot.commands[1]!.subcommands![0]!.options![0]!.name = "--mutated-subcommand";
      result.snapshot.commands[1]!.subcommands![0]!.options![0]!.values![0] = "mutated-subcommand-option";
      result.snapshot.commands[1]!.subcommands![0]!.options![1]!.valueHint = "mutated-subcommand-hint";

      online = false;
      const firstFailure = await client.getChatCommands(target);
      expect(firstFailure).toEqual({ state: "offline", lastSuccess: commands });
      if (firstFailure.state !== "offline" || firstFailure.lastSuccess === undefined) return;
      firstFailure.lastSuccess.commands[0]!.values![0] = "mutated-offline-positional";
      firstFailure.lastSuccess.commands[0]!.options![0]!.values![0] = "mutated-offline-option";
      firstFailure.lastSuccess.commands[0]!.options![1]!.valueHint = "mutated-offline-value-hint";
      firstFailure.lastSuccess.commands[1]!.subcommands![0]!.values![0] = "mutated-offline-subcommand";

      expect(await client.getChatCommands(target)).toEqual({ state: "offline", lastSuccess: commands });
    });
  });
}, 10_000);

test("preserves optional command-catalog refresh status and rejects invalid values", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "group-command-refresh-state" };
  const malformedTarget: ChatTarget = { channelType: 5, channelId: "group-command-bad-refresh-state" };
  const refreshing = { ...chatCommandsSnapshotFor(target, 2), refreshing: true };

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const channelId = new URL(request.url).searchParams.get("channelId");
      if (channelId === target.channelId) return statusResponse(refreshing);
      if (channelId === malformedTarget.channelId) {
        return statusResponse({
          ...chatCommandsSnapshotFor(malformedTarget, 1),
          refreshing: "yes",
        });
      }
      return statusResponse({ error: { code: "not_found" } }, 404);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: refreshing });
      expect(await client.getChatCommands(malformedTarget)).toEqual({ state: "invalid" });
    });
  });
}, 10_000);

test("preserves false and omitted command-catalog refresh status", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "group-command-refresh-complete" };
  const complete = { ...chatCommandsSnapshotFor(target, 2), refreshing: false };
  const legacy = chatCommandsSnapshotFor(target, 2);
  let responseIndex = 0;

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => statusResponse([complete, legacy][responseIndex++] ?? legacy), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: complete });
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: legacy });
    });
  });
}, 10_000);

test("a missing chat command catalog clears previously cached suggestions", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "unlisted-group" };
  let available = true;
  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => available
      ? statusResponse(chatCommandsSnapshotFor(target, 2))
      : statusResponse({ error: { code: "not_found" } }, 404), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expect((await client.getChatCommands(target)).state).toBe("online");
      available = false;
      expect(await client.getChatCommands(target)).toEqual({ state: "not_found" });
    });
  });
}, 10_000);

test("accepts a command catalog larger than the 64KiB status response limit", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "group-large-catalog" };
  const commands = chatCommandsSnapshotFor(target, 130);
  const longDescription = "x".repeat(600);
  for (const command of commands.commands) command.description = longDescription;
  const body = JSON.stringify(commands);
  expect(Buffer.byteLength(body, "utf8")).toBeGreaterThan(64 * 1024);

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => new Response(body, {
      status: 200,
      headers: { "content-type": "application/json", "content-length": String(Buffer.byteLength(body, "utf8")) },
    }), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      const result = await client.getChatCommands(target);
      expect(result.state).toBe("online");
      if (result.state !== "online") return;
      expect(result.snapshot.commands).toHaveLength(130);
      expect(result.snapshot.commands[0]!.description).toHaveLength(600);
      expect(result.snapshot.commands[129]!.name).toBe("skill-130");
    });
  });
}, 10_000);

test("classifies command authentication, protocol errors, and offline cache per chat", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 5, channelId: "group____commands-errors" };
  const commands = chatCommandsSnapshotFor(target, 3);
  let requestCount = 0;
  const authorizations: (string | null)[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      authorizations.push(request.headers.get("authorization"));
      requestCount += 1;
      if (requestCount === 1) return statusResponse({ error: { code: "unauthorized" } }, 401);
      if (requestCount === 2) {
        return statusResponse({
          ...commands,
          channelType: 2,
          channelId: "another-group",
        });
      }
      if (requestCount === 3) return statusResponse({ error: { code: "unavailable" } }, 503);
      return statusResponse(commands);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);

      expect(await client.getChatCommands(target)).toEqual({ state: "unauthorized" });
      expect(await client.getChatCommands(target)).toEqual({ state: "invalid" });
      expect(await client.getChatCommands(target)).toEqual({ state: "offline" });
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: commands });
      fixture.stop();
      expect(await client.getChatCommands(target)).toEqual({ state: "offline", lastSuccess: commands });
      expect(authorizations).toEqual(Array(4).fill(`Bearer ${bearerToken}`));
    });
  });
}, 10_000);

test("a previous chat's command snapshot is not reused for the current target", async () => {
  const clientModule = await loadStatusClient();
  const previousTarget: ChatTarget = { channelType: 2, channelId: "group-before-commands" };
  const currentTarget: ChatTarget = { channelType: 5, channelId: "group____thread-after-commands" };
  const previousCommands = chatCommandsSnapshotFor(previousTarget, 2);
  const currentCommands = chatCommandsSnapshotFor(currentTarget, 2);
  const requestTargets: string[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const url = new URL(request.url);
      const channelId = url.searchParams.get("channelId") ?? "";
      requestTargets.push(channelId);
      if (channelId === previousTarget.channelId) {
        return requestTargets.filter((value) => value === channelId).length === 1
          ? statusResponse(previousCommands)
          : statusResponse({ error: { code: "unavailable" } }, 503);
      }
      if (channelId === currentTarget.channelId) {
        return requestTargets.filter((value) => value === channelId).length === 1
          ? statusResponse({ error: { code: "unavailable" } }, 503)
          : statusResponse(currentCommands);
      }
      return statusResponse({ error: { code: "invalid_request" } }, 400);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);

      expect(await client.getChatCommands(previousTarget)).toEqual({ state: "online", snapshot: previousCommands });
      expect(await client.getChatCommands(currentTarget)).toEqual({ state: "offline" });
      expect(await client.getChatCommands(currentTarget)).toEqual({ state: "online", snapshot: currentCommands });
      expect(await client.getChatCommands(previousTarget)).toEqual({ state: "offline", lastSuccess: previousCommands });
    });
  });
}, 10_000);

test("command requests use their own timeout instead of the 3s status timeout", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "group-slow-commands" };
  const commands = chatCommandsSnapshotFor(target, 3);

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(async () => {
      await Bun.sleep(4_000);
      return statusResponse(commands);
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      const startedAt = Date.now();
      expect(await client.getChatCommands(target)).toEqual({ state: "online", snapshot: commands });
      expect(Date.now() - startedAt).toBeGreaterThan(3_000);
    });
  });
}, 15_000);

test("aborting a pending command request cancels its HTTP fetch", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 5, channelId: "group____commands-abort" };
  const requestStarted = Promise.withResolvers<void>();
  const requestAborted = Promise.withResolvers<void>();

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      requestStarted.resolve();
      const response = Promise.withResolvers<Response>();
      request.signal.addEventListener("abort", () => {
        requestAborted.resolve();
        response.resolve(new Response(null, { status: 499 }));
      }, { once: true });
      return response.promise;
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectChatCommandsQuery(client);
      const controller = new AbortController();
      const pending = client.getChatCommands(target, controller.signal);
      await requestStarted.promise;
      const rejected = pending.then(() => undefined, (error: unknown) => error);
      controller.abort();
      expect(await rejected).toMatchObject({ name: "AbortError" });
      await requestAborted.promise;
    });
  });
}, 10_000);

test("queries the authenticated Agent Hub for the exact chat and preserves the complete conversation response", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 5, channelId: "group + 7____thread/42" };
  const completeMessage = "full agent conversation content ".repeat(25_000);
  const hub: AgentHubSnapshot = {
    version: 1,
    ...target,
    agents: [{
      id: "run-42",
      parentId: null,
      agent: "coordinator",
      status: "running",
      description: "Owns the request",
      activity: [{ type: "tool", summary: "Read the current task" }],
      messages: [{ role: "assistant", content: completeMessage }],
    }],
  };
  const body = JSON.stringify(hub);
  expect(Buffer.byteLength(body, "utf8")).toBeGreaterThan(512 * 1024);
  const requests: {
    method: string;
    pathname: string;
    channelType: string | null;
    channelId: string | null;
    authorization: string | null;
  }[] = [];

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture((request) => {
      const url = new URL(request.url);
      requests.push({
        method: request.method,
        pathname: url.pathname,
        channelType: url.searchParams.get("channelType"),
        channelId: url.searchParams.get("channelId"),
        authorization: request.headers.get("authorization"),
      });
      if (url.pathname !== "/v1/chats/agents") return statusResponse({ error: { code: "not_found" } }, 404);
      return new Response(body, {
        status: 200,
        headers: {
          "content-type": "application/json",
          "content-length": String(Buffer.byteLength(body, "utf8")),
        },
      });
    }, async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectAgentHubQuery(client);
      expect(await client.getAgentHub(target)).toEqual({ state: "online", snapshot: hub });
    });
  });

  expect(requests).toEqual([{
    method: "GET",
    pathname: "/v1/chats/agents",
    channelType: "5",
    channelId: target.channelId,
    authorization: `Bearer ${bearerToken}`,
  }]);
}, 10_000);

test("a failed Agent Hub read is not returned as an empty agent list", async () => {
  const clientModule = await loadStatusClient();
  const target: ChatTarget = { channelType: 2, channelId: "agent-hub-failure" };

  await withTempDirectory(async (directory) => {
    await withLocalHttpFixture(() => statusResponse({ error: { code: "unavailable" } }, 503), async (fixture) => {
      const configPath = join(directory, "status-client.json");
      await writeConfig(configPath, fixture.baseUrl);
      const client = clientModule.createStatusClient({ configPath });
      expectAgentHubQuery(client);
      expect(await client.getAgentHub(target)).toEqual({ state: "offline" });
    });
  });
}, 10_000);
