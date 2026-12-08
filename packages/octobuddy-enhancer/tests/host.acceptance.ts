import { expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdtemp, mkdir, readFile, realpath, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { FakeZedFixture, OwnedCdpFixture } from "./fixtures/host.ts";
import { createFakeZed, createGatedHostProcessFixture, createOwnedCdpFixture, writePlugin } from "./fixtures/host.ts";
import { openInZed } from "../src/host/zed.ts";
type HostTestSetup = Pick<HostStartOptions, "pluginDirectories" | "zedExecutable" | "inputHistoryPath"> & {
  zed?: FakeZedFixture;
  filePath?: string;
};
type HostStartOptions = {
  appPath: string;
  port: number;
  pid: number;
  startedAt: string;
  pluginDirectories: string[];
  zedExecutable?: string;
  inputHistoryPath?: string;
};
type HostSession = {
  stop(): Promise<void>;
  setPluginEnabled(pluginId: string, enabled: boolean): Promise<void>;
};
type HostEntry = { startHost(options: HostStartOptions): Promise<HostSession> };
async function createFakeAppBundle(parent: string): Promise<string> {
  const appPath = join(parent, "OctoBuddy.app");
  const pages = [
    "Contents/Resources/app.asar/out/renderer/index.html",
    "Contents/Resources/app.asar/out/renderer/conversation-window.html",
    "Contents/Resources/app.asar/out/renderer/shell-surface.html",
  ];
  for (const page of pages) {
    const path = join(appPath, page);
    await mkdir(join(path, ".."), { recursive: true });
    await writeFile(path, "<!doctype html><html></html>");
  }
  return await realpath(appPath);
}

const communicationUrl = (_appPath: string) => "octo-preview://renderer/conversation-window.html";
const mainConversationUrl = (_appPath: string) => "octo-preview://renderer/index.html#/conversation";
const unrelatedFileUrl = (_appPath: string) => "octo-preview://renderer/shell-surface.html";
const bundledRendererUrl = (appPath: string, entry: "index.html" | "conversation-window.html" | "shell-surface.html") =>
  pathToFileURL(join(appPath, "Contents", "Resources", "app.asar", "out", "renderer", entry)).href;

async function loadHostEntry(): Promise<HostEntry> {
  // Keep the missing production entry a test failure, not a test-file load failure.
  const entry: unknown = await import("../src/host/index.ts");
  if (!entry || typeof entry !== "object" || !("startHost" in entry) || typeof entry.startHost !== "function") {
    throw new Error("Host behavior entry must export startHost(options)");
  }
  return { startHost: entry.startHost as HostEntry["startHost"] };
}

async function withHost(
  setup: (root: string, fixture: OwnedCdpFixture, appPath: string) => Promise<HostTestSetup>,
  exercise: (host: HostSession, fixture: OwnedCdpFixture, root: string, setup: HostTestSetup, appPath: string) => Promise<void>,
): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-enhancer-host-"));
  const appPath = await createFakeAppBundle(root);
  const fixture = await createOwnedCdpFixture();
  let host: HostSession | undefined;
  try {
    const options = await setup(root, fixture, appPath);
    const { startHost } = await loadHostEntry();
    host = await startHost({
      appPath,
      port: fixture.port,
      pid: fixture.pid,
      startedAt: fixture.startedAt,
      pluginDirectories: options.pluginDirectories,
      ...(options.zedExecutable ? { zedExecutable: options.zedExecutable } : {}),
      ...(options.inputHistoryPath ? { inputHistoryPath: options.inputHistoryPath } : {}),
    });
    await exercise(host, fixture, root, options, appPath);
  } finally {
    try { await host?.stop(); }
    finally {
      try { await fixture.close(); }
      finally { await rm(root, { recursive: true, force: true }); }
    }
  }
}

// The host and fake app are separate processes; poll their observable CDP boundary.
async function waitUntil(predicate: () => boolean | Promise<boolean>, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, 10);
    await promise;
  }
  if (await predicate()) return;
  throw new Error(`Timed out waiting for host behavior after ${timeoutMs}ms`);
}


async function zedArguments(argvFile: string): Promise<string[][]> {
  if (!existsSync(argvFile)) return [];
  const text = await readFile(argvFile, "utf8");
  return text.split("\n").filter(Boolean).map((line) => JSON.parse(line) as string[]);
}

test("passes a Zed SSH URL as one argument without local file resolution", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-url-"));
  try {
    const zed = await createFakeZed(root);
    const url = "zed://ssh/my-mini/Users/dong/workspace/project/docs/design.md";
    await openInZed({ path: url }, { zedExecutable: zed.executable }, () => true);
    await waitUntil(async () => (await zedArguments(zed.argvFile)).length === 1);
    expect(await zedArguments(zed.argvFile)).toEqual([[url]]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opens the canonical remote shared directory as one Zed project", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-shared-"));
  const previousPath = process.env.PATH;
  try {
    const zed = await createFakeZed(root);
    await writeFile(join(root, "ssh"), "#!/bin/sh\nprintf '/private/work/shared project'\n", { mode: 0o755 });
    process.env.PATH = `${root}:${previousPath}`;
    await openInZed({ path: "zed://ssh/dev@ssh-host:2222/work/shared%20project" }, { zedExecutable: zed.executable, workspace: true }, () => true);
    await waitUntil(async () => (await zedArguments(zed.argvFile)).length === 1);
    expect(await zedArguments(zed.argvFile)).toEqual([["ssh://dev@ssh-host:2222/private/work/shared%20project"]]);
  } finally {
    process.env.PATH = previousPath;
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opens a local working directory without a file line suffix", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-directory-"));
  try {
    const zed = await createFakeZed(root);
    await openInZed({ path: `zed://file${pathToFileURL(root).pathname}` }, { zedExecutable: zed.executable, workspace: true }, () => true);
    expect(await zedArguments(zed.argvFile)).toEqual([[await realpath(root)]]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opens a canonical remote project and its file at the requested line", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-workspace-"));
  const previousPath = process.env.PATH;
  try {
    const zed = await createFakeZed(root);
    await writeFile(join(root, "ssh"), "#!/bin/sh\nprintf '/private/work/project\\0/private/work/project/src/a b.ts\\0'\n", { mode: 0o755 });
    process.env.PATH = `${root}:${previousPath}`;
    await openInZed(
      { path: "zed://ssh/dong@my-mini:2222/work/project/src/a%20b.ts#L42" },
      { zedExecutable: zed.executable, cwd: "/work/project" },
      () => true,
    );
    await waitUntil(async () => (await zedArguments(zed.argvFile)).length === 1);
    expect(await zedArguments(zed.argvFile)).toEqual([[
      "ssh://dong@my-mini:2222/private/work/project",
      "ssh://dong@my-mini:2222/private/work/project/src/a%20b.ts:42",
    ]]);
  } finally {
    process.env.PATH = previousPath;
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opens an outside file in its matching workspace", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-outside-"));
  const previousPath = process.env.PATH;
  try {
    const zed = await createFakeZed(root);
    const current = join(root, "current");
    const other = join(root, "other");
    const nested = join(other, "nested");
    await mkdir(current);
    await mkdir(nested, { recursive: true });
    const file = join(nested, "file.ts");
    await writeFile(file, "content");
    await writeFile(join(root, "ssh"), "#!/bin/sh\nfor last do :; done\nexec /bin/sh -c \"$last\"\n", { mode: 0o755 });
    process.env.PATH = `${root}:${previousPath}`;
    await openInZed(
      { path: `zed://ssh/fixture${pathToFileURL(file).pathname}#L7` },
      { zedExecutable: zed.executable, cwd: current, workspaceCwds: [other, nested] },
      () => true,
    );
    expect(await zedArguments(zed.argvFile)).toEqual([[
      `ssh://fixture${pathToFileURL(await realpath(nested)).pathname}`,
      `ssh://fixture${pathToFileURL(await realpath(file)).pathname}:7`,
    ]]);
  } finally {
    process.env.PATH = previousPath;
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opens an unmatched outside file with its parent directory as project", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-unmatched-"));
  const previousPath = process.env.PATH;
  try {
    const zed = await createFakeZed(root);
    const current = join(root, "current");
    const outside = join(root, "outside");
    await mkdir(current);
    await mkdir(outside);
    const file = join(outside, "file.ts");
    await writeFile(file, "content");
    await writeFile(join(root, "ssh"), "#!/bin/sh\nfor last do :; done\nexec /bin/sh -c \"$last\"\n", { mode: 0o755 });
    process.env.PATH = `${root}:${previousPath}`;
    await openInZed(
      { path: `zed://ssh/fixture${pathToFileURL(file).pathname}` },
      { zedExecutable: zed.executable, cwd: current, workspaceCwds: [] },
      () => true,
    );
    expect(await zedArguments(zed.argvFile)).toEqual([[
      `ssh://fixture${pathToFileURL(await realpath(outside)).pathname}`,
      `ssh://fixture${pathToFileURL(await realpath(file)).pathname}`,
    ]]);
  } finally {
    process.env.PATH = previousPath;
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opens a quoted remote filename without executing its shell characters", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-quoted-"));
  const previousPath = process.env.PATH;
  try {
    const zed = await createFakeZed(root);
    const workspace = join(root, "workspace");
    await mkdir(workspace);
    const file = join(workspace, "a';touch injected;'.ts");
    await writeFile(file, "content");
    await writeFile(join(root, "ssh"), `#!/bin/sh\nfor last do :; done\ncd ${JSON.stringify(root)}\nexec /bin/sh -c "$last"\n`, { mode: 0o755 });
    process.env.PATH = `${root}:${previousPath}`;
    await openInZed(
      { path: `zed://ssh/fixture${pathToFileURL(file).pathname}#L1` },
      { zedExecutable: zed.executable, cwd: workspace },
      () => true,
    );
    const canonicalWorkspace = await realpath(workspace);
    const canonicalFile = await realpath(file);
    expect(await zedArguments(zed.argvFile)).toEqual([[
      `ssh://fixture${pathToFileURL(canonicalWorkspace).pathname}`,
      `ssh://fixture${pathToFileURL(canonicalFile).pathname.replaceAll(";", "%3B")}:1`,
    ]]);
    expect(existsSync(join(root, "injected"))).toBe(false);
  } finally {
    process.env.PATH = previousPath;
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("opening Zed does not pass the enhancer HTTP credentials to the editor", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-zed-env-"));
  const executable = join(root, "zed");
  const output = join(root, "environment");
  const previousUrl = process.env.OCTOBUDDY_HTTP_BASE_URL;
  const previousToken = process.env.OCTOBUDDY_HTTP_TOKEN;
  try {
    await writeFile(executable, `#!/bin/sh\nprintf '%s %s' "\${OCTOBUDDY_HTTP_BASE_URL+present}" "\${OCTOBUDDY_HTTP_TOKEN+present}" > ${JSON.stringify(output)}\n`, { mode: 0o755 });
    process.env.OCTOBUDDY_HTTP_BASE_URL = "http://127.0.0.1:8765";
    process.env.OCTOBUDDY_HTTP_TOKEN = "fixture-only-token";
    await openInZed({ path: "zed://ssh/fixture/tmp/file" }, { zedExecutable: executable }, () => true);
    await waitUntil(() => existsSync(output));
    expect(await readFile(output, "utf8")).toBe(" ");
  } finally {
    if (previousUrl === undefined) delete process.env.OCTOBUDDY_HTTP_BASE_URL;
    else process.env.OCTOBUDDY_HTTP_BASE_URL = previousUrl;
    if (previousToken === undefined) delete process.env.OCTOBUDDY_HTTP_TOKEN;
    else process.env.OCTOBUDDY_HTTP_TOKEN = previousToken;
    await rm(root, { recursive: true, force: true });
  }
}, 10_000);

test("matches content scripts only on exact installed chat renderer entries", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "match-probe",
      contentScripts: [
        { matches: ["octo-preview://renderer/*"], js: ["preview-page.js"] },
        { matches: ["file:///*"], js: ["file-page.js"] },
        { matches: ["https://must-not-match.invalid/*"], js: ["https-page.js"] },
      ],
      files: {
        "preview-page.js": 'document.documentElement.dataset.previewPage = "ran";',
        "file-page.js": 'document.documentElement.dataset.filePage = "ran";',
        "https-page.js": 'document.documentElement.dataset.httpsPage = "ran";',
      },
    });
    await fixture.addTarget({ id: "conversation-window", url: communicationUrl(appPath), title: "OctoBuddy Preview" });
    await fixture.addTarget({ id: "main-conversation", url: mainConversationUrl(appPath), title: "OctoBuddy Preview" });
    await fixture.addTarget({ id: "unrelated-renderer-view", url: unrelatedFileUrl(appPath), title: "OctoBuddy Preview" });
    await fixture.addTarget({ id: "installed-main-renderer", url: `${bundledRendererUrl(appPath, "index.html")}#/conversation`, title: "OctoBuddy main renderer" });
    await fixture.addTarget({ id: "installed-conversation-window", url: bundledRendererUrl(appPath, "conversation-window.html"), title: "OctoBuddy conversation renderer" });
    await fixture.addTarget({ id: "installed-unrelated-view", url: bundledRendererUrl(appPath, "shell-surface.html"), title: "Unrelated installed renderer" });
    await fixture.addTarget({ id: "foreign-app-main", url: bundledRendererUrl(join(root, "Other.app"), "index.html"), title: "Different app renderer" });
    await fixture.addTarget({ id: "queried-installed-main", url: `${bundledRendererUrl(appPath, "index.html")}?unexpected=1`, title: "Installed renderer URL with query" });
    await fixture.addTarget({
      id: "wrong-renderer-origin",
      url: "octo-preview://elsewhere/conversation-window.html",
      title: "Wrong renderer origin",
    });
    await fixture.addTarget({
      id: "other-renderer-page",
      url: "octo-preview://renderer/shell-surface.html",
      title: "OctoBuddy shell",
    });
    await fixture.addTarget({
      id: "queried-renderer",
      url: "octo-preview://renderer/index.html?unexpected=1",
      title: "Renderer URL with query",
    });
    await fixture.addTarget({
      id: "ported-renderer",
      url: "octo-preview://renderer:4567/index.html",
      title: "Renderer URL with port",
    });
    return { pluginDirectories: [pluginRoot] };
  }, async (_host, fixture) => {
    await waitUntil(async () => (await fixture.effects("conversation-window", "conversation-window-main")).dataset.previewPage === "ran");
    await waitUntil(async () => (await fixture.effects("main-conversation", "main-conversation-main")).dataset.previewPage === "ran");
    await waitUntil(async () => (await fixture.effects("installed-main-renderer", "installed-main-renderer-main")).dataset.filePage === "ran");
    await waitUntil(async () => (await fixture.effects("installed-conversation-window", "installed-conversation-window-main")).dataset.filePage === "ran");
    const conversation = await fixture.effects("conversation-window", "conversation-window-main");
    const main = await fixture.effects("main-conversation", "main-conversation-main");
    const unrelated = await fixture.effects("unrelated-renderer-view", "unrelated-renderer-view-main");
    const installedMain = await fixture.effects("installed-main-renderer", "installed-main-renderer-main");
    const installedConversation = await fixture.effects("installed-conversation-window", "installed-conversation-window-main");
    const installedUnrelated = await fixture.effects("installed-unrelated-view", "installed-unrelated-view-main");
    const foreignApp = await fixture.effects("foreign-app-main", "foreign-app-main-main");
    const queriedInstalled = await fixture.effects("queried-installed-main", "queried-installed-main-main");
    const wrongOrigin = await fixture.effects("wrong-renderer-origin", "wrong-renderer-origin-main");
    const otherPage = await fixture.effects("other-renderer-page", "other-renderer-page-main");
    const queried = await fixture.effects("queried-renderer", "queried-renderer-main");
    const ported = await fixture.effects("ported-renderer", "ported-renderer-main");

    expect(conversation.dataset.previewPage).toBe("ran");
    expect(main.dataset.previewPage).toBe("ran");
    expect(installedMain.dataset.filePage).toBe("ran");
    expect(installedConversation.dataset.filePage).toBe("ran");
    expect(installedUnrelated.dataset.filePage).toBeUndefined();
    expect(foreignApp.dataset.filePage).toBeUndefined();
    expect(queriedInstalled.dataset.filePage).toBeUndefined();
    expect(main.elementIds).not.toContain("octo-enhancer-toolbar");
    expect(conversation.elementIds).not.toContain("octo-enhancer-toolbar");
    expect(conversation.dataset.httpsPage).toBeUndefined();
    expect(main.dataset.httpsPage).toBeUndefined();
    expect(unrelated.dataset.previewPage).toBeUndefined();
    expect(wrongOrigin.dataset.previewPage).toBeUndefined();
    expect(otherPage.dataset.previewPage).toBeUndefined();
    expect(queried.dataset.previewPage).toBeUndefined();
    expect(ported.dataset.previewPage).toBeUndefined();
  });
}, 10_000);

test("rechecks the current hash route before a delayed document_idle script executes", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "idle-route-probe",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], include_globs: ["*#/conversation"], js: ["idle.js"], run_at: "document_idle" }],
      files: { "idle.js": 'document.documentElement.dataset.idleRouteProbe = "ran";' },
    });
    const targetId = "conversation-idle";
    await fixture.addTarget({ id: targetId, url: mainConversationUrl(appPath), title: "OctoBuddy" });
    await fixture.setReadyState(targetId, `${targetId}-main`, "loading");
    return { pluginDirectories: [pluginRoot] };
  }, async (_host, fixture, _root, _setup, appPath) => {
    const targetId = "conversation-idle";
    const frameId = `${targetId}-main`;
    await waitUntil(async () => (await fixture.context(targetId, frameId)) !== undefined);
    await fixture.drain();
    expect((await fixture.effects(targetId, frameId)).dataset.idleRouteProbe).toBeUndefined();

    await fixture.navigateWithinDocument(targetId, frameId, mainConversationUrl(appPath).replace("#/conversation", "#/settings"));
    await fixture.drain();
    await fixture.setReadyState(targetId, frameId, "complete");
    await fixture.drain();
    expect((await fixture.effects(targetId, frameId)).dataset.idleRouteProbe).toBeUndefined();
  });
}, 10_000);

test("rechecks frame policy after navigation and never injects into child frames", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "frame-probe",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["frame.js"], all_frames: true }],
      files: { "frame.js": 'document.documentElement.dataset.frameProbe = "ran";' },
    });
    await fixture.addTarget({
      id: "communication-with-frames",
      url: communicationUrl(appPath),
      title: "Octo Communication",
      frames: [
        { id: "communication-main", url: communicationUrl(appPath) },
        { id: "same-url-child", url: communicationUrl(appPath), parentId: "communication-main" },
        { id: "other-child", url: unrelatedFileUrl(appPath), parentId: "communication-main" },
      ],
    });
    return { pluginDirectories: [pluginRoot] };
  }, async (_host, fixture, _root, _setup, appPath) => {
    const targetId = "communication-with-frames";
    await waitUntil(async () => (await fixture.effects(targetId, "communication-main")).dataset.frameProbe === "ran");
    await waitUntil(async () => (await fixture.contexts(targetId)).some((context) => context.frameId === "same-url-child"));
    expect((await fixture.effects(targetId, "same-url-child")).dataset.frameProbe).toBeUndefined();
    expect((await fixture.effects(targetId, "other-child")).dataset.frameProbe).toBeUndefined();

    const initialMain = await fixture.context(targetId, "communication-main");
    expect(initialMain).toBeDefined();
    await fixture.navigate(targetId, "communication-main", unrelatedFileUrl(appPath));
    await waitUntil(async () => {
      const navigated = await fixture.context(targetId, "communication-main");
      return Boolean(navigated && navigated.id !== initialMain!.id);
    });
    await fixture.drain();
    expect((await fixture.effects(targetId, "communication-main")).dataset.frameProbe).toBeUndefined();
    await fixture.navigate(targetId, "communication-main", communicationUrl(appPath));
    await waitUntil(async () => (await fixture.effects(targetId, "communication-main")).dataset.frameProbe === "ran");
  });
}, 10_000);

test("isolates management scripts and does not expose getAll to a page that forges _management", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "unprivileged-plugin",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["content.js"] }],
      files: { "content.js": 'document.documentElement.dataset.unprivileged = "ran";' },
    });
    await fixture.addTarget({ id: "communication-management", url: communicationUrl(appPath), title: "Octo Communication" });
    return { pluginDirectories: [pluginRoot] };
  }, async (_host, fixture) => {
    const targetId = "communication-management";
    await waitUntil(async () => {
      const contexts = await fixture.contexts(targetId);
      return contexts.some((context) => !context.isDefault && context.worldName.includes("_management"))
        && contexts.some((context) => !context.isDefault && context.worldName.includes("unprivileged-plugin"));
    });
    const contexts = await fixture.contexts(targetId);
    const managementContext = contexts.find((context) => !context.isDefault && context.worldName.includes("_management"));
    const pluginContext = contexts.find((context) => !context.isDefault && context.worldName.includes("unprivileged-plugin"));
    const pageContext = await fixture.context(targetId, "communication-management-main", "");
    expect(managementContext).toBeDefined();
    expect(managementContext!.isDefault).toBe(false);
    expect(pluginContext).toBeDefined();
    expect(pageContext?.isDefault).toBe(true);
    expect(await fixture.evaluate(targetId, pageContext!.id, "typeof window.octoEnhancer?.openZed")).toBe("undefined");

    const forgedPageCall = JSON.stringify({
      callId: 701,
      extId: "_management",
      api: "management",
      method: "getAll",
      args: [],
    });
    const forgedPluginCall = JSON.stringify({
      callId: 702,
      extId: "_management",
      api: "management",
      method: "getAll",
      args: [],
    });
    if (await fixture.evaluate(targetId, pageContext!.id, "typeof window.__ewSend") === "function") {
      await fixture.evaluate(targetId, pageContext!.id, `window.__ewSend(${JSON.stringify(forgedPageCall)})`);
    } else {
      await fixture.callBinding(targetId, pageContext!.id, "__ewSend", forgedPageCall);
    }
    if (await fixture.evaluate(targetId, pluginContext!.id, "typeof window.__ewSend") === "function") {
      await fixture.evaluate(targetId, pluginContext!.id, `window.__ewSend(${JSON.stringify(forgedPluginCall)})`);
    } else {
      await fixture.callBinding(targetId, pluginContext!.id, "__ewSend", forgedPluginCall);
    }
    await fixture.drain();
    const pageResolutions = await fixture.resolutions(targetId, pageContext!.id);
    const pluginResolutions = await fixture.resolutions(targetId, pluginContext!.id);
    expect(pageResolutions.some((resolution) => resolution.callId === 701 && !resolution.isError)).toBe(false);
    expect(pluginResolutions.some((resolution) => resolution.callId === 702 && !resolution.isError)).toBe(false);
  });
}, 10_000);

test("a failing plugin does not prevent a separate valid plugin from injecting", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "broken-plugin",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["broken.js"] }],
      files: { "broken.js": "if (" },
    });
    await writePlugin(pluginRoot, {
      id: "working-plugin",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["working.js"] }],
      files: { "working.js": 'document.documentElement.dataset.survivingPlugin = "ran";' },
    });
    await fixture.addTarget({ id: "communication-plugin-isolation", url: communicationUrl(appPath), title: "Octo Communication" });
    return { pluginDirectories: [pluginRoot] };
  }, async (_host, fixture) => {
    const targetId = "communication-plugin-isolation";
    await waitUntil(async () => (await fixture.effects(targetId, "communication-plugin-isolation-main")).dataset.survivingPlugin === "ran");
    expect((await fixture.effects(targetId, "communication-plugin-isolation-main")).dataset.survivingPlugin).toBe("ran");
  });
}, 10_000);

test("Zed requires a trusted plugin gesture, preserves path:line:column, and revokes a delayed call on disable", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    const zed = await createFakeZed(join(root, "bin"));
    const filePath = join(root, "notes with spaces $(printf altered).md");
    await writeFile(filePath, "line 1\n".repeat(40));
    const pluginSource = `
      const button = document.createElement("button");
      button.id = "open-with-zed";
      button.addEventListener("click", (event) => {
        if (!event.isTrusted) return;
        window.octoEnhancer.openZed({ path: ${JSON.stringify(filePath)}, line: 37 }).catch(() => {});
        setTimeout(() => window.octoEnhancer.openZed({ path: ${JSON.stringify(filePath)}, line: 38 }).catch(() => {}), 10);
      });
      document.body.appendChild(button);
      window.octoEnhancer.onDispose(() => button.remove());
    `;
    await writePlugin(pluginRoot, {
      id: "zed-open",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["zed.js"] }],
      files: { "zed.js": pluginSource },
    });
    await fixture.addTarget({ id: "communication-zed", url: communicationUrl(appPath), title: "Octo Communication" });
    return { pluginDirectories: [pluginRoot], zedExecutable: zed.executable, zed, filePath };
  }, async (host, fixture, _root, setup) => {
    const targetId = "communication-zed";
    const zed = setup.zed;
    const filePath = setup.filePath;
    if (!zed || !filePath) throw new Error("Zed test fixture was not initialized");
    await waitUntil(async () => (await fixture.contexts(targetId)).some((context) =>
      !context.isDefault && context.worldName.includes("zed-open")));
    const pluginContext = (await fixture.contexts(targetId)).find((context) =>
      !context.isDefault && context.worldName.includes("zed-open"));
    expect(pluginContext).toBeDefined();
    await waitUntil(async () => (await fixture.effects(targetId, "communication-zed-main")).elementIds.includes("open-with-zed"));

    expect(await fixture.click(targetId, pluginContext!.id, "#open-with-zed", false)).toBe(true);
    await fixture.drain();
    expect(await zedArguments(zed.argvFile)).toEqual([]);
    expect(existsSync(zed.markerFile)).toBe(false);

    expect(await fixture.click(targetId, pluginContext!.id, "#open-with-zed", true)).toBe(true);
    await waitUntil(async () => (await zedArguments(zed.argvFile)).length === 1);
    expect(await zedArguments(zed.argvFile)).toEqual([[`${await realpath(filePath)}:37:1`]]);
    expect(existsSync(zed.markerFile)).toBe(true);

    await host.setPluginEnabled("zed-open", false);
    await fixture.advanceTimers(targetId, pluginContext!.id, 1_000);
    await fixture.drain();
    expect(await zedArguments(zed.argvFile)).toEqual([[`${await realpath(filePath)}:37:1`]]);
    expect((await fixture.effects(targetId, "communication-zed-main")).elementIds).not.toContain("open-with-zed");
  });
}, 10_000);

test("reports incomplete disable when a plugin leaves DOM UI without a disposer", async () => {
  await withHost(async (root, fixture, appPath) => {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "residual-ui",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["ui.js"] }],
      files: {
        "ui.js": `
          const panel = document.createElement("aside");
          panel.id = "residual-plugin-ui";
          panel.addEventListener("click", () => {
            const count = Number(document.documentElement.dataset.residualClickCount ?? "0") + 1;
            document.documentElement.dataset.residualClickCount = String(count);
          });
          document.body.appendChild(panel);
        `,
      },
    });
    await fixture.addTarget({ id: "residual-ui-target", url: communicationUrl(appPath) });
    return { pluginDirectories: [pluginRoot] };
  }, async (host, fixture) => {
    const targetId = "residual-ui-target";
    const frameId = `${targetId}-main`;
    await waitUntil(async () => (await fixture.effects(targetId, frameId)).elementIds.includes("residual-plugin-ui"));
    const pluginContext = (await fixture.contexts(targetId)).find((context) =>
      !context.isDefault && context.worldName.includes("residual-ui"));
    expect(pluginContext).toBeDefined();

    expect(await fixture.click(targetId, pluginContext!.id, "#residual-plugin-ui", true)).toBe(true);
    expect((await fixture.effects(targetId, frameId)).dataset.residualClickCount).toBe("1");
    await expect(host.setPluginEnabled("residual-ui", false)).rejects.toThrow();
    expect((await fixture.effects(targetId, frameId)).elementIds).toContain("residual-plugin-ui");

    expect(await fixture.click(targetId, pluginContext!.id, "#residual-plugin-ui", true)).toBe(true);
    expect((await fixture.effects(targetId, frameId)).dataset.residualClickCount).toBe("1");
    await fixture.navigate(targetId, frameId, "about:blank");
    await fixture.drain();
  });
}, 10_000);

test("revokes Zed after navigation invalidates a context captured before realpath validation", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-enhancer-host-race-"));
  const appPath = await createFakeAppBundle(root);
  const fixture = await createOwnedCdpFixture();
  let host: Awaited<ReturnType<typeof createGatedHostProcessFixture>> | undefined;
  try {
    const pluginRoot = join(root, "plugins");
    const zed = await createFakeZed(join(root, "bin"));
    const filePath = join(root, "race note.md");
    await writeFile(filePath, "valid file\n");
    await writePlugin(pluginRoot, {
      id: "zed-open",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["zed.js"] }],
      files: {
        "zed.js": `
          const button = document.createElement("button");
          button.id = "open-during-validation";
          button.addEventListener("click", (event) => {
            if (event.isTrusted) window.octoEnhancer.openZed({ path: ${JSON.stringify(filePath)} }).catch(() => {});
          });
          const barrier = document.createElement("button");
          barrier.id = "context-barrier";
          barrier.addEventListener("click", (event) => {
            if (event.isTrusted) window.octoEnhancer.openZed({ path: "relative-path" }).catch(() => {});
          });
          document.body.appendChild(button);
          document.body.appendChild(barrier);
          window.octoEnhancer.onDispose(() => { button.remove(); barrier.remove(); });
        `,
      },
    });
    const targetId = "zed-navigation-race";
    const frameId = `${targetId}-main`;
    await fixture.addTarget({ id: targetId, url: communicationUrl(appPath) });
    host = await createGatedHostProcessFixture({
      appPath,
      port: fixture.port,
      pid: fixture.pid,
      startedAt: fixture.startedAt,
      pluginDirectories: [pluginRoot],
      zedExecutable: zed.executable,
      gatePath: filePath,
    });

    await waitUntil(async () => (await fixture.contexts(targetId)).some((context) =>
      !context.isDefault && context.worldName.includes("zed-open")));
    const initialContext = (await fixture.contexts(targetId)).find((context) =>
      context.frameId === frameId && !context.isDefault && context.worldName.includes("zed-open"));
    expect(initialContext).toBeDefined();
    await waitUntil(async () => (await fixture.effects(targetId, frameId)).elementIds.includes("open-during-validation"));
    const invalidPathEventCount = async () => (await fixture.calls(targetId)).filter((call) =>
      call.method === "Runtime.evaluate"
      && String(call.params.expression).includes("management.onErrors")
      && String(call.params.expression).includes("absolute local file path")).length;
    const initialBarrierCount = await invalidPathEventCount();
    expect(await fixture.click(targetId, initialContext!.id, "#context-barrier", true)).toBe(true);
    await waitUntil(async () => (await invalidPathEventCount()) > initialBarrierCount);
    expect(await fixture.click(targetId, initialContext!.id, "#open-during-validation", true)).toBe(true);

    // The child emits this only from the realpath wrapper called by openInZed,
    // after handleBinding has captured the requesting context owner.
    await host.waitForRealpathGate();
    await fixture.navigate(targetId, frameId, communicationUrl(appPath));
    await waitUntil(async () => !(await fixture.contexts(targetId)).some((context) => context.id === initialContext!.id));
    await waitUntil(async () => {
      const contexts = await fixture.contexts(targetId);
      const current = contexts.find((context) =>
        context.frameId === frameId && !context.isDefault && context.worldName.includes("zed-open"));
      const effects = await fixture.effects(targetId, frameId);
      return Boolean(current && current.id !== initialContext!.id
        && effects.elementIds.includes("context-barrier"));
    });
    const currentContext = (await fixture.contexts(targetId)).find((context) =>
      context.frameId === frameId && !context.isDefault && context.worldName.includes("zed-open"));
    expect(currentContext).toBeDefined();
    const reattachedBarrierCount = await invalidPathEventCount();
    expect(await fixture.click(targetId, currentContext!.id, "#context-barrier", true)).toBe(true);
    await waitUntil(async () => (await invalidPathEventCount()) > reattachedBarrierCount);

    host.releaseRealpathGate();
    await waitUntil(async () => {
      const calls = await fixture.calls(targetId);
      const revoked = calls.some((call) => call.method === "Runtime.evaluate"
        && String(call.params.expression).includes("management.onErrors")
        && String(call.params.expression).includes("before Zed could be opened"));
      return revoked || (await zedArguments(zed.argvFile)).length > 0;
    });
    expect(await zedArguments(zed.argvFile)).toEqual([]);
    expect(existsSync(zed.markerFile)).toBe(false);
  } finally {
    try { await host?.stop(); } catch { /* Cleanup errors must not hide the race assertion. */ }
    try { await fixture.close(); }
    finally { await rm(root, { recursive: true, force: true }); }
  }
}, 20_000);

test("stopping reports an unremoved plugin element", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-enhancer-host-residual-stop-"));
  const fixture = await createOwnedCdpFixture();
  try {
    const appPath = await createFakeAppBundle(root);
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "residual-stop",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["ui.js"] }],
      files: { "ui.js": 'const node = document.createElement("aside"); node.id = "residual-stop-ui"; document.body.appendChild(node);' },
    });
    await fixture.addTarget({ id: "residual-stop-target", url: communicationUrl(appPath) });
    const { startHost } = await loadHostEntry();
    const host = await startHost({ appPath, port: fixture.port, pid: fixture.pid, startedAt: fixture.startedAt, pluginDirectories: [pluginRoot] });
    await waitUntil(async () => (await fixture.effects("residual-stop-target", "residual-stop-target-main")).elementIds.includes("residual-stop-ui"));
    await expect(host.stop()).rejects.toThrow("host stopped with CDP cleanup errors");
  } finally {
    try { await fixture.close(); }
    finally { await rm(root, { recursive: true, force: true }); }
  }
}, 10_000);

test("stopping the host detaches its CDP session and prevents later page injection", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-enhancer-host-stop-"));
  const appPath = await createFakeAppBundle(root);
  const fixture = await createOwnedCdpFixture();
  let host: HostSession | undefined;
  try {
    const pluginRoot = join(root, "plugins");
    await writePlugin(pluginRoot, {
      id: "stop-probe",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["probe.js"] }],
      files: { "probe.js": 'document.documentElement.dataset.stopProbe = "ran";' },
    });
    await fixture.addTarget({ id: "before-stop", url: communicationUrl(appPath) });
    const { startHost } = await loadHostEntry();
    host = await startHost({
      appPath,
      port: fixture.port,
      pid: fixture.pid,
      startedAt: fixture.startedAt,
      pluginDirectories: [pluginRoot],
    });
    await waitUntil(async () => (await fixture.effects("before-stop", "before-stop-main")).dataset.stopProbe === "ran");

    await host.stop();
    host = undefined;
    await waitUntil(async () => (await fixture.contexts("before-stop")).length === 0);
    await fixture.addTarget({ id: "after-stop", url: communicationUrl(appPath) });
    await fixture.drain();
    expect(await fixture.contexts("after-stop")).toEqual([]);
    expect((await fixture.effects("after-stop", "after-stop-main")).dataset.stopProbe).toBeUndefined();
  } finally {
    try { await host?.stop(); }
    finally {
      try { await fixture.close(); }
      finally { await rm(root, { recursive: true, force: true }); }
    }
  }
}, 10_000);

test("refuses a CDP listener whose process start identity does not match", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-enhancer-host-identity-"));
  const appPath = await createFakeAppBundle(root);
  const fixture = await createOwnedCdpFixture();
  let unexpectedlyStarted: HostSession | undefined;
  try {
    const { startHost } = await loadHostEntry();
    const start = startHost({
      appPath,
      port: fixture.port,
      pid: fixture.pid,
      startedAt: `${fixture.startedAt} mismatched`,
      pluginDirectories: [],
    }).then((host) => {
      unexpectedlyStarted = host;
      return host;
    });
    try { await expect(start).rejects.toThrow(); }
    finally { await unexpectedlyStarted?.stop(); }
  } finally {
    try { await fixture.close(); }
    finally { await rm(root, { recursive: true, force: true }); }
  }
}, 10_000);
test("input history persists through the authorized status bridge across host recreation", async () => {
  const root = await mkdtemp(join(tmpdir(), "octobuddy-input-history-bridge-"));
  const appPath = await createFakeAppBundle(root);
  const fixture = await createOwnedCdpFixture();
  let host: HostSession | undefined;
  try {
    const targetId = "input-history-bridge";
    const pluginRoot = join(root, "untrusted-plugins");
    await writePlugin(pluginRoot, {
      id: "untrusted-history-plugin",
      contentScripts: [{ matches: ["octo-preview://renderer/*"], js: ["plugin.js"] }],
      files: { "plugin.js": "" },
    });
    await fixture.addTarget({ id: targetId, url: communicationUrl(appPath) });
    const historyPath = join(root, "private", "input-history.sqlite");
    const options: HostStartOptions = {
      appPath,
      port: fixture.port,
      pid: fixture.pid,
      startedAt: fixture.startedAt,
      pluginDirectories: [join(import.meta.dir, "../plugins"), pluginRoot],
      inputHistoryPath: historyPath,
    };
    const { startHost } = await loadHostEntry();
    host = await startHost(options);

    const findContexts = async () => fixture.contexts(targetId);
    await waitUntil(async () => {
      const contexts = await findContexts();
      return contexts.some((context) => context.worldName === "octo-channel-status")
        && contexts.some((context) => context.worldName === "octo-untrusted-history-plugin");
    });
    let contexts = await findContexts();
    let statusContext = contexts.find((context) => context.worldName === "octo-channel-status");
    const untrustedContext = contexts.find((context) => context.worldName === "octo-untrusted-history-plugin");
    const pageContext = await fixture.context(targetId, `${targetId}-main`, "");
    expect(statusContext).toBeDefined();
    expect(untrustedContext).toBeDefined();
    expect(pageContext).toBeDefined();
    expect(await fixture.evaluate(targetId, statusContext!.id, "typeof window.octoEnhancer.loadInputHistory")).toBe("function");
    expect(await fixture.evaluate(targetId, pageContext!.id, "typeof window.octoEnhancer?.loadInputHistory")).toBe("undefined");

    type BridgeOutcome = { result?: unknown; error?: string };
    const callRenderer = async (contextId: number, method: string, args: unknown[]): Promise<BridgeOutcome> => {
      await fixture.evaluate(targetId, contextId, `(() => {
        window.__historyBridgeResult = undefined;
        window.__historyBridgeError = undefined;
        window.octoEnhancer[${JSON.stringify(method)}](...${JSON.stringify(args)}).then(
          value => { window.__historyBridgeResult = value; },
          error => { window.__historyBridgeError = error instanceof Error ? error.message : String(error); }
        );
      })()`);
      await waitUntil(async () => await fixture.evaluate(
        targetId,
        contextId,
        "window.__historyBridgeResult !== undefined || window.__historyBridgeError !== undefined",
      ) === true);
      const value = await fixture.evaluate(
        targetId,
        contextId,
        "({ result: window.__historyBridgeResult, error: window.__historyBridgeError })",
      );
      if (value === null || typeof value !== "object" || !("result" in value || "error" in value)) {
        throw new Error("history bridge fixture returned an invalid result");
      }
      return {
        ...("result" in value ? { result: value.result } : {}),
        ...("error" in value && typeof value.error === "string" ? { error: value.error } : {}),
      };
    };

    const chatKey = JSON.stringify([2, "persisted-group"]);
    const longText = "x".repeat(96 * 1024);
    const largeAppend = await callRenderer(statusContext!.id, "appendInputHistory", [chatKey, { text: longText }]);
    expect(largeAppend.error).toBeUndefined();
    expect(largeAppend.result).toEqual({ limit: 100, entries: [{ text: longText }] });

    const structured = {
      text: "Hello @[uid:42]",
      mentions: [{ start: 6, end: 14, id: "42", label: "Ada", char: "@" }],
    };
    const saved = await callRenderer(statusContext!.id, "appendInputHistory", [chatKey, structured]);
    expect(saved.error).toBeUndefined();
    expect(saved.result).toEqual({ limit: 100, entries: [structured, { text: longText }] });

    const denied = await callRenderer(untrustedContext!.id, "appendInputHistory", [chatKey, { text: "must not persist" }]);
    expect(denied.error).toBe("input history is not authorized for this renderer");

    const forgedPageCall = JSON.stringify({
      callId: 901,
      api: "inputHistory",
      method: "loadInputHistory",
      args: [chatKey],
      trustedClick: false,
    });
    await fixture.callBinding(targetId, pageContext!.id, "__ewSend", forgedPageCall);
    await fixture.drain();
    expect((await fixture.resolutions(targetId, pageContext!.id)).some((resolution) => resolution.callId === 901)).toBe(false);

    await host.stop();
    host = undefined;
    await waitUntil(async () => (await findContexts()).length === 0);
    host = await startHost(options);
    await waitUntil(async () => (await findContexts()).some((context) => context.worldName === "octo-channel-status"));
    contexts = await findContexts();
    statusContext = contexts.find((context) => context.worldName === "octo-channel-status");
    expect(statusContext).toBeDefined();
    const loaded = await callRenderer(statusContext!.id, "loadInputHistory", [chatKey]);
    expect(loaded.error).toBeUndefined();
    expect(loaded.result).toEqual({ limit: 100, entries: [structured, { text: longText }] });
    expect((await stat(historyPath)).mode & 0o777).toBe(0o600);
  } finally {
    try { await host?.stop(); }
    finally {
      try { await fixture.close(); }
      finally { await rm(root, { recursive: true, force: true }); }
    }
  }
}, 20_000);
