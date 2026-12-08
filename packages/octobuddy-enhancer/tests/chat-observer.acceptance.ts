import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { expect, test } from "bun:test";
import { chromium, type Browser, type Page } from "playwright";

type RendererChannel = { id: string; type: 1 | 2 | 5 };
type ChatEvent = {
  type: "octobuddy-enhancer:chat";
  channelType: RendererChannel["type"] | null;
  channelId: string | null;
};
type ObserverSnapshot = {
  selected: RendererChannel | null;
  pendingSelection: RendererChannel | null;
  exitPreparing: boolean;
};
type Bootstrap = { channel: RendererChannel };
type ObserverPage = Window & {
  __octobuddyObserverMessages: ChatEvent[];
  __octobuddyObserverSnapshot: ObserverSnapshot;
  __octobuddyObserverBootstrapListeners: Array<(value: Bootstrap) => void>;
  __octobuddyObserverTimerClears: number;
  __octobuddyStatusNavigation: {
    getCurrentChat(): { channelType: RendererChannel["type"]; channelId: string } | null;
    dispose(): void;
  };
  conversationWindowApi: {
    getBootstrap(): Promise<{ ok: true; value: Bootstrap }>;
    onBootstrap(listener: (value: Bootstrap) => void): () => void;
  };
};

const navigationSourcePath = new URL("../plugins/channel-status/navigation.js", import.meta.url);
const chatEventType = "octobuddy-enhancer:chat";
const chatRequestType = "octobuddy-enhancer:chat-request";

async function readNavigationSource(): Promise<string> {
  try {
    return await readFile(navigationSourcePath, "utf8");
  } catch (error) {
    if (typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT") {
      expect(false, `Expected production navigation observer at ${navigationSourcePath.pathname}`).toBe(true);
      return "";
    }
    throw error;
  }
}

async function waitForMessages(page: Page, count: number): Promise<void> {
  await page.waitForFunction((expectedCount) => {
    const messages = (window as unknown as ObserverPage).__octobuddyObserverMessages;
    return Array.isArray(messages) && messages.length >= expectedCount;
  }, count);
}

async function observedMessages(page: Page): Promise<ChatEvent[]> {
  return await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyObserverMessages);
}

function chatEvent(channel: RendererChannel | null): ChatEvent {
  return {
    type: chatEventType,
    channelType: channel?.type ?? null,
    channelId: channel?.id ?? null,
  };
}

test("the navigation observer follows confirmed channels and clears pending, closing, and unmounted identity", async () => {
  const source = await readNavigationSource();
  const root = await mkdtemp(join(tmpdir(), "octobuddy-chat-observer-"));
  const rendererDirectory = join(root, "OctoBuddy.app", "Contents", "Resources", "app.asar", "out", "renderer");
  const pagePath = join(rendererDirectory, "conversation-window.html");
  let browser: Browser | undefined;

  try {
    await mkdir(rendererDirectory, { recursive: true });
    await writeFile(pagePath, "<!doctype html><html><body><main id=\"root\"><div id=\"client-message-pane\" class=\"client-message-pane\"></div></main></body></html>", "utf8");
    browser = await chromium.launch({
      headless: true,
      args: ["--allow-file-access-from-files", "--no-first-run", "--no-default-browser-check"],
    });
    const page = await browser.newPage();
    page.setDefaultTimeout(5_000);
    await page.goto(pathToFileURL(pagePath).href, { waitUntil: "load" });
    await page.evaluate(() => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverMessages = [];
      observerPage.__octobuddyObserverSnapshot = { selected: null, pendingSelection: null, exitPreparing: false };
      observerPage.__octobuddyObserverBootstrapListeners = [];
      observerPage.__octobuddyObserverTimerClears = 0;
      observerPage.conversationWindowApi = {
        getBootstrap: async () => ({ ok: true, value: { channel: { id: "bootstrap-group", type: 2 } } }),
        onBootstrap(listener) {
          observerPage.__octobuddyObserverBootstrapListeners.push(listener);
          return () => {
            observerPage.__octobuddyObserverBootstrapListeners =
              observerPage.__octobuddyObserverBootstrapListeners.filter(candidate => candidate !== listener);
          };
        },
      };
      const originalClearInterval = window.clearInterval.bind(window);
      window.clearInterval = ((timer) => {
        observerPage.__octobuddyObserverTimerClears += 1;
        originalClearInterval(timer as number);
      }) as typeof window.clearInterval;
      window.addEventListener("message", (event) => {
        if (event.source === window && event.data?.type === "octobuddy-enhancer:chat") {
          observerPage.__octobuddyObserverMessages.push(event.data as ChatEvent);
        }
      });
    });

    await page.addScriptTag({ content: source });
    await waitForMessages(page, 2);
    expect(await observedMessages(page)).toEqual([
      chatEvent(null),
      chatEvent({ id: "bootstrap-group", type: 2 }),
    ]);
    await page.addScriptTag({ content: source });
    const timerClearsBeforeDispose = await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyObserverTimerClears);

    const initialGroup = { id: "initial-group", type: 2 } as const;
    await page.evaluate((channel) => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverSnapshot.selected = channel;
      const pane = document.querySelector("#client-message-pane") as HTMLElement;
      const message = { getNavigationSnapshot: () => observerPage.__octobuddyObserverSnapshot };
      Object.defineProperty(pane, "__reactFiber$fixture", {
        configurable: true,
        value: { memoizedProps: { sessions: { message } }, return: null },
      });
    }, initialGroup);
    await waitForMessages(page, 3);
    expect(await observedMessages(page)).toEqual([
      chatEvent(null),
      chatEvent({ id: "bootstrap-group", type: 2 }),
      chatEvent(initialGroup),
    ]);
    expect(await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyStatusNavigation.getCurrentChat()))
      .toEqual({ channelType: 2, channelId: initialGroup.id });

    const changedThread = { id: "changed-thread", type: 5 } as const;
    const pendingIdentity = await page.evaluate((channel) => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverSnapshot.pendingSelection = channel;
      return observerPage.__octobuddyStatusNavigation.getCurrentChat();
    }, changedThread);
    expect(pendingIdentity).toBeNull();
    await waitForMessages(page, 4);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(null));

    await page.evaluate((channel) => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverSnapshot.selected = channel;
      observerPage.__octobuddyObserverSnapshot.pendingSelection = null;
    }, changedThread);
    await waitForMessages(page, 5);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(changedThread));

    const privateChat = { id: "private-dm", type: 1 } as const;
    await page.evaluate((channel) => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverSnapshot.selected = channel;
    }, privateChat);
    await waitForMessages(page, 6);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(privateChat));
    await page.evaluate(() => {
      const duplicate = document.createElement("div");
      duplicate.id = "duplicate-message-pane";
      duplicate.className = "client-message-pane";
      document.body.append(duplicate);
    });
    expect(await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyStatusNavigation.getCurrentChat()))
      .toBeNull();
    await waitForMessages(page, 7);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(null));
    await page.evaluate(() => document.querySelector("#duplicate-message-pane")?.remove());
    await waitForMessages(page, 8);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(privateChat));

    await page.evaluate(() => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverBootstrapListeners.forEach(listener =>
        listener({ channel: { id: "stale-bootstrap", type: 2 } }),
      );
    });
    await page.waitForTimeout(300);
    expect(await observedMessages(page)).toHaveLength(8);
    expect(await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyStatusNavigation.getCurrentChat()))
      .toEqual({ channelType: 1, channelId: privateChat.id });

    await page.evaluate(() => {
      (window as unknown as ObserverPage).__octobuddyObserverSnapshot.exitPreparing = true;
    });
    expect(await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyStatusNavigation.getCurrentChat()))
      .toBeNull();
    await waitForMessages(page, 9);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(null));
    await page.evaluate(() => {
      (window as unknown as ObserverPage).__octobuddyObserverSnapshot.exitPreparing = false;
    });
    await waitForMessages(page, 10);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(privateChat));
    await page.evaluate(() => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverSnapshot.selected = null;
    });
    await waitForMessages(page, 11);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(null));

    await page.evaluate((channel) => {
      (window as unknown as ObserverPage).__octobuddyObserverSnapshot.selected = channel;
    }, privateChat);
    await waitForMessages(page, 12);
    await page.evaluate(() => document.querySelector("#client-message-pane")?.remove());
    await waitForMessages(page, 13);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(null));
    await page.evaluate((type) => window.postMessage({ type }, "*"), chatRequestType);
    await waitForMessages(page, 14);
    expect((await observedMessages(page)).at(-1)).toEqual(chatEvent(null));

    await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyStatusNavigation.dispose());
    expect(await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyObserverBootstrapListeners)).toHaveLength(0);
    expect(await page.evaluate(() => (window as unknown as ObserverPage).__octobuddyObserverTimerClears))
      .toBeGreaterThan(timerClearsBeforeDispose);
    await page.evaluate(() => {
      const observerPage = window as unknown as ObserverPage;
      observerPage.__octobuddyObserverSnapshot.selected = { id: "after-dispose", type: 1 };
      window.postMessage({ type: "octobuddy-enhancer:chat-request" }, "*");
    });
    await page.waitForTimeout(800);
    expect(await observedMessages(page)).toHaveLength(14);
  } finally {
    try {
      await browser?.close();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }
}, 15_000);
