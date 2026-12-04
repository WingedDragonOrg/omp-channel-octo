const fixtureUrl = process.env.PR_REVIEW_GITHUB_FIXTURE_URL;
if (!fixtureUrl) throw new Error("PR_REVIEW_GITHUB_FIXTURE_URL is required for the isolated PR review CLI");
const fixture = new URL(fixtureUrl);
if (fixture.protocol !== "http:" || fixture.hostname !== "127.0.0.1" || fixture.username || fixture.password) {
  throw new Error("PR review GitHub fixture must be a plain loopback HTTP endpoint");
}

const nativeFetch = globalThis.fetch;
type BunFetch = typeof nativeFetch & { preconnect(input: string | URL, ...args: unknown[]): void };
const bunFetch = nativeFetch as BunFetch;
const localHosts: Record<string, true> = { "127.0.0.1": true, "::1": true };
const fastPollEnabled = process.env.PR_REVIEW_FAST_POLL === "1";
if (fastPollEnabled) {
  const nativeDateNow = Date.now.bind(Date);
  const nativeSetTimeout = globalThis.setTimeout.bind(globalThis);
  let virtualTimeOffset = 0;
  globalThis.Date.now = () => nativeDateNow() + virtualTimeOffset;
  globalThis.setTimeout = ((...parameters: Parameters<typeof globalThis.setTimeout>) => {
    const [handler, timeout, ...args] = parameters;
    const delay = typeof timeout === "number" ? timeout : Number(timeout ?? 0);
    const stack = new Error().stack ?? "";
    if (typeof handler === "function" && delay >= 1_000 && delay <= 60_000 &&
        stack.includes("source-coordinator") && stack.includes("sleepUntil")) {
      const virtualAdvance = Math.max(delay, 60_000);
      virtualTimeOffset += virtualAdvance;
      console.error(`PR_REVIEW_VIRTUAL_SOURCE_SLEEP_MS=${virtualAdvance}`);
      return nativeSetTimeout(handler, 0, ...args);
    }
    return nativeSetTimeout(...parameters);
  }) as typeof globalThis.setTimeout;
}

function requestUrl(input: RequestInfo | URL): URL {
  return new URL(input instanceof Request ? input.url : input);
}

function localUrl(pathname: string, search: string): URL {
  const url = new URL(fixture.href);
  url.pathname = pathname;
  url.search = search;
  return url;
}

const guardedFetch = Object.assign(
  async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const original = requestUrl(input);
    const request = input instanceof Request ? input : null;
    const method = (init?.method ?? request?.method ?? "GET").toUpperCase();
    if (original.origin === "https://api.github.com") {
      if (original.username || original.password || original.hash || method !== "GET") {
        throw new Error("PR review fixture rejected an invalid GitHub API request");
      }
      const rewritten = localUrl(original.pathname, original.search);
      if (request) return nativeFetch(new Request(rewritten, request), init);
      return nativeFetch(rewritten, init);
    }
    if (Object.hasOwn(localHosts, original.hostname)) return nativeFetch(input, init);

    // Report the rejected destination over loopback, then fail closed. This keeps the benchmark
    // evidence useful without attempting the external request.
    await nativeFetch(new URL("/__pr_review_network_reject", fixture), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ url: original.href }),
    });
    throw new Error(`PR review fixture rejected non-loopback fetch to ${original.origin}`);
  },
  {
    preconnect: (input: string | URL, ...args: unknown[]) => {
      const original = new URL(input);
      if (original.origin === "https://api.github.com" && !original.username && !original.password && !original.hash) {
        return bunFetch.preconnect(localUrl(original.pathname, original.search), ...args);
      }
      if (!Object.hasOwn(localHosts, original.hostname)) {
        throw new Error(`PR review fixture rejected non-loopback preconnect to ${original.origin}`);
      }
      return bunFetch.preconnect(input, ...args);
    },
  },
);

globalThis.fetch = guardedFetch as typeof globalThis.fetch;
