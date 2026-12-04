export interface PrReviewComment {
  id: number;
  body: string;
  created_at: string;
  updated_at: string;
  user: { login: string };
}

export interface PrReviewReview {
  id: number;
  body: string;
  submitted_at: string;
  state: string;
  user: { login: string };
}

export interface PrReviewSnapshot {
  state: string;
  title: string;
  merged: boolean;
  headSha: string;
}

export interface PrReviewApiRequest {
  path: string;
  authorization: string | undefined;
  method: string;
  apiVersion: string | undefined;
}

export interface PrReviewDecisionRequest {
  authorization: string | undefined;
  body: Record<string, unknown>;
}

export interface PrReviewApiFixture {
  readonly githubUrl: string;
  readonly decisionsUrl: string;
  readonly githubRequests: PrReviewApiRequest[];
  readonly decisions: PrReviewDecisionRequest[];
  readonly networkRejections: string[];
  readonly error: string | undefined;
  publishComment(comment: PrReviewComment, pullNumber?: number): void;
  publishReview(review: PrReviewReview, pullNumber?: number): void;
  scheduleCommentOnNextPullRead(comment: PrReviewComment, pullNumber?: number): void;
  scheduleReviewOnNextPullRead(review: PrReviewReview, pullNumber?: number): void;
  setPullRequest(number: number, snapshot: PrReviewSnapshot): void;
  setRetryAfterForPull(number: number, seconds: number): void;
  agePublishedObjects(pullNumber?: number): void;
  close(): void;
}

function copyComment(comment: PrReviewComment): PrReviewComment {
  return { ...comment, user: { ...comment.user } };
}

function copyReview(review: PrReviewReview): PrReviewReview {
  return { ...review, user: { ...review.user } };
}

function sorted<T extends { created_at?: string; submitted_at?: string }>(values: T[]): T[] {
  return [...values].sort((left, right) => {
    const leftAt = Date.parse(left.created_at ?? left.submitted_at ?? "");
    const rightAt = Date.parse(right.created_at ?? right.submitted_at ?? "");
    return leftAt - rightAt;
  });
}

export async function createPrReviewApiFixture(options: {
  keyPath: string;
  certificatePath: string;
  decisionKey: string;
  githubToken: string;
}): Promise<PrReviewApiFixture> {
  const repositoryPath = "/repos/pr-review-fixture/isolated-repo";
  const comments = new Map<number, PrReviewComment[]>();
  const reviews = new Map<number, PrReviewReview[]>();
  const pendingComments = new Map<number, PrReviewComment[]>();
  const pendingReviews = new Map<number, PrReviewReview[]>();
  const afterPullRead = new Map<number, Array<() => void>>();
  const snapshots = new Map<number, PrReviewSnapshot>();
  const retryAfterByPull = new Map<number, number>();
  const githubRequests: PrReviewApiRequest[] = [];
  const decisions: PrReviewDecisionRequest[] = [];
  const networkRejections: string[] = [];
  let error: string | undefined;

  const githubServer = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      const url = new URL(request.url);
      try {
        if (url.pathname === "/__pr_review_network_reject" && request.method === "POST") {
          const value = await request.json() as { url?: unknown };
          networkRejections.push(typeof value.url === "string" ? value.url : "invalid rejected URL report");
          return new Response(null, { status: 204 });
        }

        githubRequests.push({
          path: `${url.pathname}${url.search}`,
          authorization: request.headers.get("authorization") ?? undefined,
          method: request.method,
          apiVersion: request.headers.get("x-github-api-version") ?? undefined,
        });
        if (request.headers.get("authorization") !== `Bearer ${options.githubToken}`) {
          throw new Error("GitHub fixture received missing or unexpected credentials");
        }
        if (request.method !== "GET") throw new Error(`GitHub fixture rejected ${request.method}`);

        const pull = new RegExp(`^${repositoryPath}/pulls/(\\d+)$`).exec(url.pathname);
        if (pull?.[1] !== undefined) {
          const number = Number(pull[1]);
          const callbacks = afterPullRead.get(number) ?? [];
          afterPullRead.delete(number);
          for (const callback of callbacks) callback();
          const snapshot = snapshots.get(number) ?? {
            state: "open",
            title: "Isolated PR review fixture",
            merged: false,
            headSha: "fixture-head-sha",
          };
          const headers = new Headers();
          const retryAfterSeconds = retryAfterByPull.get(number);
          if (retryAfterSeconds !== undefined) headers.set("retry-after", String(retryAfterSeconds));
          return Response.json({
            state: snapshot.state,
            title: snapshot.title,
            merged: snapshot.merged,
            head: { sha: snapshot.headSha },
          }, { headers });
        }

        const commentsPath = new RegExp(`^${repositoryPath}/issues/(\\d+)/comments$`).exec(url.pathname);
        if (commentsPath?.[1] !== undefined) {
          const number = Number(commentsPath[1]);
          publishPendingComments(number);
          return page(request, sorted(comments.get(number) ?? []));
        }
        const reviewsPath = new RegExp(`^${repositoryPath}/pulls/(\\d+)/reviews$`).exec(url.pathname);
        if (reviewsPath?.[1] !== undefined) {
          const number = Number(reviewsPath[1]);
          publishPendingReviews(number);
          return page(request, sorted(reviews.get(number) ?? []));
        }
        throw new Error(`Unexpected GitHub fixture path ${url.pathname}`);
      } catch (caught) {
        error = caught instanceof Error ? caught.message : String(caught);
        return Response.json({ error: "isolated GitHub fixture rejected the request" }, { status: 500 });
      }
    },
  });

  const decisionsServer = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    tls: { key: Bun.file(options.keyPath), cert: Bun.file(options.certificatePath) },
    async fetch(request) {
      try {
        const url = new URL(request.url);
        if (url.hostname !== "127.0.0.1") throw new Error("Decisions request escaped loopback");
        if (url.pathname !== "/v1/decisions" || request.method !== "POST") {
          throw new Error(`Unexpected Decisions fixture request ${request.method} ${url.pathname}`);
        }
        const authorization = request.headers.get("authorization") ?? undefined;
        if (authorization !== `Bearer ${options.decisionKey}`) {
          throw new Error("Decisions fixture received missing or unexpected credentials");
        }
        const body = await request.json() as Record<string, unknown>;
        decisions.push({ authorization, body });
        const serialized = JSON.stringify(body);
        if (serialized.includes("PR_REVIEW_DECISION_FAILURE")) {
          return Response.json({ error: "deterministic local Decisions failure" }, { status: 503 });
        }
        const choice = serialized.includes("PR_REVIEW_LOW_CONFIDENCE_NEGATIVE")
          ? "not_satisfied"
          : serialized.includes("PR_REVIEW_UNRELATED")
            ? "not_satisfied"
            : serialized.includes("PR_REVIEW_INSUFFICIENT")
              ? "insufficient_evidence"
              : "satisfied";
        const probability = serialized.includes("PR_REVIEW_LOW_CONFIDENCE") ? 0.4 :
          choice === "insufficient_evidence" ? 0.4 : 0.99;
        return Response.json({ answers: [{
          name: "watch_condition",
          type: "choice",
          choice,
          probabilities: [{ value: choice, probability }],
        }] });
      } catch (caught) {
        error = caught instanceof Error ? caught.message : String(caught);
        return Response.json({ error: "isolated Decisions fixture rejected the request" }, { status: 500 });
      }
    },
  });

  function publishPendingComments(number: number): void {
    const pending = pendingComments.get(number) ?? [];
    pendingComments.delete(number);
    comments.set(number, [...(comments.get(number) ?? []), ...pending.map(copyComment)]);
  }

  function publishPendingReviews(number: number): void {
    const pending = pendingReviews.get(number) ?? [];
    pendingReviews.delete(number);
    reviews.set(number, [...(reviews.get(number) ?? []), ...pending.map(copyReview)]);
  }

  function scheduleAfterPullRead(number: number, callback: () => void): void {
    const callbacks = afterPullRead.get(number) ?? [];
    callbacks.push(callback);
    afterPullRead.set(number, callbacks);
  }

  function page<T extends { created_at?: string; submitted_at?: string }>(request: Request, values: T[]): Response {
    const url = new URL(request.url);
    const pageNumber = Number(url.searchParams.get("page") ?? "1");
    const pageSize = Number(url.searchParams.get("per_page") ?? "100");
    if (!Number.isSafeInteger(pageNumber) || pageNumber < 1 || pageSize !== 100) {
      throw new Error("GitHub fixture received invalid pagination parameters");
    }
    // Repeatable overlapping pages exercise real adapter de-duplication and its stable second scan.
    const start = pageNumber === 1 ? 0 : (pageNumber - 1) * pageSize - 1;
    const result = values.slice(start, start + pageSize);
    const headers = new Headers({ "content-type": "application/json" });
    if (result.length > 0 && start + result.length < values.length) {
      const next = new URL(`${url.pathname}${url.search}`, "https://api.github.com");
      next.searchParams.set("page", String(pageNumber + 1));
      headers.set("link", `<${next.href}>; rel="next"`);
    }
    return new Response(JSON.stringify(result), { headers });
  }

  if (!githubServer.port || !decisionsServer.port) throw new Error("PR review fixture servers did not bind loopback ports");
  return {
    get githubUrl() { return `http://127.0.0.1:${githubServer.port}`; },
    get decisionsUrl() { return `https://127.0.0.1:${decisionsServer.port}`; },
    githubRequests,
    decisions,
    networkRejections,
    get error() { return error; },
    publishComment(comment, pullNumber = 7) {
      comments.set(pullNumber, [...(comments.get(pullNumber) ?? []), copyComment(comment)]);
    },
    publishReview(review, pullNumber = 7) {
      reviews.set(pullNumber, [...(reviews.get(pullNumber) ?? []), copyReview(review)]);
    },
    scheduleCommentOnNextPullRead(comment, pullNumber = 7) {
      scheduleAfterPullRead(pullNumber, () => {
        const pending = pendingComments.get(pullNumber) ?? [];
        const scheduled = copyComment(comment);
        const timestamp = new Date(Date.now() + 5_000).toISOString();
        pending.push({ ...scheduled, created_at: timestamp, updated_at: timestamp });
        pendingComments.set(pullNumber, pending);
      });
    },
    scheduleReviewOnNextPullRead(review, pullNumber = 7) {
      scheduleAfterPullRead(pullNumber, () => {
        const pending = pendingReviews.get(pullNumber) ?? [];
        const scheduled = copyReview(review);
        pending.push({ ...scheduled, submitted_at: new Date(Date.now() + 5_000).toISOString() });
        pendingReviews.set(pullNumber, pending);
      });
    },
    setPullRequest(number, snapshot) { snapshots.set(number, { ...snapshot }); },
    setRetryAfterForPull(number, seconds) { retryAfterByPull.set(number, seconds); },
    agePublishedObjects(pullNumber) {
      const entries = pullNumber === undefined
        ? [...new Set([...comments.keys(), ...reviews.keys()])]
        : [pullNumber];
      for (const number of entries) {
        const base = Date.now() - 60_000;
        comments.set(number, (comments.get(number) ?? []).map((comment, index) => {
          const timestamp = new Date(base + index * 10).toISOString();
          return { ...comment, created_at: timestamp, updated_at: timestamp };
        }));
        reviews.set(number, (reviews.get(number) ?? []).map((review, index) => ({
          ...review,
          submitted_at: new Date(base + index * 10).toISOString(),
        })));
      }
    },
    close() {
      githubServer.stop(true);
      decisionsServer.stop(true);
    },
  };
}
