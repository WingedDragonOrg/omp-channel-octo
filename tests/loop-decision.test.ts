import { expect, test } from "bun:test";
import { createLoopJudge } from "../src/loop/decision.ts";
import type { DecisionFetch, EnabledDecisionsConfig } from "../src/references/types.ts";
import type { LoopInput, LoopTask } from "../src/loop/types.ts";

const DECISION_KEY = "loop-fixture-secret-not-for-evidence";
type Protocol = EnabledDecisionsConfig["protocol"];
const PROTOCOLS: readonly Protocol[] = ["typesafe-systemone", "openai-decisions"];

interface CapturedRequest {
  path: string;
  method: string;
  authorization: string | null;
  body: unknown;
}

function object(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("expected a JSON object");
  }
  return value as Record<string, unknown>;
}

function startFixture(respond: (request: CapturedRequest) => Response | Promise<Response>) {
  const requests: CapturedRequest[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(rawRequest) {
      const text = await rawRequest.text();
      let body: unknown;
      try {
        body = JSON.parse(text) as unknown;
      } catch {
        body = text;
      }
      const request = {
        path: new URL(rawRequest.url).pathname,
        method: rawRequest.method,
        authorization: rawRequest.headers.get("authorization"),
        body,
      };
      requests.push(request);
      return await respond(request);
    },
  });
  return { server, requests };
}

function config(protocol: Protocol, baseUrl: string): EnabledDecisionsConfig {
  return {
    enabled: true,
    protocol,
    baseUrl,
    model: "loop-fixture-model",
    apiKeyEnv: "OMP_CHANNEL_OCTO_LOOP_DECISION_KEY",
    apiKey: DECISION_KEY,
  };
}

function endpoint(protocol: Protocol): string {
  return protocol === "typesafe-systemone" ? "/v1/systemone" : "/v1/decisions";
}

function answer(protocol: Protocol, choice: "wake" | "skip", probability: number): unknown {
  return protocol === "typesafe-systemone"
    ? {
      answers: {
        loop_task_attention: {
          type: "choice",
          choice,
          probabilities: { [choice]: probability },
        },
      },
    }
    : {
      answers: [{
        name: "loop_task_attention",
        type: "choice",
        choice,
        probabilities: [{ value: choice, probability }],
      }],
    };
}

function refusal(protocol: Protocol): unknown {
  return protocol === "typesafe-systemone"
    ? { answers: { loop_task_attention: { type: "refusal", refusal: "private refusal" } } }
    : { answers: [{ name: "loop_task_attention", type: "refusal", refusal: "private refusal" }] };
}

function wireEvidence(request: CapturedRequest, protocol: Protocol): Record<string, unknown> {
  const body = object(request.body);
  if (protocol === "typesafe-systemone") return object(object(body.state).evidence);
  if (typeof body.input !== "string") throw new Error("native protocol input was not JSON text");
  return object(object(JSON.parse(body.input) as unknown).evidence);
}

function task(overrides: Partial<LoopTask> = {}): LoopTask {
  return {
    taskId: "private-task-id",
    title: "Prepare deployment",
    description: "Review the release plan",
    status: "in_progress",
    priority: "priority-current",
    assigneeType: "member",
    assigneeId: "assignee-current",
    assigneeOctoUid: "owner-current",
    projectId: "project-current",
    parentTaskId: "parent-current",
    startDate: "2026-12-01",
    dueDate: "2026-12-10",
    createdAt: "2026-11-20T12:00:00.000Z",
    updatedAt: "2026-12-01T12:00:00.000Z",
    ...overrides,
  };
}

function input(kind: LoopInput["kind"]): LoopInput {
  const current = task();
  return {
    id: "private-input-id",
    botUid: "private-bot-id",
    groupId: "private-group-id",
    workspaceId: "private-workspace-id",
    bindingVersion: 7,
    kind,
    taskId: current.taskId,
    tasks: [current],
    previous: kind === "updated"
      ? task({
        title: "Plan deployment",
        description: "Initial release plan",
        status: "todo",
        priority: "priority-previous",
        assigneeType: "team",
        assigneeId: "assignee-previous",
        assigneeOctoUid: "owner-previous",
        projectId: "project-previous",
        parentTaskId: "parent-previous",
        startDate: "2026-11-30",
        dueDate: "2026-12-09",
      })
      : null,
    state: "pending",
    target: { channelType: 2, channelId: "private-chat-id" },
    faultNotified: false,
  };
}

const CURRENT_EVIDENCE = {
  title: "Prepare deployment",
  description: "Review the release plan",
  status: "in_progress",
  assigneeType: "member",
  startDate: "2026-12-01",
  dueDate: "2026-12-10",
};
const UPDATED_CHANGES = {
  title: { before: "Plan deployment", after: "Prepare deployment" },
  description: { before: "Initial release plan", after: "Review the release plan" },
  status: { before: "todo", after: "in_progress" },
  priority: { before: "priority-previous", after: "priority-current" },
  assigneeType: { before: "team", after: "member" },
  assigneeId: { before: "assignee-previous", after: "assignee-current" },
  assigneeOctoUid: { before: "owner-previous", after: "owner-current" },
  projectId: { before: "project-previous", after: "project-current" },
  parentTaskId: { before: "parent-previous", after: "parent-current" },
  startDate: { before: "2026-11-30", after: "2026-12-01" },
  dueDate: { before: "2026-12-09", after: "2026-12-10" },
};

function taskEvidence(request: CapturedRequest, protocol: Protocol): Record<string, unknown> {
  const evidence = wireEvidence(request, protocol);
  const tasks = evidence.tasks;
  if (!Array.isArray(tasks) || tasks.length !== 1) throw new Error("expected one task evidence entry");
  return object(tasks[0]);
}

test("both protocols send only allowlisted before/after evidence for baseline, created, and updated inputs", async () => {
  for (const protocol of PROTOCOLS) {
    for (const kind of ["baseline", "created", "updated"] as const) {
      const fixture = startFixture(() => Response.json(answer(protocol, "wake", 0.97)));
      try {
        const result = await createLoopJudge(config(protocol, fixture.server.url.origin))(
          input(kind),
          new AbortController().signal,
        );
        const request = fixture.requests[0];
        expect(result).toBe("wake");
        if (request === undefined) throw new Error("decision request did not reach localhost fixture");
        expect(request.method).toBe("POST");
        expect(request.path).toBe(endpoint(protocol));
        expect(request.authorization).toBe(`Bearer ${DECISION_KEY}`);
        expect(taskEvidence(request, protocol)).toEqual({
          current: CURRENT_EVIDENCE,
          changes: kind === "updated" ? UPDATED_CHANGES : {},
        });
        expect(Object.keys(wireEvidence(request, protocol))).toEqual(["kind", "tasks"]);
        const bodyText = JSON.stringify(request.body);
        for (const privateValue of [
          DECISION_KEY,
          "private-input-id",
          "private-bot-id",
          "private-group-id",
          "private-workspace-id",
          "private-task-id",
          "private-chat-id",
          "2026-11-20T12:00:00.000Z",
          "2026-12-01T12:00:00.000Z",
        ]) {
          expect(bodyText).not.toContain(privateValue);
        }
        if (kind !== "updated") {
          for (const unchangedValue of [
            "priority-current",
            "assignee-current",
            "owner-current",
            "project-current",
            "parent-current",
          ]) {
            expect(bodyText).not.toContain(unchangedValue);
          }
        }
      } finally {
        fixture.server.stop(true);
      }
    }
  }
});
test("a baseline batch is judged with every task's evidence", async () => {
  for (const protocol of PROTOCOLS) {
    const batch = input("baseline");
    batch.tasks = [
      task({ title: "First task" }),
      task({ taskId: "private-second-task-id", title: "Second task" }),
    ];
    const fixture = startFixture(() => Response.json(answer(protocol, "wake", 0.97)));
    try {
      expect(await createLoopJudge(config(protocol, fixture.server.url.origin))(
        batch, new AbortController().signal,
      )).toBe("wake");
      const request = fixture.requests[0];
      if (request === undefined) throw new Error("decision request did not reach localhost fixture");
      const tasks = wireEvidence(request, protocol).tasks;
      if (!Array.isArray(tasks)) throw new Error("batch evidence was not an array");
      expect(tasks.map((entry) => object(object(entry).current).title)).toEqual(["First task", "Second task"]);
      expect(JSON.stringify(request.body)).not.toContain("private-second-task-id");
    } finally {
      fixture.server.stop(true);
    }
  }
});


test("sensitive text is redacted and title/description are bounded before transmission", async () => {
  const secret = "ghp_loopdecisionsecret";
  const longTitle = `Deploy token=${secret} ${"T".repeat(200)}`;
  const longDescription = "𠀀".repeat(700);
  const event = input("created");
  event.tasks = [task({ title: longTitle, description: longDescription })];
  const fixture = startFixture(() => Response.json(answer("openai-decisions", "wake", 0.99)));
  try {
    await createLoopJudge(config("openai-decisions", fixture.server.url.origin))(
      event,
      new AbortController().signal,
    );
    const request = fixture.requests[0];
    if (request === undefined) throw new Error("decision request did not reach localhost fixture");
    expect(taskEvidence(request, "openai-decisions").current).toEqual({
      title: `${"Deploy token=[redacted] "}${"T".repeat(136)}…`,
      description: `${"𠀀".repeat(600)}…`,
      status: "in_progress",
      assigneeType: "member",
      startDate: "2026-12-01",
      dueDate: "2026-12-10",
    });
    expect(taskEvidence(request, "openai-decisions").changes).toEqual({});
    expect(JSON.stringify(request.body)).not.toContain(secret);
  } finally {
    fixture.server.stop(true);
  }
});

test("high-confidence wake/skip judgments are returned, while low-confidence answers are unknown", async () => {
  for (const protocol of PROTOCOLS) {
    for (const scenario of [
      { choice: "wake" as const, probability: 0.97, expected: "wake" as const },
      { choice: "skip" as const, probability: 0.95, expected: "skip" as const },
      { choice: "skip" as const, probability: 0.89, expected: "unknown" as const },
    ] as const) {
      const fixture = startFixture(() => Response.json(answer(protocol, scenario.choice, scenario.probability)));
      try {
        const result = await createLoopJudge(config(protocol, fixture.server.url.origin))(
          input("updated"),
          new AbortController().signal,
        );
        expect(result).toBe(scenario.expected);
      } finally {
        fixture.server.stop(true);
      }
    }
  }
});

test("provider refusals, HTTP errors, and request errors fail closed to unknown", async () => {
  for (const protocol of PROTOCOLS) {
    const refused = startFixture(() => Response.json(refusal(protocol)));
    try {
      expect(await createLoopJudge(config(protocol, refused.server.url.origin))(
        input("created"), new AbortController().signal,
      )).toBe("unknown");
    } finally {
      refused.server.stop(true);
    }

    const failedHttp = startFixture(() => Response.json({ error: "private provider error" }, { status: 503 }));
    try {
      expect(await createLoopJudge(config(protocol, failedHttp.server.url.origin))(
        input("created"), new AbortController().signal,
      )).toBe("unknown");
    } finally {
      failedHttp.server.stop(true);
    }

    const failedFetch: DecisionFetch = async () => {
      throw new Error(`private fetch failure ${DECISION_KEY}`);
    };
    expect(await createLoopJudge(config(protocol, "https://decisions.invalid"), failedFetch)(
      input("created"), new AbortController().signal,
    )).toBe("unknown");
  }
});

test("oversized provider responses fail closed", async () => {
  const fixture = startFixture(() => Response.json({
    answers: [{
      name: "loop_task_attention",
      type: "choice",
      choice: "skip",
      probabilities: [{ value: "skip", probability: 1 }],
    }],
    unused: "x".repeat(70 * 1024),
  }));
  try {
    expect(await createLoopJudge(config("openai-decisions", fixture.server.url.origin))(
      input("baseline"), new AbortController().signal,
    )).toBe("unknown");
    expect(fixture.requests).toHaveLength(1);
  } finally {
    fixture.server.stop(true);
  }
});

test("deadline cancellation returns unknown for both protocols", async () => {
  for (const protocol of PROTOCOLS) {
    let requestAborted = false;
    const stalledFetch: DecisionFetch = (_request, init) => {
      const signal = init?.signal;
      if (signal === undefined || signal === null) throw new Error("decision fetch omitted its abort signal");
      const pending = Promise.withResolvers<Response>();
      const abort = (): void => {
        requestAborted = true;
        pending.reject(signal.reason);
      };
      if (signal.aborted) abort();
      else signal.addEventListener("abort", abort, { once: true });
      return pending.promise;
    };
    const result = await createLoopJudge(config(protocol, "https://decisions.invalid"), stalledFetch)(
      input("baseline"), new AbortController().signal,
    );
    expect(result).toBe("unknown");
    expect(requestAborted).toBe(true);
  }
}, 15_000);
