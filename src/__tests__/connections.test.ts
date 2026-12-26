// @vitest-environment node
// Node's own fetch against a local server, to see what happens on the wire.
import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { KitchenClient } from "../client";
import type { ResumableStreamParams, StreamEvent } from "../types";

type Reply = (response: ServerResponse) => void;

const requests: string[] = [];
const times: number[] = [];
let closed: Promise<void>[] = [];
let reply: (path: string) => Reply;
let server: Server;
let client: KitchenClient;

const clientFor = (port: number) =>
  new KitchenClient({
    authorization: { kind: "entry_code", code: "made-up-code" },
    entryPoint: `http://127.0.0.1:${port}`,
  });

beforeAll(async () => {
  server = createServer((request, response) => {
    const path = request.url ?? "";
    requests.push(path);
    times.push(performance.now());
    request.resume();
    closed.push(new Promise((resolve) => response.on("close", () => resolve())));
    reply(path)(response);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  client = clientFor((server.address() as AddressInfo).port);
});

afterAll(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
});

beforeEach(() => {
  requests.length = 0;
  times.length = 0;
  closed = [];
});

afterEach(() => {
  vi.restoreAllMocks();
});

const event = (seq: number, type = "progress", data: unknown = {}) =>
  ({ runId: "run-1", seq, type, time: seq, data, statusCode: 200 }) as StreamEvent;

const frames = (events: unknown[]) =>
  events.map((item) => `data: ${JSON.stringify(item)}\n\n`).join("");

// Sends the events and then leaves the connection open.
const open = (...events: unknown[]): Reply => (response) => {
  response.writeHead(200);
  response.flushHeaders();
  if (events.length) response.write(frames(events));
};
const finish = (...events: unknown[]): Reply => (response) => {
  response.writeHead(200);
  response.end(frames(events));
};
const reset = (...events: unknown[]): Reply => (response) => {
  response.writeHead(200);
  response.write(frames(events), () => setTimeout(() => response.destroy(), 10));
};
const json = (body: unknown): Reply => (response) => {
  response.writeHead(200, { "Content-Type": "application/json" });
  response.end(JSON.stringify(body));
};
const unavailable: Reply = (response) => {
  response.writeHead(503);
  response.end();
};
const drop: Reply = (response) => response.destroy();
const silent: Reply = () => {};

const params = { recipeId: "recipe", entryId: "entry", body: {} };

const streams: Record<string, (signal?: AbortSignal) => AsyncIterable<StreamEvent>> = {
  stream: (signal) => client.stream({ ...params, signal }),
  streamResumable: (signal) => client.streamResumable({ ...params, signal }),
  "streamResumable with a run id": (signal) =>
    client.streamResumable({ ...params, runId: "run-1", signal }),
  resumePipelineRunStream: (signal) => client.resumePipelineRunStream("run-1", { signal }),
};

async function drain(events: AsyncIterable<StreamEvent>, into: StreamEvent[] = []) {
  for await (const item of events) into.push(item);
  return into;
}

describe.each(Object.entries(streams))("%s closes the connection", (_name, start) => {
  it("after break", async () => {
    reply = () => open(event(1), event(2));
    for await (const _ of start()) break;
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it("after break on a later event", async () => {
    reply = () => open({ type: "start", time: 0, data: {} }, event(1));
    for await (const item of start()) {
      if (item.runId) break;
    }
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it("after a throw in the loop", async () => {
    reply = () => open(event(1));
    await expect(
      (async () => {
        for await (const _ of start()) throw new Error("caller gave up");
      })(),
    ).rejects.toThrow("caller gave up");
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it("after return() on the iterator", async () => {
    reply = () => open(event(1));
    const iterator = start()[Symbol.asyncIterator]();
    await iterator.next();
    await iterator.return?.();
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it("after return() while the first event is still on its way", async () => {
    reply = () => (response) => {
      open()(response);
      setTimeout(() => response.write(frames([event(1)])), 30);
    };
    const iterator = start()[Symbol.asyncIterator]();
    const first = iterator.next();
    const left = iterator.return?.();
    await expect(first).resolves.toMatchObject({ value: { seq: 1 } });
    await left;
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it("sends nothing when it is left before it starts", async () => {
    const iterator = start()[Symbol.asyncIterator]();
    await iterator.return?.();
    expect(requests).toEqual([]);
  });

  it.each(["end", "error"])("after the %s event", async (type) => {
    reply = () => open(event(1), event(2, type));
    const events = await drain(start());
    expect(events.map((item) => item.type)).toEqual(["progress", type]);
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it.each([[[]], [[event(1)]]])("on abort, having sent %j", async (sent) => {
    reply = () => open(...sent);
    const controller = new AbortController();
    const consuming = drain(start(controller.signal));
    setTimeout(() => controller.abort(new DOMException("Stopped", "AbortError")), 30);
    await expect(consuming).rejects.toMatchObject({ name: "AbortError", message: "Stopped" });
    await closed[0];
    expect(requests).toHaveLength(1);
  });
});

describe("a body that does not answer the cancel", () => {
  const bodies: Record<string, () => Promise<void>> = {
    "never settles": () => new Promise<void>(() => {}),
    rejects: () => Promise.reject(new Error("cancel failed")),
  };

  describe.each(Object.entries(bodies))("because it %s", (_name, cancel) => {
    it.each(["stream", "resumePipelineRunStream"])("does not hold or fail %s", async (name) => {
      const cancelled = vi.fn(cancel);
      const body = () =>
        new ReadableStream({
          start: (controller) => controller.enqueue(new TextEncoder().encode(frames([event(1)]))),
          cancel: cancelled,
        });
      vi.spyOn(globalThis, "fetch").mockImplementation(async () => new Response(body()));

      for await (const _ of streams[name]()) break;
      expect(cancelled).toHaveBeenCalledTimes(1);

      const controller = new AbortController();
      const iterator = streams[name](controller.signal)[Symbol.asyncIterator]();
      await iterator.next();
      controller.abort(new DOMException("Stopped", "AbortError"));
      await expect(iterator.next()).rejects.toMatchObject({ name: "AbortError" });
      expect(cancelled).toHaveBeenCalledTimes(2);
      // Time for an unhandled rejection to fail the run.
      await new Promise((resolve) => setTimeout(resolve, 10));
    });
  });
});

describe("streamResumable after a stream that stopped early", () => {
  const STREAM = "/recipe/entry/stream";
  const events = (after: number) => `/pipelineruns/run-1/events?after=${after}`;
  const STATUS = "/pipelineruns/run-1";
  const resume = (after: number) => `/resumestream/run-1?after=${after}`;

  const running = json({ pipelineRun: { runId: "run-1", status: "running" } });
  const none = json({ runId: "run-1", events: [] });

  // Each path answers with its replies in turn, and then with the last one again.
  function script(replies: Record<string, Reply[]>) {
    reply = (path) => {
      const queue = replies[path.split("?")[0]];
      return queue.length > 1 ? queue.shift()! : queue[0];
    };
  }

  const run = (options: Partial<ResumableStreamParams> = {}, into: StreamEvent[] = []) =>
    drain(client.streamResumable({ ...params, reconnectDelayMs: 0, ...options }), into);

  const seqs = (items: StreamEvent[]) => items.map((item) => item.seq);

  const PATHS = {
    stream: STREAM,
    events: "/pipelineruns/run-1/events",
    resume: "/resumestream/run-1",
  };

  it.each([
    ["a reset", reset],
    ["a clean close", finish],
  ])("resumes after %s", async (_name, stop) => {
    script({
      [PATHS.stream]: [stop(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [running],
      [PATHS.resume]: [finish(event(2, "end"))],
    });
    const seen: unknown[] = [];
    const items = await run({ onRunId: (id) => seen.push(id), onSeq: (seq) => seen.push(seq) });
    expect(seqs(items)).toEqual([1, 2]);
    expect(seen).toEqual(["run-1", 1, 2]);
    expect(requests).toEqual([STREAM, events(1), STATUS, resume(1)]);
  });

  it.each([
    ["answers 503", unavailable],
    ["is dropped", drop],
  ])("tries again, after the delay, when a look-up %s", async (_name, failure) => {
    script({
      [PATHS.stream]: [reset(event(1))],
      [PATHS.events]: [failure, none],
      [STATUS]: [running],
      [PATHS.resume]: [finish(event(2, "end"))],
    });
    expect(seqs(await run({ reconnectDelayMs: 60 }))).toEqual([1, 2]);
    expect(requests).toEqual([STREAM, events(1), events(1), STATUS, resume(1)]);
    expect(times[2] - times[1]).toBeGreaterThanOrEqual(50);
    expect(times[4] - times[3]).toBeGreaterThanOrEqual(50);
  });

  it.each([0, 1, 3])("stops after %i failing look-ups with the last error", async (maxReconnects) => {
    script({ [PATHS.stream]: [finish(event(1))], [PATHS.events]: [unavailable] });
    await expect(run({ maxReconnects })).rejects.toThrow(
      maxReconnects ? "HTTP error! status: 503" : `after 0 reconnect attempts for run run-1`,
    );
    expect(requests).toEqual([STREAM, ...Array(maxReconnects).fill(events(1))]);
  });

  it.each([0, 1, 3])("resumes at most %i times", async (maxReconnects) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [running],
      [PATHS.resume]: [finish()],
    });
    await expect(run({ maxReconnects })).rejects.toThrow(
      `after ${maxReconnects} reconnect attempts for run run-1`,
    );
    expect(requests).toEqual([
      STREAM,
      ...Array(maxReconnects).fill([events(1), STATUS, resume(1)]).flat(),
    ]);
  });

  it("gives no event twice when the status look-up fails", async () => {
    script({
      [PATHS.stream]: [reset(event(1))],
      [PATHS.events]: [json({ events: [event(2), event(3)] }), none],
      [STATUS]: [unavailable, running],
      [PATHS.resume]: [finish(event(4, "end"))],
    });
    expect(seqs(await run())).toEqual([1, 2, 3, 4]);
    expect(requests).toEqual([STREAM, events(1), STATUS, events(3), STATUS, resume(3)]);
  });

  it("gives no event twice when a look-up fails between its events", async () => {
    const { port } = server.address() as AddressInfo;
    const stored = event(3, "end", { finalPayloadRef: { url: `http://127.0.0.1:${port}/final` } });
    script({
      [PATHS.stream]: [reset(event(1))],
      [PATHS.events]: [json({ events: [event(2), stored] }), json({ events: [stored] })],
      "/final": [unavailable, json({ result: "done" })],
    });
    const items = await run();
    expect(seqs(items)).toEqual([1, 2, 3]);
    expect(items[2].data).toEqual({ result: "done" });
    expect(requests).toEqual([STREAM, events(1), "/final", events(2), "/final"]);
  });

  it("ends a run that finished meanwhile", async () => {
    script({
      [PATHS.stream]: [reset(event(1))],
      [PATHS.events]: [unavailable, none],
      [STATUS]: [json({ pipelineRun: { runId: "run-1", status: "finished" } })],
    });
    const items = await run();
    expect(items.map((item) => item.type)).toEqual(["progress", "end"]);
    expect(requests).toEqual([STREAM, events(1), events(1), STATUS]);
  });

  it("fetches remaining events when the run finishes between the events and status look-ups", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        json({ events: [event(3), event(4), event(5, "end")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items = await run();
    expect(seqs(items)).toEqual([1, 2, 3, 4, 5]);
    expect(items[items.length - 1]?.type).toBe("end");
    expect(requests).toEqual([STREAM, events(1), STATUS, events(2)]);
  });

  it("follows paginated events responses until the terminal event is delivered", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        json({ events: [event(3)] }),
        json({ events: [event(4)] }),
        json({ events: [event(5, "end")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items = await run();
    expect(seqs(items)).toEqual([1, 2, 3, 4, 5]);
    expect(items[items.length - 1]?.type).toBe("end");
    expect(requests).toEqual([STREAM, events(1), STATUS, events(2), events(3), events(4)]);
  });

  it("synthesizes the terminal event after catching up through finalSeq - 1", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        json({ events: [event(3), event(4)] }),
        none,
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items = await run();
    expect(seqs(items)).toEqual([1, 2, 3, 4, 5]);
    expect(items[items.length - 1]?.type).toBe("end");
    expect(requests).toEqual([STREAM, events(1), STATUS, events(2), events(4)]);
  });

  it.each([
    ["returns no more events", none],
    ["repeats already-seen events without advancing", json({ events: [event(2)] })],
  ])("errors instead of skipping events when catch-up %s", async (_name, stalled) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] }), stalled],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(
      "Missing stream events for run run-1: received up to seq 2 before final seq 5",
    );
    expect(seqs(items)).toEqual([1, 2]);
  });

  it("fails immediately without retrying when events are unavailable and a gap remains", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] })],
      [STATUS]: [
        json({
          pipelineRun: {
            runId: "run-1",
            status: "finished",
            stream: { finalSeq: 5, eventsAvailable: false },
          },
        }),
      ],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 3 }, items)).rejects.toThrow(
      "Missing stream events for run run-1: received up to seq 2 before final seq 5",
    );
    expect(seqs(items)).toEqual([1, 2]);
    expect(requests).toEqual([STREAM, events(1), STATUS]);
  });

  it("synthesizes the terminal event when events are unavailable and only the terminal seq remains", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2), event(3), event(4)] })],
      [STATUS]: [
        json({
          pipelineRun: {
            runId: "run-1",
            status: "finished",
            stream: { finalSeq: 5, eventsAvailable: false },
          },
        }),
      ],
    });
    const items = await run();
    expect(seqs(items)).toEqual([1, 2, 3, 4, 5]);
    expect(items[items.length - 1]?.type).toBe("end");
    expect(requests).toEqual([STREAM, events(1), STATUS]);
  });

  it.each([
    ["HTML", "<html><body>proxy error</body></html>", "without a usable JSON answer"],
    ["truncated JSON", '{"events":[', "without a usable JSON answer"],
    ["missing events field", "{}", "without a usable events list"],
    ["non-array events field", '{"events":"none"}', "without a usable events list"],
    ["null", "null", "without a usable events list"],
    ["array", "[]", "without a usable events list"],
    ["malformed event entry", '{"events":[null]}', "malformed event in the events list"],
  ])("errors when the events look-up answers 200 with %s", async (_name, body, expectedError) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [answer(200, body)],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(expectedError);
    expect(seqs(items)).toEqual([1]);
    expect(requests).toEqual([STREAM, events(1)]);
  });

  it("recovers when a transient 200 HTML events look-up succeeds on retry", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        answer(200, "<html><body>temporary</body></html>"),
        json({ events: [event(2), event(3, "end")] }),
      ],
    });
    const items = await run({ maxReconnects: 2 });
    expect(seqs(items)).toEqual([1, 2, 3]);
    expect(requests).toEqual([STREAM, events(1), events(1)]);
  });

  it.each([
    ["HTML", "<html><body>proxy error</body></html>", "without a usable JSON answer"],
    ["missing pipelineRun", "{}", "without a usable pipeline run status"],
    ["non-object pipelineRun", '{"pipelineRun":null}', "without a usable pipeline run status"],
  ])("errors when the status look-up answers 200 with %s", async (_name, body, expectedError) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [answer(200, body)],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(expectedError);
    expect(seqs(items)).toEqual([1]);
    expect(requests).toEqual([STREAM, events(1), STATUS]);
  });

  it("errors when REST replay skips a sequence number before a terminal event", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        json({ events: [event(4), event(5, "end")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(
      "Missing stream events for run run-1: expected seq 3, received seq 4",
    );
    expect(seqs(items)).toEqual([1, 2]);
  });

  it.each([
    ["missing seq", { runId: "run-1", type: "progress", time: 2, data: {}, statusCode: 200 }],
    ["non-integer seq", { runId: "run-1", seq: 2.5, type: "progress", time: 2, data: {}, statusCode: 200 }],
  ])("errors when REST replay returns an event with %s", async (_name, badEvent) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [badEvent] })],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(
      "Malformed stream event for run run-1: expected integer seq after seq 1",
    );
    expect(seqs(items)).toEqual([1]);
  });

  it("errors when resumed SSE skips sequence numbers before a terminal event", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] })],
      [STATUS]: [running],
      [PATHS.resume]: [finish(event(5, "end"))],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(
      "Missing stream events for run run-1: expected seq 3, received seq 5",
    );
    expect(seqs(items)).toEqual([1, 2]);
  });

  it("recovers via REST when resumed SSE skips sequence numbers and retries remain", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        json({ events: [event(3), event(4), event(5, "end")] }),
      ],
      [STATUS]: [running],
      [PATHS.resume]: [finish(event(5, "end"))],
    });
    const items = await run({ maxReconnects: 2 });
    expect(seqs(items)).toEqual([1, 2, 3, 4, 5]);
    expect(items[items.length - 1]?.type).toBe("end");
    expect(requests).toEqual([STREAM, events(1), STATUS, resume(2), events(2)]);
  });

  it.each([
    ["string", "5"],
    ["negative", -1],
    ["float", 1.5],
    ["boolean", true],
  ])("errors when status reports a %s stream.finalSeq", async (_name, badFinalSeq) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [
        json({
          pipelineRun: {
            runId: "run-1",
            status: "finished",
            stream: { finalSeq: badFinalSeq },
          },
        }),
      ],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(
      "The server answered with an invalid stream.finalSeq for run run-1",
    );
    expect(seqs(items)).toEqual([1]);
  });

  it("preserves terminal synthesis when stream.finalSeq is null", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [
        json({
          pipelineRun: {
            runId: "run-1",
            status: "finished",
            stream: { finalSeq: null },
          },
        }),
      ],
    });
    const items = await run();
    expect(seqs(items)).toEqual([1, 2]);
    expect(items[1]?.type).toBe("end");
  });

  it("synthesizes the terminal event when the optional final events look-up fails at finalSeq - 1", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2), event(3), event(4)] }), unavailable],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items = await run({ maxReconnects: 1 });
    expect(seqs(items)).toEqual([1, 2, 3, 4, 5]);
    expect(items[items.length - 1]?.type).toBe("end");
    expect(requests).toEqual([STREAM, events(1), STATUS, events(4)]);
  });

  it("propagates abort during the optional final events look-up at finalSeq - 1", async () => {
    let markOptionalLookupStarted!: () => void;
    const optionalLookupStarted = new Promise<void>((resolve) => {
      markOptionalLookupStarted = resolve;
    });
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2), event(3), event(4)] }),
        (response) => {
          markOptionalLookupStarted();
          silent(response);
        },
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const controller = new AbortController();
    const consuming = run({ signal: controller.signal });
    await optionalLookupStarted;
    controller.abort(new DOMException("Stopped", "AbortError"));
    await expect(consuming).rejects.toMatchObject({ name: "AbortError", message: "Stopped" });
  });

  it.each([
    [
      "missing seq",
      { runId: "run-1", type: "end", time: 3, data: { status: "finished" }, statusCode: 200 },
      "Malformed stream event for run run-1: missing seq after seq 2",
    ],
    [
      "non-numeric seq",
      { runId: "run-1", seq: "3", type: "end", time: 3, data: { status: "finished" }, statusCode: 200 },
      "Malformed stream event for run run-1: invalid seq 3",
    ],
  ])("errors when resumed SSE sends a durable event with %s", async (_name, badEvent, expectedError) => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] })],
      [STATUS]: [running],
      [PATHS.resume]: [finish(badEvent)],
    });
    const items: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items)).rejects.toThrow(expectedError);
    expect(seqs(items)).toEqual([1, 2]);
  });

  it("errors when resuming from afterSeq 0 starts past seq 1 on SSE or REST", async () => {
    script({
      [PATHS.resume]: [finish(event(4), event(5, "end"))],
      [PATHS.events]: [json({ events: [event(4), event(5, "end")] })],
    });
    const items: StreamEvent[] = [];
    await expect(
      run({ runId: "run-1", afterSeq: 0, maxReconnects: 1 }, items),
    ).rejects.toThrow("Missing stream events for run run-1: expected seq 1, received seq 4");
    expect(items).toEqual([]);
  });

  it("errors when status reports stream.finalSeq behind or equal to already-delivered non-terminal seq", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2), event(3)] })],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 2 } } }),
      ],
    });
    await expect(run({ maxReconnects: 1 })).rejects.toThrow(
      "Inconsistent stream.finalSeq for run run-1: final seq 2 is behind received seq 3",
    );

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2), event(3)] })],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 3 } } }),
      ],
    });
    await expect(run({ maxReconnects: 1 })).rejects.toThrow(
      "Inconsistent stream.finalSeq for run run-1: received non-terminal event at final seq 3",
    );
  });

  it("errors when catch-up delivers a non-terminal event at finalSeq or an early terminal event", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2), event(3), event(4)] }),
        json({ events: [event(5, "progress")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items1: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items1)).rejects.toThrow(
      "Inconsistent stream event for run run-1: received non-terminal progress at seq 5 at or beyond final seq 5",
    );
    expect(seqs(items1)).toEqual([1, 2, 3, 4]);

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        json({ events: [event(3, "end")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const items2: StreamEvent[] = [];
    await expect(run({ maxReconnects: 1 }, items2)).rejects.toThrow(
      "Inconsistent terminal event for run run-1: received end at seq 3, expected final seq 5",
    );
    expect(seqs(items2)).toEqual([1, 2]);
  });

  it("errors when status reports an unsafe integer stream.finalSeq", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [
        json({
          pipelineRun: {
            runId: "run-1",
            status: "finished",
            stream: { finalSeq: Number.MAX_SAFE_INTEGER + 1 },
          },
        }),
      ],
    });
    await expect(run({ maxReconnects: 1 })).rejects.toThrow(
      "The server answered with an invalid stream.finalSeq for run run-1",
    );
  });

  it("propagates onSeq and onRunId errors immediately without retrying", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2), event(3), event(4)] }),
        json({ events: [event(5, "end")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    const seen: number[] = [];
    await expect(
      run({
        maxReconnects: 3,
        onSeq: (seq) => {
          seen.push(seq);
          if (seq === 5) throw new Error("onSeq failed");
        },
      }),
    ).rejects.toThrow("onSeq failed");
    expect(seen).toEqual([1, 2, 3, 4, 5]);
    expect(requests).toEqual([STREAM, events(1), STATUS, events(4)]);

    requests.length = 0;
    script({
      [PATHS.stream]: [finish(event(1))],
    });
    await expect(
      run({
        maxReconnects: 3,
        onRunId: () => {
          throw new Error("onRunId failed");
        },
      }),
    ).rejects.toThrow("onRunId failed");
    expect(requests).toEqual([STREAM]);
  });

  it("aborts immediately when bearer token acquisition hangs during recovery GET look-ups", async () => {
    let markTokenRequested!: () => void;
    const tokenRequested = new Promise<void>((resolve) => {
      markTokenRequested = resolve;
    });
    const authClient = bearer(() => {
      markTokenRequested();
      return new Promise<string>(() => {});
    });
    const controller = new AbortController();
    const pending = authClient.getPipelineRunEvents("run-1", { signal: controller.signal });
    await tokenRequested;
    controller.abort(reason);
    await expect(pending).rejects.toBe(reason);
    expect(requests).toEqual([]);
  });

  it("preserves this binding for method-style bearer providers", async () => {
    class TokenProvider {
      readonly kind = "bearer" as const;
      private readonly prefix = "Bearer ";
      private readonly secret = "bound-token";
      async getToken() {
        return `${this.prefix}${this.secret}`;
      }
    }
    const authClient = new KitchenClient({
      authorization: new TokenProvider(),
      entryPoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    });
    reply = () => running;
    await expect(authClient.getPipelineRun("run-1")).resolves.toEqual({
      runId: "run-1",
      status: "running",
    });
  });

  it("persists known finalSeq across retries and rejects conflicting or disappearing finalSeq", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] }), none, none],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 3 } } }),
      ],
    });
    await expect(run({ maxReconnects: 2 })).rejects.toThrow(
      "Inconsistent stream.finalSeq for run run-1: expected final seq 5, received 3",
    );

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] }), none, none],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
        json({ pipelineRun: { runId: "run-1", status: "finished" } }),
      ],
    });
    await expect(run({ maxReconnects: 2 })).rejects.toThrow(
      "Inconsistent stream.finalSeq for run run-1: final seq 5 disappeared on retry",
    );

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [
        json({ events: [event(2)] }),
        none,
        json({ events: [event(3, "end")] }),
      ],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
      ],
    });
    await expect(run({ maxReconnects: 2 })).rejects.toThrow(
      "Inconsistent terminal event for run run-1: received end at seq 3, expected final seq 5",
    );
  });

  it("rejects invalid afterSeq, sequence overflow, and zero finalSeq", async () => {
    await expect(run({ runId: "run-1", afterSeq: -1 })).rejects.toThrow(
      "Invalid afterSeq: expected a non-negative safe integer",
    );
    await expect(run({ runId: "run-1", afterSeq: Number.MAX_SAFE_INTEGER + 1 })).rejects.toThrow(
      "Invalid afterSeq: expected a non-negative safe integer",
    );

    script({
      [PATHS.resume]: [finish()],
      [PATHS.events]: [none],
      [STATUS]: [json({ pipelineRun: { runId: "run-1", status: "finished" } })],
    });
    await expect(
      run({ runId: "run-1", afterSeq: Number.MAX_SAFE_INTEGER, maxReconnects: 1 }),
    ).rejects.toThrow("Stream sequence overflow for run run-1");

    script({
      [PATHS.resume]: [finish()],
      [PATHS.events]: [none],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 0 } } }),
      ],
    });
    await expect(run({ runId: "run-1", afterSeq: 0, maxReconnects: 1 })).rejects.toThrow(
      "The server answered with an invalid stream.finalSeq for run run-1",
    );
  });

  it("stops immediately when aborted inside onSeq and does not retry AbortError in reconnect loop", async () => {
    script({
      [PATHS.stream]: [finish(event(1), event(2, "end"))],
    });
    const controller = new AbortController();
    const items: StreamEvent[] = [];
    await expect(
      run(
        {
          signal: controller.signal,
          onSeq: (seq) => {
            if (seq === 2) controller.abort(new DOMException("Aborted in onSeq", "AbortError"));
          },
        },
        items,
      ),
    ).rejects.toMatchObject({ name: "AbortError", message: "Aborted in onSeq" });
    expect(seqs(items)).toEqual([1]);

    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockRejectedValueOnce(new DOMException("Aborted request", "AbortError"));
    await expect(run({ runId: "run-1", maxReconnects: 3 })).rejects.toMatchObject({
      name: "AbortError",
      message: "Aborted request",
    });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  it("preserves sanitized AbortError from bearer token provider without retrying", async () => {
    let calls = 0;
    const authClient = bearer(() => {
      calls += 1;
      return Promise.reject(new DOMException("secret-token should not leak", "AbortError"));
    });
    await expect(
      drain(authClient.streamResumable({ ...params, runId: "run-1", maxReconnects: 3, reconnectDelayMs: 0 })),
    ).rejects.toMatchObject({
      name: "AbortError",
      message: expect.not.stringContaining("secret-token"),
    });
    expect(calls).toBe(1);
    expect(requests).toEqual([]);
  });

  it("validates and persists stream.finalSeq even when status is still running", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] })],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "running", stream: { finalSeq: 5 } } }),
      ],
      [PATHS.resume]: [finish(event(3, "end"))],
    });
    await expect(run({ maxReconnects: 1 })).rejects.toThrow(
      "Inconsistent terminal event for run run-1: received end at seq 3, expected final seq 5",
    );

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] }), none, none],
      [STATUS]: [
        json({ pipelineRun: { runId: "run-1", status: "finished", stream: { finalSeq: 5 } } }),
        running,
      ],
    });
    await expect(run({ maxReconnects: 2 })).rejects.toThrow(
      "Inconsistent stream.finalSeq for run run-1: final seq 5 disappeared on retry",
    );
  });

  it("rejects REST replay and resumed SSE events attributed to a different runId", async () => {
    const foreign = (seq: number, type = "progress") =>
      ({ runId: "other-run", seq, type, time: seq, data: {}, statusCode: 200 }) as StreamEvent;

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [foreign(2, "end")] })],
    });
    const seenRest: number[] = [];
    const itemsRest: StreamEvent[] = [];
    await expect(
      run({ maxReconnects: 1, onSeq: (seq) => seenRest.push(seq) }, itemsRest),
    ).rejects.toThrow("Mismatched stream event runId for run run-1: received event for run other-run");
    expect(seenRest).toEqual([1]);
    expect(seqs(itemsRest)).toEqual([1]);

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2)] })],
      [STATUS]: [running],
      [PATHS.resume]: [finish(foreign(3, "end"))],
    });
    const seenSse: number[] = [];
    const itemsSse: StreamEvent[] = [];
    await expect(
      run({ maxReconnects: 1, onSeq: (seq) => seenSse.push(seq) }, itemsSse),
    ).rejects.toThrow("Mismatched stream event runId for run run-1: received event for run other-run");
    expect(seenSse).toEqual([1, 2]);
    expect(seqs(itemsSse)).toEqual([1, 2]);
  });

  it("snapshots seq and runId before invoking onSeq so callback mutations cannot corrupt cursor", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ events: [event(2), event(3, "end")] })],
    });
    const items = await run({
      onSeq: (_seq, item) => {
        item.seq = 999;
        item.runId = "mutated-run";
      },
    });
    expect(items).toHaveLength(3);
    expect(requests).toEqual([STREAM, events(1)]);
  });

  it("ignores afterSeq on a fresh run without runId so initial events are not dropped", async () => {
    script({
      [PATHS.stream]: [finish(event(1), event(2), event(3, "end"))],
    });
    const items = await run({ afterSeq: 3 });
    expect(seqs(items)).toEqual([1, 2, 3]);
    expect(requests).toEqual([STREAM]);
  });

  it("rejects REST status and events envelopes carrying a mismatched runId", async () => {
    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [json({ runId: "other-run", events: [] })],
    });
    await expect(run({ maxReconnects: 1 })).rejects.toThrow(
      "Mismatched pipeline run events for run run-1: received events for run other-run",
    );

    script({
      [PATHS.stream]: [finish(event(1))],
      [PATHS.events]: [none],
      [STATUS]: [json({ pipelineRun: { runId: "other-run", status: "finished" } })],
    });
    await expect(run({ maxReconnects: 1 })).rejects.toThrow(
      "Mismatched pipeline run status for run run-1: received status for run other-run",
    );
  });

  it("gives up at once without a run id", async () => {
    script({ [PATHS.stream]: [finish({ type: "start", time: 0, data: {} })] });
    await expect(run()).rejects.toThrow("before a runId was emitted");
    expect(requests).toEqual([STREAM]);
  });

  it("counts refused connections", async () => {
    const other = createServer();
    await new Promise<void>((resolve) => other.listen(0, "127.0.0.1", resolve));
    const { port } = other.address() as AddressInfo;
    await new Promise((resolve) => other.close(resolve));
    const fetchSpy = vi.spyOn(globalThis, "fetch");

    const refused = clientFor(port).streamResumable({
      ...params,
      runId: "run-1",
      reconnectDelayMs: 0,
    });

    await expect(drain(refused)).rejects.toThrow();
    // One stream and three look-ups.
    expect(fetchSpy).toHaveBeenCalledTimes(4);
  });

  it("reports an abort, not the error that came with it", async () => {
    const controller = new AbortController();
    vi.spyOn(globalThis, "fetch").mockImplementation(async () => {
      controller.abort(new DOMException("Stopped", "AbortError"));
      throw new TypeError("fetch failed");
    });
    await expect(
      run({ runId: "run-1", maxReconnects: 0, signal: controller.signal }),
    ).rejects.toMatchObject({ name: "AbortError", message: "Stopped" });
  });

  it.each([
    ["a look-up", silent, 1],
    ["the wait", none, 10_000],
    ["the wait after a failed look-up", unavailable, 10_000],
  ])("ends at once on abort during %s", async (_name, lookUp, reconnectDelayMs) => {
    script({ [PATHS.stream]: [finish(event(1))], [PATHS.events]: [lookUp], [STATUS]: [running] });
    const controller = new AbortController();
    const consuming = run({ reconnectDelayMs, signal: controller.signal });
    setTimeout(() => controller.abort(new DOMException("Stopped", "AbortError")), 50);
    await expect(consuming).rejects.toMatchObject({ name: "AbortError", message: "Stopped" });
    expect(requests.filter((path) => path === events(1))).toHaveLength(1);
    expect(requests).not.toContain(resume(1));
  });
});

// Sends the status and the body as they are, whatever they hold.
const answer = (status: number, body: string): Reply => (response) => {
  response.writeHead(status);
  response.end(body);
};

const bearer = (getToken: (options: { signal?: AbortSignal }) => string | Promise<string>) =>
  new KitchenClient({
    authorization: { kind: "bearer", getToken },
    entryPoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
  });

const reason = new Error("gave up");

describe("sync with a signal", () => {
  const sync = (signal: AbortSignal) => client.sync({ ...params, signal });

  it("sends nothing when the signal is already aborted", async () => {
    await expect(sync(AbortSignal.abort(reason))).rejects.toBe(reason);
    expect(requests).toEqual([]);
  });

  it.each([
    ["before the answer", () => silent],
    ["during the body", () => open()],
  ])("ends on an abort %s and closes the connection", async (_name, behaviour) => {
    reply = behaviour;
    const controller = new AbortController();
    const result = sync(controller.signal);
    setTimeout(() => controller.abort(reason), 30);
    await expect(result).rejects.toBe(reason);
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it.each([
    ["never", () => new Promise<string>(() => {})],
    ["too late", () => new Promise<string>((resolve) => setTimeout(resolve, 60, "made-up-token"))],
  ])("ends on an abort while the token provider answers %s", async (_name, token) => {
    let given: AbortSignal | undefined;
    const controller = new AbortController();
    const result = bearer(({ signal }) => {
      given = signal;
      return token();
    }).sync({ ...params, signal: controller.signal });
    setTimeout(() => controller.abort(reason), 30);
    await expect(result).rejects.toBe(reason);
    expect(given).toBe(controller.signal);
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(requests).toEqual([]);
  });

  it("is not changed by an abort after the answer", async () => {
    reply = () => json({ status: "finished" });
    const controller = new AbortController();
    const result = await sync(controller.signal);
    controller.abort(reason);
    expect(result).toEqual({ status: "finished" });
  });
});

describe("sync and an answer it cannot use", () => {
  const unusable = (status: number) => ({
    status: "error",
    error: `The server answered with status ${status} but without a usable JSON answer`,
    _statusCode: status,
  });

  describe.each([200, 401, 403, 500, 504])("with status %i", (status) => {
    it.each(["<html>504</html>", "", "nope", '{"status":'])("that holds %j", async (body) => {
      reply = () => answer(status, body);
      await expect(client.sync(params)).resolves.toEqual(unusable(status));
    });
  });

  it.each(['"nope"', "[1,2]", "7", "null"])("that is the JSON %s", async (body) => {
    reply = () => answer(504, body);
    await expect(client.sync(params)).resolves.toEqual(unusable(504));
    reply = () => answer(200, body);
    await expect(client.sync(params)).resolves.toEqual(JSON.parse(body));
  });

  it.each([
    [401, "no"],
    [403, "Authorization expired or invalid\n"],
  ])("still retries a login refused with status %i in plain text", async (status, body) => {
    const answers = [answer(status, body), json({ status: "finished" })];
    reply = () => answers.shift()!;
    const refreshes: unknown[] = [];
    const retrying = bearer((options) => {
      refreshes.push(options);
      return "made-up-token";
    });
    await expect(retrying.sync(params)).resolves.toEqual({ status: "finished" });
    expect(refreshes).toEqual([{ forceRefresh: false }, { forceRefresh: true }]);
  });
});

describe("runWithTools with a signal", () => {
  const toolRequest = json({
    status: "requires_tool_outputs",
    tool_calls: [
      { id: "1", name: "first", arguments: {} },
      { id: "2", name: "first", arguments: {} },
    ],
    continuation: {},
  });

  let controller: AbortController;
  const onToolCall = vi.fn();
  const onToolResult = vi.fn();
  const run = (handler: () => unknown, callbacks = {}) =>
    client.runWithTools({
      ...params,
      tools: [],
      handlers: { first: handler },
      onToolCall,
      onToolResult,
      signal: controller.signal,
      ...callbacks,
    });

  beforeEach(() => {
    controller = new AbortController();
    onToolCall.mockReset();
    onToolResult.mockReset();
    reply = () => toolRequest;
  });

  const abortNow = () => {
    controller.abort(reason);
  };

  it.each([
    ["returns", () => abortNow()],
    [
      "throws",
      () => {
        abortNow();
        throw new Error("handler failed");
      },
    ],
    [
      "rejects",
      async () => {
        abortNow();
        throw new Error("handler failed");
      },
    ],
  ])("ends on an abort in a handler that %s", async (_name, behaviour) => {
    const handler = vi.fn(behaviour);
    await expect(run(handler)).rejects.toBe(reason);
    // Time for an unhandled rejection to fail the run.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(handler).toHaveBeenCalledTimes(1);
    expect(onToolCall).toHaveBeenCalledTimes(1);
    expect(onToolResult).not.toHaveBeenCalled();
    expect(requests).toHaveLength(1);
  });

  it("does not wait for a running handler, whose later failure is ignored", async () => {
    let settled = false;
    const result = run(() => {
      setTimeout(abortNow, 10);
      return new Promise((_, reject) =>
        setTimeout(() => {
          settled = true;
          reject(new Error("too late"));
        }, 40),
      );
    });
    await expect(result).rejects.toBe(reason);
    expect(settled).toBe(false);
    // Time for an unhandled rejection to fail the run.
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(onToolResult).not.toHaveBeenCalled();
  });

  it("does not report the iteration limit for an abort in the last handler", async () => {
    const quiet = { maxToolIterations: 2, onToolCall: undefined, onToolResult: undefined };
    let calls = 0;
    // The second of two tools, in the only round that runs them.
    const last = () => {
      if (++calls === 2) abortNow();
    };
    await expect(run(last, quiet)).rejects.toBe(reason);
    expect(requests).toHaveLength(1);
  });

  it.each([
    ["returns", () => abortNow()],
    [
      "does not return",
      () => {
        setTimeout(abortNow, 10);
        return new Promise<void>(() => {});
      },
    ],
  ])("starts no handler after an abort in onToolCall, which %s", async (_name, behaviour) => {
    const handler = vi.fn();
    await expect(run(handler, { onToolCall: behaviour })).rejects.toBe(reason);
    expect(handler).not.toHaveBeenCalled();
    expect(onToolResult).not.toHaveBeenCalled();
  });

  it.each([
    ["returns", () => abortNow()],
    [
      "does not return",
      () => {
        setTimeout(abortNow, 10);
        return new Promise<void>(() => {});
      },
    ],
  ])("goes no further after an abort in onToolResult, which %s", async (_name, behaviour) => {
    const handler = vi.fn();
    await expect(run(handler, { onToolResult: behaviour })).rejects.toBe(reason);
    expect(handler).toHaveBeenCalledTimes(1);
    expect(onToolCall).toHaveBeenCalledTimes(1);
    expect(requests).toHaveLength(1);
  });

  it("ends on an abort during the second request", async () => {
    const answers = [toolRequest, silent];
    reply = () => answers.shift()!;
    const result = run(() => "done");
    setTimeout(abortNow, 50);
    await expect(result).rejects.toBe(reason);
    await closed[1];
    expect(requests).toHaveLength(2);
  });
});

describe("a redirect", () => {
  const calls: Record<string, () => Promise<unknown>> = {
    sync: () => client.sync(params),
    runWithTools: () => client.runWithTools({ ...params, tools: [], handlers: {} }),
    stream: () => drain(client.stream(params)),
    streamResumable: () => drain(client.streamResumable(params)),
    resumePipelineRunStream: () => drain(client.resumePipelineRunStream("run-1")),
    getPipelineRun: () => client.getPipelineRun("run-1"),
    getPipelineRunEvents: () => client.getPipelineRunEvents("run-1"),
  };

  const refused = (status?: number) =>
    `The server answered with a redirect${status ? ` (status ${status})` : ""}, ` +
    "which is not followed because the request carries credentials";

  const thrownBy = (call: Promise<unknown>) =>
    call.then(() => undefined, (thrown: Error) => thrown);

  describe.each([300, 301, 302, 303, 304, 307, 308])("with status %i", (status) => {
    it.each(Object.keys(calls))("is not followed by %s", async (name) => {
      reply = (path) => (response) => {
        if (path === "/elsewhere") return json({ status: "finished" })(response);
        response.writeHead(status, { Location: "/elsewhere" });
        response.end();
      };
      const error = await thrownBy(calls[name]());
      expect(error?.message).toBe(refused(status));
      expect(requests).toHaveLength(1);
    });
  });

  it.each(Object.keys(calls))("closes the connection of %s, whose body never ends", async (name) => {
    reply = () => (response) => {
      response.writeHead(307, { Location: "/elsewhere" });
      const timer = setInterval(() => response.write("x".repeat(65536)), 5);
      response.on("close", () => clearInterval(timer));
    };
    // Held on to, so that garbage collection cannot close the connection for us.
    const held: Response[] = [];
    const send = globalThis.fetch;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (...args) => {
      held.push(await send(...args));
      return held[held.length - 1];
    });
    await expect(calls[name]()).rejects.toThrow(refused(307));
    await closed[0];
    expect(requests).toHaveLength(1);
  });

  it("is not taken for an expired authorization", async () => {
    reply = () => answer(307, JSON.stringify({ error: "Authorization expired or invalid" }));
    const getToken = vi.fn(() => "made-up-token");
    await expect(bearer(getToken).sync(params)).rejects.toThrow(refused(307));
    expect(getToken).toHaveBeenCalledTimes(1);
    expect(requests).toHaveLength(1);
  });

  it.each([
    ["is done", () => Promise.resolve()],
    ["fails", () => Promise.reject(new Error("cancel failed"))],
    ["never ends", () => new Promise<void>(() => {})],
  ])("that a browser hides gives the error when the cancel %s", async (_name, behaviour) => {
    const cancel = vi.fn(behaviour);
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      { type: "opaqueredirect", status: 0, ok: false, body: { cancel } } as unknown as Response,
    );
    for (const call of Object.values(calls)) {
      expect((await thrownBy(call()))?.message).toBe(refused());
    }
    expect(cancel).toHaveBeenCalledTimes(Object.keys(calls).length);
  });
});

describe.each(Object.entries(streams))("%s at a cancel event", (_name, start) => {
  it("ends there", async () => {
    reply = () => finish(event(1, "cancel"), event(2));
    const got = await drain(start());
    expect(got.map((item) => item.type)).toEqual(["cancel"]);
    expect(requests).toHaveLength(1);
  });
});
