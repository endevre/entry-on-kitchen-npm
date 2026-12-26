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
