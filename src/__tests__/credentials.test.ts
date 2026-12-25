// @vitest-environment node
// Node's own fetch against a local server, so that real header rules apply.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { inspect } from "node:util";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { KitchenAuthorizationError, KitchenClient } from "../client";
import type { KitchenAuthorization } from "../types";

// Made-up values. Neither half may show up anywhere in an error.
const HEAD = "zq9x";
const TAIL = "w7kp";
const BAD_VALUES = [
  `${HEAD}\n${TAIL}`,
  `${HEAD}\r${TAIL}`,
  `${HEAD}\r\n${TAIL}`,
  `${HEAD}\0${TAIL}`,
  `${HEAD}\x01${TAIL}`,
  `${HEAD}\x7f${TAIL}`,
  `${HEAD}${TAIL}\x0b\n`,
  `\x0c${HEAD}${TAIL}`,
  `${HEAD}\u0100${TAIL}`,
  `${HEAD}${TAIL}\u{1f511}`,
];

const received: Array<string | undefined> = [];
let status = 200;
let server: Server;
let entryPoint: string;

beforeAll(async () => {
  server = createServer((request, response) => {
    const { authorization } = request.headers;
    received.push(authorization ?? (request.headers["x-entry-auth-code"] as string));
    request.resume();
    response.writeHead(status, { "Content-Type": "application/json" });
    response.end(JSON.stringify({ type: "end", data: { result: "ok" } }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  entryPoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
});

beforeEach(() => {
  received.length = 0;
  status = 200;
});

async function drain(events: AsyncIterable<unknown>): Promise<void> {
  for await (const _ of events) {
    // Only the request matters here.
  }
}

const params = { recipeId: "recipe", entryId: "entry", body: {} };

const calls: Record<string, (client: KitchenClient) => Promise<unknown>> = {
  sync: (client) => client.sync(params),
  runWithTools: (client) => client.runWithTools({ ...params, tools: [], handlers: {} }),
  stream: (client) => drain(client.stream(params)),
  streamResumable: (client) => drain(client.streamResumable(params)),
  resumedStream: (client) => drain(client.streamResumable({ ...params, runId: "run-1" })),
  getPipelineRun: (client) => client.getPipelineRun("run-1"),
  getPipelineRunEvents: (client) => client.getPipelineRunEvents("run-1"),
};

const kinds: Array<[string, (value: string) => KitchenAuthorization]> = [
  ["entry code", (code) => ({ kind: "entry_code", code })],
  ["authorization token", (token) => ({ kind: "bearer", getToken: () => token })],
  ["authorization token", (token) => ({ kind: "bearer", getToken: async () => token })],
];

function expectSafe(error: unknown, label: string): void {
  expect(error).toBeInstanceOf(KitchenAuthorizationError);
  const caught = error as KitchenAuthorizationError;
  expect(caught.name).toBe("KitchenAuthorizationError");
  expect(caught.code).toBe("KITCHEN_AUTHORIZATION_ERROR");
  expect(caught.message).toBe(
    `Malformed ${label}: it contains a line break or another character that a header cannot carry`,
  );
  expect("cause" in caught).toBe(false);
  const printed = [
    String(caught),
    caught.stack,
    JSON.stringify(caught),
    inspect(caught, { showHidden: true, depth: Infinity }),
  ].join("\n");
  expect(printed).not.toContain(HEAD);
  expect(printed).not.toContain(TAIL);
}

describe("malformed credentials", () => {
  it.each(Object.keys(calls))("are refused before %s sends anything", async (name) => {
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    for (const [label, make] of kinds) {
      for (const value of BAD_VALUES) {
        const client = new KitchenClient({ authorization: make(value), entryPoint });
        const error = await calls[name](client).then(() => undefined, (reason) => reason);
        expectSafe(error, label);
      }
    }
    expect(fetchSpy).not.toHaveBeenCalled();
    expect(received).toEqual([]);
    fetchSpy.mockRestore();
  });

  it.each(Object.keys(calls))("in a refreshed token end %s at once", async (name) => {
    status = 401;
    const getToken = vi.fn(({ forceRefresh }: { forceRefresh: boolean }) =>
      forceRefresh ? `${HEAD}\n${TAIL}` : "made-up-token");
    const client = new KitchenClient({ authorization: { kind: "bearer", getToken }, entryPoint });

    const error = await calls[name](client).then(() => undefined, (reason) => reason);

    expectSafe(error, "authorization token");
    expect(received).toEqual(["made-up-token"]);
    expect(getToken.mock.calls.map(([options]) => options.forceRefresh)).toEqual([false, true]);
  });

  it("do not make a resumed stream reconnect", async () => {
    const getToken = vi.fn(() => `${HEAD}\n${TAIL}`);
    const client = new KitchenClient({ authorization: { kind: "bearer", getToken }, entryPoint });

    await expect(calls.resumedStream(client)).rejects.toThrow("Malformed authorization token");
    expect(getToken).toHaveBeenCalledTimes(1);
  });
});

describe("good credentials", () => {
  const good = "Bearer a b\tc\x80\x85\xa0\xff";

  it.each([good, `${good}\n`, `\r\n${good}`, ` \t${good} \t\r\n`])(
    "reach the server without surrounding whitespace (%j)",
    async (value) => {
      for (const [, make] of kinds) {
        const client = new KitchenClient({ authorization: make(value), entryPoint });
        await client.sync(params);
        await drain(client.stream(params));
      }
      expect(received).toEqual(Array(kinds.length * 2).fill(good));
    },
  );
});
