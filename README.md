# @endevre/entry-on-kitchen

Official JavaScript/TypeScript library for executing recipes on the Entry on Kitchen API. Supports both synchronous execution and real-time HTTP streaming.

[![npm version](https://badge.fury.io/js/%40endevre%2Fentry-on-kitchen.svg)](https://www.npmjs.com/package/@endevre/entry-on-kitchen)

## Installation

```bash
npm install @endevre/entry-on-kitchen
```

```bash
yarn add @endevre/entry-on-kitchen
```

```bash
pnpm add @endevre/entry-on-kitchen
```

## Quick Start

```typescript
import { KitchenClient } from "@endevre/entry-on-kitchen";

// Initialize the client
const client = new KitchenClient({
  authorization: { kind: "entry_code", code: "your-auth-code-here" },
  entryPoint: "entry", // or "beta", "raydev", etc.
});

// Synchronous execution
const result = await client.sync({
  recipeId: "your-recipe-id",
  entryId: "your-entry-id",
  body: { message: "Hello, Kitchen!" },
});

console.log(result);
```

## KitchenClient Class

### Constructor

```typescript
new KitchenClient(config: KitchenClientConfig)
```

**Parameters:**
- `authorization` (object, required): Authentication capability. Use `{ kind: "entry_code", code: "..." }` for a static Entry auth code or `{ kind: "bearer", getToken }` for a dynamic bearer token.
- `entryPoint` (string, optional): Entry point environment. Defaults to `"entry"` (production)

**Throws:**
- `Error` if `authorization` is missing or malformed

Bearer providers are called immediately before every authenticated request
attempt. The provider receives `{ forceRefresh: false }` normally and
`{ forceRefresh: true }` for one recovery attempt after an expired-token
response. The returned string is sent in the `Authorization` header as it is,
apart from surrounding spaces, tabs and line breaks, which are trimmed (entry
codes too); the client does not add a `Bearer ` prefix. A code or token that
still holds a character a header cannot carry raises `KitchenAuthorizationError`
before the request is sent. A second authorization failure is
returned to the caller without retrying again.

No request that carries a code or token follows a redirect: the call rejects with
an error that says so.

### Methods

#### `sync(params)`

Execute a recipe synchronously and wait for the complete result.

**Parameters:**
- `recipeId` (string): The ID of the pipeline/recipe
- `entryId` (string): The ID of the entry block
- `body` (unknown): Request body data (object or JSON string)
- `useKitchenBilling` (boolean, optional): Enable Kitchen billing
- `llmOverride` (string, optional): Override the LLM model (e.g., "gpt-4", "claude-3")
- `thinkingOverride` (string, optional): Standardized runtime thinking level: `off`, `low`, `medium`, `high`, `xhigh`, or `max`
- `apiKeyOverride` (object, optional): Override API keys for external services
- `signal` (`AbortSignal`, optional): Stop waiting; the call rejects with the signal's reason

With any of the four overrides, a `body` that is neither an object (not an
array) nor `null` or `undefined`, given as it is or as JSON text, throws before
anything is sent.

**Returns:** `Promise<KitchenResponse>`

An answer that is empty or not JSON, such as a gateway's error page, gives
`{ status: "error", error, _statusCode }`, also with status 200. So does an error
status whose JSON is not an object.

`runWithTools` does not run the tools asked for in the last round that
`maxToolIterations` allows, since no request would carry their results.

```typescript
const result = await client.sync({
  recipeId: "abc123",
  entryId: "def456",
  body: {
    message: "Hello!",
    provider: "google_genai",
    model: "gemini-2.5-flash",
  },
});

if (result.status === "error" || (result._statusCode && result._statusCode !== 200)) {
  console.error("Error:", result.error);
} else {
  console.log("Success:", result.result);
}
```

The runtime's `fetch` has a time limit of its own. On Node it gives up when no
answer has begun after 5 minutes, so use `stream` for a recipe that may take
longer: there the 5 minutes apply until the answer begins and then to each
silence between two pieces, not to the whole run.

To give up sooner, pass a signal (`runWithTools` takes one too):

```typescript
try {
  const result = await client.sync({
    recipeId: "abc123",
    entryId: "def456",
    body: { message: "Hello!" },
    signal: AbortSignal.timeout(2 * 60 * 1000),
  });
} catch (error) {
  // A "TimeoutError" after two minutes
}
```

Giving up ends the waiting, not the run on the server.

#### `stream(params)`

Execute a recipe with real-time streaming. Yields events as they arrive.

**Parameters:**
- `recipeId` (string): The ID of the pipeline/recipe
- `entryId` (string): The ID of the entry block
- `body` (unknown): Request body data
- `useKitchenBilling` (boolean, optional): Enable Kitchen billing
- `llmOverride` (string, optional): Override the LLM model (e.g., "gpt-4", "claude-3")
- `thinkingOverride` (string, optional): Standardized runtime thinking level: `off`, `low`, `medium`, `high`, `xhigh`, or `max`
- `apiKeyOverride` (object, optional): Override API keys for external services
- `signal` (`AbortSignal`, optional): Cancel the active request and resumable recovery work

**Returns:** `AsyncIterable<StreamEvent>`

**Event Types:**
- `"progress"`: Execution progress updates
- `"result"`: Output data from blocks
- `"delta"`: Incremental content updates (for streaming LLM responses)
- `"info"`: Informational messages
- `"end"`: Final event of a run, successful or not
- `"error"`: The run failed
- `"cancel"`: The run was cancelled

A run failed when the event's `type` is `"error"`, or it is an `"end"` whose
`statusCode` is not 200. The reason is `data.error`; if `data` is plain text or
has no `error` field, show `data` itself. Such an event is always the last one.
An HTTP error status instead of a stream throws before any event.

```typescript
import type { ProgressData } from "@endevre/entry-on-kitchen";

const controller = new AbortController();

for await (const event of client.stream({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Tell me a joke" },
  signal: controller.signal,
})) {
  const { type, data, socket, statusCode } = event;

  if (type === "progress") {
    const progress = data as ProgressData;
    console.log(`Progress: ${progress.blockPosition}/${progress.blocksToExitBlock}`);
  } else if (type === "result") {
    console.log(`Result from ${socket}:`, data);
  } else if (type === "delta") {
    console.log(`Delta update for ${socket}:`, data);
  } else if (type === "error" || (type === "end" && statusCode !== 200)) {
    console.error("Failed:", (data as { error?: unknown } | null)?.error || data);
  } else if (type === "end") {
    console.log("Complete!", data);
  }
}
```

Leaving the loop early (`break`, `return` or a thrown error) closes the connection.

## Environment Configuration

### Production
```typescript
const client = new KitchenClient({
  authorization: { kind: "entry_code", code: "your-auth-code" },
  entryPoint: "entry", // Uses https://entry.entry.on.kitchen
});
```

### Beta
```typescript
const client = new KitchenClient({
  authorization: { kind: "entry_code", code: "your-auth-code" },
  entryPoint: "beta", // Uses https://beta.entry.on.kitchen
});
```

### Custom Environment
```typescript
const client = new KitchenClient({
  authorization: { kind: "entry_code", code: "your-auth-code" },
  entryPoint: "raydev", // Uses https://raydev.entry.on.kitchen
});
```

### Dynamic bearer authorization

Pass a function instead of a token when the session can refresh. Keep token
storage and refresh ownership in the provider (for example, your ID client):

```typescript
const client = new KitchenClient({
  authorization: {
    kind: "bearer",
    getToken: ({ forceRefresh }) => idClient.getToken({ forceRefresh }),
  },
});
```

Kitchen retries one initial request after an HTTP 401 or the runner's exact
`Authorization expired or invalid` response. It never retries a generic 403,
static Entry auth codes, or a request after a run has emitted an identity or
meaningful stream event. Poll and resumed-stream requests reacquire the token
while preserving their existing run ID. Signed final-payload URLs are fetched
without authentication headers.

## Optional Features

### Kitchen Billing

Enable Kitchen billing for your recipe execution:

```typescript
const result = await client.sync({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Hello!" },
  useKitchenBilling: true,
});
```

### LLM Model Override

Override the LLM model used in your recipe:

```typescript
const result = await client.sync({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Write a poem" },
  llmOverride: "gpt-4",
});

// Or with streaming
for await (const event of client.stream({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Write a poem" },
  llmOverride: "claude-3",
})) {
  // Handle events
}
```

### Thinking Override

Set a standardized runtime thinking level for the selected model. Omit
`thinkingOverride` to use the recipe/Chef default; `auto` is not sent as a
runtime override.

```typescript
const result = await client.sync({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Solve this carefully" },
  thinkingOverride: "high",
});
```

### Combining Options

You can use both options together:

```typescript
const result = await client.sync({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Hello!" },
  useKitchenBilling: true,
  llmOverride: "gpt-4",
});
```

## TypeScript Support

This library is written in TypeScript and includes full type definitions:

```typescript
import type {
  BearerAuthorization,
  EntryCodeAuthorization,
  KitchenAuthorization,
  KitchenClientConfig,
  KitchenResponse,
  SyncParams,
  StreamParams,
  StreamEvent,
  StreamEventType,
  ThinkingLevel,
} from "@endevre/entry-on-kitchen";
```

## Error Handling

```typescript
import { KitchenClient } from "@endevre/entry-on-kitchen";

const client = new KitchenClient({
  authorization: { kind: "entry_code", code: "your-auth-code" },
});

try {
  const result = await client.sync({
    recipeId: "abc123",
    entryId: "def456",
    body: { message: "Hello!" },
  });

  // Check for error response
  if (result.status === "error" || (result._statusCode && result._statusCode !== 200)) {
    console.error("Request failed:", result.error);
  } else {
    console.log("Success:", result.result);
  }
} catch (error) {
  console.error("Unexpected error:", error);
}
```

## Migration from v0.3.x

Version 0.4.0 replaces the `authCode` and `useAuthorizationHeader` options
with the explicit `authorization` capability. The quick migration below also
shows the earlier EntryBlock API for reference.

### Quick Migration

**Before (v0.2.x):**
```typescript
import { EntryBlock } from "entry-on-kitchen";

const entry = new EntryBlock({
  pipelineId: "abc123",
  entryBlockId: "def456",
  entryAuthCode: "your-auth-code",
  entryPoint: "beta",
});

const result = entry.runSync({ message: "Hello!" });
const result = await entry.runAsync({ message: "Hello!" });
```

**After (v0.4.0):**
```typescript
import { KitchenClient } from "@endevre/entry-on-kitchen";

const client = new KitchenClient({
  authorization: { kind: "entry_code", code: "your-auth-code" },
  entryPoint: "beta",
});

const result = await client.sync({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Hello!" },
});

// Or with streaming
for await (const event of client.stream({
  recipeId: "abc123",
  entryId: "def456",
  body: { message: "Hello!" },
})) {
  // Handle events
}
```

## Requirements

- Node.js 18 or higher
- Browser with native `fetch` support (or use a polyfill)

## License

ISC

## Support

For issues and questions: contact@endevre.com
