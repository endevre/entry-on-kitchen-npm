import type {
  KitchenClientConfig,
  KitchenResponse,
  SyncParams,
  StreamParams,
  StreamEvent,
  HttpResponse,
  DeltaOperation,
  OverrideAPIKey,
  RunWithToolsParams,
  LLMToolResult,
  PipelineRunEventsResponse,
  PipelineRunFinalPayloadRef,
  PipelineRunStatus,
  ResumableStreamParams,
  AgentRunMetadata,
  ThinkingLevel,
  KitchenAuthorization,
} from "./types";
import {
  createToolError,
  createToolResult,
  getToolCallRequest,
  withToolResults,
  withTools,
} from "./tools";

type HeadersObject = Record<string, string>;

const THINKING_LEVELS = new Set<ThinkingLevel>(["off", "low", "medium", "high", "xhigh", "max"]);
const AUTHORIZATION_EXPIRED_MESSAGE = "Authorization expired or invalid";
const MAX_RECOVERY_EVENT_PAGES = 1000;

/** A safe error raised when a bearer provider cannot supply a usable token. */
export class KitchenAuthorizationError extends Error {
  readonly code = "KITCHEN_AUTHORIZATION_ERROR";

  constructor(message = "Unable to obtain authorization for the Kitchen request") {
    super(message);
    this.name = "KitchenAuthorizationError";
  }
}

/** Not worth a retry: asking again is not a fix for a malformed credential. */
class MalformedCredentialError extends KitchenAuthorizationError {}

/** Not worth a retry: events that are no longer available cannot be fetched again. */
class UnrecoverableStreamGapError extends Error {}

/** Carries a caller callback exception out of the reconnect loop without retrying it. */
class CallerCallbackError {
  constructor(readonly cause: unknown) {}
}

/**
 * Trims a credential, or refuses one that cannot be sent. The error from fetch
 * quotes the whole value, so check it first.
 */
function toHeaderValue(credential: string, label: "entry code" | "authorization token"): string {
  const value = credential.replace(/^[ \t\r\n]+|[ \t\r\n]+$/g, "");
  // A header value can carry a tab, printable ASCII and the bytes 0x80 to 0xFF.
  if (/[^\t\x20-\x7e\x80-\xff]/.test(value)) {
    throw new MalformedCredentialError(
      `Malformed ${label}: it contains a line break or another character that a header cannot carry`,
    );
  }
  return value;
}

function normalizeThinkingOverride(value: ThinkingLevel | undefined): ThinkingLevel | undefined {
  if (value === undefined || value === null || String(value).trim() === "") {
    return undefined;
  }

  const normalized = String(value).trim().toLowerCase() as ThinkingLevel;
  if (!THINKING_LEVELS.has(normalized)) {
    throw new Error(
      "Invalid thinkingOverride. Expected one of: off, low, medium, high, xhigh, max",
    );
  }
  return normalized;
}

/**
 * Apply delta operations to a string
 *
 * @param original - The original string
 * @param delta - List of delta operations
 * @returns The modified string
 *
 * @example
 * ```ts
 * const text = "Hello";
 * const ops: DeltaOperation[] = [["i", 5, " World"]];
 * applyDelta(text, ops); // "Hello World"
 * ```
 */
export function applyDelta(original: string, delta: DeltaOperation[]): string {
  // The text is built from slices: passing each inserted character to splice as
  // an argument overflows the stack on a large insert.
  let result = requireString(original);
  let offset = 0;

  for (const operation of delta) {
    const opType = operation[0];

    if (opType === "d") {
      // Delete operation
      const position = operation[1] + offset;
      // operation can be ["d", position] or ["d", position, length]
      const length = operation.length === 3 ? (operation[2] as number) : 1;

      // Delete characters at position. slice() reads a position as splice() does
      // (negative counts from the end); a length that is no number deletes none.
      const head = result.slice(0, position);
      const removed = Math.max(Math.trunc(length) || 0, 0);
      result = head + result.slice(head.length + removed);
      offset -= length;
    } else if (opType === "i") {
      // Insert operation
      const position = operation[1] + offset;
      const text = requireString(operation[2]);

      // Insert text at position
      result = result.slice(0, position) + text + result.slice(position);
      offset += text.length;
    }
  }

  return result;
}

// Slices and "+" would accept other values, or turn them into text.
function requireString(value: unknown): string {
  if (typeof value !== "string" && !(value instanceof String)) {
    throw new TypeError("applyDelta: text must be a string");
  }
  return String(value);
}

/**
 * Closes the connection behind a reader, however far it was read. The cancel is
 * not waited for: a body may never answer it, and that must not hold the caller.
 */
function closeReader(reader: ReadableStreamDefaultReader<Uint8Array>, reason: unknown): void {
  reader.cancel(reason).catch(() => {});
  reader.releaseLock();
}

/**
 * Starts the work and settles as it does, or rejects with the signal's reason as
 * soon as that aborts. Work that has not started by then is not started, and a
 * later failure of work that was left running is ignored.
 */
async function untilAborted<T>(
  signal: AbortSignal | undefined,
  start: () => T | Promise<T>,
): Promise<T> {
  if (!signal) return await start();
  signal.throwIfAborted();

  let onAbort = () => {};
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    // The executor turns a synchronous throw into a rejection that the race handles.
    const result = await Promise.race([new Promise<T>((resolve) => resolve(start())), aborted]);
    signal.throwIfAborted();
    return result;
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

/**
 * Splits streamed text into complete JSON objects and JSON strings, keeping
 * state between calls so the result does not depend on where chunks are split.
 *
 * Handles SSE "data:" lines and raw concatenated JSON. Inside a JSON string,
 * "data:" is ordinary content. Comments and other SSE fields are skipped.
 */
function createStreamValueSplitter(): (text: string) => string[] {
  let reading = false; // inside a JSON value
  let value = ""; // its text from earlier calls
  let depth = 0;
  let inString = false;
  let escaped = false;
  let matched = 0; // characters of "data:" seen outside a string
  let pending = ""; // text seen between values
  let skipLine = false;

  return (text) => {
    const values: string[] = [];
    let start = 0; // where the current value begins in this text
    for (let i = 0; i < text.length; i++) {
      const char = text[i];
      const newline = char === "\n" || char === "\r";
      if (reading) {
        if (inString) {
          // A JSON string cannot hold a raw newline: the value is broken.
          if (newline) reading = false;
          else if (escaped) escaped = false;
          else if (char === "\\") escaped = true;
          else if (char === '"') inString = false;
        } else {
          if (char === '"') inString = true;
          else if (char === "{") depth++;
          else if (char === "}") depth--;
          // Valid JSON has no bare "data:", so this is the next field and the
          // unfinished value will never close.
          matched = char === "data:"[matched] ? matched + 1 : char === "d" ? 1 : 0;
          if (matched === 5) reading = false;
        }
        if (reading && !inString && depth === 0) {
          values.push(value + text.slice(start, i + 1));
          reading = false;
        }
        if (!reading) value = "";
      } else if (skipLine) {
        skipLine = !newline;
      } else if (newline) {
        pending = "";
      } else if (char === "{" || (char === '"' && !pending)) {
        reading = true;
        start = i;
        depth = char === "{" ? 1 : 0;
        inString = char === '"';
        escaped = false;
        matched = 0;
        pending = "";
      } else if (pending || char.trim()) {
        pending += char;
        if (char === ":" && /^[A-Za-z_-]*:$/.test(pending)) {
          skipLine = pending !== "data:";
          pending = "";
        }
      }
    }
    if (reading) value += text.slice(start);
    return values;
  };
}

/**
 * KitchenClient - Entry on Kitchen API Client
 *
 * Provides a simple interface for executing recipes on the Entry on Kitchen API.
 * Supports both synchronous execution and real-time streaming.
 *
 * @example
 * ```ts
 * const client = new KitchenClient({
 *   authorization: { kind: "entry_code", code: "your-auth-code" },
 *   entryPoint: "beta"
 * });
 *
 * // Synchronous execution
 * const result = await client.sync({
 *   recipeId: "abc123",
 *   entryId: "def456",
 *   body: { message: "Hello!" }
 * });
 *
 * // Streaming execution
 * for await (const event of client.stream({
 *   recipeId: "abc123",
 *   entryId: "def456",
 *   body: { message: "Hello!" }
 * })) {
 *   console.log(event.type, event.data);
 * }
 * ```
 */
export class KitchenClient {
  private readonly authorization: KitchenAuthorization;
  private readonly entryPoint: string;

  /**
   * Create a new KitchenClient instance
   *
   * @param config - Client configuration
   * @throws {Error} If authorization is missing or malformed
   */
  constructor(config: KitchenClientConfig) {
    const { authorization, entryPoint = "entry" } = config || {};

    if (!authorization) {
      throw new Error("authorization is required");
    }

    if (authorization.kind === "entry_code") {
      if (!authorization.code || typeof authorization.code !== "string") {
        throw new Error("authorization.code is required for entry_code authorization");
      }
    } else if (authorization.kind === "bearer") {
      if (typeof authorization.getToken !== "function") {
        throw new Error("authorization.getToken is required for bearer authorization");
      }
    } else {
      throw new Error("authorization.kind must be entry_code or bearer");
    }

    this.authorization = authorization;
    this.entryPoint = entryPoint;
  }

  /**
   * Get the base URL for API requests
   *
   * Supports two formats:
   * 1. Full URL (e.g., "https://entry.on.kitchen") - used as-is
   * 2. Stage name (e.g., "beta", "raydev") - converted to "https://beta.entry.on.kitchen"
   */
  private getBaseUrl(): string {
    if (!this.entryPoint) {
      return "https://entry.on.kitchen";
    }

    // Check if entryPoint is already a full URL
    if (this.entryPoint.startsWith("http://") || this.entryPoint.startsWith("https://")) {
      return this.entryPoint.replace(/\/+$/, "");
    }

    // Otherwise, treat it as a stage/subdomain name
    return `https://${this.entryPoint}.entry.on.kitchen`;
  }

  private getApiBaseUrl(): string {
    if (!this.entryPoint || this.entryPoint === "entry") {
      return "https://api.on.kitchen";
    }

    if (this.entryPoint.startsWith("http://") || this.entryPoint.startsWith("https://")) {
      const url = new URL(this.entryPoint);
      if (url.hostname === "entry.on.kitchen" || url.hostname === "entry.entry.on.kitchen") {
        url.hostname = "api.on.kitchen";
      } else if (url.hostname.endsWith(".entry.on.kitchen")) {
        url.hostname = url.hostname.replace(".entry.on.kitchen", ".api.on.kitchen");
      }
      return url.toString().replace(/\/+$/, "");
    }

    return `https://${this.entryPoint}.api.on.kitchen`;
  }

  private isAuthorizationHeader(name: string): boolean {
    const normalized = name.toLowerCase();
    return normalized === "authorization" || normalized === "x-entry-auth-code";
  }

  private async getAuthorizationValue(
    forceRefresh = false,
    signal?: AbortSignal,
  ): Promise<HeadersObject> {
    signal?.throwIfAborted();
    if (this.authorization.kind === "entry_code") {
      return { "X-Entry-Auth-Code": toHeaderValue(this.authorization.code, "entry code") };
    }

    const authorization = this.authorization;
    let token: string;
    try {
      token = await untilAborted(signal, () =>
        authorization.getToken(signal ? { forceRefresh, signal } : { forceRefresh }),
      );
    } catch (error) {
      signal?.throwIfAborted();
      if (
        typeof error === "object" &&
        error !== null &&
        "name" in error &&
        (error as { name?: unknown }).name === "AbortError"
      ) {
        throw new DOMException("The operation was aborted", "AbortError");
      }
      throw new KitchenAuthorizationError();
    }

    if (typeof token !== "string" || token.trim() === "") {
      throw new KitchenAuthorizationError();
    }

    // The provider owns the wire format. Preserve raw values and do not add a
    // Bearer prefix because some Kitchen deployments use another scheme.
    return { Authorization: toHeaderValue(token, "authorization token") };
  }

  /**
   * Get standard headers for API requests. Authentication headers are always
   * written last so caller-provided headers cannot replace them.
   */
  private async getHeaders(
    customHeaders?: Record<string, string>,
    forceRefresh = false,
    signal?: AbortSignal,
  ): Promise<HeadersObject> {
    const headers: HeadersObject = {
      "Content-Type": "application/json",
    };

    if (customHeaders) {
      for (const [name, value] of Object.entries(customHeaders)) {
        if (!this.isAuthorizationHeader(name)) {
          headers[name] = value;
        }
      }
    }

    Object.assign(headers, await this.getAuthorizationValue(forceRefresh, signal));
    return headers;
  }

  private getAgentMetadataHeaders(agentMetadata?: AgentRunMetadata): HeadersObject {
    if (!agentMetadata) return {};

    const headers: HeadersObject = {};
    const mappings: Array<[keyof AgentRunMetadata, string]> = [
      ["agentId", "X-Kitchen-Agent-Id"],
      ["agentSessionId", "X-Kitchen-Agent-Session-Id"],
      ["agentRunId", "X-Kitchen-Agent-Run-Id"],
      ["parentRunId", "X-Kitchen-Parent-Run-Id"],
      ["parentToolCallId", "X-Kitchen-Parent-Tool-Call-Id"],
      ["workspaceId", "X-Kitchen-Workspace-Id"],
      ["workspaceVersionId", "X-Kitchen-Workspace-Version-Id"],
      ["idempotencyKey", "X-Kitchen-Idempotency-Key"],
    ];

    for (const [key, header] of mappings) {
      const value = agentMetadata[key];
      if (value !== undefined && value !== null && value !== "") {
        headers[header] = String(value);
      }
    }

    return headers;
  }

  private mergeHeaders(
    customHeaders?: Record<string, string>,
    agentMetadata?: AgentRunMetadata,
  ): HeadersObject | undefined {
    const metadataHeaders = this.getAgentMetadataHeaders(agentMetadata);
    if (!customHeaders && Object.keys(metadataHeaders).length === 0) {
      return undefined;
    }

    return {
      ...metadataHeaders,
      ...(customHeaders || {}),
    };
  }

  /**
   * Prepare the request body
   */
  private prepareBody(
    body: unknown,
    useKitchenBilling?: boolean,
    llmOverride?: string,
    apiKeyOverride?: OverrideAPIKey,
    thinkingOverride?: ThinkingLevel,
  ): string {
    let bodyObj = typeof body === "string" ? JSON.parse(body) : body;
    const normalizedThinking = normalizeThinkingOverride(thinkingOverride);
    const hasApiKeyOverride = apiKeyOverride && Object.keys(apiKeyOverride).length > 0;

    // Spreading anything else would send other data than the caller gave.
    if (
      (useKitchenBilling || llmOverride || normalizedThinking || hasApiKeyOverride) &&
      bodyObj != null &&
      (typeof bodyObj !== "object" || Array.isArray(bodyObj))
    ) {
      throw new Error("The body must be an object to take an override, not a list, a text or a number");
    }

    // Add KITCHEN_BILLING_OVERRIDE if specified
    if (useKitchenBilling) {
      bodyObj = {
        ...((bodyObj as Record<string, unknown>) || {}),
        KITCHEN_BILLING_OVERRIDE: true,
      };
    }

    // Add KITCHEN_MODELS_OVERRIDE if llmOverride is specified
    if (llmOverride) {
      const existingModelOverrides =
        bodyObj &&
        typeof bodyObj === "object" &&
        "KITCHEN_MODELS_OVERRIDE" in (bodyObj as Record<string, unknown>) &&
        typeof (bodyObj as Record<string, unknown>).KITCHEN_MODELS_OVERRIDE === "object"
          ? ((bodyObj as Record<string, unknown>).KITCHEN_MODELS_OVERRIDE as Record<string, unknown>)
          : {};

      bodyObj = {
        ...((bodyObj as Record<string, unknown>) || {}),
        KITCHEN_MODELS_OVERRIDE: {
          ...existingModelOverrides,
          models__llm_override: llmOverride,
        },
      };
    }

    // Add KITCHEN_THINKING_OVERRIDE if thinkingOverride is specified
    if (normalizedThinking) {
      bodyObj = {
        ...((bodyObj as Record<string, unknown>) || {}),
        KITCHEN_THINKING_OVERRIDE: normalizedThinking,
      };
    }

    // Add KITCHEN_APIKEYS_OVERRIDE if apiKeyOverride is specified
    if (hasApiKeyOverride) {
      bodyObj = {
        ...((bodyObj as Record<string, unknown>) || {}),
        KITCHEN_APIKEYS_OVERRIDE: apiKeyOverride,
      };
    }

    return JSON.stringify(bodyObj);
  }

  /** fetch() for a request that carries a code or token: a redirect is an error. */
  private async fetchWithCredentials(url: string, init: RequestInit): Promise<Response> {
    // Not "error", which Cloudflare Workers refuse before they send anything.
    const response = await fetch(url, { ...init, redirect: "manual" });
    // A browser hides a redirect it did not follow behind the status 0.
    const redirected = response.type === "opaqueredirect" ||
      (response.status >= 300 && response.status < 400);
    if (!redirected) return response;

    // Frees the connection. Not waited for: a body may never answer the cancel.
    response.body?.cancel().catch(() => {});
    const status = response.status ? ` (status ${response.status})` : "";
    throw new Error(
      `The server answered with a redirect${status}, which is not followed because the request carries credentials`,
    );
  }

  /**
   * Make an HTTP request using native fetch
   */
  private async httpRequest(
    url: string,
    body: string,
    customHeaders?: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<HttpResponse & { isJson: boolean }> {
    let forceRefresh = false;
    for (let attempt = 0; attempt < 2; attempt++) {
      const response = await this.fetchWithCredentials(url, {
        method: "POST",
        headers: await this.getHeaders(customHeaders, forceRefresh, signal),
        body,
        ...(signal ? { signal } : {}),
      });

      const { data, isJson } = await this.parseResponse(response);
      signal?.throwIfAborted();
      if (attempt === 0 && this.shouldRetryInitialRequest(response.status, data)) {
        forceRefresh = true;
        continue;
      }

      return {
        data,
        isJson,
        status: response.status,
        statusText: response.statusText,
      };
    }

    throw new Error("HTTP request failed");
  }

  /**
   * Parse response JSON gracefully. Text that is not JSON is returned as it is.
   */
  private async parseResponse(response: Response): Promise<{ data: unknown; isJson: boolean }> {
    if (typeof response.text !== "function") {
      if (typeof response.json === "function") {
        return { data: await response.json(), isJson: true };
      }
      return { data: "", isJson: false };
    }
    const text = await response.text();
    try {
      return { data: JSON.parse(text), isJson: true };
    } catch {
      return { data: text, isJson: false };
    }
  }

  private canRefreshAuthorization(): boolean {
    return this.authorization.kind === "bearer";
  }

  private hasRunIdentity(value: unknown): boolean {
    if (!value || typeof value !== "object") return false;
    const record = value as Record<string, unknown>;
    if (typeof record.runId === "string" && record.runId.trim() !== "") {
      return true;
    }
    return Boolean(record.data && typeof record.data === "object" && this.hasRunIdentity(record.data));
  }

  private isAuthorizationExpiredPayload(value: unknown): boolean {
    if (typeof value === "string") {
      return value.trim() === AUTHORIZATION_EXPIRED_MESSAGE;
    }
    if (!value || typeof value !== "object") return false;
    const record = value as Record<string, unknown>;
    return record.error === AUTHORIZATION_EXPIRED_MESSAGE ||
      record.error_message === AUTHORIZATION_EXPIRED_MESSAGE;
  }

  private shouldRetryAuthorization(status: number, data: unknown): boolean {
    return status === 401 || this.isAuthorizationExpiredPayload(data);
  }

  private shouldRetryInitialRequest(status: number, data: unknown): boolean {
    return this.canRefreshAuthorization() &&
      this.shouldRetryAuthorization(status, data) &&
      !this.hasRunIdentity(data);
  }

  private async fetchJson<T>(url: string, knownRunId?: string, signal?: AbortSignal): Promise<T> {
    let forceRefresh = false;
    for (let attempt = 0; attempt < 2; attempt++) {
      signal?.throwIfAborted();
      const response = await this.fetchWithCredentials(url, {
        method: "GET",
        headers: await this.getHeaders(undefined, forceRefresh, signal),
        ...(signal ? { signal } : {}),
      });
      const { data, isJson } = await this.parseResponse(response);
      signal?.throwIfAborted();
      if (response.ok) {
        if (!isJson) {
          throw new Error(
            `The server answered with status ${response.status} but without a usable JSON answer`,
          );
        }
        return data as T;
      }

      const canRetry = this.canRefreshAuthorization() &&
        this.shouldRetryAuthorization(response.status, data) &&
        (Boolean(knownRunId) || !this.hasRunIdentity(data));
      if (attempt === 0 && canRetry) {
        forceRefresh = true;
        continue;
      }

      throw new Error(`HTTP error! status: ${response.status}`);
    }

    throw new Error("HTTP request failed");
  }

  private parseSseFrame(frame: string): StreamEvent | null {
    const dataLines: string[] = [];
    for (const rawLine of frame.split(/\r?\n/)) {
      const line = rawLine.trimEnd();
      if (!line || line.startsWith(":")) continue;
      if (line.startsWith("data:")) {
        dataLines.push(line.slice(5).trimStart());
      }
    }
    const data = dataLines.join("\n").trim();
    if (!data) return null;
    try {
      const parsed = JSON.parse(data) as unknown;
      if (typeof parsed === "string") {
        return JSON.parse(parsed) as StreamEvent;
      }
      return parsed as StreamEvent;
    } catch {
      return null;
    }
  }

  private parseStreamEvent(value: string): StreamEvent | null {
    try {
      const parsed = JSON.parse(value) as unknown;
      if (typeof parsed === "string") {
        return JSON.parse(parsed) as StreamEvent;
      }
      return parsed as StreamEvent;
    } catch {
      return null;
    }
  }

  private isAuthorizationFailureEvent(event: StreamEvent): boolean {
    if (event.type !== "end" && event.type !== "error") return false;
    const data = typeof event.data === "string" ? this.parseStreamEvent(event.data) || event.data : event.data;
    if (event.runId || this.hasRunIdentity(data)) return false;
    return this.isAuthorizationExpiredPayload(data);
  }

  private async *readSseResponse(
    response: Response,
    signal?: AbortSignal,
  ): AsyncIterable<StreamEvent> {
    if (!response.ok) {
      throw new Error(`HTTP error! status: ${response.status}`);
    }
    const reader = response.body?.getReader();
    if (!reader) {
      throw new Error("No response body");
    }

    const decoder = new TextDecoder();
    let buffer = "";
    try {
      while (true) {
        signal?.throwIfAborted();
        const { done, value } = await reader.read();
        signal?.throwIfAborted();
        if (value) {
          buffer += decoder.decode(value, { stream: true });
        }

        let boundary = buffer.search(/\r?\n\r?\n/);
        while (boundary >= 0) {
          const frame = buffer.slice(0, boundary);
          buffer = buffer.slice(buffer[boundary] === "\r" ? boundary + 4 : boundary + 2);
          const event = this.parseSseFrame(frame);
          if (event) {
            signal?.throwIfAborted();
            yield event;
          }
          boundary = buffer.search(/\r?\n\r?\n/);
        }

        if (done) {
          const event = this.parseSseFrame(buffer);
          if (event) {
            signal?.throwIfAborted();
            yield event;
          }
          break;
        }
      }
    } finally {
      closeReader(reader, signal?.reason);
    }
  }

  private async cancelResponseBody(response: Response): Promise<void> {
    if (!response.body) return;
    try {
      await response.body.cancel();
    } catch {
      // Cancellation is cleanup for an abandoned auth response. A browser may
      // already have closed the body, which must not prevent the bounded retry.
    }
  }

  /**
   * Execute a recipe synchronously
   *
   * @param params - Sync execution parameters
   * @returns Promise resolving to the response
   *
   * @example
   * ```ts
   * const result = await client.sync({
   *   recipeId: "abc123",
   *   entryId: "def456",
   *   body: { message: "Hello!" }
   * });
   *
   * if (result.status === "error" || (result._statusCode && result._statusCode !== 200)) {
   *   console.error("Error:", result.error);
   * } else {
   *   console.log("Result:", result.result);
   * }
   * ```
   */
  async sync(params: SyncParams): Promise<KitchenResponse> {
    const {
      recipeId,
      entryId,
      body,
      useKitchenBilling,
      llmOverride,
      thinkingOverride,
      apiKeyOverride,
      headers,
      agentMetadata,
      signal,
    } = params;
    signal?.throwIfAborted();
    const url = `${this.getBaseUrl()}/${recipeId}/${entryId}/sync`;
    const stringifiedBody = this.prepareBody(
      body,
      useKitchenBilling,
      llmOverride,
      apiKeyOverride,
      thinkingOverride,
    );

    const requestHeaders = this.mergeHeaders(headers, agentMetadata);
    // The token provider and the body need not heed the signal, so it is watched here.
    const response = await untilAborted(signal, () =>
      this.httpRequest(url, stringifiedBody, requestHeaders, signal),
    );

    const { data } = response;
    const isObject = typeof data === "object" && data !== null && !Array.isArray(data);
    // Neither a result nor an error to pass on, such as a gateway's error page.
    if (!response.isJson || (response.status !== 200 && !isObject)) {
      return {
        status: "error",
        error: `The server answered with status ${response.status} but without a usable JSON answer`,
        _statusCode: response.status,
      };
    }

    // If we got an error response, return it with status code
    if (response.status !== 200) {
      return {
        ...(response.data as KitchenResponse),
        _statusCode: response.status,
      };
    }

    return response.data as KitchenResponse;
  }

  /**
   * Execute a recipe and automatically satisfy external LLM tool calls.
   *
   * This helper repeatedly runs the same entry with tool results until Kitchen
   * returns a completed response or the iteration limit is reached.
   */
  async runWithTools(params: RunWithToolsParams): Promise<KitchenResponse> {
    const {
      tools,
      handlers,
      maxToolIterations = 5,
      onToolCall,
      onToolResult,
      body,
      ...syncParams
    } = params;
    const { signal } = syncParams;

    let currentBody: unknown = withTools(body, tools);
    let lastResponse: KitchenResponse | null = null;

    for (let iteration = 0; iteration < maxToolIterations; iteration++) {
      const response = await this.sync({
        ...syncParams,
        body: currentBody,
      });
      lastResponse = response;

      const request = getToolCallRequest(response);
      if (!request) {
        return response;
      }
      // No request would carry the results of the last round.
      if (iteration + 1 >= maxToolIterations) break;

      const toolResults: LLMToolResult[] = [];
      for (const toolCall of request.tool_calls) {
        if (onToolCall) {
          await untilAborted(signal, () => onToolCall(toolCall));
        }

        // What every object inherits, such as toString, is nobody's handler.
        const inherited =
          !Object.prototype.hasOwnProperty.call(handlers, toolCall.name) &&
          Object.prototype.hasOwnProperty.call(Object.prototype, toolCall.name);
        const handler = inherited ? undefined : handlers[toolCall.name];
        let toolResult: LLMToolResult;
        if (!handler) {
          toolResult = createToolError({
            toolCallId: toolCall.id,
            name: toolCall.name,
            message: `No handler registered for tool '${toolCall.name}'`,
            code: "HANDLER_NOT_FOUND",
          });
        } else {
          try {
            const output = await untilAborted(signal, () =>
              handler(toolCall.arguments || {}, toolCall),
            );
            // Fails here, as this call's error, for a result that cannot be sent.
            JSON.stringify(output);
            toolResult = createToolResult({
              toolCallId: toolCall.id,
              name: toolCall.name,
              output,
            });
          } catch (error) {
            signal?.throwIfAborted();
            toolResult = createToolError({
              toolCallId: toolCall.id,
              name: toolCall.name,
              message: error instanceof Error ? error.message : String(error),
              code: "HANDLER_ERROR",
            });
          }
        }

        if (onToolResult) {
          await untilAborted(signal, () => onToolResult(toolResult));
        }
        toolResults.push(toolResult);
      }

      currentBody = withToolResults(body, toolResults, request.continuation);
    }

    return {
      ...(lastResponse || { status: "error" }),
      status: "error",
      error: `Maximum tool iterations reached (${maxToolIterations})`,
    };
  }

  async getPipelineRun(
    runId: string,
    options: { signal?: AbortSignal } = {},
  ): Promise<PipelineRunStatus> {
    const response = await this.fetchJson<{ pipelineRun: PipelineRunStatus }>(
      `${this.getApiBaseUrl()}/pipelineruns/${runId}`,
      runId,
      options.signal,
    );
    if (
      !response ||
      typeof response !== "object" ||
      Array.isArray(response) ||
      !response.pipelineRun ||
      typeof response.pipelineRun !== "object" ||
      Array.isArray(response.pipelineRun)
    ) {
      throw new Error("The server answered without a usable pipeline run status");
    }
    if (
      response.pipelineRun.runId !== undefined &&
      response.pipelineRun.runId !== null &&
      response.pipelineRun.runId !== runId
    ) {
      throw new Error(
        `Mismatched pipeline run status for run ${runId}: received status for run ${String(response.pipelineRun.runId)}`,
      );
    }
    return response.pipelineRun;
  }

  async getPipelineRunEvents(
    runId: string,
    options: { after?: number; limit?: number; signal?: AbortSignal } = {},
  ): Promise<PipelineRunEventsResponse> {
    const params = new URLSearchParams();
    if (options.after !== undefined) params.set("after", String(options.after));
    if (options.limit !== undefined) params.set("limit", String(options.limit));
    const query = params.toString();
    const response = await this.fetchJson<PipelineRunEventsResponse>(
      `${this.getApiBaseUrl()}/pipelineruns/${runId}/events${query ? `?${query}` : ""}`,
      runId,
      options.signal,
    );
    if (
      !response ||
      typeof response !== "object" ||
      Array.isArray(response) ||
      !Array.isArray(response.events)
    ) {
      throw new Error("The server answered without a usable events list");
    }
    if (
      response.runId !== undefined &&
      response.runId !== null &&
      response.runId !== runId
    ) {
      throw new Error(
        `Mismatched pipeline run events for run ${runId}: received events for run ${String(response.runId)}`,
      );
    }
    if (response.events.some((item) => !item || typeof item !== "object" || Array.isArray(item))) {
      throw new Error("The server answered with a malformed event in the events list");
    }
    return response;
  }

  async fetchPipelineRunFinalPayload(
    ref: PipelineRunFinalPayloadRef,
    options: { signal?: AbortSignal } = {},
  ): Promise<KitchenResponse> {
    if (!ref?.url) {
      throw new Error("Final payload reference does not include a URL");
    }
    const response = options.signal
      ? await fetch(ref.url, { signal: options.signal })
      : await fetch(ref.url);
    if (!response.ok) {
      throw new Error(`HTTP error! status: ${response.status}`);
    }
    const payload = await response.json() as KitchenResponse;
    options.signal?.throwIfAborted();
    return payload;
  }

  async *resumePipelineRunStream(
    runId: string,
    options: { after?: number; signal?: AbortSignal } = {},
  ): AsyncIterable<StreamEvent> {
    const params = new URLSearchParams();
    params.set("after", String(options.after || 0));
    let forceRefresh = false;
    for (let attempt = 0; attempt < 2; attempt++) {
      const response = await this.fetchWithCredentials(`${this.getBaseUrl()}/resumestream/${runId}?${params.toString()}`, {
        method: "GET",
        headers: await this.getHeaders(undefined, forceRefresh, options.signal),
        ...(options.signal ? { signal: options.signal } : {}),
      });

      if (!response.ok) {
        const { data } = await this.parseResponse(response);
        options.signal?.throwIfAborted();
        if (attempt === 0 && this.canRefreshAuthorization() &&
          this.shouldRetryAuthorization(response.status, data)) {
          forceRefresh = true;
          continue;
        }
        throw new Error(`HTTP error! status: ${response.status}`);
      }

      let sawMeaningfulEvent = false;
      let retry = false;
      for await (const event of this.readSseResponse(response, options.signal)) {
        options.signal?.throwIfAborted();
        if (!sawMeaningfulEvent && this.isAuthorizationFailureEvent(event) &&
          attempt === 0 && this.canRefreshAuthorization()) {
          retry = true;
          break;
        }
        sawMeaningfulEvent = true;
        yield await this.hydrateTerminalEvent(event, options.signal);
        if (this.isTerminalStreamEvent(event)) return;
      }

      if (retry) {
        await this.cancelResponseBody(response);
        forceRefresh = true;
        continue;
      }
      return;
    }
  }

  private isFinalPayloadRef(value: unknown): value is PipelineRunFinalPayloadRef {
    return Boolean(
      value &&
        typeof value === "object" &&
        (
          ("bucket" in value && "key" in value) ||
          "url" in value
        ),
    );
  }

  private async hydrateTerminalEvent(event: StreamEvent, signal?: AbortSignal): Promise<StreamEvent> {
    signal?.throwIfAborted();
    if (event.type !== "end" && event.type !== "error") {
      return event;
    }

    const data =
      typeof event.data === "string"
        ? this.parseStreamEvent(event.data) || event.data
        : event.data;
    if (!data || typeof data !== "object") {
      return data === event.data ? event : { ...event, data };
    }

    const dataRecord = data as Record<string, unknown>;
    const hasInlineError =
      dataRecord.error !== undefined &&
      dataRecord.error !== null &&
      dataRecord.error !== "" &&
      dataRecord.error !== "null";
    const hasInlinePayload = "result" in dataRecord || hasInlineError || "exitBlock" in dataRecord;
    const ref = dataRecord.finalPayloadRef;
    if (hasInlinePayload || !this.isFinalPayloadRef(ref)) {
      return data === event.data ? event : { ...event, data };
    }

    const payload = await this.fetchPipelineRunFinalPayload(ref, { signal });
    signal?.throwIfAborted();
    return {
      ...event,
      data: payload,
    };
  }

  private isPipelineRunActive(status: string | undefined | null): boolean {
    if (!status) return true;
    return ["queued", "pending", "starting", "running", "in_progress"].includes(
      status.toLowerCase(),
    );
  }

  private isTerminalStreamEvent(event: StreamEvent): boolean {
    return event.type === "end" || event.type === "error" || event.type === "cancel";
  }

  private buildTerminalEventFromRunStatus(
    runId: string,
    status: PipelineRunStatus,
    data: unknown,
    lastSeq: number,
  ): StreamEvent {
    const terminalType = status.status === "finished" ? "end" : "error";
    const nextSeq = lastSeq + 1;
    const finalSeq =
      typeof status.stream?.finalSeq === "number" &&
      Number.isSafeInteger(status.stream.finalSeq) &&
      status.stream.finalSeq >= 1
        ? status.stream.finalSeq
        : nextSeq;
    if (!Number.isSafeInteger(finalSeq) || finalSeq < 1) {
      throw new Error(
        `Stream sequence overflow for run ${runId}: cannot synthesize seq after ${lastSeq}`,
      );
    }

    return {
      runId,
      seq: finalSeq,
      type: terminalType,
      time: Date.now(),
      data,
      statusCode: terminalType === "end" ? 200 : 500,
    };
  }

  private async waitForReconnect(delayMs: number, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (delayMs <= 0) return;
    await new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        clearTimeout(timeout);
        signal?.removeEventListener("abort", onAbort);
        reject(signal?.reason ?? new DOMException("The operation was aborted", "AbortError"));
      };
      const timeout = setTimeout(() => {
        signal?.removeEventListener("abort", onAbort);
        resolve();
      }, delayMs);
      signal?.addEventListener("abort", onAbort, { once: true });
      if (signal?.aborted) onAbort();
    });
  }

  /**
   * Execute or resume a streamed recipe run.
   *
   * If runId is provided, the stream starts by replaying events after afterSeq and
   * then follows live Mongo change-stream events. If runId is omitted, this starts
   * a normal stream and records the runId/seq callbacks once the runner emits them.
   */
  async *streamResumable(params: ResumableStreamParams): AsyncIterable<StreamEvent> {
    const {
      runId: initialRunId,
      afterSeq = 0,
      onRunId,
      onSeq,
      maxReconnects = 3,
      reconnectDelayMs = 250,
      ...streamParams
    } = params;
    const signal = streamParams.signal;
    signal?.throwIfAborted();
    if (typeof afterSeq !== "number" || !Number.isSafeInteger(afterSeq) || afterSeq < 0) {
      throw new Error("Invalid afterSeq: expected a non-negative safe integer");
    }

    let runId = initialRunId;
    let lastSeq = initialRunId ? afterSeq : 0;
    let reconnects = 0;
    let isResumedSource = Boolean(runId);
    let knownFinalSeq: number | undefined;
    // Null while the missed events are still to be looked up.
    let source: AsyncIterable<StreamEvent> | null = runId
      ? this.resumePipelineRunStream(runId, { after: lastSeq, signal })
      : this.stream(streamParams);

    const remember = (event: StreamEvent) => {
      const eventRunId = event.runId;
      const eventSeq = event.seq;
      if (eventRunId && eventRunId !== runId) {
        if (onRunId) {
          try {
            onRunId(eventRunId);
          } catch (error) {
            throw new CallerCallbackError(error);
          }
        }
        signal?.throwIfAborted();
        runId = eventRunId;
      }

      if (typeof eventSeq === "number" && eventSeq > lastSeq) {
        if (onSeq) {
          try {
            onSeq(eventSeq, event);
          } catch (error) {
            throw new CallerCallbackError(error);
          }
        }
        signal?.throwIfAborted();
        lastSeq = eventSeq;
      }
    };

    const nextExpectedSeq = (cursor: number, activeRunId?: string): number => {
      const next = cursor + 1;
      if (!Number.isSafeInteger(next)) {
        throw new Error(
          `Stream sequence overflow${activeRunId ? ` for run ${activeRunId}` : ""}: cannot advance past seq ${cursor}`,
        );
      }
      return next;
    };

    const recordFinalSeq = (rawFinalSeq: unknown, activeRunId: string): number | undefined => {
      if (rawFinalSeq === undefined || rawFinalSeq === null) {
        if (knownFinalSeq !== undefined) {
          throw new Error(
            `Inconsistent stream.finalSeq for run ${activeRunId}: final seq ${knownFinalSeq} disappeared on retry`,
          );
        }
        return undefined;
      }
      if (
        typeof rawFinalSeq !== "number" ||
        !Number.isSafeInteger(rawFinalSeq) ||
        rawFinalSeq < 1
      ) {
        throw new Error(
          `The server answered with an invalid stream.finalSeq for run ${activeRunId}`,
        );
      }
      if (knownFinalSeq !== undefined && rawFinalSeq !== knownFinalSeq) {
        throw new Error(
          `Inconsistent stream.finalSeq for run ${activeRunId}: expected final seq ${knownFinalSeq}, received ${rawFinalSeq}`,
        );
      }
      knownFinalSeq = rawFinalSeq;
      return knownFinalSeq;
    };

    const assertFinalSeqBounds = (
      event: StreamEvent,
      seq: number,
      boundFinalSeq: number | undefined,
      activeRunId?: string,
    ): void => {
      if (boundFinalSeq === undefined) return;
      const isTerminal = this.isTerminalStreamEvent(event);
      const runLabel = activeRunId ? ` for run ${activeRunId}` : "";
      if (isTerminal && seq !== boundFinalSeq) {
        throw new Error(
          `Inconsistent terminal event${runLabel}: received ${event.type} at seq ${seq}, expected final seq ${boundFinalSeq}`,
        );
      }
      if (!isTerminal && seq >= boundFinalSeq) {
        throw new Error(
          `Inconsistent stream event${runLabel}: received non-terminal ${event.type} at seq ${seq} at or beyond final seq ${boundFinalSeq}`,
        );
      }
    };

    const isAbortError = (error: unknown): boolean =>
      Boolean(signal?.aborted) ||
      (typeof error === "object" &&
        error !== null &&
        "name" in error &&
        (error as { name?: unknown }).name === "AbortError");

    const yieldMissedEventsAndMaybeTerminal = async function* (
      self: KitchenClient,
      activeRunId: string,
    ): AsyncIterable<{ event: StreamEvent; terminal: boolean }> {
      const yieldSnapshotEvents = async function* (
        eventSnapshot: PipelineRunEventsResponse,
        boundFinalSeq?: number,
      ): AsyncIterable<{ event: StreamEvent; terminal: boolean }> {
        for (const rawEvent of eventSnapshot.events) {
          signal?.throwIfAborted();
          if (
            rawEvent.runId !== undefined &&
            rawEvent.runId !== null &&
            rawEvent.runId !== activeRunId
          ) {
            throw new Error(
              `Mismatched stream event runId for run ${activeRunId}: received event for run ${String(rawEvent.runId)}`,
            );
          }
          if (
            typeof rawEvent.seq !== "number" ||
            !Number.isSafeInteger(rawEvent.seq) ||
            rawEvent.seq < 1
          ) {
            throw new Error(
              `Malformed stream event for run ${activeRunId}: expected integer seq after seq ${lastSeq}`,
            );
          }
          if (rawEvent.seq <= lastSeq) {
            continue;
          }
          const expected = nextExpectedSeq(lastSeq, activeRunId);
          if (rawEvent.seq !== expected) {
            throw new Error(
              `Missing stream events for run ${activeRunId}: expected seq ${expected}, received seq ${rawEvent.seq}`,
            );
          }
          assertFinalSeqBounds(rawEvent, rawEvent.seq, boundFinalSeq, activeRunId);
          const isTerminal = self.isTerminalStreamEvent(rawEvent);
          const event = await self.hydrateTerminalEvent(rawEvent, signal);
          signal?.throwIfAborted();
          remember(event);
          yield { event, terminal: isTerminal };

          if (isTerminal) {
            return;
          }
        }
      };

      signal?.throwIfAborted();
      const initialSnapshot = await self.getPipelineRunEvents(activeRunId, {
        after: lastSeq,
        signal,
      });
      signal?.throwIfAborted();
      for await (const item of yieldSnapshotEvents(initialSnapshot, knownFinalSeq)) {
        yield item;
        if (item.terminal) return;
      }

      const status = await self.getPipelineRun(activeRunId, { signal });
      signal?.throwIfAborted();
      const finalSeq = recordFinalSeq(status.stream?.finalSeq, activeRunId);

      if (finalSeq !== undefined) {
        if (finalSeq < lastSeq) {
          throw new Error(
            `Inconsistent stream.finalSeq for run ${activeRunId}: final seq ${finalSeq} is behind received seq ${lastSeq}`,
          );
        }
        if (lastSeq > 0 && finalSeq === lastSeq) {
          throw new Error(
            `Inconsistent stream.finalSeq for run ${activeRunId}: received non-terminal event at final seq ${finalSeq}`,
          );
        }
      }

      if (self.isPipelineRunActive(status.status)) {
        return;
      }

      const eventsAvailable = status.stream?.eventsAvailable !== false;

      if (finalSeq !== undefined && eventsAvailable && lastSeq < finalSeq) {
        for (let page = 0; page < MAX_RECOVERY_EVENT_PAGES && lastSeq < finalSeq; page++) {
          const seqBefore = lastSeq;
          const isOptionalFinalLookup = lastSeq === finalSeq - 1;
          let eventSnapshot: PipelineRunEventsResponse;
          if (isOptionalFinalLookup) {
            try {
              signal?.throwIfAborted();
              eventSnapshot = await self.getPipelineRunEvents(activeRunId, {
                after: lastSeq,
                signal,
              });
              signal?.throwIfAborted();
            } catch (error) {
              if (isAbortError(error)) {
                throw signal?.aborted ? signal.reason : error;
              }
              break;
            }
          } else {
            signal?.throwIfAborted();
            eventSnapshot = await self.getPipelineRunEvents(activeRunId, {
              after: lastSeq,
              signal,
            });
            signal?.throwIfAborted();
          }

          for await (const item of yieldSnapshotEvents(eventSnapshot, finalSeq)) {
            yield item;
            if (item.terminal) return;
          }
          if (lastSeq <= seqBefore) {
            break;
          }
        }
      }

      if (finalSeq !== undefined) {
        if (lastSeq < finalSeq - 1) {
          const message =
            `Missing stream events for run ${activeRunId}: ` +
            `received up to seq ${lastSeq} before final seq ${finalSeq}`;
          if (!eventsAvailable) {
            throw new UnrecoverableStreamGapError(message);
          }
          throw new Error(message);
        }
        if (lastSeq !== finalSeq - 1) {
          throw new Error(
            `Inconsistent stream.finalSeq for run ${activeRunId}: received non-terminal event at or beyond final seq ${finalSeq}`,
          );
        }
      }

      const finalPayload = status.finalPayloadRef
        ? await self.fetchPipelineRunFinalPayload(status.finalPayloadRef, { signal })
        : status;
      signal?.throwIfAborted();
      const terminalEvent = self.buildTerminalEventFromRunStatus(
        activeRunId,
        status,
        finalPayload,
        lastSeq,
      );

      remember(terminalEvent);
      yield { event: terminalEvent, terminal: true };
    };

    while (true) {
      signal?.throwIfAborted();
      let failure: unknown;
      try {
        if (!source) {
          for await (const { event, terminal } of yieldMissedEventsAndMaybeTerminal(this, runId!)) {
            yield event;
            if (terminal) return;
          }

          await this.waitForReconnect(reconnectDelayMs, signal);
          isResumedSource = true;
          source = this.resumePipelineRunStream(runId!, { after: lastSeq, signal });
        }

        for await (const rawEvent of source) {
          signal?.throwIfAborted();
          if (
            runId &&
            rawEvent.runId !== undefined &&
            rawEvent.runId !== null &&
            rawEvent.runId !== runId
          ) {
            throw new Error(
              `Mismatched stream event runId for run ${runId}: received event for run ${String(rawEvent.runId)}`,
            );
          }
          const seq = rawEvent.seq;
          if (seq === undefined) {
            if (isResumedSource && rawEvent.type !== "start") {
              throw new Error(
                `Malformed stream event${runId ? ` for run ${runId}` : ""}: missing seq after seq ${lastSeq}`,
              );
            }
          } else {
            if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) {
              throw new Error(
                `Malformed stream event${runId ? ` for run ${runId}` : ""}: invalid seq ${String(seq)}`,
              );
            }
            if (seq <= lastSeq) {
              continue;
            }
            if (isResumedSource || lastSeq > 0) {
              const expected = nextExpectedSeq(lastSeq, runId);
              if (seq !== expected) {
                throw new Error(
                  `Missing stream events${runId ? ` for run ${runId}` : ""}: expected seq ${expected}, received seq ${seq}`,
                );
              }
            }
            assertFinalSeqBounds(rawEvent, seq, knownFinalSeq, runId);
          }
          const event = await this.hydrateTerminalEvent(rawEvent, signal);
          signal?.throwIfAborted();
          remember(event);
          yield event;

          if (this.isTerminalStreamEvent(event)) {
            return;
          }
        }

        failure = new Error(
          runId
            ? `Resumable stream closed before terminal event after ${maxReconnects} reconnect attempts for run ${runId}`
            : "Resumable stream closed before terminal event and before a runId was emitted",
        );
      } catch (error) {
        failure = error;
      }

      signal?.throwIfAborted();
      if (failure instanceof CallerCallbackError) {
        throw failure.cause;
      }
      if (
        isAbortError(failure) ||
        !runId ||
        reconnects >= maxReconnects ||
        failure instanceof MalformedCredentialError ||
        failure instanceof UnrecoverableStreamGapError
      ) {
        throw failure;
      }

      reconnects += 1;
      // After a stopped stream the look-up comes at once; a failed look-up waits first.
      if (!source) await this.waitForReconnect(reconnectDelayMs, signal);
      source = null;
    }
  }

  private async *readRecipeStream(
    response: Response,
    signal?: AbortSignal,
  ): AsyncIterable<StreamEvent> {
    // The API returns either Server-Sent Events with a "data:" prefix or raw
    // concatenated JSON objects. Keep both formats for compatibility.
    const reader = response.body?.getReader();
    if (!reader) {
      throw new Error("No response body");
    }

    const decoder = new TextDecoder();
    const splitValues = createStreamValueSplitter();

    try {
      while (true) {
        signal?.throwIfAborted();
        const { done, value } = await reader.read();
        signal?.throwIfAborted();
        if (value) {
          for (const text of splitValues(decoder.decode(value, { stream: true }))) {
            const event = this.parseStreamEvent(text);
            if (event) {
              signal?.throwIfAborted();
              yield event;
            }
          }
        }
        if (done) break;
      }
    } finally {
      closeReader(reader, signal?.reason);
    }
  }

  /**
   * Execute a recipe with streaming responses
   *
   * Yields events as they arrive from the server.
   *
   * @param params - Stream execution parameters
   * @returns Async iterable of stream events
   *
   * @example
   * ```ts
   * for await (const event of client.stream({
   *   recipeId: "abc123",
   *   entryId: "def456",
   *   body: { message: "Hello!" }
   * })) {
   *   if (event.type === "progress") {
   *     console.log("Progress:", event.data);
   *   } else if (event.type === "result") {
   *     console.log("Result:", event.data);
   *   } else if (event.type === "error" || (event.type === "end" && event.statusCode !== 200)) {
   *     console.error("Failed:", (event.data as { error?: unknown } | null)?.error || event.data);
   *   } else if (event.type === "end") {
   *     console.log("Complete!");
   *   }
   * }
   * ```
   */
  async *stream(params: StreamParams): AsyncIterable<StreamEvent> {
    const {
      recipeId,
      entryId,
      body,
      useKitchenBilling,
      llmOverride,
      thinkingOverride,
      apiKeyOverride,
      headers,
      agentMetadata,
      signal,
    } = params;
    signal?.throwIfAborted();
    const url = `${this.getBaseUrl()}/${recipeId}/${entryId}/stream`;
    const stringifiedBody = this.prepareBody(
      body,
      useKitchenBilling,
      llmOverride,
      apiKeyOverride,
      thinkingOverride,
    );
    const requestHeaders = this.mergeHeaders(headers, agentMetadata);

    let forceRefresh = false;
    for (let attempt = 0; attempt < 2; attempt++) {
      const response = await this.fetchWithCredentials(url, {
        method: "POST",
        headers: await this.getHeaders(requestHeaders, forceRefresh, signal),
        body: stringifiedBody,
        ...(signal ? { signal } : {}),
      });

      if (!response.ok) {
        const { data } = await this.parseResponse(response);
        signal?.throwIfAborted();
        if (attempt === 0 && this.shouldRetryInitialRequest(response.status, data)) {
          forceRefresh = true;
          continue;
        }
        throw new Error(`HTTP error! status: ${response.status}`);
      }

      let sawMeaningfulEvent = false;
      let retry = false;
      for await (const event of this.readRecipeStream(response, signal)) {
        signal?.throwIfAborted();
        if (!sawMeaningfulEvent && attempt === 0 && this.canRefreshAuthorization() &&
          this.isAuthorizationFailureEvent(event)) {
          retry = true;
          break;
        }
        sawMeaningfulEvent = true;
        yield await this.hydrateTerminalEvent(event, signal);
        if (this.isTerminalStreamEvent(event)) return;
      }

      if (retry) {
        await this.cancelResponseBody(response);
        forceRefresh = true;
        continue;
      }
      return;
    }
  }

}
