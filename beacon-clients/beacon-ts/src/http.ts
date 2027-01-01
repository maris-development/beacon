/** Low-level isomorphic HTTP transport for the Beacon API. */

import { ApiError, ConnectionError, TimeoutError } from "./errors.js";

/** A fetch-compatible function. Defaults to the global `fetch`. */
export type FetchLike = typeof fetch;

/**
 * Prefix of Beacon's admin-gated alias of the API, for {@link ClientOptions.apiPrefix}.
 *
 * Beacon serves every endpoint twice: on its own path (`/api/query`) and below
 * `/admin` (`/admin/api/query`). Both run the same handler. Use the alias when a
 * gateway in front of Beacon holds `/api/*`; it needs super-user credentials, so
 * set `username` and `password` with it.
 */
export const ADMIN_API_PREFIX = "/admin";

export interface ClientOptions {
  /** Base URL of the Beacon server, e.g. `http://localhost:5001`. */
  url: string;
  /**
   * Admin basic-auth credentials. Sent on every request when provided, which
   * elevates the request to super-user (allowing DDL/DML and admin endpoints).
   */
  username?: string;
  password?: string;
  /**
   * URL prefix the server is mounted under (Beacon's `BEACON_BASE_PATH`).
   * Prepended to every API path. Defaults to "".
   */
  basePath?: string;
  /**
   * Prefix of the API surface to call, between `basePath` and the endpoint path.
   * Defaults to "" — the endpoints on their own paths. Set
   * {@link ADMIN_API_PREFIX} to call the admin-gated alias instead.
   */
  apiPrefix?: string;
  /**
   * Per-request timeout in milliseconds for the bounded endpoints — metadata,
   * schemas, admin calls. Defaults to 60000. Set to 0 to disable.
   *
   * Query execution is *not* covered by this: see {@link queryTimeoutMs}.
   */
  timeoutMs?: number;
  /**
   * Timeout in milliseconds for the endpoints that execute a query
   * (`/api/query`, `/api/explain-query`, `/api/explain-analyze-query`).
   *
   * Defaults to 0 — no timeout. A query has no bounded duration: a scan over a
   * large dataset, or an `EXPLAIN ANALYZE` that runs the query to collect its
   * metrics, may legitimately take minutes. Cancel one with an `AbortSignal`
   * instead, which also stops the work on the server. Set a positive value to
   * impose a deadline.
   */
  queryTimeoutMs?: number;
  /** Custom fetch implementation (e.g. for testing or a proxy). */
  fetch?: FetchLike;
  /** Extra headers attached to every request. */
  headers?: Record<string, string>;
}

/** Builds an HTTP Basic `Authorization` header value, isomorphically. */
export function basicAuthHeader(username: string, password: string): string {
  return `Basic ${base64Utf8(`${username}:${password}`)}`;
}

/**
 * Base64-encodes a string's UTF-8 bytes, in both the browser and Node.
 *
 * `btoa` operates on Latin-1 code points and throws on characters outside that
 * range, so we encode to UTF-8 bytes first — credentials may contain any
 * Unicode character.
 */
function base64Utf8(value: string): string {
  const bytes = new TextEncoder().encode(value);
  if (typeof Buffer !== "undefined") {
    return Buffer.from(bytes).toString("base64");
  }
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return globalThis.btoa(binary);
}

/** The resolved transport shared by the client and its sub-clients. */
export class Http {
  readonly baseUrl: string;
  private readonly fetchImpl: FetchLike;
  private readonly timeoutMs: number;
  /** Timeout applied to the query-execution endpoints (0 = none). */
  readonly queryTimeoutMs: number;
  private readonly authHeader?: string;
  private readonly extraHeaders: Record<string, string>;

  constructor(options: ClientOptions) {
    const base = options.url.replace(/\/+$/, "");
    const prefix = (options.basePath ?? "").replace(/\/+$/, "");
    const apiPrefix = (options.apiPrefix ?? "").replace(/\/+$/, "");
    this.baseUrl = `${base}${prefix}${apiPrefix}`;
    const fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof fetchImpl !== "function") {
      throw new Error(
        "global fetch is unavailable; pass a `fetch` implementation in ClientOptions (Node < 18).",
      );
    }
    // Bind to `globalThis` so the native `fetch` keeps its receiver. Calling it
    // as a method (`this.fetchImpl(...)`) would otherwise throw "Illegal
    // invocation" in browsers, where `fetch` must run with `this === window`.
    this.fetchImpl = options.fetch ?? fetchImpl.bind(globalThis);
    this.timeoutMs = options.timeoutMs ?? 60_000;
    this.queryTimeoutMs = options.queryTimeoutMs ?? 0;
    this.extraHeaders = options.headers ?? {};
    if (options.username != null && options.password != null) {
      this.authHeader = basicAuthHeader(options.username, options.password);
    }
  }

  /** Whether admin credentials are configured. */
  get authenticated(): boolean {
    return this.authHeader != null;
  }

  /**
   * Issues a request and returns the raw `Response` (after asserting a 2xx
   * status). The caller owns the body — use this for streaming/binary results.
   */
  async fetchRaw(
    method: string,
    path: string,
    init: {
      query?: Record<string, string | number | undefined>;
      json?: unknown;
      /**
       * A raw request body (e.g. a `Blob`/`ArrayBuffer`/`Uint8Array` for binary
       * uploads). Mutually exclusive with `json`; set `Content-Type` via `headers`.
       */
      body?: BodyInit;
      headers?: Record<string, string>;
      signal?: AbortSignal;
      /**
       * Per-request timeout override in ms. Falls back to the client default.
       * Set to 0 to disable (e.g. for large streaming uploads/downloads).
       */
      timeoutMs?: number;
    } = {},
  ): Promise<Response> {
    const url = this.buildUrl(path, init.query);
    const headers: Record<string, string> = { ...this.extraHeaders, ...init.headers };
    if (this.authHeader) headers["Authorization"] = this.authHeader;

    let body: BodyInit | undefined;
    if (init.json !== undefined) {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(init.json);
    } else if (init.body !== undefined) {
      body = init.body;
    }

    const { signal, clearTimer, detach, listens, timedOut } = this.withTimeout(init.signal, init.timeoutMs);
    let res: Response;
    try {
      res = await this.fetchImpl(url, { method, headers, body, signal });
    } catch (err) {
      detach();
      // Our internal controller aborted the request: classify why.
      if (signal.aborted) {
        if (timedOut()) throw new TimeoutError(url, err);
        throw err; // external cancellation — preserve the caller's AbortError/reason
      }
      throw new ConnectionError(url, err);
    } finally {
      clearTimer();
    }

    if (!res.ok) {
      const text = await res.text().catch(() => "");
      detach();
      throw new ApiError(res.status, decodeErrorBody(text), url);
    }
    // Keep the caller's abort attached: it must still cancel the body after the headers.
    return listens ? detachAtBodyEnd(res, detach) : res;
  }

  /** Issues a request and decodes the JSON response body. */
  async fetchJson<T>(
    method: string,
    path: string,
    init: Parameters<Http["fetchRaw"]>[2] = {},
  ): Promise<T> {
    const res = await this.fetchRaw(method, path, init);
    return (await res.json()) as T;
  }

  private buildUrl(path: string, query?: Record<string, string | number | undefined>): string {
    const url = new URL(`${this.baseUrl}${path}`);
    if (query) {
      for (const [key, value] of Object.entries(query)) {
        if (value !== undefined) url.searchParams.set(key, String(value));
      }
    }
    return url.toString();
  }

  /**
   * Composes the request's abort signal: the configured timeout plus any
   * caller-supplied signal. Returns `timedOut()` so the caller can tell a
   * timeout abort apart from an external cancellation (the abort reason is not
   * reliably propagated across runtimes, so we track it explicitly).
   *
   * `clearTimer()` stops the timeout. `detach()` stops the forwarding of the
   * caller's abort; skip it while the caller still reads the body. Where
   * `AbortSignal.any` exists, no listener is added and `detach()` does nothing.
   * `listens` tells if a listener is on the caller's signal.
   */
  private withTimeout(
    external?: AbortSignal,
    timeoutOverrideMs?: number,
  ): {
    signal: AbortSignal;
    clearTimer: () => void;
    detach: () => void;
    listens: boolean;
    timedOut: () => boolean;
  } {
    const controller = new AbortController();
    let timedOut = false;

    // AbortSignal.any follows the caller's signal for the body lifetime and leaves no listener behind.
    const combine = external != null && typeof AbortSignal.any === "function";

    // Fallback for runtimes without AbortSignal.any (Node 18): forward the abort, preserving its reason.
    const onExternalAbort = () => controller.abort(external?.reason);
    let listens = false;
    if (external && !combine) {
      if (external.aborted) controller.abort(external.reason);
      else {
        external.addEventListener("abort", onExternalAbort, { once: true });
        listens = true;
      }
    }

    const timeoutMs = timeoutOverrideMs ?? this.timeoutMs;
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        timedOut = true;
        controller.abort(new DOMException("Request timed out", "TimeoutError"));
      }, timeoutMs);
    }

    const clearTimer = () => {
      if (timer !== undefined) clearTimeout(timer);
    };
    const detach = () => external?.removeEventListener("abort", onExternalAbort);
    const signal = combine ? AbortSignal.any([external, controller.signal]) : controller.signal;
    return { signal, clearTimer, detach, listens, timedOut: () => timedOut };
  }
}

/**
 * Returns `res` with a body that calls `detach()` when it ends, fails or is
 * cancelled. Used only without `AbortSignal.any`, so the listener on the
 * caller's signal does not outlive the request.
 */
function detachAtBodyEnd(res: Response, detachListener: () => void): Response {
  if (!res.body) {
    detachListener();
    return res;
  }
  let detached = false;
  const detach = () => {
    if (detached) return;
    detached = true;
    detachListener();
  };
  const reader = res.body.getReader();
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const chunk = await reader.read();
        if (chunk.done) {
          detach();
          controller.close();
        } else {
          controller.enqueue(chunk.value);
        }
      } catch (err) {
        detach();
        controller.error(err);
      }
    },
    cancel(reason) {
      detach();
      return reader.cancel(reason);
    },
  });
  const wrapped = new Response(body, {
    status: res.status,
    statusText: res.statusText,
    headers: res.headers,
  });
  // The constructor drops the URL; keep it for callers that read it.
  Object.defineProperty(wrapped, "url", { value: res.url });
  return wrapped;
}

/**
 * Beacon returns query errors as a JSON-encoded string (`"some message"`).
 * Unwrap that to the bare message when possible; otherwise return as-is.
 */
function decodeErrorBody(text: string): string {
  try {
    const parsed: unknown = JSON.parse(text);
    if (typeof parsed === "string") return parsed;
  } catch {
    /* not JSON; fall through */
  }
  return text;
}
