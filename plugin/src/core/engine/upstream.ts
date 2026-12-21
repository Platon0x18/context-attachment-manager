// Purpose: v0.12 — how a request reaches its service, whatever the platform (docs/design.md section 4).
// Over HTTP/2 when the service speaks it: connections stay open and the requests to one service share them, and each
// connection sends a PING every 15 s. A proxy may end connections that carry nothing for a while: the user's ended
// them after 60 s (2026-11-22, some routes after 20 s), and an image being generated sends nothing until it is done,
// so 2 in 3 image requests were cut in a month; a conversation request thinking quietly for a minute was cut too.
// Reusing a connection also saves the TLS handshake every request used to pay (~0.3 s through that proxy).
// Over a new HTTP/1.1 connection, as before, when the service answers the HTTP/2 offer with HTTP/1.1, for plain-HTTP
// routes, and with CAM_UPSTREAM_H2=0. A request that certainly never reached the service (no connection could be
// made, the service refused the stream, or CAM still holds part of a fixed-length Codex upload) can be retried within
// a short setup budget. Any other failure goes back to the client, which has
// its own retries.
// Input: where to send (host, port, TLS or not, outbound proxy) and the request (method, path, headers, whole body).
// Output: the answer's status, headers and body stream, and how it went (protocol, connection reused, setup time,
// retries).

import { setTimeout as sleep } from "node:timers/promises";
import { spawn, type ChildProcess } from "node:child_process";
import http from "node:http";
import http2 from "node:http2";
import type net from "node:net";
import { PassThrough, type Readable } from "node:stream";
import type tls from "node:tls";
import { AdaptiveUpload } from "./adaptive.ts";
import { connectUpstream, HOP_BY_HOP } from "./transport.ts";

// An idle Mac can suspend both the response stream and concurrent uploads.
// Hold one idle-only assertion while guarded Codex requests are in flight.
// Never keep the display awake or change system preferences. The OS also
// releases the assertion on engine exit. Bound each request in case it hangs.
let assertion: ChildProcess | undefined;
let holders = 0;
export function holdIdleSleep() {
  if (!assertion) {
    try {
      const child = spawn("/usr/bin/caffeinate", ["-i", "-w", String(process.pid)], {stdio:"ignore", env:{}});
      assertion = child;
      const forget = () => { if (assertion === child) assertion = undefined; };
      child.once("error", forget);
      child.once("exit", forget);
      child.unref();
    } catch { /* Power management is best effort and must never block forwarding. */ }
  }
  holders++;
  let released = false;
  function release() {
    if (released) return;
    released = true;
    clearTimeout(limit);
    if (--holders === 0) {
      const child = assertion;
      assertion = undefined;
      child?.kill();
    }
  }
  const limit = setTimeout(release, 30 * 60_000);
  limit.unref();
  return release;
}

export type Via = { host: string; port: number } | null;
export type Target = { host: string; port: number; secure: boolean; via: Via };
// headers: as the engine forwards them, `host` included; body: the whole body, or null when the request has none.
export type Outgoing = { method: string; path: string; headers: Record<string, string | string[]>; body: Buffer | null };
export type Answer = {
  status: number; headers: Record<string, string | string[]>; body: Readable;
  proto: "h2" | "http/1.1"; reused: boolean; connectMs: number; retries: number;
  // Stops the request: the client went away.
  cancel: () => void;
};

const { NGHTTP2_CANCEL, NGHTTP2_NO_ERROR, NGHTTP2_REFUSED_STREAM, HTTP2_HEADER_STATUS } = http2.constants;
const number = (value: string | undefined, fallback: number) => (Number(value) > 0 ? Number(value) : fallback);
export const H2_ENABLED = process.env.CAM_UPSTREAM_H2 !== "0";
// The shortest cut seen was 20 s of nothing; the tests set shorter times.
const PING_MS = number(process.env.CAM_H2_PING_MS, 15_000);
// A connection no request has used for this long is closed.
const IDLE_MS = number(process.env.CAM_H2_IDLE_MS, 5 * 60_000);
// No PING answered for this long while requests are open on it: the connection is dead, and its requests fail now
// instead of waiting for the operating system to notice.
const SILENT_MS = number(process.env.CAM_H2_SILENT_MS, 120_000);
const MAX_CONNECTIONS = 4;
// Requests open on one connection before another connection to the same service is opened.
const SHARE_UP_TO = 8;
// Headers HTTP/2 does not allow (RFC 9113, 8.2.2) besides the hop-by-hop ones.
const NOT_IN_H2 = new Set(["http2-settings"]);

type Pooled = { session: http2.ClientHttp2Session; active: number; idleSince: number; heard: number; closing: boolean };
const pools = new Map<string, Pooled[]>();
// Services that answered an HTTP/2 offer with HTTP/1.1: offered again after a while.
const http1Until = new Map<string, number>();

type Retryable = Error & { retryable?: boolean };
const retryable = (error: unknown): Retryable => Object.assign(error instanceof Error ? error : new Error(String(error)), { retryable: true });

const keyOf = (target: Target) => `${target.host}:${target.port}|${target.via ? `${target.via.host}:${target.via.port}` : "direct"}`;
export const authorityOf = (target: Pick<Target, "host" | "port" | "secure">) => {
  const host = target.host.includes(":") ? `[${target.host}]` : target.host;
  return target.port !== (target.secure ? 443 : 80) ? `${host}:${target.port}` : host;
};

const transient = new Set(["EAI_AGAIN", "ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "EHOSTUNREACH", "ENETUNREACH", "ENETDOWN", "EPIPE"]);

// This proof can only be created by the HTTP/1 writer before the last
// chunk is handed to Node. A missing finish event alone proves nothing.
class IncompleteUpload extends Error {
  readonly code: string;
  readonly withheld: number;
  constructor(code: string, withheld: number) {
    super("Connection lost before the complete request body was submitted");
    this.code = code;
    this.withheld = withheld;
  }
}

// An incomplete upload can fail long after the initial dial budget ran out.
// Allow just one fresh connection budget in that case, never a third upload.
async function withRetry<T>(signal: AbortSignal, attempt: (retry: number, timeout: number) => Promise<T>, budget = 8000): Promise<T> {
  let deadline = performance.now() + budget, restarted = false;
  let last: unknown;
  for (let retry = 0; ; retry++) {
    signal.throwIfAborted();
    const remaining = Math.floor(deadline - performance.now());
    if (remaining <= 0) throw last;
    try {
      return await attempt(retry, Math.min(3000, remaining));
    } catch (error) {
      const delay = Math.floor(Math.min(2000, 250 * 2 ** retry) * (0.8 + Math.random() * 0.4));
      if (error instanceof IncompleteUpload) {
        if (restarted || !transient.has(error.code)) throw error;
        restarted = true;
        deadline = performance.now() + budget;
      } else if (!(error as Retryable)?.retryable) throw error;
      if (retry >= 6 + Math.ceil(Math.max(0, budget - 8000) / 1500) || signal.aborted || performance.now() + delay >= deadline) throw error;
      last = error;
      await sleep(delay, undefined, { signal });
    }
  }
}

async function dial(target: Target, signal: AbortSignal, h2: boolean, timeout: number, trace?: SetupTrace) {
  try {
    return await connectUpstream(target.via, target.host, signal, target.port, target.secure, h2 ? ["h2", "http/1.1"] : ["http/1.1"], timeout, trace ? step => { trace.phase = step; } : undefined);
  } catch (error) {
    if (transient.has((error as NodeJS.ErrnoException).code ?? "")) throw retryable(error);
    throw error;
  }
}

// Retry only the dial. No Upgrade bytes or WebSocket frames have been forwarded yet.
export function connectWebSocket(target: Target, signal: AbortSignal) {
  return withRetry(signal, (_, timeout) => dial(target, signal, false, timeout));
}

// Per-request counters only. Never retain an Error, body, host or headers here.
const policy = new AdaptiveUpload();
export type SetupTrace = {
  incompleteUploads?: number; withheldBytes?: number;
  idlePings?: number; idleMs?: number;
  limit?: number; sentBytes?: number; writeMs?: number; protocol?: "http/1.1" | "h2";
  media?: string; proof?: string; choice?: "normal" | "size" | "cooldown" | "image" | "dedicated"; attempts: number; stage: "connect" | "dispatch" | "headers" | "refused"; lastFailure?: string; budget?: number; phase?: string; failedAt?: string; proxy?: boolean };

export function sendUpstream(target: Target, out: Outgoing, signal: AbortSignal, trace?: SetupTrace): Promise<Answer> {
  const key = keyOf(target);
  if (trace) {
    trace.sentBytes = out.body?.length ?? 0;
    if (trace.choice !== "image" && trace.choice !== "dedicated" && trace.limit && target.secure && H2_ENABLED) trace.choice = policy.choose(key, trace.sentBytes, trace.limit);
  }
  const failure = () => {
    if (!trace?.limit || signal.aborted || trace.protocol !== "h2") return;
    if (policy.reset(key)) {
      // Drain shared sessions without cancelling any other turn.
      for (const pooled of pools.get(key) ?? []) {
        pooled.closing = true;
        if (!pooled.active && !pooled.session.destroyed) pooled.session.close();
      }
    }
  };
  return withRetry(signal, async (retries, timeout) => {
    if (trace) { trace.writeMs = undefined; trace.protocol = undefined; trace.attempts++; trace.stage = "connect"; trace.proxy = !!target.via; }
    try {
      const answer = await sendOnce(target, out, signal, retries === 0, timeout, trace);
      if (trace) { trace.stage = "headers"; trace.phase = "stream"; }
      if (trace?.limit && answer.proto === "h2") answer.body.once("error", failure);
      return { ...answer, retries };
    } catch (error) {
      if (trace) {
        const code = (error as NodeJS.ErrnoException)?.code ?? "";
        if (!(error as Retryable)?.retryable) failure();
        if ((error as Retryable)?.retryable && trace.stage !== "connect") trace.stage = "refused";
        if (error instanceof IncompleteUpload) {
          trace.stage = "refused";
          trace.incompleteUploads = (trace.incompleteUploads ?? 0) + 1;
          trace.withheldBytes = error.withheld;
        }
        trace.failedAt = trace.phase;
        const reset = (error as { reset?: string })?.reset;
        if (reset && ["H2_INTERNAL_ERROR","H2_PROTOCOL_ERROR","H2_ENHANCE_YOUR_CALM"].includes(reset)) {
          trace.failedAt = "HTTP/2";
          trace.lastFailure = reset;
        } else trace.lastFailure = transient.has(code) || ["ENOTFOUND","CERT_HAS_EXPIRED","ERR_TLS_CERT_ALTNAME_INVALID"].includes(code) ? code : "other";
      }
      throw error;
    }
  }, trace?.budget);
}

async function sendOnce(target: Target, out: Outgoing, signal: AbortSignal, reuse: boolean, timeout: number, trace?: SetupTrace): Promise<Omit<Answer, "retries">> {
  const key = keyOf(target);
  const now = Date.now();
  const h1Until = http1Until.get(key) ?? 0;
  if (h1Until > 0 && h1Until <= now) http1Until.delete(key);
  const h2 = H2_ENABLED && target.secure && h1Until <= now && (!trace?.choice || trace.choice === "normal");
  if (h2 && reuse) {
    const pooled = pick(key);
    if (pooled) {
      if (trace) { trace.stage = "dispatch"; trace.phase = "request"; }
      return onHttp2(pooled, target, out, signal, true, 0, trace);
    }
  }
  const started = Date.now();
  const socket = await dial(target, signal, h2, timeout, trace);
  if (signal.aborted) { socket.destroy(); signal.throwIfAborted(); }
  if (trace) { trace.stage = "dispatch"; trace.phase = "request"; }
  const connectMs = Date.now() - started;
  if (h2 && (socket as tls.TLSSocket).alpnProtocol === "h2") return onHttp2(adopt(key, target, socket), target, out, signal, false, connectMs, trace);
  if (h2) {
    if (http1Until.size >= 64) {
      const cutoff = Date.now();
      for (const [entryKey, until] of http1Until) if (until <= cutoff) http1Until.delete(entryKey);
      if (http1Until.size >= 64) http1Until.delete(http1Until.keys().next().value!);
    }
    http1Until.set(key, Date.now() + 10 * 60_000);
  }
  return onHttp1(socket, target, out, signal, connectMs, trace);
}

const usable = (pooled: Pooled) => !pooled.closing && !pooled.session.closed && !pooled.session.destroyed;

function pick(key: string): Pooled | null {
  const pool = (pools.get(key) ?? []).filter(usable);
  if (!pool.length) {
    pools.delete(key);
    return null;
  }
  pools.set(key, pool);
  const best = pool.reduce((a, b) => (b.active < a.active ? b : a));
  const limit = Math.min(best.session.remoteSettings?.maxConcurrentStreams ?? 100, 100);
  if (best.active >= limit || (best.active >= SHARE_UP_TO && pool.length < MAX_CONNECTIONS)) return null;
  return best;
}

// An HTTP/2 connection over a socket that has just agreed on h2: into the pool, unless the pool is full, in which
// case it serves the request that opened it and then closes.
function adopt(key: string, target: Target, socket: net.Socket): Pooled {
  const session = http2.connect(`https://${authorityOf(target)}`, {
    createConnection: () => socket,
    // Large receive windows: with HTTP/2's default 64 KB a 3 MB image would take dozens of round trips to arrive.
    settings: { enablePush: false, initialWindowSize: 8 << 20 },
    maxSessionMemory: 64,
  });
  const pooled: Pooled = { session, active: 0, idleSince: Date.now(), heard: Date.now(), closing: false };
  // A broken connection ends its requests with their own errors; the connection's error needs no handling of its own.
  session.on("error", () => {});
  session.once("connect", () => { try { session.setLocalWindowSize(32 << 20); } catch { /* the default window still works */ } });
  session.once("goaway", () => { pooled.closing = true; });
  const timer = setInterval(() => {
    if (session.closed || session.destroyed || session.connecting) return;
    if (pooled.active === 0 && Date.now() - pooled.idleSince > IDLE_MS) { pooled.closing = true; session.close(); return; }
    if (pooled.active > 0 && Date.now() - pooled.heard > SILENT_MS) { session.destroy(new Error("upstream connection went silent")); return; }
    try { session.ping((error) => { if (!error) pooled.heard = Date.now(); }); } catch { /* closing */ }
  }, PING_MS);
  timer.unref();
  session.once("close", () => {
    clearInterval(timer);
    const pool = pools.get(key);
    if (pool) {
      const remaining = pool.filter((other) => other !== pooled && usable(other));
      if (remaining.length) pools.set(key, remaining);
      else pools.delete(key);
    }
  });
  const pool = (pools.get(key) ?? []).filter(usable);
  if (pool.length >= MAX_CONNECTIONS) pooled.closing = true;
  else pools.set(key, [...pool, pooled]);
  return pooled;
}

function onHttp2(pooled: Pooled, target: Target, out: Outgoing, signal: AbortSignal, reused: boolean, connectMs: number, trace?: SetupTrace): Promise<Omit<Answer, "retries">> {
  if (trace) trace.protocol = "h2";
  const headers: http2.OutgoingHttpHeaders = { ":method": out.method, ":path": out.path, ":scheme": "https", ":authority": String(out.headers.host ?? authorityOf(target)) };
  for (const [name, value] of Object.entries(out.headers)) if (!HOP_BY_HOP.has(name) && !NOT_IN_H2.has(name)) headers[name] = value;
  let stream: http2.ClientHttp2Stream;
  // The connection would not take a new request (it is closing): nothing was sent.
  try { stream = pooled.session.request(headers, { endStream: !out.body?.length }); } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code !== "ERR_HTTP2_GOAWAY_SESSION" && code !== "ERR_HTTP2_INVALID_SESSION") return Promise.reject(error);
    pooled.closing = true;
    if (!pooled.active) pooled.session.close();
    return Promise.reject(retryable(error));
  }
  if (!pooled.active) pooled.heard = Date.now(); // Exclude time spent idle.
  pooled.active++;
  const cancel = () => { if (!stream.closed) stream.close(NGHTTP2_CANCEL); };
  signal.addEventListener("abort", cancel, { once: true });
  stream.on("error", () => {});
  stream.once("close", () => {
    signal.removeEventListener("abort", cancel);
    pooled.active--;
    pooled.idleSince = Date.now();
    if (pooled.closing && pooled.active === 0 && !pooled.session.closed) pooled.session.close();
  });
  return new Promise((resolve, reject) => {
    let started = false;
    stream.once("headers", () => { started = true; });
    stream.once("response", (received) => {
      started = true;
      pooled.heard = Date.now();
      const back: Record<string, string | string[]> = {};
      for (const [name, value] of Object.entries(received)) if (!name.startsWith(":") && value !== undefined && !HOP_BY_HOP.has(name)) back[name] = value as string | string[];
      // When the connection under a stream dies, Node ends the stream's body as if it were complete (checked
      // 2026-11-22): the close code then says CANCEL, or NO_ERROR when the server had announced it was closing the
      // connection. What differs is that at the end of a complete answer Node still holds the stream's state, and it is
      // already gone when the connection died; with a content-length, the bytes counted say it too. So the body handed
      // on ends only for a complete answer; otherwise it breaks off, and the client sees a broken answer instead of a cut
      // one passed off as whole.
      const body = new PassThrough();
      body.on("error", () => {});
      let bytes = 0;
      let endedWithState = false;
      stream.on("data", (chunk: Buffer) => { pooled.heard = Date.now(); bytes += chunk.length; });
      stream.once("end", () => { endedWithState = Object.keys(stream.state ?? {}).length > 0; });
      stream.pipe(body, { end: false });
      const status = Number(received[HTTP2_HEADER_STATUS]);
      const declared = out.method !== "HEAD" && status !== 204 && status !== 304 && back["content-length"] !== undefined ? Number(back["content-length"]) : NaN;
      stream.once("close", () => {
        const whole = Number.isFinite(declared) ? bytes === declared : endedWithState;
        if (stream.rstCode === NGHTTP2_NO_ERROR && stream.readableEnded && whole) body.end();
        else body.destroy(new Error(`upstream answer broke off (HTTP/2 code ${stream.rstCode}, ${bytes} bytes)`));
      });
      resolve({ status, headers: back, body, proto: "h2", reused, connectMs, cancel });
    });
    // A refused stream (also one past the last a closing connection accepted) never reached the service.
    const failed = (error: Error) => {
      if (!started && stream.rstCode === NGHTTP2_REFUSED_STREAM) return reject(retryable(error));
      const reset = new Map([
        [http2.constants.NGHTTP2_INTERNAL_ERROR, "H2_INTERNAL_ERROR"],
        [http2.constants.NGHTTP2_PROTOCOL_ERROR, "H2_PROTOCOL_ERROR"],
        [http2.constants.NGHTTP2_ENHANCE_YOUR_CALM, "H2_ENHANCE_YOUR_CALM"],
      ]).get(stream.rstCode);
      reject(reset ? Object.assign(error, { reset }) : error);
    };
    stream.once("error", failed);
    stream.once("close", () => failed(new Error(`upstream closed the request (HTTP/2 code ${stream.rstCode ?? "none"})`)));
    if (out.body?.length) {
      trackWrite(stream,trace);
      stream.end(out.body);
    }
  });
}

// Local write completion only. This is not an acknowledgement from the provider.
function trackWrite(writer: http.ClientRequest | http2.ClientHttp2Stream, trace?: SetupTrace) {
  if (!trace?.sentBytes) return;
  const start = performance.now(), attempt = trace.attempts;
  writer.once("finish", () => {
    if (trace.attempts === attempt) trace.writeMs = Math.max(1, Math.round(performance.now()-start));
  });
}

function onHttp1(socket: net.Socket, target: Target, out: Outgoing, signal: AbortSignal, connectMs: number, trace?: SetupTrace): Promise<Omit<Answer, "retries">> {
  return new Promise((resolve, reject) => {
    let withheld = 0, stopped = false;
    // No `agent` option: with agent:false Node ignores createConnection and dials the host directly.
    const outbound = http.request({ host: target.host, method: out.method, path: out.path, headers: out.headers, createConnection: () => socket }, (answer) => {
      stopped = true;
      const back: Record<string, string | string[]> = {};
      for (const [name, value] of Object.entries(answer.headers)) if (value !== undefined && !HOP_BY_HOP.has(name)) back[name] = value;
      answer.on("error", () => {});
      resolve({ status: answer.statusCode ?? 0, headers: back, body: answer, proto: "http/1.1", reused: false, connectMs, cancel: () => outbound.destroy() });
    });
    outbound.on("error", (error: NodeJS.ErrnoException) => {
      const incomplete = !stopped && withheld > 0 && !signal.aborted && socket.bytesRead === 0;
      stopped = true;
      if (!incomplete) return reject(error);
      outbound.destroy();
      reject(new IncompleteUpload(error.code ?? "", withheld));
    });
    const cancel = () => outbound.destroy();
    signal.addEventListener("abort", cancel, { once: true });
    outbound.once("close", () => signal.removeEventListener("abort", cancel));
    if (trace) trace.protocol = "http/1.1";
    trackWrite(outbound, trace);
    const body = out.body;
    const chunk = 64 * 1024;
    if (!trace || trace.choice === "image" || out.method !== "POST" || !/\/responses(?:\?|$)/.test(out.path) ||
        !body || body.length <= chunk || outbound.getHeader("content-length") !== String(body.length) ||
        outbound.hasHeader("transfer-encoding") || outbound.hasHeader("expect")) {
      outbound.end(body ?? undefined);
      return;
    }
    // Keep unscheduled bytes in CAM. Once end() is called the provider
    // might receive everything, even if the socket immediately fails.
    let offset = 0;
    trace.phase = "upload";
    const writeNext = (error?: Error | null) => {
      if (error || stopped || signal.aborted || outbound.destroyed) return;
      const start = offset;
      offset = Math.min(start + chunk, body.length);
      withheld = body.length - offset;
      if (withheld > 0) {
        outbound.write(body.subarray(start, offset), writeNext);
      } else {
        trace.phase = "request";
        outbound.end(body.subarray(start));
      }
    };
    writeNext();
  });
}

// Tests: the open connections, and closing them all.
export const openConnections = () => [...pools.values()].reduce((sum, pool) => sum + pool.filter(usable).length, 0);
export function closeConnections(): void {
  for (const pool of pools.values()) for (const pooled of pool) pooled.session.destroy();
  pools.clear();
  http1Until.clear();
}
