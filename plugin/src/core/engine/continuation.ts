import { Transform, type Readable } from "node:stream";
import zlib from "node:zlib";

// Only retain short IDs between requests. Never store arguments or results in the guard.
type Item = Record<string, unknown>;
type Calls = Map<string, string>;
const valid = (v: unknown): v is string => typeof v === "string" && /^[A-Za-z0-9_.:-]{1,256}$/.test(v);

export function toolHistory(input: unknown) {
  if (!Array.isArray(input)) return;
  const seen = new Set<string>();
  const pending = new Map<string,string>();
  const results = new Map<string,string>();
  for (const item of input) {
    if (!item || typeof item !== "object") return;
    const id = item.call_id;
    if (id === undefined) continue;
    if (!valid(id) || seen.size >= 8192) return;
    if (item.type === "function_call" || item.type === "custom_tool_call") {
      if (seen.has(id)) return;
      pending.set(id, item.type);
    } else if (pending.has(id) && item.type === pending.get(id) + "_output" && item.output != null) {
      results.set(id, pending.get(id)!);
      pending.delete(id);
    } else if (results.has(id) || pending.has(id)) return;
    seen.add(id);
  }
  return { seen, results };
}

export type Fence = { until: number; calls?: Calls };
export function provesProgress(fence: Fence, history: ReturnType<typeof toolHistory>) {
  if (!history || !fence.calls?.size) return false;
  for (const [id, type] of fence.calls) if (history.results.get(id) !== type) return false;
  return true;
}

// Codex can stop reading as soon as a complete SSE event arrives. HTTP close alone
// cannot prove success. Bound individual events even for large streamed payloads.
export function responseEvents(history: ReturnType<typeof toolHistory>, onTool: (calls: Calls) => void, trace?: {proof?: string}, requireStart = false) {
  let completed = false;
  let name = "", data = "", line = "";
  let overflow = false;
  const limit = 256 * 1024;
  // Some SSE providers omit the ID on response.created. A valid terminal
  // event can still complete a clean stream, but cannot prove a lost reply.
  let created = false;
  let started: string | undefined;
  let itemResponseId: string | undefined;
  let conflict = false;
  const items: Calls = new Map();
  function collect(calls: Calls, item: Item) {
    if (item?.type !== "function_call" && item?.type !== "custom_tool_call") return;
    const id = item.call_id;
    if (!valid(id) || history?.seen.has(id) || calls.has(id) || calls.size >= 32 ||
        (item.status != null && item.status !== "completed")) { conflict = true; return; }
    calls.set(id, item.type);
  }
  function dispatch() {
    if (completed) return;
    if (["response.failed","response.incomplete","error"].includes(name)) conflict = true;
    if (name && !["response.created","response.output_item.done","response.completed"].includes(name)) return;
    if (overflow) { conflict = true; return; }
    if (!data) return;
    let e;
    try { e = JSON.parse(data); } catch { conflict = true; return; }
    if (name && name !== e?.type) { conflict = true; return; }
    const response = e?.response;
    if (e?.type === "response.created") {
      if (created || (response !== undefined && (!response || typeof response !== "object" || Array.isArray(response))) ||
          (response?.id !== undefined && !valid(response.id))) conflict = true;
      else started = response?.id;
      created = true;
      return;
    }
    if (e?.type === "response.output_item.done") {
      if (!created) conflict = true;
      if (e.response_id != null) {
        if (!valid(e.response_id) || (itemResponseId && itemResponseId !== e.response_id)) conflict = true;
        else itemResponseId = e.response_id;
      }
      collect(items, e.item);
      return;
    }
    if (["response.failed","response.incomplete","error"].includes(e?.type)) conflict = true;
    if (e?.type !== "response.completed") return;
    if (trace) trace.proof = "invalid-terminal";
    if ((requireStart && !created) || !valid(response?.id) || response.status !== "completed" || response.error != null ||
        (started && started !== response.id) || (itemResponseId && itemResponseId !== response.id)) { conflict = true; return; }
    completed = true;
    const calls: Calls = new Map();
    if (Array.isArray(response.output)) for (const item of response.output) collect(calls,item);
    else if (response.output != null) conflict = true;
    // Streamed calls need a matching response.created and response.completed.
    // An explicit terminal list of calls must agree with the streamed list.
    if (items.size && calls.size && (calls.size !== items.size ||
        [...items].some(([id,type])=>calls.get(id)!==type))) conflict = true;
    const unlinked = created && !started;
    if (trace) trace.proof = !history ? "history" : conflict ? "conflict" : unlinked ? "no-proof" :
      calls.size ? "terminal" : items.size ? "streamed" : "no-call";
    if (history && !conflict && !unlinked && (calls.size || items.size)) onTool(calls.size ? calls : items);
  }
  return {
    push(chunk: Buffer) {
      for (let start = 0; start < chunk.length && !completed;) {
        const end = chunk.indexOf(10, start);
        const stop = end < 0 ? chunk.length : end;
        // latin1 preserves ASCII syntax and IDs across arbitrary byte splits.
        if (stop - start + line.length + data.length > limit) overflow = true;
        if (!overflow) line += chunk.toString("latin1", start, stop);
        else if (stop > start && !(stop === start + 1 && chunk[start] === 13)) line = "#";
        if (end < 0) break;
        if (line.endsWith("\r")) line = line.slice(0,-1);
        if (!line) {
          dispatch();
          overflow = false;
          name = data = "";
        } else if (line.startsWith("event:")) name = line.slice(6).trim();
        else if (line.startsWith("data:")) data += line.slice(5) + "\n";
        line = "";
        start = end + 1;
      }
    },
    interrupted: () => !completed || conflict,
    invalidate: () => {
      conflict = true;
      if (trace) trace.proof = "conflict";
    },
  };
}

// Inspect a compressed stream without changing its bytes or headers. Apply
// backpressure to the source and wait for checksum validation before EOF.
export function inspectEncodedSSE(source: Readable, coding: string, events: ReturnType<typeof responseEvents>, contentLength?: number) {
  const decoder = coding === "gzip" || coding === "x-gzip" ? zlib.createGunzip()
    : coding === "br" ? zlib.createBrotliDecompress()
    : coding === "zstd" ? zlib.createZstdDecompress()
    : coding === "deflate" ? zlib.createInflate() : null;
  if (!decoder) return source; // No decoded terminal event, so fail closed.

  let decodedBytes = 0;
  let wireBytes = 0;
  let flushing = false;
  let pending: (() => void) | undefined;
  const release = () => {
    const done = pending;
    pending = undefined;
    done?.();
  };
  const abandon = () => {
    events.invalidate();
    decoder.destroy();
    release();
  };
  decoder.on("error", abandon);
  // Some codecs end their readable side early on trailing garbage. Waiting
  // for another end in flush would stall both the client and the guard.
  decoder.once("end", () => {
    if (!flushing || decoder.bytesWritten !== wireBytes) abandon();
    else release();
  });
  decoder.on("data", (chunk: Buffer) => {
    decodedBytes += chunk.length;
    if (decodedBytes > 128 * 1024 * 1024) abandon();
    else events.push(chunk);
  });
  const wire = new Transform({
    transform(chunk, _encoding, next) {
      if (flushing) abandon();
      if (decoder.destroyed) return next(null, chunk);
      pending = () => next(null, chunk);
      wireBytes += chunk.length;
      // A client with Content-Length need not wait for EOF. Finish checking
      // the trailer before releasing that last chunk to the client.
      if (wireBytes === contentLength) {
        flushing = true;
        decoder.end(chunk);
      } else decoder.write(chunk, release);
    },
    flush(next) {
      if (flushing || decoder.destroyed) return next();
      flushing = true;
      pending = next;
      decoder.end();
    },
  });
  wire.once("close", () => decoder.destroy());
  source.once("error", error => wire.destroy(error));
  return source.pipe(wire);
}
