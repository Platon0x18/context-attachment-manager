import { Transform, type Readable } from "node:stream";
import zlib from "node:zlib";
import { createHash } from "node:crypto";

// Only retain bounded fingerprints and short IDs between requests. Never store arguments or results in the guard.
type Item = Record<string, unknown>;
type Calls = Map<string, string>;
const valid = (v: unknown): v is string => typeof v === "string" && /^[A-Za-z0-9_.:-]{1,256}$/.test(v);

type Marker = { id?: string; digest: string };
type Checkpoint = { window: number; marker: Marker };

// A window change alone says nothing about delivery. Keep a bounded in-memory
// fingerprint of the opaque item. Codex may omit the item id on the next POST.
function markerOf(item: Item): Marker | undefined {
  const data = item.encrypted_content;
  if (typeof data !== "string" || !data.length || data.length > 256 * 1024 ||
      (item.id !== undefined && !valid(item.id)) ||
      (item.status != null && item.status !== "completed")) return;
  return { id: item.id as string | undefined, digest: createHash("sha256").update(data).digest("hex") };
}

function matches(a: Marker, b: Marker): boolean {
  return a.digest === b.digest && (!a.id || !b.id || a.id === b.id);
}

function windowNumber(thread?: string | null, header?: string | null): number | undefined {
  if (!valid(thread) || typeof header !== "string" || !header.startsWith(thread + ":")) return;
  const n = header.slice(thread.length + 1);
  if (/^(0|[1-9][0-9]{0,9})$/.test(n)) return Number(n);
}

// Codex 0.179 turn/steer closes a live response, then appends previously
// emitted items and a fresh user message to the SAME turn. A changed body,
// new ID, elapsed time or client close alone is never a continuation proof.
type ImageKey = (part: object) => {contentId: string; mime: string | null} | undefined;
type Prefix = { window: number; count: number; digest: string };
type Native = { turn: string; start: number; required: boolean };
type Steer = Prefix & { native?: Native; outputs: string[]; afterResult?: string; since?: number; afterCheckpoint?: boolean };
const userId = /^msg_[a-f0-9]{8}-[a-f0-9]{4}-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;

function userText(item?: Item) {
  return !!item && item.type === "message" && item.role === "user" && valid(item.id) && userId.test(item.id) &&
    item.call_id == null && Array.isArray(item.content) && item.content.length === 1 &&
    item.content[0]?.type === "input_text" && typeof item.content[0].text === "string" && !!item.content[0].text.trim();
}

// The local Codex client stamps user items with UUIDv7. In a stream
// interrupted before any complete marker, require a new ID minted during
// this request, in addition to the exact prefix, turn, window and SSE checks.
function freshUser(prior: Steer, id: string) {
  if (prior.since === undefined) return prior.outputs.length > 0 ||
    (!!prior.afterResult && id.slice(4) > prior.afterResult);
  const ms = Number.parseInt(id.slice(4,12) + id.slice(13,17),16);
  return ms >= prior.since && ms <= Date.now();
}

// Native OpenAI requests can end at configuration_update or a delivered
// compacted window. These are part of the immutable prefix, never user input.
function userAnchor(item?: Item) {
  return userText(item) || (!!item && item.type === "message" && item.role === "user" &&
    valid(item.id) && userId.test(item.id) && item.call_id == null && Array.isArray(item.content) &&
    item.content.length > 0 && item.content.every(p => p?.type === "input_text" || p?.type === "input_image"));
}

// With OpenAI wire metadata the successor itself can prove the user
// intervened. Codex may close before response.created, between SSE bytes,
// or enqueue several inputs together. Require the same local turn, a new
// UUIDv7 and client timestamp per item, and explicit user provenance.
// Never accept a replacement input, a tool result, or a new ID alone.
function nativeMessages(input: Item[], first: number, proof: Native) {
  if (first >= input.length || input.length - first > 32) return false;
  const now = Date.now();
  for (let i = first; i < input.length; i++) {
    const item = input[i];
    if (!userAnchor(item) || !valid(item.id)) return false;
    const meta = item.internal_chat_message_metadata_passthrough as Item | undefined;
    if (!meta || meta.turn_id !== proof.turn || typeof meta.create_time !== "number") return false;
    const created = Math.floor(meta.create_time * 1000);
    const stamp = Number.parseInt(item.id.slice(4,12) + item.id.slice(13,17),16);
    if (!Number.isSafeInteger(created) || created < proof.start || created > now ||
        stamp < proof.start || stamp > now || Math.abs(stamp - created) > 1000) return false;
    const parts = meta.content_item_metadata;
    if (!Array.isArray(parts) || !parts.length || !parts.every(p => p?.provenance?.type === "user")) return false;
    if (!(item.content as Item[]).some(p => p.type === "input_image" ||
        (typeof p.text === "string" && p.text.trim()))) return false;
  }
  return true;
}

// A response can be interrupted while Codex is processing a tool result.
// The prefix must end at a matched pair, but its successor MUST end at a
// fresh user message. Never accept another tool result as a steer.
function prefixOf(input: Item[], window: number, results: Calls, prior?: Steer, imageKey?: ImageKey, nativeTurn?: string | null) {
  if (!input.length || input.length > 8192) return;
  const tail = input.at(-1)!;
  const direct = userText(tail);
  const afterCheckpoint = tail.type === "compaction" || tail.type === "compaction_summary";
  const configuration = tail.type === "configuration_update" && tail.call_id == null && userAnchor(input.at(-2));
  // If the native input is still over budget, Codex compacts before
  // appending the queued message. Only an already verified checkpoint,
  // echoed outputs and exactly one bare trigger can authorize this hop.
  const compactAgain = prior?.afterCheckpoint && prior.outputs.length > 0 &&
    tail.type === "compaction_trigger" && Object.keys(tail).length === 1;
  const turn = valid(nativeTurn) && userId.test("msg_" + nativeTurn) ? nativeTurn : undefined;
  let nativeOnly = false;
  let lastCall: string | undefined;
  let resultId: string | undefined;
  if (!userAnchor(tail) && !configuration && !afterCheckpoint && !compactAgain) {
    const id = tail.call_id;
    const at = input.findLastIndex(x => x.role === "user");
    if (!valid(id) || !results.has(id) || tail.type !== results.get(id) + "_output" ||
        tail.isError || (tail.status != null && tail.status !== "completed") ||
        at < 0 || !userAnchor(input[at]) || !input.slice(at + 1).some(x =>
          x.call_id === id && x.type === results.get(id) && (x.status == null || x.status === "completed"))) {
      if (!turn || at < 0 || tail.call_id != null) return;
      nativeOnly = true;
    } else {
      lastCall = id;
      const tag = tail.type === "function_call_output" ? "fco_" : "ctco_";
      if (valid(tail.id) && tail.id.startsWith(tag) && userId.test("msg_" + tail.id.slice(tag.length))) {
        resultId = tail.id.slice(tag.length);
      }
    }
  }
  // Don't force deferred images to be read back from the rollout.
  const ids = new Set<string>();
  const hash = createHash("sha256");
  let matched = false;
  let nativeMatch = false;
  try {
    for (const [n, item] of input.entries()) {
      if (valid(item.id)) {
        if (ids.has(item.id)) return;
        ids.add(item.id);
      }
      if (prior && n === prior.count && window === prior.window &&
          hash.copy().digest("hex") === prior.digest) {
        const first = n + prior.outputs.length;
        const native = prior.native && prior.native.turn === turn && nativeMessages(input, first, prior.native);
        const single = !prior.native?.required && first + 1 === input.length &&
          (compactAgain || (direct && valid(tail.id) && freshUser(prior, tail.id)));
        matched = !!(native || single) && prior.outputs.every((key, i) => outputKey(input[n+i]) === key);
        nativeMatch = matched && !!native;
      }
      hash.update(JSON.stringify(item, (_k, v) => {
        if (!v || typeof v !== "object" || !Object.getOwnPropertyDescriptor(v, "image_url")?.get) return v;
        const digest = imageKey?.(v);
        if (!digest) throw Error("unverified image");
        const copy = Object.create(null);
        for (const key of Object.keys(v)) copy[key] = key === "image_url" ? [digest.mime,digest.contentId] : v[key];
        return copy;
      })).update("\n");
    }
  } catch { return; }
  return { ids, turn, nativeMatch, nativeOnly, lastCall, resultId, afterCheckpoint, prefix: {window, count: input.length, digest: hash.digest("hex")}, matched: matched ? prior : undefined };
}

function outputKey(item: Item) {
  if (!item || !valid(item.id) || item.call_id != null || (item.status != null && item.status !== "completed")) return;
  if (item.type === "reasoning") {
    const marker = markerOf(item);
    if (marker) return "r:" + item.id + ":" + marker.digest;
  }
  if (item.type === "message" && item.role === "assistant" && item.phase === "commentary" &&
      Array.isArray(item.content) && item.content.length === 1 && item.content[0]?.type === "output_text" &&
      typeof item.content[0].text === "string" && item.content[0].text.length) {
    return "m:" + item.id + ":" + createHash("sha256").update(item.content[0].text).digest("hex");
  }
}

export function toolHistory(input: unknown, thread?: string | null, header?: string | null,
    prior?: Steer, imageKey?: ImageKey, nativeTurn?: string | null) {
  if (!Array.isArray(input)) return;
  const window = windowNumber(thread, header);
  let triggers = 0;
  let marker: Marker | undefined;
  let ambiguous = false;
  const seen = new Set<string>();
  const pending = new Map<string,string>();
  const results = new Map<string,string>();
  for (const item of input) {
    if (!item || typeof item !== "object") return;
    if (item.type === "compaction_trigger") triggers++;
    if (window !== undefined && (item.type === "compaction" || item.type === "compaction_summary")) {
      const next = markerOf(item);
      if (marker || !next) ambiguous = true;
      marker = next;
    }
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
  const compacting = triggers === 1 && input.at(-1)?.type === "compaction_trigger";
  const steering = window !== undefined && !ambiguous && (!triggers || (compacting && prior?.afterCheckpoint)) && !pending.size
    ? prefixOf(input, window, results, prior, imageKey, nativeTurn) : undefined;
  return { seen, results, window, marker, ambiguous, compacting, triggers, steering };
}

export type Fence = { until: number; calls?: Calls; toolWindow?: number; checkpoint?: Checkpoint; steer?: Steer };
export function provesProgress(fence: Fence, history: ReturnType<typeof toolHistory>) {
  if (fence.steer) return !fence.calls && !fence.checkpoint && history?.steering?.matched === fence.steer;
  if (fence.checkpoint) {
    const cp = fence.checkpoint;
    return !fence.calls && !!history && history.triggers === 0 && !history.ambiguous && history.window === cp.window + 1 &&
      !!history.marker && matches(cp.marker, history.marker);
  }
  if (!history || !fence.calls?.size) return false;
  for (const [id, type] of fence.calls) if (history.results.get(id) !== type) return false;
  return true;
}

export function nativeSteer(history: ReturnType<typeof toolHistory>, start: number,
    ordinary?: Steer, outputs: string[] = []): Steer | undefined {
  const state = history?.steering;
  if (!state?.turn || history?.triggers) return ordinary;
  const base = ordinary ?? { ...state.prefix, outputs: outputs.slice() };
  return { ...base, native: { turn: state.turn, start, required: !ordinary } };
}

// Codex can stop reading as soon as a complete SSE event arrives. HTTP close alone
// cannot prove success. Bound individual events even for large streamed payloads.
export function responseEvents(history: ReturnType<typeof toolHistory>, onTool: (calls: Calls) => void, trace?: {proof?: string}, requireStart = false) {
  let completed = false;
  let eligible = !!history?.steering;
  let disallowNative = false;
  let opened = false;
  const outputs: string[] = [];
  let added: {id: string; type: string} | undefined;
  let pendingCall: {id: string; field: string; index?: number} | undefined;
  function observe(e: any) {
    if (!e || typeof e.type !== "string" || e.error != null || e.response?.error != null ||
        (e.response?.status != null && e.response.status !== "in_progress") ||
        (e.response?.output != null && (!Array.isArray(e.response.output) || e.response.output.length))) {
      eligible = false; return;
    }
    if (e.type === "response.created") {
      opened = e.response?.status === "in_progress" && Array.isArray(e.response.output) && !e.response.output.length;
      return;
    }
    if (!started || (e?.response_id != null && e.response_id !== started) ||
        (e?.response?.id != null && e.response.id !== started)) { eligible = false; return; }
    // Codex can cancel while the model is still writing a local call.
    // This draft must never count as a completed tool, or appear in the
    // next input. Only its own deltas are allowed until the client closes.
    if (pendingCall) {
      if (e.type !== pendingCall.field + ".delta" || e.item_id !== pendingCall.id ||
          typeof e.delta !== "string" || e.output_index !== pendingCall.index) eligible = false;
      return;
    }
    if (e.type === "response.output_item.added" || e.type === "response.output_item.done") {
      const x = e.item;
      if (e.type === "response.output_item.added" &&
          (x?.type === "function_call" || x?.type === "custom_tool_call")) {
        if (added || !opened || !valid(x.id) || !valid(x.call_id) || !valid(x.name) ||
            history!.steering!.ids.has(x.id) || history!.seen.has(x.call_id) ||
            (x.status != null && x.status !== "in_progress")) { eligible = false; return; }
        const field = x.type === "function_call" ? "response.function_call_arguments" : "response.custom_tool_call_input";
        pendingCall = {id: x.id, field, index: e.output_index};
        return;
      }
      if (!valid(x?.id) || history!.steering!.ids.has(x.id) || x.call_id != null ||
          (x.type !== "reasoning" && !(x.type === "message" && x.role === "assistant"))) {
        eligible = false; return;
      }
      if (e.type === "response.output_item.added") {
        if (added || (x.status != null && x.status !== "in_progress")) eligible = false;
        added = {id:x.id, type:x.type};
      } else {
        const key = outputKey(x);
        if (!key || outputs.length >= 4 || (added && (added.id !== x.id || added.type !== x.type))) eligible = false;
        else outputs.push(key);
        added = undefined;
      }
      return;
    }
    if (e.item_id != null && e.item_id !== added?.id) eligible = false;
    if (!/^response[.](?:in_progress|content_part[.](added|done)|output_text[.](delta|done)|reasoning_(?:summary|text|summary_part|summary_text)[.](?:delta|added|done))$/.test(e?.type)) eligible = false;
  }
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
  let streamed: Marker | undefined, terminal: Marker | undefined;
  let checkpoint: Checkpoint | undefined;
  let ambiguous = false;
  function collect(calls: Calls, item: Item) {
    if ((item?.type === "compaction" || item?.type === "compaction_summary") && history?.compacting) {
      const marker = markerOf(item);
      if (!marker || (calls === items ? streamed : terminal)) ambiguous = true;
      else if (calls === items) streamed = marker;
      else terminal = marker;
      return;
    }
    if (item?.type !== "function_call" && item?.type !== "custom_tool_call") return;
    const id = item.call_id;
    if (!valid(id) || history?.seen.has(id) || calls.has(id) || calls.size >= 32 ||
        (item.status != null && item.status !== "completed")) { conflict = true; return; }
    calls.set(id, item.type);
  }
  function dispatch() {
    if (completed) return;
    if (["response.failed","response.incomplete","error"].includes(name)) conflict = true;
    const ignored = name && !["response.created","response.output_item.done","response.completed"].includes(name);
    if (!overflow && !data && !name) return; // SSE heartbeat
    if (ignored && !eligible && !history?.steering?.turn) return;
    if (overflow || !data) {
      eligible = false;
      if (overflow && !ignored) conflict = true;
      return;
    }
    let e;
    try {
      // Reassemble UTF-8 before fingerprinting commentary with non-ASCII text.
      e = JSON.parse(eligible ? Buffer.from(data,"latin1").toString("utf8") : data);
    } catch {
      eligible = false;
      if (!ignored) conflict = true;
      return;
    }
    if (name && name !== e?.type) {
      eligible = false;
      if (!ignored) conflict = true;
      return;
    }
    // A native user suffix cannot substitute for a completed tool,
    // ambiguous hosted work, or a provider-declared failure.
    if (e?.error != null || e?.response?.error != null ||
        (e?.response?.status != null && e.response.status !== "in_progress") ||
        (e?.type === "response.output_item.done" && !["message","reasoning"].includes(e.item?.type)) ||
        (e?.type === "response.output_item.added" &&
          !["message","reasoning","function_call","custom_tool_call"].includes(e.item?.type))) disallowNative = true;
    if (eligible) observe(e);
    if (ignored) return;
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
    // Codex 0.179 appends one compaction_trigger and consumes exactly one
    // output_item.done checkpoint followed by a successful response.completed.
    if (history?.compacting && history.window !== undefined && !history.ambiguous &&
        !ambiguous && streamed && !conflict && started && !items.size && !calls.size &&
        (!terminal || matches(terminal, streamed))) {
      const marker = { ...streamed, id: streamed.id ?? terminal?.id };
      const old = history.marker;
      if (!old || (old.digest !== marker.digest && (!old.id || old.id !== marker.id))) {
        checkpoint = { window: history.window, marker };
      }
    }
    if (trace) trace.proof = !history ? "history" : conflict ? "conflict" : unlinked ? "no-proof" :
      calls.size ? "terminal" : items.size ? "streamed" : checkpoint ? "compaction" : "no-call";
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
    // Only the downstream close handler may take this proof, never an
    // upstream error, an encoded stream or an EOF without completion.
    steer: (trustedTool = false, since?: number, trustedCheckpoint = false): Steer | undefined => {
      const state = history?.steering;
      if (!eligible || !state || state.nativeOnly || !started || completed || conflict || items.size || overflow || line || data || name) return;
      if (history?.compacting || (state.afterCheckpoint && !trustedCheckpoint)) return;
      if (pendingCall || state.afterCheckpoint || (!outputs.length && !state.lastCall)) {
        if (!opened || since === undefined || (state.lastCall && !trustedTool)) return;
        return { ...state.prefix, outputs: outputs.slice(), since, afterCheckpoint: state.afterCheckpoint };
      }
      if (outputs.length) return { ...state.prefix, outputs: outputs.slice() };
      // A steer can beat the first completed item. Only the actual client
      // closing a started stream after the previous verified tool can use
      // this branch. The next POST must extend the entire immutable prefix
      // by exactly one newer Codex user message. Ordinary replay is refused.
      if (trustedTool && opened && state.lastCall && state.resultId)
        return { ...state.prefix, outputs: [], afterResult: state.resultId };
    },
    // A clean downstream cancellation may happen without a complete
    // event. Do not promote partial SSE to a successful response.
    native: (start: number, ordinary?: Steer): Steer | undefined => {
      if (completed || conflict || disallowNative || items.size || overflow || history?.compacting) return ordinary;
      return nativeSteer(history, start, ordinary, outputs);
    },
    checkpoint: () => completed && !conflict ? checkpoint : undefined,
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
