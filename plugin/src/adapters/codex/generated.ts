// Same-turn generated images, evaluated against one verified request prefix.
// A regular HTTP request cannot establish a live, thread-specific MCP connection.
// Until a host supplies that evidence, the engine keeps its current selection.
import { createHash } from "node:crypto";
import { constants, lstatSync, openSync, fstatSync, readFileSync, readSync, closeSync } from "node:fs";
import { join } from "node:path";
import { THREAD_ID } from "../../core/selection.ts";
import type { ThreadIndex, IndexedImage } from "./thread-index.ts";
import { verifiedImages } from "./thread-index.ts";
import { isUserThread } from "./binding.ts";
import { findImages, type ImageRef } from "../protocols/openai-responses/images.ts";

type Json = Record<string, any>;
export type Access = {
  threadId: string;
  turnId: string;
  available: boolean;
  checkingCompaction: boolean;
  interval: 32 | 64;
  anchor: "before" | "after";
};
export type Retirement = {
  // A feature/correction recorded after this index position must not move an old placeholder.
  cutoffs: Map<string, number>;
  // In retirement order. A duplicate with a pinned twin needs no instruction.
  anchors: Map<string, { at: number; previousEnd: number }>;
  restoredBatch?: boolean;
};
type Group = {
  step: number; end: number; outputs: number[]; visual: boolean;
  images: IndexedImage[]; uses: number[]; retired?: boolean; deferred?: boolean;
};

const call = (v: Json) => v?.type === "function_call" || v?.type === "custom_tool_call";
const result = (v: Json) => v?.type === "function_call_output" || v?.type === "custom_tool_call_output";
const imageCount = (v: Json) => Array.isArray(v?.output) ? v.output.reduce((n: number, part: Json) =>
  n + Number(part?.type === "input_image" || part?.type === "output_image"), 0) : 0;

// Recognise literal JS object arguments as well as JSON. Replace quoted values
// as atoms before testing the structure. Never run code, read a prompt as code,
// or allow interpolation, expressions, spreads or computed properties.
function literalArgs(source: string): boolean {
  let skeleton = "";
  for (let i = 0; i < source.length; i++) {
    const ch = source[i];
    if (ch !== '"' && ch !== "'") { skeleton += ch; continue; }
    while (++i < source.length && source[i] !== ch) {
      if (source[i] === "\\") i++;
      else if (source[i] === "\n" || source[i] === "\r") return false;
    }
    if (i >= source.length) return false;
    skeleton += '""';
  }
  const json = skeleton.replace(/([{,]\s*)([a-zA-Z_$][\w$]*)\s*:/g, '$1"$2":').replace(/,\s*([}\]])/g, "$1");
  try { JSON.parse(json); return true; } catch { return false; }
}

// A filename hint in output text does not establish provenance. Accept only a
// direct generation tool, or one direct code-mode display of a generator result.
// An arbitrary JS program can mix unrelated images even when its name looks right.
export function pureGeneration(call: Json): boolean {
  if (call.status && call.status !== "completed") return false;
  if (call.type === "function_call") {
    return ["image_gen__imagegen", "imagegen"].includes(call.name) && !call.namespace;
  }
  if (call.name !== "exec" || (call.namespace && call.namespace !== "functions") || typeof call.input !== "string") return false;
  if (call.input.length > 65536) return false;
  const direct = /^\s*generatedImage\s*\(\s*await\s+tools\.image_gen__imagegen\s*\((\s*\{[\s\S]*\}\s*)\)\s*\)\s*;?\s*$/.exec(call.input);
  if (direct) return literalArgs(direct[1]);
  const assigned = /^\s*const\s+([a-zA-Z_$][\w$]*)\s*=\s*await\s+tools\.image_gen__imagegen\s*\((\s*\{[\s\S]*\}\s*)\)\s*;\s*generatedImage\s*\(\s*\1\s*\)\s*;?\s*$/.exec(call.input);
  return !!assigned && !["tools", "generatedImage"].includes(assigned[1]) && literalArgs(assigned[2]);
}

const fetchNames = ["cam_view_image", "mcp__codex_attachment_manager__cam_view_image"];
export function canFetch(json: Json): boolean {
  const choice = json.tool_choice;
  if (choice != null && choice !== "auto") return false;
  const explicit = Array.isArray(json.tools) ? json.tools : [];
  if (explicit.some((t: Json) => t?.type === "function" && fetchNames.includes(t.name) && !t.namespace)) return true;
  // Each additional_tools item can replace the definitions in the preceding one.
  const added = json.input.findLast((v: Json) => v?.type === "additional_tools")?.tools;
  const exec = (t: Json) => t?.type === "custom" && t.name === "exec";
  return Array.isArray(added) && added.some((t: Json) => exec(t) ||
    (t?.type === "namespace" && t.name === "functions" && Array.isArray(t.tools) && t.tools.some(exec)));
}

// Parallel calls share a step and are accepted only as a complete, contiguous set.
// The rollout and the request must agree on the call, the output and all its images.
function steps(index: ThreadIndex, input: Json[], current: number, start: number): { batches: Group[]; outside: number[] } | null {
  const items = index.items!;
  const boundary = index.compaction?.before ?? 0;
  const positions = new Map<string, number>();
  for (const [p, item] of input.entries()) {
    if (!call(item) && !result(item)) continue;
    const key = item.type + ":" + item.call_id;
    if (positions.has(key)) return null;
    positions.set(key, p);
  }
  const seen = new Set<string>();
  const refs = new Map<number, ImageRef[]>();
  for (const ref of findImages(input)) {
    if (seen.has(ref.key)) return null;
    seen.add(ref.key);
    const list = refs.get(ref.item) ?? [];
    list.push(ref);
    refs.set(ref.item, list);
  }
  const byItem = new Map<number, ImageRef[]>();
  for (const ref of findImages(items)) {
    if (ref.item < start) continue;
    const list = byItem.get(ref.item) ?? [];
    list.push(ref);
    byItem.set(ref.item, list);
  }
  const batches: Group[] = [];
  const outside: number[] = [];
  const sources = new Map<string, Group>();
  const versions = new Map<string, Set<Group>>();
  const used = new Set<string>();
  for (let i = start; i < items.length;) {
    if (!call(items[i])) {
      if (result(items[i])) return null;
      // An upload after a checkpoint cannot change that checkpoint retroactively.
      if (byItem.has(i)) outside.push(i);
      i++;
      continue;
    }
    const first = i;
    const calls = new Map<string, Json>();
    let eligible = true;
    let lastPos = -1;
    const locate = (p: number) => {
      if (p < boundary) return true;
      const item = items[p];
      const at = positions.get(item.type + ":" + item.call_id);
      if (at === undefined || (lastPos >= 0 && at !== lastPos + 1)) return false;
      if (input[at].isError || (input[at].status && input[at].status !== "completed")) eligible = false;
      if (call(item) && (input[at].name !== item.name || input[at].namespace !== item.namespace ||
        input[at].input !== item.input || input[at].arguments !== item.arguments)) return false;
      lastPos = at;
      return true;
    };
    while (call(items[i])) {
      const c = items[i];
      if (!c.call_id || used.has(c.call_id) || !locate(i++)) return null;
      used.add(c.call_id);
      calls.set(c.call_id, c);
    }
    const g: Group = { end: i, step: batches.length + 1, outputs: [], visual: false, images: [], uses: [] };
    while (result(items[i])) {
      const out = items[i], c = calls.get(out.call_id);
      if (!c || out.type !== c.type + "_output" || !locate(i)) return null;
      calls.delete(out.call_id);
      if (i >= boundary) g.outputs.push(lastPos);
      const got = byItem.get(i) ?? [];
      const sent = i >= boundary ? refs.get(lastPos) ?? [] : [];
      if (i >= boundary && (sent.length !== got.length || sent.some((r, j) =>
        r.key !== got[j].key || r.mime !== got[j].mime || r.contentId !== got[j].contentId))) return null;
      const count = imageCount(out);
      if (i >= boundary && imageCount(input[lastPos]) !== count) eligible = false;
      if (count || got.length || /view_image|imagegen|image_gen/.test(String(c.input ?? c.name))) g.visual = true;
      if (out.isError || (out.status && out.status !== "completed") || count !== got.length || (count && !pureGeneration(c))) eligible = false;
      const located = new Set<string>();
      for (const r of got) {
        const copy = index.copies.get(r.key);
        const image = index.byKey.get(r.key);
        const src = copy && sources.get(copy.of);
        if (src) {
          src.uses.push(g.step);
          located.add(copy!.of);
        } else if (r.kind === "view" || copy) {
          for (const source of versions.get(image?.pixelSha256 ?? r.contentId) ?? []) {
            source.uses.push(g.step);
            for (const candidate of source.images) located.add(candidate.id);
          }
        }
        if (!image || image.item !== i || image.turn !== current || image.kind !== "generated" ||
            image.contentId !== r.contentId || !image.replaceable || !image.base64Chars || !image.width || !image.height ||
            (i < boundary && (!image.compacted || seen.has(image.key)))) eligible = false;
        else g.images.push(image);
      }
      // A partial result does not prove that all requested images were found.
      // Computed id lists and aliases cannot safely rule out any earlier group.
      if (/cam_view_image/.test(String(c.input ?? c.name))) {
        const ids = String(c.input ?? c.arguments ?? "").match(/IMG-\d{3,}/g);
        if (!ids || ids.some(id => !located.has(id))) {
          for (const source of new Set(sources.values())) source.uses.push(g.step);
        }
      }
      i++;
    }
    if (calls.size || (first < boundary && i > boundary)) return null;
    g.end = i;
    if (!eligible) g.images = [];
    for (const image of g.images) {
      sources.set(image.id, g);
      const version = image.pixelSha256 ?? image.contentId;
      if (!versions.has(version)) versions.set(version, new Set());
      versions.get(version)!.add(g);
    }
    batches.push(g);
  }
  return { batches, outside };
}

export function generatedOmissions(index: ThreadIndex, meta: Json | null, json: Json, current: number,
  pinned: Record<string, unknown>, access: Access): Retirement {
  const plan: Retirement = { cutoffs: new Map(), anchors: new Map() };
  const { requestTurn: turn, items } = index;
  if (!access.available || index.requestAmbiguous || !items || !turn?.disabled ||
      turn.disabled.some(id => id.split("@")[0] === "codex-attachment-manager") ||
      access.threadId !== index.threadId || index.turnNumbers.get(access.turnId) !== current ||
      meta?.id !== index.threadId || !["cli", "vscode"].includes(meta.source) || !isUserThread(meta) ||
      !canFetch(json)) return plan;
  plan.restoredBatch = index.images.some(im => im.compacted && im.turn === current && im.kind === "generated");
  const trace = steps(index, json.input, current, turn.start);
  if (!trace) return plan;
  const { batches, outside } = trace;
  const boundaries = turn.compactions ?? (index.compaction ? [index.compaction.before] : []);
  const w = access.interval, limit = w * 2 * 1024 ** 2;
  // No new wave on the compaction request itself. The most recent completed
  // compaction freezes all pre-boundary choices before any later tool activity.
  const unlocked = batches.length - Number(access.checkingCompaction);
  const checked = new Map<Group, boolean>();
  const originals = verifiedImages(index);
  const readable = (g: Group) => {
    if (!checked.has(g)) checked.set(g, g.images.every(originals.available));
    return checked.get(g)!;
  };
  const retire = (g: Group, cutoff: number, t: number) => {
    for (const im of g.images) if (!Object.hasOwn(pinned, im.key)) plan.cutoffs.set(im.key, cutoff);
    g.retired = true;
    if (g.outputs.length) {
      let at = g.outputs.at(-1)! + 1;
      if (access.anchor === "before") {
        at = g.outputs[0] - g.outputs.length;
        while (at > 0 && json.input[at - 1]?.type === "reasoning") at--;
      }
      const previousEnd = (batches[t - 2]?.outputs.at(-1) ?? -1) + 1;
      for (const im of g.images) if (plan.cutoffs.has(im.key)) plan.anchors.set(im.key, { at, previousEnd });
    }
  };
  let frozen = 0;
  function check(t: number, boundary?: number) {
    const compact = boundary !== undefined;
    const end = boundary ?? batches[t - 1].end;
    const active = batches.slice(t - 8, t).some(g => g.visual) ||
      outside.some(item => item >= batches[t - 9].end && item < end);
    if (compact && active) return;
    const lastUse = (g: Group) => g.uses.findLast(step => step <= t) ?? g.step;
    let eligible = batches.filter(g => !g.retired && lastUse(g) <= t - 16 && g.images.some(im => !Object.hasOwn(pinned, im.key)) &&
      g.step > frozen);
    const score = () => eligible.reduce((sum, g) => sum + g.images.reduce((n, im) =>
      n + (Object.hasOwn(pinned, im.key) ? 0 : im.base64Chars * (t - lastUse(g))), 0), 0);
    if (!compact && score() < limit) return;
    eligible = eligible.filter(readable);
    if (!compact && score() < limit) return;
    for (const g of eligible) {
      if (!active || (g.deferred && lastUse(g) <= t - w)) retire(g, end, t);
      else g.deferred = true;
    }
  }
  // Replay compactions in order. An image protected at C1 can become eligible at
  // C2. A new visual action before C2 cannot resurrect an image retired at C1.
  let next = w + 16, at = 0;
  for (const boundary of boundaries) {
    while (at < batches.length && batches[at].end <= boundary) at++;
    for (; next <= Math.min(at, unlocked); next += w) check(next);
    if (at >= 16) {
      frozen = 0;
      check(at, boundary);
    }
    frozen = at;
  }
  for (; next <= unlocked; next += w) check(next);
  return plan;
}

// Local, per-thread opt-in for full HTTP inputs only. This is a separate,
// conservative policy, not a way to grant the embedding host's Access.
export function windowSetting(dir: string, thread: string): 3 | 5 | undefined {
  if (!THREAD_ID.test(thread)) return;
  try {
    const path = join(dir, "visual", thread + ".keep");
    const s = lstatSync(path, { throwIfNoEntry: false });
    if (!s?.isFile() || s.size > 8) return;
    const n = readFileSync(path, "utf8").trim();
    if (n === "3" || n === "5") return n === "3" ? 3 : 5;
  } catch { /* no verified opt-in */ }
}

// A generated-image hint alone can be printed by arbitrary JS. Require the
// same bytes in the thread's saved PNG and the verified rollout. Never use
// an input-supplied directory, follow a symlink, or decode a full image here.
const matchesOnDisk = new Map<string, string>();
function savedPng(sessions: string, thread: string, im: IndexedImage): boolean {
  if (!THREAD_ID.test(thread) || im.mime !== "image/png" || !im.name ||
      !/^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,239}\.png$/.test(im.name)) return false;
  const root = join(sessions, "..", "generated_images");
  const dir = join(root, thread);
  const path = join(dir, im.name);
  try {
    if (!lstatSync(root).isDirectory() || !lstatSync(dir).isDirectory()) return false;
    const info = lstatSync(path, { bigint: true });
    if (!info.isFile() || info.nlink !== 1n || !info.size || info.size > 64n * 1024n ** 2n ||
        4 * Math.ceil(Number(info.size) / 3) !== im.base64Chars) return false;
    const stamp = (s: typeof info) => [s.dev, s.ino, s.size, s.mtimeNs, s.ctimeNs].join(":");
    const key = stamp(info);
    if (matchesOnDisk.get(key) === im.contentId) return true;
    const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      if (stamp(fstatSync(fd, { bigint: true })) !== key) return false;
      const hash = createHash("sha256");
      const buf = Buffer.allocUnsafe(48 * 1024); // divisible by 3, no intermediate padding
      for (let left = Number(info.size); left > 0;) {
        const n = Math.min(left, buf.length);
        if (readSync(fd, buf, 0, n, null) !== n) return false;
        hash.update(buf.toString("base64", 0, n));
        left -= n;
      }
      if (hash.digest("hex") !== im.contentId || stamp(fstatSync(fd, { bigint: true })) !== key) return false;
      if (matchesOnDisk.size >= 256) matchesOnDisk.clear();
      matchesOnDisk.set(key, im.contentId);
      return true;
    } finally { closeSync(fd); }
  } catch { return false; }
}

const softBytes = 16 * 1024 ** 2;
const sizeOf = (im: ImageRef) => Math.ceil(im.base64Chars * 3 / 4);

// Fetches have occurrence keys but no independent IMG number. Treat them
// separately from generated originals. Never make a recent generation lose
// its slot because the model retrieved a reference. Preserve every member
// of the newest fetch batch until a later model action has consumed it.
function recallWindow(index: ThreadIndex, input: Json[], current: number, keep: number,
    pinned: Record<string, unknown>, active: Map<string, ImageRef>, byId: Map<string, IndexedImage>,
    originals: ReturnType<typeof verifiedImages>) {
  const retired = new Map<string, string>();
  const compacted = new Set<string>();
  const details: {id:string; reason:string}[] = [];
  const lastAction = input.findLastIndex(row => call(row) || row?.role === "assistant");
  const refs = findImages(index.items!);
  const latest = new Set<string>();
  const seen = new Set<string>();
  const counts = new Map<string, number>();
  const blocked = new Set<string>();
  for (const ref of refs) counts.set(ref.key, (counts.get(ref.key) ?? 0) + 1);
  for (let n = refs.length - 1; n >= 0; n--) {
    const saved = refs[n], copy = index.copies.get(saved.key);
    if (!copy || copy.turn !== current) continue;
    const id = copy.of, src = byId.get(id), live = active.get(saved.key);
    const out = index.items![saved.item], row = live ? input[live.item] : out;
    // A stale or mixed label, a second occurrence with the same key, a
    // re-encoding or a provider-side reference is never discarded.
    if (!src || copy.alias || counts.get(saved.key) !== 1 || (!live && !copy.compacted) ||
        saved.item < index.requestTurn!.start || !out?.call_id || !result(out) ||
        row?.type !== out.type || row.call_id !== out.call_id ||
        [out,row].some(x => x.isError || (x.status && x.status !== "completed")) ||
        [saved,live ?? saved].some(r => r.fetchedId !== id || !r.replaceable || !r.base64Chars ||
          r.part === null || r.contentId !== src.contentId || r.mime !== src.mime || r.base64Chars !== src.base64Chars)) {
      blocked.add(id);
      continue;
    }
    const duplicate = seen.has(id);
    seen.add(id);
    if (!duplicate && latest.size < keep) latest.add(id);
    let reason: string;
    if (Object.hasOwn(pinned,src.key) || Object.hasOwn(pinned,copy.key)) reason = "pin";
    else if (live && live.item > lastAction) reason = "fresh";
    else if (!duplicate && latest.has(id)) reason = "recent";
    else if (!originals.available(src)) reason = "unverified";
    else {
      reason = duplicate ? "repeat" : "olderRecall";
      if (live) retired.set(copy.key,id);
      else compacted.add(copy.key);
    }
    if (details.length < 96) details.push({id,reason});
    if (reason === "pin" || (!live && reason !== "olderRecall" && reason !== "repeat")) blocked.add(id);
  }
  // A compacted source can still be required by another retained occurrence.
  const skip = new Set<string>();
  for (const key of compacted) {
    const id = index.copies.get(key)!.of;
    if (!blocked.has(id)) skip.add(id);
  }
  return { retired, skip, details: details.reverse() };
}

// Plan on a snapshot. Commit omissions only after all safeguards pass.
// Never split a parallel result group or touch provider file ids, an edit,
// a pin, a fresh fetch, a user upload or a view for exact comparison.
export function planWindow(index: ThreadIndex, meta: Json | null, json: Json, current: number,
  turnId: string, pinned: Record<string, unknown>, keep: 3 | 5, sessions: string,
  request: ImageRef[], omitted: Set<string>, resends: IndexedImage[]) {
  const { items, requestTurn: turn, threadId } = index;
  if (!items || !turn?.disabled || index.requestAmbiguous || !THREAD_ID.test(threadId) ||
      index.turnNumbers.get(turnId) !== current || meta?.id !== threadId ||
      !["cli", "vscode"].includes(meta.source) || !isUserThread(meta) ||
      turn.disabled.some(id => id.split("@")[0] === "codex-attachment-manager") ||
      json.previous_response_id != null || !canFetch(json)) return;

  if (!Array.isArray(json.input)) return;
  const active = new Map<string, ImageRef>();
  for (const ref of request) {
    if (active.has(ref.key)) return;
    active.set(ref.key, ref);
  }
  const byId = new Map(index.images.map(im => [im.id, im]));
  const recalled = new Set<string>();
  const liveRecall = new Set<string>();
  // A tool declaration is not evidence that CAM fetched anything. Require a
  // recorded successful retrieval on this turn, also across a matched marker.
  for (const copy of index.copies.values()) {
    if (copy.turn !== current || copy.alias) continue;
    const source = byId.get(copy.of), ref = active.get(copy.key);
    if (source && (ref ? ref.fetchedId === copy.of && ref.contentId === source.contentId &&
        ref.mime === source.mime : copy.compacted && index.compaction)) {
      recalled.add(copy.of);
      if (ref) liveRecall.add(copy.of);
    }
  }
  if (!recalled.size) return;

  const visible = new Map([...active].filter(([key]) => !omitted.has(key)));
  for (const im of resends) visible.set(im.key, im);
  const pool = index.images.filter(im => im.turn === current && im.item >= turn.start && visible.has(im.key));
  const originals = verifiedImages(index);
  const recall = recallWindow(index, json.input, current, keep, pinned, active, byId, originals);
  const bytesBefore = [...visible.values()].reduce((n, im) => n + sizeOf(im), 0);
  let remaining = bytesBefore;
  const removed = new Set<string>();
  const reason = new Map<string, string>();
  const counts = new Map<number, number>();
  for (const im of pool) counts.set(im.item, 1 + (counts.get(im.item) ?? 0));
  const protect = (im: IndexedImage) => {
    if (Object.hasOwn(pinned, im.key)) return "pin";
    if ((recalled.has(im.id) && !liveRecall.has(im.id)) || index.copies.has(im.key)) return "recall";
    if (im.kind !== "generated" && im.kind !== "tool") return "reference";
    const ref = visible.get(im.key)!;
    if (ref.contentId !== im.contentId || ref.kind !== im.kind || ref.mime !== im.mime ||
        !ref.replaceable || !im.replaceable || !im.width || !im.height || !im.base64Chars ||
        im.base64Chars !== ref.base64Chars || im.part === null) return "unverified";
    const out = items[im.item];
    const live = active.has(im.key) ? json.input[ref.item] : out;
    if (!result(out) || out.type !== live?.type || !out.call_id || out.call_id !== live.call_id ||
        [out, live].some(row => row.isError || (row.status && row.status !== "completed") ||
          imageCount(row) !== counts.get(im.item) || (im.kind === "generated" && imageCount(row) !== 1))) return "mixed";
    return "";
  };
  // Consecutive outputs can belong to a single parallel action. If one
  // member is unaccounted for (copy, provider id, mixed output), retain all.
  const groups = new Map<number, IndexedImage[]>();
  const groupAt = new Map<number, number>();
  const blocked = new Set<number>();
  let group = 0;
  for (let i = turn.start; i < items.length; i++) {
    const row = items[i];
    if (!result(row)) { group = i + 1; continue; }
    if (imageCount(row) !== (counts.get(i) ?? 0)) blocked.add(group);
    groupAt.set(i, group);
  }
  for (const im of pool) {
    const at = groupAt.get(im.item);
    if (at === undefined || blocked.has(at)) continue;
    if (!groups.has(at)) groups.set(at, []);
    groups.get(at)!.push(im);
  }
  const minGen = new Set(pool.filter(im => im.kind === "generated").slice(-keep));
  const minTool = new Set(pool.filter(im => im.kind === "tool").slice(-5));
  const groupsOf = [...groups.values()];
  for (const im of pool) reason.set(im.key, protect(im) || "kept");
  for (const kind of ["generated", "tool"]) {
    for (const g of groupsOf) {
      if (!g.every(im => im.kind === kind && reason.get(im.key) === "kept")) continue;
      const retain = (why: string) => { for (const im of g) reason.set(im.key, why); };
      if (g.some(im => minGen.has(im) || minTool.has(im))) { retain("recent"); continue; }
      if (kind === "tool" && remaining <= softBytes) { retain("withinBudget"); continue; }
      if (!g.every(im => (kind !== "generated" || savedPng(sessions, threadId, im)) &&
          originals.available(im))) { retain("unverified"); continue; }
      retain(kind === "tool" ? "overBudget" : "olderGeneration");
      for (const im of g) { removed.add(im.key); remaining -= sizeOf(im); }
    }
  }
  // Adjust bytes only for slots actually removed. Compacted references
  // that are independently visible remain in the ordinary selection.
  let skipped = 0;
  for (const ref of request) if (recall.retired.has(ref.key) && visible.has(ref.key)) {
    remaining -= sizeOf(ref);
  }
  for (const im of resends) if (recall.skip.has(im.id) && omitted.has(im.key)) {
    remaining -= sizeOf(im);
    skipped++;
  }
  const report = { keep, softBytes, estimatedBefore: bytesBefore, estimatedAfter: remaining,
    overBudget: remaining > softBytes, omitted: removed.size + recall.retired.size + skipped,
    recall: { omitted: recall.retired.size, skippedRestores: skipped, details: recall.details },
    details: pool.slice(-96).map(im => ({ id: im.id, bytes: sizeOf(im), reason: reason.get(im.key) })),
    unlisted: Math.max(0, pool.length - 96) };
  return { removed, report, copies: recall.retired, skipRestore: recall.skip };
}
