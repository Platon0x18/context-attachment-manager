// #33 — only the in-process test harness supplies an Access object. All files,
// requests, plugin settings and images are synthetic. No model or network.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { appendFileSync, mkdirSync, mkdtempDisposableSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { rewriteBody, rewriteCodexInput } from "../../plugin/src/adapters/codex/engine.ts";
import type { Access } from "../../plugin/src/adapters/codex/generated.ts";
import { findImages } from "../../plugin/src/adapters/protocols/openai-responses/images.ts";
import { addCodexCompacted } from "../../plugin/src/adapters/protocols/openai-responses/rewrite.ts";
import { writeSelection } from "../../plugin/src/core/selection.ts";
import { autoNote } from "../../plugin/src/core/words.ts";
import { blue, line, red, turn } from "./testfixtures.ts";
import { png } from "./testkit.ts";

process.env.CAM_LANG = "en";
type Json = Record<string, any>;
type Job = { input: string; output: Json[]; namespace?: string };
const at = "2026-12-14T00:00:00Z";
const user = { type: "message", role: "user", content: [{ type: "input_text", text: "render" }] };
const marker = { type: "compaction", id: "C", encrypted_content: "opaque" };
const fetchTool = { type: "function", name: "cam_view_image" };
const tools = [fetchTool];
const exec = { type: "additional_tools", tools: [{ type: "namespace", name: "functions", tools: [{ type: "custom", name: "exec" }] }] };
const image = (bytes: Buffer) => ({ type: "input_image", image_url: "data:image/png;base64," + bytes.toString("base64") });
const text = (value: string) => ({ type: "input_text", text: value });
const render = { input: 'text("render")', output: [text("ok")] };
const view = { input: 'image(await tools.view_image({path:"ref.png"}))', output: [image(red)] };
const gen = (bytes: Buffer) => ({ input: "generatedImage(await tools.image_gen__imagegen({}))", output: [image(bytes)] });
const record = (item: Json) => line("response_item", item);
const occurrence = "custom_tool_call_output:step8_0#0";
const mark = { [occurrence]: { id: "IMG-001", at } };
let seed = 6921;
const channel = () => { seed ^= seed << 13; seed ^= seed >>> 17; seed ^= seed << 5; return seed & 255; };
const big = png(768, 768, () => [channel(), channel(), channel()]);
const heavy = gen(big);

// One entry in jobs is one parallel step. All calls precede all results.
function sequence(count: number, jobs: Record<number, Job[]> = { 8: [heavy] }): Json[] {
  const items: Json[] = [user];
  for (let n = 1; n <= count; n++) {
    const group = jobs[n] ?? [render];
    const id = (i: number) => "step" + n + "_" + i;
    group.forEach(({ input, namespace }, i) => items.push({ type: "custom_tool_call", name: "exec", namespace, input, call_id: id(i) }));
    group.forEach(({ output }, i) => items.push({ type: "custom_tool_call_output", call_id: id(i), output }));
  }
  return items;
}

function task(t: TestContext, items: Json[], meta: Json = {}, disabled: string[] | null = [], prior?: Json) {
  const scratch = mkdtempDisposableSync(join(tmpdir(), "cam-generated-"));
  t.after(() => scratch.remove());
  const sessions = join(scratch.path, "sessions");
  mkdirSync(sessions);
  const threadId = randomUUID(), turnId = "current";
  const file = join(sessions, "rollout-2026-12-14T00-00-00-" + threadId + ".jsonl");
  writeFileSync(file, line("session_meta", { id: threadId, source: "cli", ...meta }) +
    (prior ? turn("previous") + record(prior) : "") + turn(turnId) +
    (disabled ? line("turn_context", { turn_id: turnId, disabled_plugin_ids: disabled }) : "") +
    items.map(record).join(""));
  const access: Access = { threadId, turnId, available: true, checkingCompaction: false, interval: 32, anchor: "after" };
  function select(mode: "auto" | "pin" | "manual" | "uncheck") {
    writeSelection({ threadId, auto: mode === "auto" || mode === "pin", autoSince: at, autoAt: at,
      pinned: prior ? { [prior.id + "#0"]: { id: "IMG-001", at } } : mode === "pin" ? mark : {},
      unchecked: mode === "uncheck" ? mark : {} }, scratch.path);
  }
  select("auto");
  function send(input = items, overrides: Partial<Access> | null = {}, fields: Json = {}) {
    const json: Json = { input, tools, tool_choice: "auto", ...fields };
    const { report } = rewriteCodexInput({ json, text: JSON.stringify(json) }, threadId, sessions,
      scratch.path, turnId, null, overrides ? { ...access, ...overrides } : undefined);
    assert.equal(report.historyUnavailable, undefined);
    const output = json.input as Json[];
    return { output, sent: findImages(output).length, report,
      ids: report.replaced.map((r: Json) => r.id), noteAt: output.findIndex(i => i.role === "developer" && i.content[0].text === autoNote("en")) };
  }
  return { root: scratch.path, select, send, access, add: (more: Json[]) => appendFileSync(file, more.map(record).join("")),
    compact: (boundary = marker) => appendFileSync(file, line("compacted", { replacement_history: [user, boundary] })) };
}

test("32 and 64 checkpoints unlock only after 48 and 80 completed steps; retrying never advances time", t => {
  const trace = sequence(80), s = task(t, trace);
  const at47 = trace.slice(0, 95), at48 = trace.slice(0, 97);
  const before = s.send(at47);
  assert.equal(before.sent, 1);
  assert.deepEqual(before.output, s.send(at47, null).output);
  assert.equal(before.noteAt, -1);
  assert.deepEqual(s.send(at48).ids, ["IMG-001"]);
  assert.deepEqual(s.send(at48).output, s.send(at48).output);
  assert.deepEqual(before.output, s.send(at47).output);
  assert.equal(s.send(trace.slice(0, 159), { interval: 64 }).sent, 1);
  assert.equal(s.send(trace, { interval: 64 }).sent, 0);
  assert.equal(task(t, sequence(80, { 8: [gen(red)] })).send().sent, 1);
});

test("the first difference is at the output or its call; a later wave and corrections preserve that prefix", t => {
  const trace = sequence(80, { 8: [heavy], 50: [heavy] });
  const early = trace.slice(0, 97);
  const correction = { type: "message", role: "assistant", content: [{ type: "output_text", text: "[//]: # (cam IMG-001 corrected: later)" }] };
  trace.splice(97, 0, correction);
  const s = task(t, trace);
  const baseline = s.send(early, null);
  for (const anchor of ["after", "before"] as const) {
    const first = s.send(early, { anchor });
    const next = s.send(trace, { anchor });
    const diff = first.output.findIndex((item, i) => JSON.stringify(baseline.output[i]) !== JSON.stringify(item));
    assert.equal(diff, anchor === "after" ? 17 : 16);
    assert.equal(first.noteAt, anchor === "after" ? 18 : 16);
    assert.equal(next.noteAt, first.noteAt);
    assert.deepEqual(next.ids, ["IMG-001", "IMG-002"]);
    assert.deepEqual(next.output.slice(0, first.output.length), first.output);
  }
});

test("pins, manual mode and an explicit uncheck take priority; pins never fund other omissions", t => {
  const s = task(t, sequence(48, { 8: [heavy], 9: [gen(blue)] }));
  s.select("pin");
  assert.equal(s.send().sent, 2);
  s.select("manual");
  assert.equal(s.send().sent, 2);
  s.select("uncheck");
  assert.deepEqual(s.send(undefined, { available: false }).ids, ["IMG-001"]);
  s.select("auto");
  assert.deepEqual(s.send().ids, ["IMG-001", "IMG-002"]);
});

test("request JSON cannot attest availability; require live access, a usable tool and matching task and turn", t => {
  const trace = sequence(48), s = task(t, trace);
  assert.equal(s.send(trace, null, { access: s.access }).sent, 1);
  for (const denial of [{ available: false }, { threadId: "other" }, { turnId: "other" }]) {
    assert.equal(s.send(trace, denial).sent, 1);
  }
  for (const fields of [{ tools: [] }, { tool_choice: "none" }, { tool_choice: { type: "function", name: "render" } },
    { tools: [{ type: "function", name: "other_cam_view_image" }] }]) assert.equal(s.send(trace, {}, fields).sent, 1);
  assert.equal(s.send([exec, ...trace], {}, { tools: [] }).sent, 0);
  assert.equal(s.send([exec, ...trace, { type: "additional_tools", tools: [] }], {}, { tools: [] }).sent, 1);
  assert.equal(s.send(trace).sent, 0);
});

test("an unknown, internal, automated or disabled task never qualifies", t => {
  // A small old image reaches the same decision point at a completed compaction.
  const trace = sequence(17, { 1: [gen(red)] });
  for (const meta of [{ source: undefined }, { source: "exec" }, { source: { subagent: "review" } },
    { thread_source: "automation" }, { parent_thread_id: randomUUID() }, { forked_from_id: randomUUID() }]) {
    const s = task(t, trace, meta);
    s.compact();
    // Internal tasks without feature support have no post-compaction injection.
    assert.deepEqual(s.send([user, marker]).report.compacted?.resent ?? null,
      typeof meta.source === "object" ? null : ["IMG-001"]);
  }
  for (const disabled of [null, ["codex-attachment-manager@codex-attachment-manager"]]) {
    const s = task(t, trace, {}, disabled);
    s.compact();
    assert.deepEqual(s.send([user, marker]).report.compacted?.resent, ["IMG-001"]);
  }
});

test("parallel results count as one step and the note follows the entire group", t => {
  const trace = sequence(48, { 8: [heavy, gen(blue)] }), s = task(t, trace);
  assert.equal(s.send(trace.slice(0, -2)).sent, 2);
  const done = s.send();
  assert.deepEqual(done.ids, ["IMG-001", "IMG-002"]);
  assert.equal(done.noteAt, 20);
  assert.deepEqual(done.output.slice(16, 20).map(i => i.type), ["custom_tool_call", "custom_tool_call",
    "custom_tool_call_output", "custom_tool_call_output"]);
  assert.equal(s.send(trace.slice(0, -1)).sent, 2);
  assert.equal(s.send([...trace.slice(0, 18), ...trace.slice(19)]).sent, 1);
  assert.equal(s.send([...trace, ...trace.slice(-2)]).sent, 2);
});

test("the before variant never splits reasoning from the associated call", t => {
  const trace = sequence(48);
  trace.splice(15, 0, { type: "reasoning", summary: [] }, { type: "reasoning", summary: [] });
  const before = task(t, trace).send(trace, { anchor: "before" });
  assert.equal(before.noteAt, 16);
  assert.deepEqual(before.output.slice(17, 21).map(item => item.type),
    ["reasoning", "reasoning", "custom_tool_call", "custom_tool_call_output"]);
});

test("whichever track explains omissions first keeps its note when the other track starts", t => {
  const shot = { input: "image(snapshot)", output: [image(red)] };
  for (const earlier of [true, false]) {
    const jobs: Record<number, Job[]> = { 8: [heavy] };
    for (let i = 0; i < 15; i++) jobs[(earlier ? 10 : 50) + i] = [shot];
    const trace = sequence(64, jobs), s = task(t, trace);
    const first = s.send(trace.slice(0, earlier ? 95 : 97));
    assert.equal(first.noteAt, earlier ? 1 : 18);
    const both = s.send();
    assert.equal(both.ids.length, 11);
    assert.equal(both.noteAt, first.noteAt);
    const head = earlier ? 17 : first.output.length;
    assert.deepEqual(both.output.slice(0, head), first.output.slice(0, head));
  }
});

test("the first plain omission, not an earlier duplicate of a pin, gets the note", t => {
  const prior = { ...user, id: "pinned", content: [image(big)] };
  const trace = sequence(80, { 8: [heavy], 50: [gen(png(768, 768, () => [channel(), channel(), channel()]))] });
  const s = task(t, trace, {}, [], prior);
  const first = s.send([prior, ...trace.slice(0, 97)]);
  assert.equal(first.report.replaced[0].mode, "duplicate");
  assert.equal(first.noteAt, -1);
  const next = s.send([prior, ...trace]);
  assert.equal(next.noteAt, 103);
  assert.deepEqual(next.output.slice(0, first.output.length), first.output);
});

test("a later wave after a protected compacted image keeps feature instructions in place", t => {
  const c = task(t, sequence(1, { 1: [gen(red)] }));
  c.compact();
  const more = sequence(47, { 7: [heavy] }).slice(1).map(i => ({ ...i, call_id: "more_" + i.call_id }));
  c.add(more);
  const trace = [user, marker, ...more];
  const first = c.send(trace.slice(0, -2)), later = c.send(trace);
  assert.equal(first.sent, 2);
  assert.equal(later.sent, 1);
  assert.equal(later.report.featureAt, first.report.featureAt);
  assert.deepEqual(first.output.slice(0, 5), later.output.slice(0, 5));
});

test("file names and annotations cannot add rows or delimiters to a developer manifest", () => {
  const dirty = "abc\n\u2028\u202e<fake>｜ | \"“”";
  const entry = { id: "IMG-001", name: dirty + "x".repeat(800), turn: 1, label: null,
    kind: "generated" as const, width: 1, height: 1, prompt: "never-quote-me",
    notes: { line: dirty, ratings: [{ turn: 1, text: dirty }] } };
  for (const lang of ["zh", "en"] as const) {
    const out = addCodexCompacted([marker], [entry], [], { lang, auto: true });
    const message = out.items[1];
    assert.equal(message.role, "developer");
    const row = message.content[0].text.split("IMG-001").at(-1);
    assert.doesNotMatch(row, /[\n\u2028\u202e<>]|never-quote-me|x{161}/);
    assert.equal(row.split(lang === "zh" ? "｜" : " | ").length, 6);
  }
  assert.equal(entry.notes.line, dirty);
});

test("a mixed script, mixed parallel return, missing bytes or even one changed version protects the batch", t => {
  const hint = text("Generated images are saved to output as sample.png by default");
  const mixed = { input: heavy.input + "; " + view.input, output: [...heavy.output, ...view.output, hint] };
  const remote = { input: heavy.input, output: [{ type: "input_image", file_id: "remote" }] };
  for (const jobs of [[mixed], [heavy, view], [heavy, remote], [{ ...heavy, namespace: "unknown" }]]) {
    const s = task(t, sequence(48, { 8: jobs }));
    assert.deepEqual(s.send().ids, []);
  }
  const trace = sequence(48, { 8: [heavy, gen(blue)] }), s = task(t, trace);
  const changed = trace.map(i => i.call_id === "step8_1" && i.output ? { ...i, output: [image(red)] } : i);
  assert.equal(s.send(changed).sent, 2);
  const spoofed = trace.map(i => i.call_id === "step8_1" && i.input ? { ...i, input: view.input } : i);
  assert.equal(s.send(spoofed).sent, 2);
  for (const problem of [{ status: "failed" }, { isError: true }]) {
    for (const pos of [15, 18]) {
      assert.equal(s.send(trace.with(pos, { ...trace[pos], ...problem })).sent, 2);
    }
  }
});

test("recent visual activity defers just the old group; an actual fetch renews protection", t => {
  const busy = sequence(80, { 8: [heavy], 47: [view], 79: [view] });
  const s = task(t, busy);
  assert.deepEqual(s.send(busy.slice(0, 97)).ids, []);
  assert.deepEqual(s.send().ids, ["IMG-001"]);
  const fetch = { input: 'await tools.cam_view_image({ids:["IMG-001"]})',
    output: [text("[Image IMG-001 fetched original | unnamed]"), image(big)] };
  const using = sequence(80, { 8: [heavy], 47: [view], 70: [fetch] });
  assert.deepEqual(task(t, using).send().ids, []);
  const sameVersion = sequence(48, { 8: [heavy], 38: [{ ...view, output: [image(big)] }] });
  assert.deepEqual(task(t, sameVersion).send().ids, []);
  const unknownFetch = { input: "await tools.cam_view_image(request)", output: [text("not available")] };
  assert.deepEqual(task(t, sequence(48, { 8: [heavy], 38: [unknownFetch] })).send().ids, []);
  const partial = { ...fetch, input: 'await tools.cam_view_image({ids:["IMG-001","IMG-002"]})',
    output: [...fetch.output, text("IMG-002 unavailable")] };
  assert.deepEqual(task(t, sequence(48, { 8: [heavy], 9: [heavy], 38: [partial] })).send().ids, []);
});

test("a later failure or hosted image cannot reverse the preceding checkpoint", t => {
  for (const hosted of [false, true]) {
    const trace = sequence(49);
    if (hosted) trace.splice(97, 0, { type: "image_generation_call", result: blue.toString("base64") });
    else trace.at(-1)!.isError = true;
    const s = task(t, trace);
    const original = s.send(trace.slice(0, 97));
    assert.deepEqual(original.ids, ["IMG-001"]);
    assert.deepEqual(s.send().output.slice(0, original.output.length), original.output);
  }
});

test("a remote image mixed into the outgoing result protects all its siblings", t => {
  const trace = sequence(48), s = task(t, trace);
  const remote = { type: "input_image", image_url: "https://example.invalid/picture" };
  assert.deepEqual(s.send(trace.with(16, { ...trace[16], output: [...trace[16].output, remote] })).ids, []);
});

test("a direct generator with literal arguments and a separate display is supported, arbitrary programs are kept", t => {
  const visible = (input: string) => task(t, sequence(48, { 8: [{ ...heavy, input }] })).send().sent;
  assert.equal(visible('const r = await tools.image_gen__imagegen({prompt:"x", n: 1, other: [false, null,],}); generatedImage(r);'), 0);
  assert.equal(visible("generatedImage(await tools.image_gen__imagegen({prompt:'a bird'}))"), 0);
  assert.equal(visible("generatedImage(await tools.image_gen__imagegen({prompt:getPrompt()}))"), 1);
  assert.equal(visible("const r = await tools.image_gen__imagegen({}); generatedImage(s);"), 1);
  assert.equal(visible("generatedImage(await tools.image_gen__imagegen({})); image(await tools.view_image({}))"), 1);
});

test("the compaction request does not create a new wave; completion protects the recent group", t => {
  const trace = sequence(49), s = task(t, trace);
  assert.equal(s.send(trace.slice(0, 97), { checkingCompaction: true }).sent, 1);
  assert.equal(s.send(trace, { checkingCompaction: true }).sent, 0);
  const prior = sequence(24, { 1: [gen(red)], 10: [gen(blue)] }), c = task(t, prior);
  assert.equal(c.send().sent, 2);
  c.compact();
  const compacted = c.send([user, marker]);
  assert.deepEqual(compacted.report.compacted?.resent, ["IMG-002"]);
  assert.equal(compacted.sent, 1);
  assert.deepEqual(c.send([user, marker], { available: false }).report.compacted?.resent, ["IMG-001", "IMG-002"]);
  const more = sequence(30, {}).slice(1).map(i => ({ ...i, call_id: "next_" + i.call_id }));
  c.add(more);
  const next = c.send([user, marker, ...more]);
  assert.deepEqual(next.output.slice(0, compacted.output.length), compacted.output);
  const fresh = sequence(1, { 1: [gen(red)] }).slice(1).map(i => ({ ...i, call_id: "fresh" }));
  c.add(fresh);
  const withNewImage = c.send([user, marker, ...more, ...fresh]);
  assert.deepEqual(withNewImage.output.slice(0, next.output.length), next.output);
  assert.equal(withNewImage.sent, 2);
  assert.deepEqual(c.send([user, marker]).output, compacted.output);
});

test("a second compaction during active generation cannot resurrect a group retired at the first", t => {
  const s = task(t, sequence(24, { 1: [gen(red)] }));
  s.compact();
  const early = s.send([user, marker]);
  assert.deepEqual(early.report.compacted?.resent, []);
  const fresh = sequence(1, { 1: [gen(blue)] }).slice(1).map(i => ({ ...i, call_id: "fresh" }));
  s.add(fresh);
  const second = { type: "compaction", id: "C2", encrypted_content: "different" };
  s.compact(second);
  const next = s.send([user, second]);
  assert.deepEqual(next.report.compacted?.resent, ["IMG-002"]);
  assert.deepEqual(s.send([user, marker]).output, early.output);
  assert.deepEqual(s.send([user, second], { available: false }).report.compacted?.resent, ["IMG-001", "IMG-002"]);
});

function experimental(t: TestContext, n: string | null = "3", fetch = true, disabled: string[] = [], count = 6) {
  const bytes = Array.from({ length: count }, (_, i) => png(16, 16, () => [11 + i, 23, 41]));
  if (count === 8) bytes[2] = big;
  const jobs: Record<number, Job[]> = { 1: [view] };
  if (fetch) jobs[2] = [{ input: 'await tools.cam_view_image({ids:["IMG-001"]})',
    output: [text("[Image IMG-001 fetched original | unnamed]"), image(red)] }];
  bytes.forEach((data, i) => {
    jobs[i + 3] = [{ input: "await makeVariant()", output: [
      text("Generated images are saved to the local directory as /synthetic/gen-" + i + ".png by default"), image(data)] }];
  });
  const trace = sequence(count + 2, jobs);
  const s = task(t, trace, {}, disabled);
  const dir = join(s.root, "generated_images", s.access.threadId);
  mkdirSync(dir, { recursive: true });
  const save = (i: number, b: Buffer) => writeFileSync(join(dir, "gen-" + i + ".png"), b);
  bytes.forEach((b, i) => save(i, b));
  mkdirSync(join(s.root, "visual"), { recursive: true });
  if (n != null) writeFileSync(join(s.root, "visual", s.access.threadId + ".keep"), n);
  return { ...s, trace, bytes, save, run: (input = trace, options: Json = {}) => s.send(input, null, options) };
}

test("visual window: opt in locally, require a verified fetch and preserve the latest 3 or 5", t => {
  for (const off of [experimental(t, null), experimental(t, "1"), experimental(t, "3", false),
    experimental(t, "3", true, ["codex-attachment-manager@local"])]) {
    const got = off.run(off.trace, { keep: 3, visualWindow: 3 });
    assert.equal(got.report.visualWindow, undefined);
    assert.deepEqual(got.ids, []);
  }
  const s = experimental(t);
  const next = s.run();
  assert.deepEqual(next.ids, ["IMG-002", "IMG-003", "IMG-004"]);
  assert.deepEqual(s.run().output, next.output);
  assert.deepEqual(experimental(t, "5").run().ids, ["IMG-002"]);
  assert.equal(next.report.visualWindow.omitted, 3);
  assert.equal(JSON.stringify(next.report.visualWindow).includes("gen-"), false);
  assert.deepEqual(s.run(s.trace, { tools: [] }).ids, []);
  assert.deepEqual(s.run(s.trace, { previous_response_id: "prev" }).ids, []);
  assert.deepEqual(s.run(s.trace, { tool_choice: "none" }).ids, []);
  s.select("manual");
  assert.deepEqual(s.run().ids, []);
});

test("visual window: mismatched file, mixed output and pinned result stay full size", t => {
  const s = experimental(t);
  s.save(0, s.bytes[1]);
  assert.deepEqual(s.run().ids, ["IMG-003", "IMG-004"]);
  const row = s.trace[8];
  const withRemote = s.trace.with(8, { ...row, output: [...row.output, { type: "input_image", image_url: "https://example.invalid/reference" }] });
  assert.deepEqual(s.run(withRemote).ids, ["IMG-004"]);
  const key = findImages(s.trace).find(r => r.name === "gen-2.png")!.key;
  writeSelection({ threadId: s.access.threadId, auto: true, autoSince: at, autoAt: at,
    pinned: { [key]: { id: "IMG-004", at } }, unchecked: {} }, s.root);
  assert.deepEqual(s.run(withRemote).ids, []);
});

test("visual window: after compaction only selected originals are restored, exact recall works", t => {
  const s = experimental(t);
  s.compact();
  const got = s.run([user, marker]);
  assert.equal(got.report.visualWindow.omitted, 3);
  assert.deepEqual(got.report.compacted.resent, ["IMG-001", "IMG-005", "IMG-006", "IMG-007"]);
  const more = sequence(1, { 1: [{ input: 'await tools.cam_view_image({ids:["IMG-002"]})',
    output: [text("[Image IMG-002 fetched original | unnamed]"), image(s.bytes[0])] }] })
    .slice(1).map(x => ({ ...x, call_id: "recall" }));
  s.add(more);
  const recalled = s.run([user, marker, ...more]);
  const digest = findImages(s.trace).find(r => r.name === "gen-0.png")!.contentId;
  assert.equal(findImages(recalled.output).filter(ref => ref.contentId === digest).length, 1);
  assert.equal(recalled.report.compacted.resent.includes("IMG-002"), false);
});

test("visual window: soft cap works on entire tool batches, never the most recent five", t => {
  const s = experimental(t, "3", true, [], 0);
  const jobs: Record<number, Job[]> = {};
  for (let i = 1; i <= 6; i++) jobs[i] = [{ input: "inspect()", output: [image(big), image(big)] }];
  const extra = sequence(6, jobs).slice(1).map(x => ({ ...x, call_id: "pair-" + x.call_id }));
  s.add(extra);
  const got = s.run([...s.trace, ...extra]);
  const plan = got.report.visualWindow;
  assert.ok(plan.estimatedBefore > plan.softBytes);
  assert.ok(plan.omitted > 0 && plan.omitted <= 6);
  assert.equal(plan.omitted % 2, 0);
  assert.ok(plan.estimatedAfter <= plan.softBytes);
  assert.ok(plan.details.filter((d: Json) => d.reason === "recent").length >= 5);
});

test("visual window: zstd Responses body keeps original PNGs, including a multi-chunk source", t => {
  const s = experimental(t, "3", true, [], 8);
  const z = (items: Json[]) => {
    const wire = zstdCompressSync(Buffer.from(JSON.stringify({ input: items, stream: true, tools })));
    const { body, report } = rewriteBody(wire, "zstd", s.access.threadId, join(s.root, "sessions"),
      s.root, s.access.turnId);
    const result = JSON.parse(zstdDecompressSync(body).toString("utf8"));
    const sent = findImages(result.input).map(r => r.contentId);
    assert.equal(report.visualWindow.omitted, 5);
    assert.equal(report.encodedAfter, body.length);
    assert.ok(body.length < wire.length);
    return sent;
  };
  const before = findImages(s.trace).map(ref => ref.contentId);
  const sent = z(s.trace);
  assert.deepEqual(sent, [...before.slice(0, 2), ...before.slice(-3)]);
  assert.deepEqual(z(s.trace), sent);
  assert.deepEqual(findImages(s.trace).map(r => r.contentId), before);
});

function recalledSet(t: TestContext, count=6, parallel=false) {
  const pictures=Array.from({length:count},(_,i)=>png(16,16,()=>[i+1,35,61]));
  const name=(i:number)=>"IMG-"+String(i+1).padStart(3,"0");
  const prior={type:"message",role:"user",id:"old",content:pictures.map(image)};
  const fetch=(i:number)=>({input:'await tools.cam_view_image({ids:["'+name(i)+'"]})',
    output:[text("[Image "+name(i)+" fetched original | unnamed]"),image(pictures[i])]});
  const jobs:Record<number,Job[]>={};
  if(parallel)jobs[1]=pictures.map((_,i)=>fetch(i));
  else pictures.forEach((_,i)=>jobs[i+1]=[fetch(i)]);
  const trace=sequence(parallel?1:count,jobs);
  const s=task(t,trace,{},[],prior);
  const write=(pinned:Record<string,{id:string;at:string}>={})=>writeSelection({
    threadId:s.access.threadId,auto:true,autoSince:at,autoAt:at,pinned,unchecked:{}},s.root);
  write();
  mkdirSync(join(s.root,"visual"));
  const config=join(s.root,"visual",s.access.threadId+".keep");
  writeFileSync(config,"3");
  const input=[prior,...trace];
  const run=(items=input)=>s.send(items,null);
  const step=(id:string,job:Job)=>sequence(1,{1:[job]}).slice(1).map(row=>({...row,call_id:id}));
  const compare=(output:Json[])=>findImages(output).map(ref=>findImages([prior]).findIndex(x=>x.contentId===ref.contentId));
  return {...s,input,pictures,run,compare,step,fetch,write,config};
}

test("visual window: use latest three distinct verified recalls, refresh a repeated id, preserve earlier snapshots",t=>{
  const s=recalledSet(t,25);
  const old=s.run();
  assert.deepEqual(s.compare(old.output),[22,23,24]);
  assert.equal(old.report.visualWindow.recall.omitted,22);
  const again=s.step("again",s.fetch(0));s.add(again);
  const next=s.run([...s.input,...again]);
  assert.deepEqual(s.compare(next.output),[23,24,0]);
  assert.equal(next.report.visualWindow.recall.omitted,23);
  assert.deepEqual(s.run().output,old.output);
  assert.equal(next.report.sentImageHashes.length,3);
  assert.deepEqual(s.compare(s.run(s.input.slice(0,8)).output),[0,1,2]);
  writeFileSync(s.config,"5");
  assert.deepEqual(s.compare(s.run().output),[20,21,22,23,24]);
});
test("visual window: fresh parallel fetches are delivered intact before retirement and can be requested again",t=>{
  const s=recalledSet(t,6,true);
  assert.deepEqual(s.compare(s.run().output),[0,1,2,3,4,5]);
  const after=s.step("consumed",render);s.add(after);
  assert.deepEqual(s.compare(s.run([...s.input,...after]).output),[3,4,5]);
  const more=s.step("refetch",s.fetch(1));s.add(more);
  assert.deepEqual(s.compare(s.run([...s.input,...after,...more]).output),[4,5,1]);
});
test("visual window: pinned originals, manual mode, missing tool and mismatched bytes remain available",t=>{
  const s=recalledSet(t);
  const key=findImages([s.input[0]])[0].key;
  s.write({[key]:{id:"IMG-001",at}});
  assert(s.compare(s.run().output).includes(0));
  s.write();
  const wrong=s.input.with(3,{...s.input[3],output:[s.input[3].output[0],image(blue)]});
  assert(s.compare(s.run(wrong).output).includes(-1));
  const no=s.send(s.input,null,{tools:[]});
  assert.equal(no.report.visualWindow,undefined);
  assert.equal(no.sent,6);
  s.select("manual");
  assert.equal(s.run().report.visualWindow,undefined);
  writeFileSync(s.config,"0");
  s.write();assert.equal(s.run().sent,6);
});
test("visual window: compaction does not resurrect stale recalls, exact re-fetch still works",t=>{
  const s=recalledSet(t);
  s.compact();
  const after=s.run([user,marker]);
  assert.deepEqual(after.report.compacted.resent,["IMG-004","IMG-005","IMG-006"]);
  assert.equal(after.report.visualWindow.recall.skippedRestores,3);
  assert.equal(after.sent,3);
  const more=s.step("refetch",s.fetch(0));s.add(more);
  const next=s.run([user,marker,...more]);
  assert.deepEqual(next.report.compacted.resent,["IMG-005","IMG-006"]);
  assert.deepEqual(s.compare(next.output).sort(),[0,4,5]);
  assert.deepEqual(s.run([user,marker]).output,after.output);
});
test("visual window: recall retirement never evicts the three latest actual generated PNGs",t=>{
  const s=experimental(t);
  let trail=[...s.trace];
  for(let i=0;i<5;i++){
    const id="IMG-"+String(i+2).padStart(3,"0");
    const extra=sequence(1,{1:[{input:'await tools.cam_view_image({ids:["'+id+'"]})',
      output:[text("[Image "+id+" fetched original | unnamed]"),image(s.bytes[i])]}]})
      .slice(1).map(x=>({...x,call_id:"r"+i}));
    s.add(extra);trail.push(...extra);
  }
  const got=s.run(trail);
  assert.equal(got.report.visualWindow.recall.omitted,3);
  const refs=findImages(got.output);
  for(const im of findImages(s.trace).slice(-3))assert(refs.some(x=>x.key===im.key&&x.contentId===im.contentId));
});
