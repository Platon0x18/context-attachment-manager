// Real loopback HTTP tests for the engine's cancellation and broken-response handling.
// The child fixture replaces only the outbound TLS handshake; no remote service or model is contacted.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { appendFileSync, readFileSync, readdirSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { buffer } from "node:stream/consumers";
import test, { type TestContext } from "node:test";
import { fileURLToPath } from "node:url";
import { zstdDecompressSync, brotliCompressSync, deflateSync, gunzipSync, gzipSync, zstdCompressSync } from "node:zlib";
import { WsDecoder, wsFrame } from "../../plugin/src/core/engine/ws-frames.ts";
import { writeSelection } from "../../plugin/src/core/selection.ts";
import { readUsage } from "../../plugin/src/core/usage.ts";
import { usualRequest, usualSession } from "./claude-fixtures.ts";
import { engineTestPort } from "./proxy-test-ports.ts";
import { blue, line, red, startThread, THREAD, turn } from "./testfixtures.ts";
import { png } from "./testkit.ts";

async function bounded<T>(promise: Promise<T>, message: string, ms = 2000): Promise<T> {
  let timer: NodeJS.Timeout;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(message)), ms); })]);
  } finally { clearTimeout(timer!); }
}

async function fixture(t: TestContext, handler: http.RequestListener, connectDelay = 0, engineArgs: string[] = [], failures = 0, guard = false, failDialAt = 0) {
  const root = mkdtempSync(join(tmpdir(), "cam-http-lifecycle-"));
  if (guard) writeFileSync(join(root, "codex-stop-replay"), "");
  const upstream = http.createServer(handler);
  const sockets = new Set<net.Socket>();
  upstream.on("connection", socket => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
  const upstreamPort = (upstream.address() as { port: number }).port;
  const port = await engineTestPort("http");
  const child = spawn(process.execPath, [fileURLToPath(new URL("./proxy-http-fixture.ts", import.meta.url))], {
    env: { ...process.env, CAM_DATA_DIR: root, CODEX_HOME: root, CODEX_SQLITE_HOME: root, CLAUDE_CONFIG_DIR: root, CAM_TEST_PROXY_PORT: String(port), CAM_TEST_UPSTREAM_PORT: String(upstreamPort), CAM_TEST_SETUP_FAILURES: String(failures), CAM_TEST_FAIL_DIAL_AT: String(failDialAt), CAM_TEST_CONNECT_DELAY: String(connectDelay), CAM_TEST_ENGINE_ARGS: engineArgs.join(" "), NO_PROXY: "*", no_proxy: "*" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stderr.on("data", (chunk) => { output += chunk; });
  const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
  t.after(async () => {
    child.kill();
    await bounded(exited, "synthetic engine did not exit");
    for (const socket of sockets) socket.destroy(); // closeAllConnections excludes upgraded sockets.
    upstream.closeAllConnections();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
    rmSync(root, { recursive: true, force: true });
  });
  await bounded(new Promise<void>((resolve, reject) => {
    child.on("error", reject);
    child.on("exit", (code) => reject(new Error(`synthetic engine exited (${code}): ${output}`)));
    child.stdout.on("data", (chunk) => {
      output += chunk;
      if (output.includes(`http://127.0.0.1:${port}/`)) resolve();
    });
  }), "synthetic engine did not start", 10000);
  return { port, upstream, root };
}

function request(port: number) {
  const body = JSON.stringify({ input: [] });
  const client = http.request({ hostname: "127.0.0.1", port, path: "/backend-api/codex/responses", method: "POST", headers: { "content-type": "application/json", "content-length": Buffer.byteLength(body) } });
  // A cancelled stream is allowed to surface as a reset. Individual tests assert its observable lifecycle.
  client.on("error", () => {});
  client.end(body);
  return client;
}

test("HTTP cancellation during the upstream handshake closes the pending socket", async (t) => {
  const { port, upstream } = await fixture(t, () => assert.fail("cancelled request must not reach the upstream"), 10000);
  const connected = new Promise<import("node:net").Socket>((resolve) => upstream.once("connection", resolve));
  const client = request(port);
  t.after(() => client.destroy());
  const socket = await bounded(connected, "synthetic handshake did not start");
  const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
  client.destroy();
  await bounded(closed, "pending upstream socket stayed open after cancellation");
});

test("HTTP client cancellation closes the upstream response", async (t) => {
  let upstreamClosed!: () => void;
  const closed = new Promise<void>((resolve) => { upstreamClosed = resolve; });
  const { port } = await fixture(t, (req, res) => {
    req.resume();
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write("data: synthetic\n\n");
    res.once("close", upstreamClosed);
  });
  const client = request(port);
  t.after(() => client.destroy());
  await bounded(new Promise<void>((resolve) => {
    client.once("response", (response) => {
      response.once("data", () => { response.destroy(); client.destroy(); resolve(); });
    });
  }), "client did not receive synthetic data");
  await bounded(closed, "upstream stayed open after client cancellation");
});

test("a truncated upstream HTTP response closes the client stream", async (t) => {
  let drop!: () => void;
  const { port } = await fixture(t, (req, res) => {
    req.resume();
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write("data: incomplete\n\n");
    drop = () => res.destroy();
  });
  const client = request(port);
  t.after(() => client.destroy());
  await bounded(new Promise<void>((resolve) => {
    client.once("response", (response) => {
      response.on("error", () => {});
      response.once("close", resolve);
      response.once("data", () => drop());
    });
  }), "client hung after the upstream response broke");
});

test("a complete HTTP response keeps its status, headers, and bytes", async (t) => {
  const expected = Buffer.from([0, 255, 10, 128, 42]);
  const { port } = await fixture(t, (req, res) => {
    req.resume();
    res.writeHead(201, { "content-type": "application/octet-stream", "x-synthetic": "unchanged" });
    res.end(expected);
  });
  const client = request(port);
  const result = await bounded(new Promise<{ status: number; header: unknown; body: Buffer }>((resolve, reject) => {
    client.once("response", (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("error", reject);
      response.on("end", () => resolve({ status: response.statusCode!, header: response.headers["x-synthetic"], body: Buffer.concat(chunks) }));
    });
  }), "complete response did not finish");
  assert.deepEqual(result, { status: 201, header: "unchanged", body: expected });
});

test("only a successfully delivered Claude rewrite contributes usage, once, at its final decoded size", async t => {
  const original = Buffer.from(JSON.stringify({
    tools: [{ name: "Read", input_schema: { type: "object" } }], messages: usualRequest(),
  }));
  const attempts: Buffer[] = [];
  let mode = "";
  const { port, root } = await fixture(t, async (req, res) => {
    const sent = gunzipSync(await buffer(req));
    attempts.push(sent);
    if (mode === "error") res.writeHead(500).end("failed");
    else if (mode === "truncated") {
      res.writeHead(200, { "content-length": "500" });
      res.write("partial");
      setTimeout(() => res.destroy(), 30);
    } else if (mode === "fallback" ? !sent.equals(original) : attempts.length === 1) {
      res.writeHead(400).end("invalid thinking signature");
    } else res.writeHead(200).end("{}");
  });
  const { t: transcript, p1 } = usualSession();
  const dir = join(root, "projects", "synthetic");
  mkdirSync(dir, { recursive: true });
  let sequence = 0;
  const run = async (scenario: string) => {
    attempts.length = 0;
    mode = scenario;
    const session = "11111111-2222-4333-8444-55555555555" + ++sequence;
    writeFileSync(join(dir, session + ".jsonl"), transcript.records.map(r => JSON.stringify(r)).join("\n") + "\n");
    writeSelection({ threadId: session, auto: false, unchecked: { [p1 + "#1"]: { id: "IMG-002", at: new Date().toISOString() } } }, join(root, "claude", "selection"));
    return bounded(new Promise<number>((resolve, reject) => {
      const req = http.request({ hostname: "127.0.0.1", port, path: "/v1/messages", method: "POST",
        headers: { "x-claude-code-session-id": session, "content-encoding": "gzip", "content-type": "application/json" } }, res => {
        res.once("error", () => resolve(-1));
        res.once("end", () => resolve(res.statusCode!));
        res.resume();
      });
      req.once("error", reject);
      req.end(gzipSync(original));
    }), scenario + " did not settle", 5000);
  };
  assert.equal(await run("error"), 500);
  assert.equal(await run("truncated"), -1);
  assert.equal(await run("fallback"), 200);
  assert(attempts.length > 1);
  assert.deepEqual(attempts.at(-1), original);
  assert.equal(readUsage(root).totals.requests, 0);
  assert.equal(await run("retry"), 200);
  assert.equal(attempts.length, 2);
  assert.notEqual(attempts[1].length, attempts[0].length);
  // Wait for the engine process to finish handling its last response.
  await fetch("http://127.0.0.1:" + port + "/__cam/health").then(res => res.text());
  const { requests, images, omitted, bytesReduced } = readUsage(root).totals;
  assert.deepEqual([requests, images, omitted, bytesReduced], [1, 4, 1, original.length - attempts[1].length]);
});

// 2026-10-19: Node leaves an upgraded socket without an 'error' listener of its own. Codex resetting the connection
// the engine had just declined with 426 threw there and stopped the engine (four probe engines at once).
test("a declined WebSocket upgrade that the client resets leaves the engine running", async (t) => {
  const { port, root } = await fixture(t, () => assert.fail("a declined upgrade must not reach the upstream"), 0, ["--force-http"]);
  startThread(join(root, "sessions"), THREAD, { source: "cli" });
  writeSelection({ threadId: THREAD, auto: true, autoSince: new Date().toISOString(), unchecked: {} }, join(root, "selection"));
  const identity = "X-Codex-Turn-Metadata: " + JSON.stringify({ thread_id: THREAD, turn_id: "t1" });
  for (let i = 0; i < 5; i++) {
    const socket = net.connect(port, "127.0.0.1");
    socket.on("error", () => {});
    const answer = await bounded(new Promise<string>((resolve) => {
      socket.once("data", (chunk) => { resolve(String(chunk)); socket.resetAndDestroy(); });
      socket.write(["GET /backend-api/codex/responses HTTP/1.1", `Host: 127.0.0.1:${port}`, ...(i ? [identity] : []),
        "Connection: Upgrade", "Upgrade: websocket", "Sec-WebSocket-Version: 13", "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==", "", ""].join("\r\n"));
    }), `upgrade ${i + 1} got no answer`);
    assert.match(answer, /^HTTP\/1\.1 426 /);
  }
  await new Promise((resolve) => setTimeout(resolve, 300));
  const status = await bounded(new Promise<number>((resolve, reject) => {
    http.get({ hostname: "127.0.0.1", port, path: "/__cam/health" }, (response) => { response.resume(); resolve(response.statusCode ?? 0); }).on("error", reject);
  }), "the engine did not answer after the resets");
  assert.equal(status, 200);
});

test("the normal engine refuses conflicting thread identities before a managed upgrade", async t => {
  const { port, root } = await fixture(t, () => assert.fail("upgrade unexpectedly reached upstream"));
  startThread(join(root, "sessions"), THREAD, { source: "cli" });
  writeSelection({ threadId: THREAD, auto: true, autoSince: new Date().toISOString(), unchecked: {} }, join(root, "selection"));
  const status = await bounded(new Promise<number>((resolve, reject) => {
    const req = http.get({ hostname: "127.0.0.1", port, path: "/backend-api/codex/responses", headers: {
      "x-codex-turn-metadata": JSON.stringify({ thread_id: THREAD, turn_id: "t" }),
      "thread-id": THREAD.slice(0,-1)+"e",
      connection: "Upgrade", upgrade: "websocket", "sec-websocket-version": "13",
      "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
    } }, res => { res.resume(); resolve(res.statusCode!); });
    req.once("error", reject);
    req.once("upgrade", (_, socket) => { socket.destroy(); resolve(101); });
  }), "default engine did not decline the automatic task");
  assert.equal(status, 426);
});

// Exercise the actual proxy routing, with two fresh TCP upgrades and the
// selection file shared between the fixture and the engine child process.
for (const failures of [0, 2]) test(`managed ChatGPT sockets after ${failures} setup failures reapply automatic selection on reconnect and refuse a stale delta before HTTP fallback`, async t => {
  type Json = Record<string, any>;
  const path = "/backend-api/codex/responses";
  const posted: Json[] = [], sent: Json[] = [], destinations: string[] = [];
  const { port, upstream, root } = await fixture(t, async (req, res) => {
    const data = Buffer.concat(await Array.fromAsync(req));
    posted.push(JSON.parse(data.toString("utf8")));
    res.writeHead(200, { "content-type": "application/json" }).end("{}");
  }, 0, [], failures);
  const user = (text: string) => ({ type: "message", role: "user", content: [{ type: "input_text", text }] });
  const call = (call_id: string) => ({ type: "function_call", name: "read_stage", call_id, arguments: "{}" });
  const result = (call_id: string, bytes: Buffer) => ({ type: "function_call_output", call_id,
    output: [{ type: "input_image", image_url: "data:image/png;base64," + bytes.toString("base64") }] });
  const answer = { type: "message", role: "assistant", content: [{ type: "output_text", text: "Done" }] };
  const record = (...values: Json[]) => values.map(v => line("response_item", v)).join("");
  const initial = { type: "input_image", image_url: "data:image/png;base64," + png(2, 2, () => [0, 255, 0]).toString("base64") };
  const prompt = user("First");
  const first = { ...prompt, id: "upload", content: [...prompt.content, initial] };
  const next = user("Next"), a = result("a", red), b = result("b", blue);
  const file = startThread(join(root, "sessions"), THREAD, { source: "vscode" }, 0, turn("t1") + record(first));
  const dir = join(root, "selection"), at = new Date().toISOString();
  const selection = { threadId: THREAD, auto: true, autoSince: at, unchecked: {} };
  writeSelection(selection, dir);
  const frame = (obj: Json, masked: boolean) => wsFrame(1, Buffer.from(JSON.stringify(obj)), { masked, deflate: true });
  upstream.on("upgrade", (req, socket) => {
    destinations.push(req.headers.host + req.url!);
    socket.on("error", () => {});
    socket.write(["HTTP/1.1 101 Switching Protocols", "Connection: Upgrade", "Upgrade: websocket",
      "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", "Sec-WebSocket-Extensions: permessage-deflate", "", ""].join("\r\n"));
    const read = new WsDecoder({ masked: true, deflate: true, maxBytes: 1024 * 1024 });
    socket.on("data", chunk => {
      for (const msg of read.push(chunk)) {
        if (msg.opcode === 8) { socket.end(); return; }
        sent.push(JSON.parse(msg.data.toString("utf8")));
        const item = sent.length === 1 ? call("a") : sent.length === 3 ? call("b") : answer;
        socket.write(frame({ type: "response.completed", response: { id: "r" + sent.length, status: "completed", output: [item] } }, false));
      }
    });
  });
  const headers = (turn_id: string, thread_id = THREAD) => ({ authorization: "Bearer eyJ.synthetic.token", "chatgpt-account-id": "acct",
    "x-codex-turn-metadata": JSON.stringify({ thread_id, turn_id }) });
  const open = (turnId: string, thread = THREAD) => bounded(new Promise<Duplex | number>((resolve, reject) => {
    const req = http.request({ hostname: "127.0.0.1", port, path, agent: false, headers: { ...headers(turnId, thread), connection: "Upgrade",
      upgrade: "websocket", "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==", "sec-websocket-version": "13",
      "sec-websocket-extensions": "permessage-deflate; client_max_window_bits" } });
    req.once("upgrade", (res, socket) => {
      assert.equal(res.statusCode, 101);
      socket.on("error", () => {});
      t.after(() => socket.destroy());
      resolve(socket);
    });
    req.once("response", res => { res.resume(); resolve(res.statusCode!); });
    req.once("error", reject);
    req.end();
  }), "upgrade timeout", 5000);
  async function connect(turn_id: string) {
    const socket = await open(turn_id);
    assert(typeof socket !== "number", "expected a managed upgrade, got " + socket);
    const read = new WsDecoder({ masked: false, deflate: true, maxBytes: 1024 * 1024 });
    const closed = new Promise<void>(resolve => socket.once("close", () => resolve()));
    const codes: number[] = [];
    socket.on("data", chunk => {
      for (const msg of read.push(chunk)) {
        if (msg.opcode === 8) codes.push(msg.data.readUInt16BE());
        else socket.emit("reply", JSON.parse(msg.data.toString("utf8")).response.id);
      }
    });
    const send = (input: Json[], previous_response_id?: string) => {
      socket.write(frame({ type: "response.create", input, previous_response_id, client_metadata: { thread_id: THREAD, turn_id } }, true));
    };
    const exchange = (input: Json[], previous?: string) => bounded(new Promise<string>(resolve => {
      socket.once("reply", resolve);
      send(input, previous);
    }), "missing response", 5000);
    return { send, exchange, codes, closed };
  }
  const one = await connect("t1");
  const r1 = await one.exchange([first]);
  appendFileSync(file, record(call("a"), a));
  assert.equal(await one.exchange([a], r1), "r2");
  await bounded(one.closed, "completed turn did not close", 5000);
  assert.deepEqual(one.codes, [1000]);
  assert.equal(sent[0].input[0].role, "developer");
  assert.match(sent[0].input[1].content.at(-2).text, /IMG-001/);
  assert.deepEqual(sent[0].input[1].content.at(-1), initial);
  assert.equal(sent[1].previous_response_id, "r1");
  assert.equal(sent[1].input.length, 2);
  assert.deepEqual(sent[1].input[1],{type:"message",role:"developer",content:[{type:"input_text",text:""}]});
  assert.equal(sent[1].input[0].call_id, "a");
  assert.match(sent[1].input[0].output[0].text, /IMG-002/);
  assert.deepEqual(sent[1].input[0].output[1], a.output[0]);
  appendFileSync(file, record(answer) + turn("t2") + record(next));
  const full = [first, call("a"), a, answer, next];
  const two = await connect("t2");
  const r3 = await two.exchange(full);
  assert.equal(r3, "r3");
  assert.equal(sent[2].previous_response_id, undefined);
  assert(!JSON.stringify(sent[2]).includes(initial.image_url));
  assert(!JSON.stringify(sent[2]).includes(a.output[0].image_url));
  assert.match(sent[2].input.find((item: Json) => item.id === first.id).content.at(-1).text, /IMG-001/);
  assert.match(sent[2].input.find((item: Json) => item.type === a.type).output[0].text, /IMG-002/);
  appendFileSync(file, record(call("b"), b));
  writeSelection({ ...selection, auto: false, unchecked: { "function_call_output:b#0": { id: "IMG-003", at } } }, dir);
  two.send([b], r3);
  await bounded(two.closed, "stale connection stayed open", 5000);
  assert.equal(sent.length, 3, "unchecked bytes reached the WS provider");
  assert.equal(await open("t2"), 426);
  assert.deepEqual(destinations, ["chatgpt.com" + path, "chatgpt.com" + path]);
  const status = await bounded(new Promise<number>((resolve, reject) => {
    const req = http.request({ hostname: "127.0.0.1", port, path, agent: false, method: "POST",
      headers: { ...headers("t2"), "content-type": "application/json" } }, res => { res.resume(); resolve(res.statusCode!); });
    req.once("error", reject);
    req.end(JSON.stringify({ input: [...full, call("b"), b] }));
  }), "HTTP retry timeout", 5000);
  assert.equal(status, 200);
  assert.equal(posted.length, 1);
  assert(JSON.stringify(posted[0]).includes(initial.image_url));
  assert(JSON.stringify(posted[0]).includes(a.output[0].image_url));
  assert(!JSON.stringify(posted[0]).includes(b.output[0].image_url));
  assert.match(posted[0].input.at(-1).output[0].text, /IMG-003/);
  // Restoring automatic mode cannot bypass this thread's fallback interval.
  writeSelection(selection, dir);
  assert.equal(await open("t2"), 426);
  assert.equal(destinations.length, 2);
  // The fallback interval is local to THREAD. A valid upgrade for a second
  // task cannot carry a payload still bound to the first one.
  const other = THREAD.slice(0, -1) + "e";
  startThread(join(root, "sessions"), other, { source: "cli" }, 0, turn("t2") + record(next));
  writeSelection({ ...selection, threadId: other }, dir);
  const socket = await open("t2", other);
  assert(typeof socket !== "number");
  const closed = new Promise<void>(resolve => socket.once("close", () => resolve()));
  socket.resume();
  socket.write(frame({ type: "response.create", input: full, client_metadata: { thread_id: THREAD, turn_id: "t2" } }, true));
  await bounded(closed, "foreign request did not close the upgraded socket", 5000);
  assert.equal(destinations.length, 3);
  assert.equal(sent.length, 3, "another task's request reached the provider");
  // The first full request, its image-bearing delta, the next full request,
  // and a single HTTP replay. Neither the stale nor the foreign frame counted.
  const { requests, images, omitted } = readUsage(root).totals;
  assert.deepEqual([requests, images, omitted], [4, 7, 3]);
});

// 2026-10-22: Codex logged in with an API key sends its key through the plugin's base URL; the engine passes it on
// to api.openai.com/v1, where Codex would send it without the plugin. A ChatGPT login still goes to chatgpt.com.
test("Codex's API-key requests reach api.openai.com/v1, over HTTP and WebSocket", async (t) => {
  const seen: { host?: string; url?: string; auth?: string }[] = [];
  const { port, upstream } = await fixture(t, (req, res) => {
    req.resume();
    seen.push({ host: req.headers.host, url: req.url, auth: req.headers.authorization });
    res.writeHead(200, { "content-type": "application/json" });
    res.end("{}");
  });
  const post = (headers: Record<string, string>) => bounded(new Promise<number>((resolve, reject) => {
    const body = JSON.stringify({ input: [] });
    const client = http.request({ hostname: "127.0.0.1", port, path: "/backend-api/codex/responses", method: "POST", agent: false, headers: { "content-type": "application/json", "content-length": String(Buffer.byteLength(body)), ...headers } }, (response) => { response.resume(); response.on("end", () => resolve(response.statusCode ?? 0)); });
    client.on("error", reject);
    client.end(body);
  }), "request did not finish");
  assert.equal(await post({ authorization: "Bearer sk-test-not-a-real-key" }), 200);
  assert.equal(await post({ authorization: "Bearer eyJ.synthetic.token", "chatgpt-account-id": "acct" }), 200);
  assert.deepEqual(seen, [
    { host: "api.openai.com", url: "/v1/responses", auth: "Bearer sk-test-not-a-real-key" },
    { host: "chatgpt.com", url: "/backend-api/codex/responses", auth: "Bearer eyJ.synthetic.token" },
  ]);
  const upgraded = new Promise<{ host?: string; url?: string }>((resolve) => upstream.once("upgrade", (req, socket) => {
    socket.on("error", () => {});
    resolve({ host: req.headers.host, url: req.url });
    socket.end("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n");
  }));
  const socket = net.connect(port, "127.0.0.1");
  socket.on("error", () => {});
  t.after(() => socket.destroy());
  socket.write(["GET /backend-api/codex/responses HTTP/1.1", `Host: 127.0.0.1:${port}`, "Authorization: Bearer sk-test-not-a-real-key", "Connection: Upgrade", "Upgrade: websocket", "Sec-WebSocket-Version: 13", "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==", "", ""].join("\r\n"));
  assert.deepEqual(await bounded(upgraded, "upgrade did not reach the upstream"), { host: "api.openai.com", url: "/v1/responses" });
});

for (const failure of ["lost", "eof", "down", "disabled"]) test("Codex replay guard: " + failure, async t => {
  let accepted = 0;
  const { port, root } = await fixture(t, async (req, res) => {
    await buffer(req);
    accepted++;
    if (accepted === 1 && failure !== "eof") return res.destroy();
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write('event: response.created\r\ndata: {"type":"response.created"}\r\n\r\n');
    if (accepted === 1) return res.end();
    res.write('event: response.comp');
    res.end('leted\r\ndata: {"type":"response.completed","response":{"id":"resp_ok","status":"completed"}}\r\n\r\n');
  }, 0, [], failure === "down" ? 100 : 0, failure !== "disabled");
  const post = async (turn: string) => {
    const response = await fetch("http://127.0.0.1:" + port + "/backend-api/codex/responses", {
      method: "POST", headers: { "content-type": "application/json",
        "x-codex-turn-metadata": JSON.stringify({ thread_id: THREAD, turn_id: turn }) },
      body: '{"input":[],"stream":true}',
    });
    return { status: response.status, text: await response.text() };
  };
  const first = await post("turn1");
  if (failure === "disabled") {
    assert.equal(first.status, 502);
    return;
  }
  if (failure === "down") {
    assert.equal(first.status, 400);
    assert.equal(JSON.parse(first.text).error.code, "cam_not_delivered");
    assert.equal(accepted, 0);
    return;
  }
  assert.equal(first.status, failure === "lost" ? 400 : 200);
  const retry = await post("turn1");
  assert.equal(retry.status, 400);
  assert.equal(JSON.parse(retry.text).error.code, "cam_outcome_unknown");
  assert.equal(accepted, 1);
  // A new turn is independent. A completed response also allows tool follow-ups.
  assert.equal((await post("turn2")).status, 200);
  assert.equal((await post("turn2")).status, 200);
  assert.equal(accepted, 3);
  const report = execFileSync(process.execPath, [join(import.meta.dirname, "cam-network-report.ts")], {
    env: { ...process.env, CAM_DATA_DIR: root }, encoding: "utf8",
  });
  assert.ok(!report.includes(THREAD));
  const rows = JSON.parse(report);
  assert.equal(rows[1].phase, "blocked");
  assert.equal(rows[1].attempts, 0);
  assert.equal(rows.at(-1).sameWireBody, true);
});

for (const explicit of [true,false]) test("single-use continuation after abrupt SSE close, declared="+explicit, async t => {
  let accepted = 0;
  const call = { type:"function_call", call_id:"fresh", name:"update_plan", arguments:"{}" };
  const result = {type:"function_call_output",call_id:"fresh",output:"done"};
  const { port } = await fixture(t, async (req, res) => {
    await buffer(req);
    accepted++;
    res.writeHead(200, explicit ? {"content-type":"text/event-stream"} : {});
    if (!explicit) res.write('data: {"type":"response.created","response":{"id":"resp_test"}}\n\n');
    const response = {id:"resp_test", status:"completed", output:accepted===1?[call]:[]};
    res.write("data: "+JSON.stringify({type:"response.completed",response})+"\n\n");
    if (accepted === 1) setTimeout(()=>res.destroy(), 60);
    else res.end();
  },0,[],0,true);
  const post = (input: unknown[]) => fetch("http://127.0.0.1:"+port+"/backend-api/codex/responses", {
    method:"POST",headers:{"content-type":"application/json","x-codex-turn-metadata":JSON.stringify({thread_id:THREAD,turn_id:"same"})},
    body:JSON.stringify({input,stream:true})
  });
  await assert.rejects((await post([])).text());
  for (const input of [[],[result],[call],[call,{...result,call_id:"other"}],[{type:"message",role:"user",content:"changed"}]]) {
    assert.equal((await post(input)).status,400);
  }
  const next = () => post([call,result]).then(r=>r.status);
  assert.deepEqual((await Promise.all([next(),next()])).sort(),[200,400]);
  assert.equal((await post([])).status,400);
  assert.equal(accepted,2);
});

// Keep the original wire bytes even if a gzip trailer is missing.
function guardedResponse(port: number, turn: string, input: unknown[], path = "responses", window?: number) {
  return new Promise<http.IncomingMessage>((resolve, reject) => {
    const req = http.request({
      hostname: "127.0.0.1", port, path: "/backend-api/codex/" + path, method: "POST",
      headers: { "content-type": "application/json",
        ...(window === undefined ? {} : {"x-codex-window-id": THREAD+":"+window}),
        "x-codex-turn-metadata": JSON.stringify({ thread_id: THREAD, turn_id: turn }) },
      signal: AbortSignal.timeout(5000),
    }, resolve);
    req.once("error", reject);
    req.end(JSON.stringify({ input, stream: true }));
  });
}

async function guardedPost(port: number, turn: string, input: unknown[] = [], path = "responses") {
  const response = await guardedResponse(port, turn, input, path);
  const bytes = await buffer(response);
  return { status: response.statusCode, coding: response.headers["content-encoding"], bytes, text: bytes.toString() };
}

test("missing MIME, premature EOF and ambiguous upstream gateway failures", async t => {
  let accepted = 0;
  const statuses = [200, 200, 500, 502, 503, 504];
  const {port} = await fixture(t, async (req,res) => {
    await buffer(req);
    const code = statuses[accepted++];
    res.writeHead(code ?? 500);
    res.end(accepted === 2 ? "data: {" : "");
  }, 0, [], 0, true);
  for (const [index,code] of statuses.entries()) {
    const turn = "case-" + index;
    assert.equal((await guardedPost(port,turn)).status, code);
    const retry = await guardedPost(port,turn);
    assert.equal(retry.status,400);
    assert.equal(JSON.parse(retry.text).error.code,"cam_outcome_unknown");
    assert.equal(accepted,index+1);
  }
});

test("block a concurrent duplicate without canceling the first request or an independent turn", async t => {
  let accepted = 0;
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const {port} = await fixture(t, async (req,res) => {
    await buffer(req);
    if (++accepted === 1) {
      started.resolve();
      await release.promise;
    }
    res.writeHead(200, {"content-type":"text/event-stream"});
    res.end('data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}\n\n');
  }, 0, [], 0, true);
  const input = [{type:"message",content:"x".repeat(2*1024*1024)}];
  const first = guardedPost(port,"same",input);
  try {
    await bounded(started.promise,"original not received");
    const duplicate = await guardedPost(port,"same",input);
    assert.equal(duplicate.status,400);
    assert.equal(JSON.parse(duplicate.text).error.code,"cam_request_in_progress");
    assert.equal((await guardedPost(port,"other",input)).status,200);
    assert.equal(accepted,2);
  } finally {
    release.resolve();
    assert.equal((await first).status,200);
  }
});

test("a verified continuation survives a pre-dispatch connection failure", async t => {
  let accepted = 0;
  const call = {type:"function_call",name:"update_plan",call_id:"step",arguments:"{}"};
  const pair = [call,{type:"function_call_output",call_id:"step",output:"done"}];
  const {port} = await fixture(t, async (req,res) => {
    await buffer(req);
    const first = ++accepted === 1;
    res.writeHead(200, {"content-type":"text/event-stream"});
    const response = {id:first ? "r1" : "r2",status:"completed",output:first ? [call] : []};
    res.write("data: "+JSON.stringify({type:"response.completed",response})+"\n\n");
    if (first) setTimeout(()=>res.destroy(),60);
    else res.end();
  }, 0, [], 0, true, 2);
  await assert.rejects(guardedPost(port,"step"),/terminated|reset|aborted/i);
  const missed = await guardedPost(port,"step",pair);
  assert.equal(missed.status,400);
  assert.equal(JSON.parse(missed.text).error.code,"cam_not_delivered");
  assert.equal(accepted,1);
  assert.equal((await guardedPost(port,"step",pair)).status,200);
  assert.equal((await guardedPost(port,"step",pair)).status,400);
  assert.equal(accepted,2);
});

test("streaming 2xx requires a terminal event even with compression or no body", async t => {
  const start = 'data: {"type":"response.created","response":{"id":"r"}}\n\n';
  const done = start + 'data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}\n\n';
  const cases = [
    {status:202, body:Buffer.alloc(0)}, {status:204, body:Buffer.alloc(0)},
    {status:200, coding:"gzip", body:gzipSync("")},
    {status:200, coding:"gzip", body:gzipSync(start)},
    {status:200, coding:"gzip", body:gzipSync(done).subarray(0,-4)},
    {status:200, coding:"gzip", body:Buffer.from(done)},
    {status:200, coding:"deflate", body:Buffer.concat([deflateSync(done),Buffer.from("junk")])},
    {status:200, coding:"unknown", body:Buffer.from(done)},
    {status:200, coding:"gzip", body:gzipSync(done), complete:true},
    {status:200, coding:"br", body:brotliCompressSync(done), complete:true},
    {status:200, coding:"deflate", body:deflateSync(done), complete:true},
    {status:200, coding:"zstd", body:zstdCompressSync(done), complete:true},
    {status:201, body:Buffer.from(done), complete:true},
  ];
  let accepted = 0;
  let index = 0;
  let fixedLength = false;
  const {port} = await fixture(t, async (req,res) => {
    await buffer(req);
    accepted++;
    const {status,coding,body} = cases[index];
    if (fixedLength) res.setHeader("content-length", body.length);
    if (coding) res.setHeader("content-encoding", coding);
    res.writeHead(status);
    if (body.length) res.write(body.subarray(0,1));
    res.end(body.subarray(1));
  }, 0, [], 0, true);
  for (const fixed of [false,true]) for (const [i,c] of cases.entries()) {
    index = i;
    fixedLength = fixed;
    const post = () => guardedPost(port, "encoded-" + fixed + "-" + i);
    const before = accepted;
    const first = await post();
    assert.equal(first.status, c.status);
    assert.equal(first.coding, c.coding);
    assert.deepEqual(first.bytes, c.body);
    const retry = await post();
    assert.equal(retry.status, c.complete ? c.status : 400, "case " + i);
    if (!c.complete) assert.equal(JSON.parse(retry.text).error.code, "cam_outcome_unknown");
    assert.equal(accepted - before, c.complete ? 2 : 1);
  }
});

test("a missing creation ID permits a clean follow-up but never resumes a broken response", async t => {
  const call = {type:"function_call",name:"update_plan",call_id:"step",arguments:"{}"};
  const pair = [call,{type:"function_call_output",call_id:"step",output:"done"}];
  let accepted = 0;
  const {port} = await fixture(t, async (req,res) => {
    await buffer(req);
    const n = ++accepted;
    res.writeHead(200, {"content-type":"text/event-stream"});
    res.write('data: {"type":"response.created"}\n\n');
    const response = {id:"r",status:"completed",output:n === 2 ? [] : [call]};
    res.write("data: " + JSON.stringify({type:"response.completed",response}) + "\n\n");
    if (n === 3) setTimeout(() => res.destroy(),60);
    else res.end();
  }, 0, [], 0, true);
  assert.equal((await guardedPost(port,"clean")).status,200);
  assert.equal((await guardedPost(port,"clean",pair)).status,200);
  await assert.rejects(guardedPost(port,"cut"),/terminated|reset|aborted/i);
  const retry = await guardedPost(port,"cut",pair);
  assert.equal(retry.status,400);
  assert.equal(JSON.parse(retry.text).error.code,"cam_outcome_unknown");
  assert.equal(accepted,3);
});

test("a clean tool response cannot clear another request's uncertain outcome in the same turn", async t => {
  const call = {type:"function_call", name:"update_plan", call_id:"fresh", arguments:"{}"};
  const unrelated = [{type:"message",role:"user",content:"B"}];
  const started = Promise.withResolvers<http.ServerResponse>();
  let tool: http.ServerResponse | undefined;
  let accepted = 0;
  const {port} = await fixture(t, async (req,res) => {
    await buffer(req);
    if (++accepted === 1) return started.resolve(res);
    if (accepted > 2) return res.writeHead(409).end();
    tool = res;
    res.writeHead(200, {"content-type":"text/event-stream"});
    const response = {id:"r",status:"completed",output:[call]};
    res.write("data: " + JSON.stringify({type:"response.completed",response}) + "\n\n");
  }, 0, [], 0, true);
  const turn = "overlap";
  const pending = guardedPost(port,turn,unrelated);
  const server = await bounded(started.promise,"missing first POST");
  const a = await guardedResponse(port,turn,[]);
  assert.equal(a.statusCode,200);
  const chunks = a[Symbol.asyncIterator]();
  let frames = "";
  while (!frames.endsWith("\n\n")) {
    const next = await chunks.next();
    assert.ok(!next.done);
    frames += next.value.toString();
  }
  assert.match(frames,/response.completed/);
  server.writeHead(502).end();
  assert.equal((await pending).status,502);
  tool!.end();
  assert.ok((await chunks.next()).done);
  for (const input of [unrelated,[call,{type:"function_call_output",call_id:"fresh",output:"done"}]]) {
    const retry = await guardedPost(port,turn,input);
    assert.equal(retry.status,400);
    assert.equal(JSON.parse(retry.text).error.code,"cam_outcome_unknown");
  }
  assert.equal(accepted,2);
});

for (const coding of ["plain","gzip","corrupt"]) test("guarded compaction and one successor: "+coding, async t => {
  const first = {type:"function_call",call_id:"first",name:"update_plan",arguments:"{}"};
  const result = {type:"function_call_output",call_id:"first",output:"ok"};
  const checkpoint = {type:"compaction",id:"cmp_lab",encrypted_content:"opaque-example"};
  const trigger = {type:"compaction_trigger"};
  const compact = [first,result,trigger];
  const accepted: string[] = [];
  const sse = (type:string, data:object) => "data: "+JSON.stringify({type,...data})+"\n\n";
  const {port} = await fixture(t, async (req,res) => {
    const {input} = JSON.parse((await buffer(req)).toString());
    const kind = !input.length?"tool":input.at(-1).type==="compaction_trigger"?"compact":"next";
    accepted.push(kind);
    const id = "resp_"+kind;
    const body = sse("response.created",{response:{id,status:"in_progress"}}) +
      (kind==="compact"?sse("response.output_item.done",{item:checkpoint}):"") +
      sse("response.completed",{response:{id,status:"completed",output:kind==="tool"?[first]:[]}});
    if(kind==="compact" && coding!=="plain"){
      const bytes = gzipSync(body);
      if(coding==="corrupt") bytes[bytes.length-4] ^= 1;
      res.writeHead(200,{"content-type":"text/event-stream","content-encoding":"gzip"});
      res.end(bytes);
      return;
    }
    res.writeHead(200,{"content-type":"text/event-stream"});
    if(kind==="tool") {
      res.write(body);
      setTimeout(()=>res.destroy(),60);
    } else res.end(body);
  },0,[],0,true);
  async function send(input:unknown[], window:number) {
    const r = await guardedResponse(port,"checkpoint",input,"responses",window);
    await buffer(r);
    return r.statusCode;
  }
  await assert.rejects(send([],0),/terminated|reset|aborted/i);
  assert.equal(await send(compact,0),200);
  assert.equal(await send(compact,0),400);
  assert.equal(await send([checkpoint],0),400);
  assert.equal(await send([checkpoint],2),400);
  assert.equal(await send([{...checkpoint,encrypted_content:"wrong"}],1),400);
  const outcomes = await Promise.all([send([checkpoint],1),send([checkpoint],1)]);
  assert.deepEqual(outcomes.sort(),coding==="corrupt"?[400,400]:[200,400]);
  assert.equal(await send([checkpoint],1),400);
  assert.equal(await send(compact,0),400);
  assert.deepEqual(accepted,coding==="corrupt"?["tool","compact"]:["tool","compact","next"]);
});

for (const kind of ["client","upstream","eof","tool","encoded","draft","draft-error"]) test("turn/steer HTTP "+kind, async t => {
  const first={type:"message",role:"user",id:"msg_01a296ce-5969-7652-b2b8-28c709e273cf",content:[{type:"input_text",text:"initial"}]};
  const next={...first,id:"msg_01a296ce-5a27-7d40-ba3a-afe54672a1eb",content:[{type:"input_text",text:"steer"}]};
  const reason={type:"reasoning",id:"rs_test",encrypted_content:"synthetic"};
  const draft=kind.startsWith("draft");
  const progress=[first,reason,next];
  const sse=(type:string,data:object)=>"data: "+JSON.stringify({type,...data})+"\n\n";
  const opened=sse("response.created",{response:{id:"r",...(draft?{status:"in_progress",output:[]}:{})}});
  const pending=opened+sse("response.output_item.done",{item:reason});
  let accepted=0;
  const gone=Promise.withResolvers<void>();
  const {port}=await fixture(t,async(req,res)=>{
    const input=JSON.parse((await buffer(req)).toString()).input;
    accepted++;
    if(accepted===1){
      res.on("close",()=>gone.resolve());
      res.writeHead(200,kind==="encoded"?{"content-encoding":"gzip"}:{});
      res.write(kind==="encoded"?gzipSync(pending):pending+(draft?sse("response.output_item.added",{item:{id:"ctc_draft",type:"custom_tool_call",name:"draft",call_id:"call_new",status:"in_progress"}}):kind==="tool"?
        sse("response.output_item.added",{item:{id:"fc_1",type:"function_call",call_id:"call_1"}}):""));
      if((kind==="upstream" || kind==="draft-error"))setTimeout(()=>res.destroy(),60);
      if(kind==="eof")res.end();
      return;
    }
    assert.deepEqual(input,progress);
    res.end(opened+sse("response.completed",{response:{id:"r",status:"completed",output:[]}}));
  },0,[],0,true);
  const send=async(input:unknown[],w=3)=>{
    const r=await guardedResponse(port,"steering",input,"responses",w);
    await buffer(r);
    return r.statusCode;
  };
  const stream=await guardedResponse(port,"steering",[first],"responses",3);
  if((kind==="upstream" || kind==="draft-error"))await assert.rejects(buffer(stream));
  else if(kind==="eof")await buffer(stream);
  else {await new Promise<void>(resolve=>stream.once("data",()=>resolve()));stream.destroy();}
  await bounded(gone.promise,"upstream did not close");
  assert.equal(await send([first]),400);
  assert.equal(await send([first,next]),400);
  if(draft){
    assert.equal(await send(progress),400);
    const hex=Date.now().toString(16).padStart(12,"0");
    next.id="msg_"+hex.slice(0,8)+"-"+hex.slice(8)+"-7001-a000-010203040506";
  }
  assert.equal(await send(progress,4),400);
  assert.equal(await send([first,{...reason,id:"wrong"},next]),400);
  assert.deepEqual((await Promise.all([send(progress),send(progress),send(progress)])).sort(),
    (kind==="client" || kind==="draft")?[200,400,400]:[400,400,400]);
  assert.equal(await send(progress),400);
  assert.equal(await send([first]),400);
  assert.equal(accepted,(kind==="client" || kind==="draft")?2:1);
});

for(const variant of ["verified","unknown","wrong-call","early-eof","changed-window"]) test("post-tool steer gate: "+variant,async t=>{
  const first={type:"message",role:"user",id:"msg_01a296ce-5969-7652-b2b8-28c709e273cf",content:[{type:"input_text",text:"start"}]};
  const next={...first,id:"msg_01a296ce-5a27-7d40-ba3a-afe54672a1eb",content:[{type:"input_text",text:"new"}]};
  const call={type:"custom_tool_call",name:"exec",call_id:"call1",status:"completed"};
  const out={type:"custom_tool_call_output",call_id:"call1",id:"ctco_01a296ce-5970-7352-a2b8-28c709e273cf",output:"lab"};
  const old=[first,call,out], progress=[...old,next];
  const sse=(type:string,data:object)=>"data: "+JSON.stringify({type,...data})+"\n\n";
  const opened=sse("response.created",{response:{id:"r",status:"in_progress",output:[]}});
  const end=(output:unknown[])=>sse("response.completed",{response:{id:"r",status:"completed",output}});
  const gone=Promise.withResolvers<void>();
  let accepted=0;
  const {port}=await fixture(t,async(req,res)=>{
    const {input}=JSON.parse((await buffer(req)).toString());
    accepted++;
    res.writeHead(200,{"content-type":"text/event-stream"});
    if(input.length===1){
      res.end(opened+end(variant==="unknown"?[]:[variant==="wrong-call"?{...call,call_id:"bad"}:call]));
    }else if(input.length===3){
      res.on("close",()=>gone.resolve());
      res.write(opened);
      if(variant==="early-eof")res.end();
    }else {
      assert.deepEqual(input,progress);
      res.end(opened+end([]));
    }
  },0,[],0,true);
  const send=async(input:unknown[],w=3)=>{
    const r=await guardedResponse(port,"steerAfterTool",input,"responses",w);
    await buffer(r);
    return r.statusCode;
  };
  assert.equal(await send([first],variant==="changed-window"?2:3),200);
  const r=await guardedResponse(port,"steerAfterTool",old,"responses",3);
  if(variant==="early-eof")await buffer(r);
  else {await new Promise<void>(resolve=>r.once("data",()=>resolve()));r.destroy();}
  await bounded(gone.promise,"request still open");
  for(const probe of [old,[first,call,{...out,output:"other"},next],[...old,first]])assert.equal(await send(probe),400);
  assert.equal(await send(progress,4),400);
  const race=await Promise.all([send(progress),send(progress),send(progress)]);
  assert.deepEqual(race.sort(),variant==="verified"?[200,400,400]:[400,400,400]);
  assert.equal(await send(progress),400);
  assert.equal(accepted,variant==="verified"?3:2);
});

for (const kind of ["client","upstream","eof","sessions","sessions-upstream","sessions-eof"]) test("native user batch after a partial event: "+kind,async t=>{
  const sessions=kind.startsWith("sessions");
  const upstream=kind.endsWith("upstream"),eof=kind.endsWith("eof");
  const turn="01960000-0123-7002-a000-010203040506";
  const initial=[{type:"message",role:"user",id:"msg_01960000-0001-7111-b000-010203040506",content:[{type:"input_text",text:"start"}]}];
  const closed=Promise.withResolvers<void>();
  let accepted=0;
  const {port}=await fixture(t,async(req,res)=>{
    await buffer(req);
    res.writeHead(200,{"content-type":"text/event-stream"});
    if(++accepted===1){
      res.on("close",()=>closed.resolve());
      res.write(": ping\n\ndata: {");
      if(upstream)setTimeout(()=>res.destroy(),40);
      if(eof)res.end();
      return;
    }
    res.end('data: {"type":"response.completed","response":{"id":"success","status":"completed","output":[]}}\n\n');
  },0,[],0,true);
  const first=await guardedResponse(port,turn,initial,"responses",5);
  if(upstream)await assert.rejects(buffer(first));
  else if(eof)await buffer(first);
  else {await new Promise<void>(r=>first.once("data",()=>r()));first.destroy();}
  await bounded(closed.promise,"client close");
  const now=Date.now(),h=now.toString(16).padStart(12,"0");
  const next=[1,2,3].map(i=>({...initial[0],id:"msg_"+h.slice(0,8)+"-"+h.slice(8)+"-7abc-b000-00000000000"+i,
    content:[{type:"input_text",text:"queued "+i}], internal_chat_message_metadata_passthrough:{
      turn_id:turn,create_time:now/1000,content_item_metadata:[{provenance:{type:"user"}}]}}));
  const send=async(input:unknown[])=>{
    const r=await guardedResponse(port,turn,input,"responses",5);
    await buffer(r);return r.statusCode;
  };
  assert.equal(await send(initial),400);
  assert.equal(await send([...initial,{...next[0],internal_chat_message_metadata_passthrough:undefined}]),400);
  const status={...next[0],role:"developer",id:next[0].id.slice(0,-1)+"4",
    content:[{type:"input_text",text:"<command_sessions>exited; poll to collect 123</command_sessions>"}],
    internal_chat_message_metadata_passthrough:{turn_id:turn,create_time:now/1000,
      content_item_kinds:["exec.command_sessions"],content_item_metadata:[{provenance:{type:"harness",hook:false}}]}};
  if(sessions){
    assert.equal(await send([...initial,status]),400);
    assert.equal(await send([...initial,next[0],{...status,content:next[0].content}]),400);
  }
  const body=sessions?[...initial,next[0],status]:[...initial,...next];
  assert.deepEqual((await Promise.all([send(body),send(body),send(body)])).sort(),!upstream&&!eof?[200,400,400]:[400,400,400]);
  assert.equal(await send(body),400);
  assert.equal(accepted,!upstream&&!eof?2:1);
});

test("network panel separates a client close after a terminal SSE from a broken transfer",async t=>{
  const {networkPanel}=await import("../../plugin/src/core/engine/network-panel.ts");
  const dir=mkdtempSync(join(tmpdir(),"cam-net-"));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const log=networkPanel(dir);
  for(const [i,proof] of ["terminal","no-call","compaction","steer-native","invalid-terminal"].entries()){
    log.start(i,{attempts:1,stage:"headers",proof});
    log.end(i,200,"client closed before the response ended");
    if(i===2)assert(!log.html().includes("Нестабильная связь"));
  }
  assert.equal(log.html().split("Клиент закрыл поток после финала").length-1,3);
  assert.equal(log.html().split("Прервано").length-1,2);
  assert.ok(log.html().includes("Нестабильная связь"));
});

test("bounded pings keep the same POST alive without changing framed, encoded or fixed-length bodies",async t=>{
  const open='data: {"type":"response.created","response":{"id":"resp","status":"in_progress","output":[]}}\n\n';
  const final='data: {"type":"response.completed","response":{"id":"resp","status":"completed","output":[]}}\n\n';
  const ping='event: ping\ndata: {"type":"ping"}\n\n';
  const turn="01960000-0123-7002-a000-010203040506";
  const user={type:"message",role:"user",id:"msg_01960000-0001-7111-b000-010203040506",content:[{type:"input_text",text:"start"}]};
  const sequence=["quiet","fixed","partial","terminal","gzip","other","cancel"];
  const closed=Promise.withResolvers<void>();
  const {port}=await fixture(t,async(req,res)=>{
    await buffer(req);
    const kind=sequence.shift();
    const data=kind==="gzip"?gzipSync(open+final):Buffer.from(open+final);
    if(kind==="cancel")res.once("close",()=>closed.resolve());
    if(kind!=="quiet")res.setHeader("content-type",kind==="other"?"text/plain":"text/event-stream");
    if(kind==="fixed")res.setHeader("content-length",data.length);
    if(kind==="gzip")res.setHeader("content-encoding","gzip");
    const split=kind==="partial"?open.length+7:kind==="terminal"?data.length:kind==="gzip"?16:open.length;
    res.write(data.subarray(0,split));
    if(kind==="cancel")return;
    await new Promise(r=>setTimeout(r,kind==="quiet"?600:130));
    res.end(data.subarray(split));
  },0,["--fast-idle-test"],0,true);
  for(const [i,kind] of [...sequence].entries()){
    const response=await guardedResponse(port,turn.slice(0,-1)+i,[user],"responses",1);
    if(kind==="cancel"){
      let received="";
      for await(const part of response){
        received+=part.toString();
        if(received.includes(ping)){response.destroy();break;}
      }
      assert.ok(received.includes(ping));
      await bounded(closed.promise,"idle upstream not cancelled");
    }else{
      const data=await buffer(response);
      const actual=kind==="gzip"?gunzipSync(data).toString():data.toString();
      assert.equal(actual,open+(kind==="quiet"?ping.repeat(10):"")+final,kind);
    }
  }
  assert.deepEqual(sequence,[]);
});

for(const kind of ["user","agent","multipart"]) test("late reasoning allows one concurrent native delivery: "+kind, async t => {
  const agent=kind!=="user";
  const turnId="01960000-0123-7002-a000-010203040506";
  const initial:unknown[]=[{type:"message",role:"user",id:"msg_01960000-0001-7111-b000-010203040506",content:[{type:"input_text",text:"start"}]}];
  if(agent)initial.push(
    {type:"function_call",call_id:"c",namespace:"collaboration",name:"spawn_agent",status:"completed"},
    {type:"function_call_output",call_id:"c",output:'{"task_name":"/root/job"}'});
  const closed=Promise.withResolvers<void>(), emitLate=Promise.withResolvers<void>();
  let accepted=0;
  const {port}=await fixture(t,async(req,res)=>{
    await buffer(req);
    res.writeHead(200,{"content-type":"text/event-stream"});
    if(++accepted===1){
      res.on("close",()=>closed.resolve());
      res.write('data: {"type":"response.created","response":{"id":"r","status":"in_progress","output":[]}}\n\n');
      await emitLate.promise;
      res.write('data: {"type":"response.output_item.done","item":{"type":"reasoning","id":"rs","encrypted_content":"marker"}}\n\ndata: {');
      return;
    }
    res.end('data: {"type":"response.completed","response":{"id":"success","status":"completed","output":[]}}\n\n');
  },0,[],0,true);
  const stream=await guardedResponse(port,turnId,initial,"responses",5);
  const arrived=Promise.withResolvers<void>();
  let received="";
  stream.on("data",b=>{received+=b;if(received.endsWith("data: {"))arrived.resolve()});
  const now=Date.now(),h=now.toString(16).padStart(12,"0");
  const next=agent ? {type:"agent_message",author:"/root/job",recipient:"/root",
    id:"amsg_01960000-0001-7111-b000-010203040506",content:[{type:"input_text",text:"done"},
      ...(kind==="multipart"?[{type:"encrypted_content",encrypted_content:"opaque"}]:[])],
    internal_chat_message_metadata_passthrough:{turn_id:turnId,create_time:now/1000,
      content_item_metadata:Array(kind==="multipart"?2:1).fill({provenance:{type:"tool",namespace:"collaboration"}})}} :
    {...initial[0] as object,id:"msg_"+h.slice(0,8)+"-"+h.slice(8)+"-7abc-b000-000000000001",
    content:[{type:"input_text",text:"new message"}],internal_chat_message_metadata_passthrough:{
      turn_id:turnId,create_time:now/1000,content_item_kinds:["user.text"],content_item_metadata:[{provenance:{type:"user"}}]}};
  await new Promise(r=>setTimeout(r,30));
  emitLate.resolve();
  await bounded(arrived.promise,"late item");
  stream.destroy();
  await bounded(closed.promise,"client close");
  const send=async(suffix:unknown[])=>{
    const r=await guardedResponse(port,turnId,[...initial,...suffix],"responses",5);
    await buffer(r);
    return r.statusCode;
  };
  assert.equal(await send([]),400);
  assert.equal(await send([{...next,internal_chat_message_metadata_passthrough:undefined}]),400);
  assert.deepEqual((await Promise.all([send([next]),send([next]),send([next])])).sort(),[200,400,400]);
  assert.equal(await send([next]),400);
  assert.equal(accepted,2);
});

test("native text bytes pass unchanged until an image arrives, pinned images survive compaction",async t=>{
  const bodies: Buffer[]=[];
  const {root,port}=await fixture(t,async(req,res)=>{
    bodies.push(await buffer(req));
    res.writeHead(200,{"content-type":"text/event-stream"});
    res.end('data: {"type":"response.created","response":{"id":"ok","status":"in_progress","output":[]}}\n\ndata: {"type":"response.completed","response":{"id":"ok","status":"completed","output":[]}}\n\n');
  },0,[],0,true);
  const dir=join(root,"selection"),at=new Date().toISOString();
  const selection={threadId:THREAD,auto:true,autoSince:at,unchecked:{}};
  writeSelection(selection,dir);
  const user={type:"message",role:"user",id:"msg_a",content:[{type:"input_text",text:'Example {"type":"input_image"}'}]};
  const file=startThread(join(root,"sessions"),THREAD,{source:"vscode"},0,turn("t1")+line("response_item",user));
  const post=async(input:unknown[],turnId="t1",windowId=0,compressed=true)=>{
    const raw=Buffer.from(JSON.stringify({input,stream:true,model:"m"},null,2)+"\n");
    const body=compressed?zstdCompressSync(raw):raw;
    const response=await fetch("http://127.0.0.1:"+port+"/backend-api/codex/responses",{
      method:"POST",headers:{"content-type":"application/json",...(compressed?{"content-encoding":"zstd"}:{}),
        "x-codex-window-id":THREAD+":"+windowId,"x-codex-turn-metadata":JSON.stringify({thread_id:THREAD,turn_id:turnId,turn_trigger:"composer"})},
      body,signal:AbortSignal.timeout(5000)});
    assert.equal(response.status,200);
    await response.arrayBuffer();
    return body;
  };
  const a=await post([user],"t1",0,false);
  assert(bodies.at(-1)!.equals(a));
  const call={type:"function_call",name:"view_image",call_id:"c",arguments:"{}"};
  const b=await post([user,{...call,call_id:"t"},{type:"function_call_output",call_id:"t",output:"just text"}]);
  assert(bodies.at(-1)!.equals(b));
  const url="data:image/png;base64,"+blue.toString("base64");
  const result={type:"function_call_output",call_id:"c",output:[{type:"input_image",image_url:url}]};
  appendFileSync(file,line("response_item",call)+line("response_item",result));
  await post([user,call,result]);
  assert(zstdDecompressSync(bodies.at(-1)!).toString().includes(url));
  const marker={type:"compaction",id:"cmp",encrypted_content:"opaque"};
  appendFileSync(file,line("compacted",{message:"",replacement_history:[user,marker]})+turn("t2"));
  writeSelection({...selection,pinned:{"function_call_output:c#0":{id:"IMG-001",at}}},dir);
  await post([user,marker,{...user,id:"msg_b"}],"t2",1);
  assert(zstdDecompressSync(bodies.at(-1)!).toString().includes(url));
  await fetch("http://127.0.0.1:"+port+"/__cam/health").then(r=>r.text());
  const logs=join(root,"proxy");
  const entries=readdirSync(logs).filter(f=>f.endsWith(".jsonl")).flatMap(f=>readFileSync(join(logs,f),"utf8").trim()
    .split("\n").map(l=>JSON.parse(l))).filter(e=>e.threadId===THREAD).sort((x,y)=>x.id-y.id);
  assert.deepEqual(entries.map(e=>!!e.textPass),[true,true,false,false]);
  assert(!entries[0].rewrite && !entries[1].rewrite);
  assert.equal(entries[2].rewrite.images,1);
  assert.deepEqual(entries[3].rewrite.compacted.resent,["IMG-001"]);
  assert(entries.every(e=>e.status===200 && e.setupTrace.attempts===1));
});

test("the local generation prefix stays local and cannot select management or provider routes", async t=>{
  const sent:string[]=[];
  const {port}=await fixture(t,async(req,res)=>{
    sent.push(req.url!);
    await buffer(req);
    res.writeHead(200,{"content-type":"text/event-stream"});
    res.end('data: {"type":"response.completed","response":{"id":"success","status":"completed","output":[]}}\n\n');
  },0,[],0,true);
  const base="http://127.0.0.1:"+port+"/__cam/generate";
  for(const path of ["/__cam/health","/__cam/routes/1234/responses","/v1/responses"]){
    const r=await fetch(base+path);
    assert.equal(r.status,421);await r.arrayBuffer();
  }
  const path="/backend-api/codex/responses?test=1";
  const res=await fetch(base+path,{method:"POST",headers:{"content-type":"application/json",
    "x-codex-window-id":THREAD+":0","x-codex-turn-metadata":JSON.stringify({thread_id:THREAD,turn_id:"gen"})},
    body:JSON.stringify({input:[{type:"message",role:"user",content:"test"}],stream:true})});
  await res.arrayBuffer();
  assert.equal(res.status,200);
  assert.deepEqual(sent,[path]);
});
