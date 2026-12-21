// v0.12: the engine's HTTP/2 way to the services (plugin/src/core/engine/upstream.ts), against a real engine and a
// loopback HTTP/2 upstream. The child fixture replaces only the outbound TLS handshake (it agrees on "h2"); no remote
// service or model is contacted.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { writeFileSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import http from "node:http";
import http2 from "node:http2";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { fileURLToPath } from "node:url";
import { engineTestPort } from "./proxy-test-ports.ts";

const { NGHTTP2_REFUSED_STREAM, NGHTTP2_CANCEL } = http2.constants;

async function bounded<T>(promise: Promise<T>, message: string, ms = 3000): Promise<T> {
  let timer: NodeJS.Timeout;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(message)), ms); })]);
  } finally { clearTimeout(timer!); }
}

type Seen = { sessions: number; pings: number; streams: Array<{ headers: http2.IncomingHttpHeaders; body: Buffer }> };

async function fixture(t: TestContext, handler: (stream: http2.ServerHttp2Stream, headers: http2.IncomingHttpHeaders, seen: Seen) => void, env: Record<string, string> = {}) {
  const root = mkdtempSync(join(tmpdir(), "cam-h2-"));
  if (env.TEST_DEDICATED) writeFileSync(join(root,"codex-dedicated-http1"),"");
  if (env.TEST_GUARD) writeFileSync(join(root,"codex-stop-replay"),"");
  if (env.TEST_H1_PORT) writeFileSync(join(root,"adaptive-upload-mib"),"1");
  const seen: Seen = { sessions: 0, pings: 0, streams: [] };
  const upstream = http2.createServer();
  upstream.on("session", (session) => { seen.sessions++; session.on("ping", () => { seen.pings++; }); session.on("error", () => {}); });
  upstream.on("stream", (stream, headers) => {
    stream.on("error", () => {});
    const chunks: Buffer[] = [];
    stream.on("data", (chunk: Buffer) => chunks.push(chunk));
    stream.on("end", () => {
      seen.streams.push({ headers, body: Buffer.concat(chunks) });
      handler(stream, headers, seen);
    });
  });
  await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
  const upstreamPort = (upstream.address() as { port: number }).port;
  const port = await engineTestPort("h2");
  const child = spawn(process.execPath, [fileURLToPath(new URL("./proxy-http-fixture.ts", import.meta.url))], {
    env: { ...process.env, CAM_DATA_DIR: root, CAM_TEST_PROXY_PORT: String(port), CAM_TEST_UPSTREAM_PORT: String(upstreamPort), CAM_TEST_UPSTREAM_H2: "1", NO_PROXY: "*", no_proxy: "*", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stderr.on("data", (chunk) => { output += chunk; });
  const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
  t.after(async () => {
    child.kill();
    await bounded(exited, "synthetic engine did not exit");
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
  return { port, seen, root };
}

function post(port: number, body: string, onClient?: (client: http.ClientRequest) => void) {
  return new Promise<{ status: number; headers: http.IncomingHttpHeaders; body: Buffer }>((resolve, reject) => {
    const client = http.request({ hostname: "127.0.0.1", port, path: "/backend-api/codex/responses", method: "POST", agent: false, headers: { "content-type": "application/json", "content-length": Buffer.byteLength(body), "chatgpt-account-id": "synthetic" } }, (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("error", reject);
      response.on("end", () => resolve({ status: response.statusCode ?? 0, headers: response.headers, body: Buffer.concat(chunks) }));
    });
    client.on("error", reject);
    onClient?.(client);
    client.end(body);
  });
}

const logLines = (root: string) => readdirSync(join(root, "proxy")).filter((name) => name.endsWith(".jsonl")).flatMap((name) => readFileSync(join(root, "proxy", name), "utf8").trim().split("\n")).map((line) => JSON.parse(line));

test("requests share one HTTP/2 connection, with status, headers and bytes as they were", async (t) => {
  const answer = Buffer.from([0, 255, 10, 128, 42]);
  const { port, seen, root } = await fixture(t, (stream) => { stream.respond({ ":status": 201, "content-type": "application/octet-stream", "x-synthetic": "unchanged" }); stream.end(answer); });
  const first = await bounded(post(port, JSON.stringify({ input: [], n: 1 })), "first request did not finish");
  const second = await bounded(post(port, JSON.stringify({ input: [], n: 2 })), "second request did not finish");
  for (const result of [first, second]) {
    assert.equal(result.status, 201);
    assert.equal(result.headers["x-synthetic"], "unchanged");
    assert.deepEqual(result.body, answer);
  }
  assert.equal(seen.sessions, 1, "both requests went over one connection");
  assert.deepEqual(seen.streams.map(({ body }) => JSON.parse(String(body)).n), [1, 2]);
  const headers = seen.streams[0].headers;
  assert.equal(headers[":authority"], "chatgpt.com");
  assert.equal(headers[":path"], "/backend-api/codex/responses");
  assert.equal(headers["content-length"], String(seen.streams[0].body.length));
  assert.equal(headers.connection, undefined);
  // The log says how each went out.
  await new Promise((resolve) => setTimeout(resolve, 200));
  const sent = logLines(root).filter((line) => line.path === "/backend-api/codex/responses");
  assert.deepEqual(sent.map((line) => [line.proto, line.reused]), [["h2", false], ["h2", true]]);
  assert.ok(sent.every((line) => typeof line.ttfbMs === "number" && typeof line.connectMs === "number"));
});

test("a request waiting for a slow answer keeps its HTTP/2 connection busy with PINGs", async (t) => {
  const { port, seen } = await fixture(t, (stream) => setTimeout(() => { stream.respond({ ":status": 200 }); stream.end("done"); }, 900), { CAM_H2_PING_MS: "150" });
  const result = await bounded(post(port, "{}"), "slow request did not finish");
  assert.equal(String(result.body), "done");
  assert.ok(seen.pings >= 3, `only ${seen.pings} PINGs while the answer was pending`);
});

test("a stream the service refuses is sent again, and the client sees the answer", async (t) => {
  const { port, seen } = await fixture(t, (stream, _headers, state) => {
    if (state.streams.length === 1) { stream.close(NGHTTP2_REFUSED_STREAM); return; }
    stream.respond({ ":status": 200 });
    stream.end("second try");
  });
  const result = await bounded(post(port, JSON.stringify({ input: [] })), "refused request did not finish");
  assert.equal(result.status, 200);
  assert.equal(String(result.body), "second try");
  assert.equal(seen.streams.length, 2);
  assert.equal(seen.sessions, 2);
  assert.deepEqual(seen.streams[0].body, seen.streams[1].body, "the same body went out again");
});

test("a client going away cancels its HTTP/2 stream upstream", async (t) => {
  let cancelled!: (code: number) => void;
  const closed = new Promise<number>((resolve) => { cancelled = resolve; });
  const { port } = await fixture(t, (stream) => {
    stream.respond({ ":status": 200, "content-type": "text/event-stream" });
    stream.write("data: synthetic\n\n");
    stream.once("close", () => cancelled(stream.rstCode));
  });
  await new Promise<void>((resolve) => {
    const client = http.request({ hostname: "127.0.0.1", port, path: "/backend-api/codex/responses", method: "POST", agent: false, headers: { "content-type": "application/json", "content-length": 2 } }, (response) => {
      response.on("error", () => {});
      response.once("data", () => { client.destroy(); resolve(); });
    });
    client.on("error", () => {});
    client.end("{}");
  });
  assert.equal(await bounded(closed, "upstream stream stayed open after the client left"), NGHTTP2_CANCEL);
});

// A stream reset with an error, and the whole connection dropped (as a proxy cutting it would). Node's stream.close()
// would end the body cleanly before its reset, so the server breaks off with destroy().
for (const [how, breakOff] of [
  ["reset", (stream: http2.ServerHttp2Stream) => stream.destroy(new Error("synthetic reset"))],
  ["dropped connection", (stream: http2.ServerHttp2Stream) => stream.session?.destroy()],
] as const) test(`an HTTP/2 answer that breaks off (${how}) closes the client stream`, async (t) => {
  const { port } = await fixture(t, (stream) => {
    stream.respond({ ":status": 200, "content-type": "text/event-stream" });
    stream.write("data: incomplete\n\n");
    setTimeout(() => breakOff(stream), 50);
  });
  const outcome = await bounded(new Promise<string>((resolve) => {
    const client = http.request({ hostname: "127.0.0.1", port, path: "/backend-api/codex/responses", method: "POST", agent: false, headers: { "content-type": "application/json", "content-length": 2 } }, (response) => {
      response.on("error", () => resolve("error"));
      response.on("end", () => resolve("ended as if complete"));
      response.on("close", () => resolve(response.complete ? "ended as if complete" : "closed"));
      response.resume();
    });
    client.on("error", () => resolve("error"));
    client.end("{}");
  }), "client hung after the upstream answer broke");
  assert.notEqual(outcome, "ended as if complete");
});

for (const reason of ["INTERNAL_ERROR","PROTOCOL_ERROR","ENHANCE_YOUR_CALM"] as const) {
  for (const guard of [false,true]) test(`HTTP/2 ${reason}, guard=${guard}`, async t=>{
    const {port,seen,root}=await fixture(t, stream=>stream.close(http2.constants[`NGHTTP2_${reason}`]),guard?{TEST_GUARD:"1"}:{});
    const reply=await bounded(post(port,'{"input":[]}'),"reset");
    assert.equal(reply.status,guard?400:502);
    assert.equal(seen.streams.length,1);
    if(guard) {
      assert.equal(JSON.parse(reply.body.toString()).error.code,"cam_outcome_unknown");
      assert.equal(logLines(root).find(r=>r.transport==="http").setupTrace.lastFailure,"H2_"+reason);
      const page=await fetch("http://127.0.0.1:"+port+"/__cam/network");
      assert.ok((await page.text()).includes("H2_"+reason));
      assert.equal((await fetch("http://127.0.0.1:"+port+"/__cam/network",{headers:{origin:"https://example.org"}})).status,403);
    } else assert.match(reply.body.toString(),/cannot reach chatgpt.com/);
  });
}
for(const status of [403,429,502]) test("HTTP status from provider stays "+status,async t=>{
  const {port,seen}=await fixture(t,stream=>{stream.respond({":status":status});stream.end("provider");},{TEST_GUARD:"1"});
  const reply=await bounded(post(port,'{"input":[]}'),"status");
  assert.equal(reply.status,status);
  assert.equal(reply.body.toString(),"provider");
  assert.equal(seen.streams.length,1);
});

test("adaptive upload avoids the warm H2 session for large bodies and after two resets", async t => {
  const received: number[] = [];
  const h1 = http.createServer(async (req,res) => {
    let bytes=0;
    for await (const chunk of req) bytes+=chunk.length;
    received.push(bytes);
    res.end("h1");
  });
  await new Promise<void>(resolve => h1.listen(0,"127.0.0.1",resolve));
  t.after(()=>{ h1.closeAllConnections(); h1.close(); });
  const {port,seen,root}=await fixture(t,(stream,_,state)=>{
    if (state.streams.length > 2) return stream.close(http2.constants.NGHTTP2_ENHANCE_YOUR_CALM);
    stream.respond({":status":200}); stream.end("h2");
  },{TEST_GUARD:"1",TEST_H1_PORT:String((h1.address() as {port:number}).port)});
  const small='{"input":[]}';
  const large=JSON.stringify({input:[],payload:"x".repeat(1024*1024)});
  assert.equal((await post(port,small)).body.toString(),"h2");
  assert.equal((await post(port,large)).body.toString(),"h1");
  assert.equal((await post(port,small)).body.toString(),"h2");
  assert.equal((await post(port,small)).status,400);
  assert.equal((await post(port,small)).status,400);
  assert.deepEqual(received,[large.length]);
  assert.equal((await post(port,small)).body.toString(),"h1");
  assert.deepEqual(received,[large.length,small.length]);
  assert.equal(seen.streams.length,4);
  const logs=logLines(root).filter(r=>r.transport==="http");
  assert.deepEqual(logs.map(r=>r.setupTrace.choice),["normal","size","normal","normal","normal","cooldown"]);
  assert.equal(logs[1].setupTrace.sentBytes,large.length);
  assert.ok(logs[1].setupTrace.writeMs>0);
});

const slow = { CAM_H2_PING_MS: "450", CAM_H2_SILENT_MS: "230" };

test("H2 watchdog counts incoming body chunks even without ping replies", async t => {
  const { port } = await fixture(t, stream => {
    stream.respond({ ":status": 200 });
    let left = 16;
    const timer = setInterval(() => {
      if (--left) stream.write("x");
      else stream.end("x");
    }, 50);
    stream.once("close", () => clearInterval(timer));
  }, slow);
  assert.equal((await bounded(post(port, "{}"), "body stalled")).body.length, 16);
});

test("H2 watchdog still closes a silent connection", async t => {
  const { port } = await fixture(t, stream => {
    stream.respond({ ":status": 200 });
    stream.write("x");
  }, slow);
  await assert.rejects(bounded(post(port, "{}"), "watchdog missed silence"), /aborted|reset/i);
});

test("image POST uses dedicated H1 and blocks a repeat after partial delivery", async t => {
  let accepted = 0;
  const h1 = http.createServer(async (req, res) => {
    for await (const _ of req) { /* accept the entire POST */ }
    if (++accepted === 1) return res.end("ok");
    res.writeHead(200, { "content-length": "100" });
    res.write("partial");
    setTimeout(() => res.destroy(), 50);
  });
  await new Promise<void>(resolve => h1.listen(0, "127.0.0.1", resolve));
  t.after(() => { h1.closeAllConnections(); h1.close(); });
  const {port, seen} = await fixture(t, stream => stream.end("unexpected"), {
    TEST_GUARD: "1", TEST_H1_PORT: String((h1.address() as {port:number}).port),
  });
  const send = (turn: string) => fetch("http://127.0.0.1:" + port + "/backend-api/codex/images/generations", {
    method: "POST", body: "{}", headers: {"content-type":"application/json",
      "x-codex-turn-metadata": JSON.stringify({thread_id:"11111111-1111-4111-8111-111111111111",turn_id:turn})}
  });
  assert.equal(await (await send("one")).text(), "ok");
  await assert.rejects((await send("two")).text());
  assert.equal((await send("two")).status, 400);
  assert.equal(accepted, 2);
  assert.equal(seen.streams.length, 0);
});

test("dedicated Codex responses use a fresh connection even for a small POST and never replay a reset", async t=>{
  const received:string[]=[];
  let connections=0;
  const h1=http.createServer(async(req,res)=>{
    let data="";
    for await(const chunk of req)data+=chunk;
    received.push(JSON.parse(data).tag);
    if(received.length===2)req.socket.destroy();
    else res.end("ok");
  });
  h1.on("connection",()=>connections++);
  await new Promise<void>(resolve=>h1.listen(0,"127.0.0.1",resolve));
  t.after(()=>{h1.closeAllConnections();h1.close();});
  const {port,root,seen}=await fixture(t,s=>s.close(http2.constants.NGHTTP2_INTERNAL_ERROR),{
    TEST_DEDICATED:"1",TEST_GUARD:"1",TEST_H1_PORT:String((h1.address() as {port:number}).port)
  });
  for(const [tag,code] of [["one",200],["lost",400],["fresh",200]] as const){
    const r=await post(port,JSON.stringify({input:[],tag}));
    assert.equal(r.status,code);
    if(code===400)assert.equal(JSON.parse(r.body.toString()).error.code,"cam_outcome_unknown");
  }
  assert.equal(seen.streams.length,0);
  assert.deepEqual(received,["one","lost","fresh"]);
  assert.equal(connections,3);
  // The response can reach the test before the other process appends its
  // final log entry. Never retry the POST, only wait for its diagnostic.
  const read=()=>logLines(root).filter(r=>r.transport==="http");
  let logs=read();
  for(let i=0;logs.length<3 && i<100;i++){
    await new Promise(resolve=>setTimeout(resolve,10));
    logs=read();
  }
  assert.equal(logs.length,3);
  assert.ok(logs.every(r=>r.setupTrace.choice==="dedicated"&&r.setupTrace.attempts===1));
});
