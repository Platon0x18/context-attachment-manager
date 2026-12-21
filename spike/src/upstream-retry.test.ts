import assert from "node:assert/strict";
import http from "node:http";
import net from "node:net";
import tls from "node:tls";
import { test, type TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { sendUpstream, type SetupTrace } from "../../plugin/src/core/engine/upstream.ts";

const host = "127.0.0.1";
const out = { method: "POST", path: "/responses", headers: {}, body: Buffer.alloc(1024 * 1024) };
async function fixture(t: TestContext, failures: number, mode = "ok") {
  const seen = { attempts: 0, handled: 0 };
  const server = http.createServer(async (req, res) => {
    seen.handled++;
    let size = 0;
    for await (const chunk of req) size += chunk.length;
    assert.equal(size, out.body.length);
    if (mode === "accepted") return res.destroy();
    if (mode === "partial") {
      res.write("part");
      await sleep(30);
      return res.destroy();
    }
    res.end("response.completed");
  });
  await new Promise<void>(resolve => server.listen(0, host, resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const port = (server.address() as net.AddressInfo).port;
  // Only in this test process. Fail the first N handshakes before any HTTP bytes.
  t.mock.method(tls, "connect", (_: unknown, ready: () => void) => {
    if (++seen.attempts > failures) return net.connect(port, host, ready);
    const socket = new net.Socket();
    if (mode !== "stall") queueMicrotask(() => socket.destroy(Object.assign(new Error("fixture"), {
      code: mode === "cert" ? "CERT_HAS_EXPIRED" : "ECONNRESET",
    })));
    return socket;
  });
  const controller = new AbortController();
  const run = () => sendUpstream({ host, port, via: null, secure: true }, out, controller.signal);
  return { seen, run, controller };
}

for (const failures of [0, 2]) test("complete once after " + failures + " setup failures", async t => {
  const { seen, run } = await fixture(t, failures);
  try {
    const answer = await run();
    assert.equal(answer.retries, failures);
    assert.equal(await answer.body.toArray().then(parts => Buffer.concat(parts).toString()), "response.completed");
    assert.deepEqual(seen, { attempts: failures + 1, handled: 1 });
  } finally { t.diagnostic(JSON.stringify(seen)); }
});

for (const mode of ["accepted", "partial"]) test("never replay " + mode, async t => {
  const { run, seen } = await fixture(t, 0, mode);
  if (mode === "accepted") await assert.rejects(run());
  else await assert.rejects((await run()).body.toArray());
  assert.deepEqual(seen, { attempts: 1, handled: 1 });
});

for (const mode of ["reset", "stall", "cert"]) test("bounded " + mode, { timeout: 10500 }, async t => {
  const { run, seen } = await fixture(t, Infinity, mode);
  await assert.rejects(run());
  assert.equal(seen.handled, 0);
  if (mode === "cert") assert.equal(seen.attempts, 1);
  else assert.ok(seen.attempts >= 2 && seen.attempts <= 7);
  t.diagnostic(JSON.stringify(seen));
});

for (const mode of ["reset", "stall"]) test("abort during " + mode, async t => {
  const { run, seen, controller } = await fixture(t, Infinity, mode);
  const pending = run();
  await sleep(25);
  const start = performance.now();
  controller.abort();
  await assert.rejects(pending);
  assert.ok(performance.now() - start < 150);
  assert.equal(seen.attempts, 1);
  await sleep(350);
  assert.equal(seen.attempts, 1);
});

const payload = Buffer.alloc(12 * 1024 * 1024 + 17, 42);
for (const mode of ["reset", "twice", "accepted", "reset-accepted", "cancel", "early-response", "information", "unguarded", "image"]) {
  test("fixed length upload " + mode, { timeout: 10000 }, async t => {
    const controller = new AbortController();
    const trace: SetupTrace = {
      attempts: 0, stage: "connect", choice: mode === "image" ? "image" : "dedicated", budget: 1500,
    };
    let starts = 0, complete = 0;
    const server = http.createServer((req, res) => {
      const n = ++starts;
      req.on("error", () => {});
      if ((n === 1 && mode !== "accepted") || mode === "twice") {
        req.once("data", () => {
          req.pause();
          assert(!req.complete);
          if (mode === "cancel") return controller.abort();
          if (mode === "early-response") {
            // Complete a fixed-length reply before teardown closes the socket
            // with unread request data. An early FIN can race the body with RST.
            res.writeHead(413, { connection: "close", "content-length": 5 }).flushHeaders();
            setTimeout(() => res.write("limit"), 100);
            return;
          }
          if (mode === "information") {
            res.writeContinue();
            setTimeout(() => req.socket.destroy(), 100);
            return;
          }
          req.socket.resetAndDestroy();
        });
        return;
      }
      let size = 0;
      req.on("data", (chunk: Buffer) => {
        assert(chunk.equals(payload.subarray(size, size + chunk.length)));
        size += chunk.length;
      });
      req.on("end", () => {
        assert.equal(size, payload.length);
        assert(req.complete);
        complete++;
        if (mode.endsWith("accepted")) return res.destroy();
        res.end("ok");
      });
    });
    await new Promise<void>(resolve => server.listen(0, host, resolve));
    t.after(() => { server.closeAllConnections(); server.close(); });
    const port = (server.address() as net.AddressInfo).port;
    const request = { ...out, body: payload, headers: { "content-length": String(payload.length) } };
    const result = sendUpstream({ host, port, via: null, secure: false }, request, controller.signal,
      mode === "unguarded" ? undefined : trace);
    if (mode === "reset" || mode === "early-response") {
      const answer = await result;
      assert.equal(answer.status, mode === "reset" ? 200 : 413);
      const body = Buffer.concat(await answer.body.toArray());
      assert.equal(body.toString(), mode === "reset" ? "ok" : "limit");
    } else await assert.rejects(result);
    const recover = ["reset", "twice", "reset-accepted"].includes(mode);
    assert.equal(starts, recover ? 2 : 1);
    assert.equal(complete, mode === "reset" || mode.endsWith("accepted") ? 1 : 0);
    assert.equal(trace.incompleteUploads ?? 0, mode === "twice" ? 2 : recover ? 1 : 0);
    if (recover) assert((trace.withheldBytes ?? 0) > 0);
    if (mode === "twice") assert.equal(trace.stage, "refused");
    if (mode.endsWith("accepted")) assert.equal(trace.stage, "dispatch");
  });
}
