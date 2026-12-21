import assert from "node:assert/strict";
import http from "node:http";
import net from "node:net";
import tls from "node:tls";
import { test, type TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { sendUpstream } from "../../plugin/src/core/engine/upstream.ts";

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
