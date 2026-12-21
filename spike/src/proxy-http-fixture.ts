// A test-only transport: run the real engine against a plaintext loopback upstream.
// No credentials, real conversations, external TLS connections, or production hooks are used.
import net from "node:net";
import tls from "node:tls";
import { fileURLToPath } from "node:url";

const upstreamPort = Number(process.env.CAM_TEST_UPSTREAM_PORT);
if (!upstreamPort) throw new Error("missing synthetic upstream port");
// The proxy uses http.request over an already-connected TLS socket. A plain local socket exercises the same HTTP
// lifecycle; only the TLS handshake is replaced, in this isolated child process.
// v0.12: CAM_TEST_UPSTREAM_H2=1, the handshake agrees on HTTP/2 (ALPN "h2"), for an HTTP/2 upstream speaking it in
// the clear; otherwise no protocol is agreed and the engine uses HTTP/1.1, as with a service that offers no HTTP/2.
let failures = Number(process.env.CAM_TEST_SETUP_FAILURES ?? 0);
let connectionIndex = 0;
tls.connect = ((_options: unknown, callback: () => void) => {
  if (++connectionIndex === Number(process.env.CAM_TEST_FAIL_DIAL_AT)) {
    const pending = new net.Socket();
    queueMicrotask(() => pending.destroy(Object.assign(new Error("synthetic DNS error"), { code: "ENOTFOUND" })));
    return pending;
  }
  if (failures-- > 0) {
    const pending = new net.Socket();
    queueMicrotask(() => pending.destroy(Object.assign(new Error("setup reset"), { code: "ECONNRESET" })));
    return pending;
  }
  const h1 = process.env.TEST_H1_PORT && !(_options as { ALPNProtocols: string[] }).ALPNProtocols.includes("h2");
  const socket = net.connect(h1 ? Number(process.env.TEST_H1_PORT) : upstreamPort, "127.0.0.1", () => {
    const delay = Number(process.env.CAM_TEST_CONNECT_DELAY ?? 0);
    if (delay) setTimeout(callback, delay).unref(); else callback();
  });
  if (!h1 && process.env.CAM_TEST_UPSTREAM_H2 === "1") Object.assign(socket, { alpnProtocol: "h2" });
  return socket;
}) as typeof tls.connect;
const scriptUrl = new URL("../../plugin/src/proxy.ts", import.meta.url);
const script = fileURLToPath(scriptUrl);
// CAM_TEST_ENGINE_ARGS: more of the engine's own flags, e.g. --force-http.
const more = (process.env.CAM_TEST_ENGINE_ARGS ?? "").split(" ").filter(Boolean);
process.argv = [process.execPath, script, "--stay", "--port", process.env.CAM_TEST_PROXY_PORT!, ...more];
// Accelerate the long SSE idle period only in the dedicated test child.
if (more.includes("--fast-idle-test")) {
  const interval = globalThis.setInterval;
  globalThis.setInterval = new Proxy(interval, {
    apply(target, self, args) {
      if (args[1] === 30_000) args[1] = 15;
      return Reflect.apply(target, self, args);
    },
  });
}
await import(scriptUrl.href);
