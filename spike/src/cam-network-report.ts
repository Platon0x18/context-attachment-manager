// Print only allowlisted transport metrics from an explicitly selected CAM data directory.
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

const root = process.env.CAM_DATA_DIR;
if (!root) throw Error("Set CAM_DATA_DIR explicitly");
const dir = join(root, "proxy");
const files = readdirSync(dir, {withFileTypes:true})
  .filter(f => f.isFile() && /^\d{4}-\d{2}-\d{2}\.jsonl$/.test(f.name))
  .map(f => f.name).sort().slice(-2);
const turns = new Map<string, number>();
const number = (x: unknown) => typeof x === "number" && Number.isSafeInteger(x) && x >= 0 ? x : null;
const allowed = (value: unknown, values: string[]) => typeof value === "string" && values.includes(value) ? value : null;
const rows = [];
for (const file of files) for (const line of readFileSync(join(dir,file),"utf8").split("\n")) {
  let r;
  try { r = JSON.parse(line); } catch { continue; }
  if (r?.transport !== "http" || r.method !== "POST" || !r.setupTrace) continue;
  const key = r.threadId && r.turnId ? JSON.stringify([r.threadId,r.turnId]) : null;
  if (key && !turns.has(key)) turns.set(key, turns.size + 1);
  const t = r.setupTrace;
  rows.push({
    timeUTC: typeof r.at === "string" && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/.test(r.at) ? r.at : null,
    turn: key ? turns.get(key) : null,
    attempts: number(t.attempts), ms: number(r.ms), upstream: number(r.status) || null, local: number(r.localStatus),
    phase: t.attempts === 0 ? "blocked" : allowed(t.stage, ["connect","dispatch","refused","headers"]),
    network: allowed(t.failedAt ?? t.phase, ["DNS","TCP","CONNECT","TLS","request","stream","HTTP/2"]),
    lastFailure: allowed(t.lastFailure, ["H2_INTERNAL_ERROR","H2_PROTOCOL_ERROR","H2_ENHANCE_YOUR_CALM","ENOTFOUND","CERT_HAS_EXPIRED","ERR_TLS_CERT_ALTNAME_INVALID","EAI_AGAIN","ECONNRESET","ECONNREFUSED","ETIMEDOUT","EHOSTUNREACH","ENETUNREACH","ENETDOWN","EPIPE","other"]),
    result: allowed(r.localError ?? r.error, ["cam_request_in_progress","cam_not_delivered","cam_outcome_unknown","cam_missing_completion","cam_stream_interrupted"]),
    proof: allowed(t.proof, ["pending","encoded","not-streaming","streamed","terminal","no-call","no-proof","unmatched","history","invalid-terminal","conflict","already-active"]),
    sameWireBody: typeof r.sameWireBody === "boolean" ? r.sameWireBody : null,
    sentBytes: number(t.sentBytes), writeMs: number(t.writeMs), choice: allowed(t.choice,["normal","size","cooldown","image"]),
    requestBytes: number(r.requestBytes), responseBytes: number(r.responseBytes),
    protocol: allowed(r.proto ?? t.protocol, ["h2","http/1.1"]), reused: typeof r.reused === "boolean" ? r.reused : null,
  });
}
console.log(JSON.stringify(rows.slice(-20)));
