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
export function responseEvents(history: ReturnType<typeof toolHistory>, onTool: (calls: Calls) => void) {
  let completed = false;
  let name = "", data = "", line = "";
  let overflow = false;
  const limit = 256 * 1024;
  function dispatch() {
    if (overflow || completed || !data || (name && name !== "response.completed")) return;
    let e;
    try { e = JSON.parse(data); } catch { return; }
    const response = e?.response;
    if (e?.type !== "response.completed" || !valid(response?.id) || response.status !== "completed" || response.error != null) return;
    completed = true;
    if (!history || !Array.isArray(response.output)) return;
    const calls: Calls = new Map();
    for (const item of response.output as Item[]) {
      if (item?.type !== "function_call" && item?.type !== "custom_tool_call") continue;
      const id = item.call_id;
      if (!valid(id) || history.seen.has(id) || calls.has(id) || calls.size >= 32 ||
          (item.status != null && item.status !== "completed")) return;
      calls.set(id, item.type);
    }
    if (calls.size) onTool(calls);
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
    interrupted: () => !completed,
  };
}
