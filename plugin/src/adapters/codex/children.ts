// Purpose: v0.7 — a task's subagents (started without history) and side chats, as the engine sees their requests, so
// the task's panel can list them. A side chat leaves no rollout: its requests are the only trace of it.
// Input: request identities (proxy.ts) and the sessions directory (read-only).
// Output: <data dir>/state/children/<task id>.json, e.g.
// { "<thread id>": { "kind": "side", "from": "<the thread it came from>", "at": "<its first request>" } }.

import { closeSync, existsSync, fstatSync, openSync, readSync, realpathSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { basename, dirname, join, sep } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { sqliteHome } from "./codexconfig.ts";
import { childrenDirOf } from "../../core/paths.ts";
import { mainTaskOf } from "./selection.ts";
import { sideChatOrigin, spawnParent } from "./thread-index.ts";

export type Child = { kind: "subagent" | "side"; from: string; at: string };
const THREAD_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
// Recorded once each: later requests do not touch the file.
const known = new Set<string>();

export function readChildren(taskId: string, dir = childrenDirOf()): Record<string, Child> {
  if (!THREAD_ID.test(taskId)) return {};
  try { return JSON.parse(readFileSync(join(dir, `${taskId}.json`), "utf8")); } catch { return {}; }
}

// Whether the child was new. Written to a temporary file first, so the panel never reads a half-written list.
export function recordChild(taskId: string, childId: string, child: Child, dir = childrenDirOf()): boolean {
  const key = `${dir}\0${taskId}\0${childId}`;
  if (known.has(key) || !THREAD_ID.test(taskId) || !THREAD_ID.test(childId)) return false;
  const children = readChildren(taskId, dir);
  if (children[childId]) { known.add(key); return false; }
  mkdirSync(dir, { recursive: true });
  const file = join(dir, `${taskId}.json`);
  writeFileSync(`${file}.tmp`, JSON.stringify({ ...children, [childId]: child }, null, 2));
  renameSync(`${file}.tmp`, file);
  known.add(key);
  return true;
}

// The task a request's thread belongs to as a side chat or as a subagent started without history, or null. A
// subagent's first request can come before Codex writes its rollout; it is found at the next one.
export function childOf(identity: { threadId: string | null; forkedFrom: string | null; turnTrigger?: string | null }, sessionsDir: string, at: string): { task: string; id: string; child: Child } | null {
  // Codex also forks an ephemeral thread for its suggested next message. Keep rewriting those requests, but do not
  // present an app-generated composer prediction as a side chat the user opened (HTTP and WebSocket share this path).
  if (identity.turnTrigger === "composer_predictions") return null;
  const id = identity.threadId;
  if (!id) return null;
  const origin = sideChatOrigin(id, identity.forkedFrom, sessionsDir);
  if (origin) return { task: mainTaskOf(sessionsDir, origin) ?? origin, id, child: { kind: "side", from: origin, at } };
  const parent = spawnParent(sessionsDir, id);
  return parent ? { task: mainTaskOf(sessionsDir, id) ?? parent, id, child: { kind: "subagent", from: parent, at } } : null;
}

// Only used for an interrupted native turn when the sender's spawn is
// outside the visible prefix. Never scan the full history or guess a path.
// A busy DB, a buffered or rotated record, or an ambiguous match proves nothing.
export function recordedDeliveries(sessions: string, thread: string, items: Record<string, unknown>[]): boolean {
  if (!THREAD_ID.test(thread) || !items.length || items.length > 32) return false;
  try {
    const sqlite = process.getBuiltinModule("node:sqlite");
    if (!sqlite) return false;
    const home = dirname(sessions), config = join(home, "config.toml");
    const dbDir = sqliteHome(home, existsSync(config) ? readFileSync(config, "utf8") : "");
    const db = new sqlite.DatabaseSync(join(dbDir, "state_5.sqlite"), { readOnly: true, timeout: 0 });
    let file: string;
    try {
      const path = db.prepare("SELECT rollout_path FROM threads WHERE id = ?").get(thread)?.rollout_path;
      if (typeof path !== "string") return false;
      file = realpathSync(path);
      if (!file.startsWith(realpathSync(sessions) + sep) || !/^rollout-.*\.jsonl$/.test(basename(file))) return false;
    } finally { db.close(); }
    const fd = openSync(file, "r");
    let tail: Buffer, start: number;
    try {
      const stat = fstatSync(fd);
      if (!stat.isFile()) return false;
      start = Math.max(0, stat.size - 512 * 1024);
      tail = Buffer.alloc(stat.size - start);
      if (readSync(fd, tail, 0, tail.length, start) !== tail.length) return false;
    } finally { closeSync(fd); }
    const lines = tail.toString("utf8").split("\n");
    lines.pop(); // ignore a partial write
    if (start) lines.shift();
    const ids = new Set(items.map(item => item.id));
    let matched = 0;
    for (const line of lines) {
      if (!line.includes('"agent_message"')) continue;
      const row = JSON.parse(line);
      if (row.type !== "response_item" || row.payload?.type !== "agent_message" || !ids.has(row.payload.id)) continue;
      if (!isDeepStrictEqual(row.payload, items[matched++])) return false;
    }
    return matched === items.length;
  } catch { return false; }
}
