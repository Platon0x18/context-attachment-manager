// Local coordinator for ordered jobs. The adapter owns the authoritative receipt.
// No prompt, credential or model response is saved in this checkpoint database.
import { DatabaseSync } from "node:sqlite";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";

type Verdict = "applied" | "absent" | "unknown";
type Adapter = {
  inspect: (step: number) => Promise<Verdict>;
  run: (step: number) => Promise<void>;
  progress: (done: number, state: string) => void;
  signal?: AbortSignal;
  settleMs?: number;
  // Only for adapters that can prove absence AND fence late writes.
  retryAbsent?: boolean;
};
export async function runJob(dir: string, plan: string, total: number, adapter: Adapter) {
  if (!Number.isSafeInteger(total) || total <= 0 || !plan) throw Error("Invalid plan");
  const lock = new DatabaseSync(join(dir,"worker.sqlite"));
  try {
    lock.exec("BEGIN IMMEDIATE");
    const db = new DatabaseSync(join(dir,"checkpoints.sqlite"));
    try {
      db.exec(`PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS job(id INTEGER PRIMARY KEY CHECK(id=1),plan TEXT,total INTEGER);
        CREATE TABLE IF NOT EXISTS steps(n INTEGER PRIMARY KEY,done INTEGER,at INTEGER);`);
      db.prepare("INSERT OR IGNORE INTO job VALUES(1,?,?)").run(plan,total);
      const saved = db.prepare("SELECT * FROM job").get()!;
      if (saved.plan !== plan || saved.total !== total) throw Error("Plan changed");
      const row = db.prepare("SELECT done FROM steps WHERE n=?");
      const begin = db.prepare("INSERT INTO steps VALUES(?,0,?)");
      const commit = db.prepare("UPDATE steps SET done=1,at=? WHERE n=? AND done=0");
      for (let n=1;n<=total;n++) {
        adapter.signal?.throwIfAborted();
        const prior = row.get(n);
        let verdict = await adapter.inspect(n);
        if (prior?.done) {
          if (verdict !== "applied") throw Error("Checkpoint lost its receipt");
          continue;
        }
        if (!prior) begin.run(n,Date.now());
        adapter.progress(n-1,prior ? "recovering" : "running");
        // Only an authoritative absence permits dispatch. An unconfirmed dispatch
        // can be reconciled by reading receipts, never by resending on a timer.
        const limit = adapter.retryAbsent ? 2 : 1;
        for (let attempt=0; verdict==="absent" && attempt<limit; attempt++) {
          if (attempt) {
            adapter.progress(n-1,"waiting");
            await wait(2500,undefined,{signal:adapter.signal});
            verdict = await adapter.inspect(n);
            if (verdict !== "absent") break;
          }
          adapter.signal?.throwIfAborted();
          try { await adapter.run(n); }
          catch { adapter.progress(n-1,"recovering"); }
          verdict = await adapter.inspect(n);
        }
        const until = performance.now() + Math.min(60000,adapter.settleMs ?? 5000);
        while (verdict !== "applied" && performance.now() < until) {
          adapter.progress(n-1,"waiting");
          await wait(250,undefined,{signal:adapter.signal});
          verdict = await adapter.inspect(n);
        }
        if (verdict !== "applied") {
          adapter.progress(n-1,"paused");
          throw Error("No verified receipt. Reconciliation required");
        }
        commit.run(Date.now(),n);
        if (n<total) adapter.progress(n,"running");
      }
      adapter.progress(total,"done");
    } finally { db.close(); }
  } finally { lock.close(); }
}
