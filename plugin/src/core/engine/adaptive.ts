import { readFileSync } from "node:fs";
import { join } from "node:path";

export function uploadLimit(root: string) {
  try {
    const mib = Number(readFileSync(join(root,"adaptive-upload-mib"),"utf8"));
    if (Number.isInteger(mib) && mib >= 1 && mib <= 256) return mib * 1048576;
  } catch { /* opt-in */ }
  return 0;
}

// Host + port + proxy are the scope of a cooldown. Never resubmit a request
// in response to a reset. Only later calls consult this state.
export class AdaptiveUpload {
  private failures = new Map<string,{ first: number; until: number }>();
  choose(key: string, bytes: number, limit: number, now = performance.now()) {
    if (bytes >= limit) return "size";
    const entry = this.failures.get(key);
    if (entry && entry.until > now) return "cooldown";
    if (entry && (entry.until || now - entry.first >= 60000)) this.failures.delete(key);
    return "normal";
  }
  reset(key: string, now = performance.now()) {
    const entry = this.failures.get(key);
    if (entry && entry.until > now) return false;
    if (entry && !entry.until && now - entry.first < 60000) {
      entry.until = now + 300000;
      return true;
    }
    if (this.failures.size >= 64) this.failures.delete(this.failures.keys().next().value!);
    this.failures.set(key,{first:now,until:0});
    return false;
  }
}
