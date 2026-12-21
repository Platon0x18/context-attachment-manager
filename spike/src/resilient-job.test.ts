import {test, type TestContext} from "node:test";
import assert from "node:assert/strict";
import {mkdtempSync,rmSync,writeFileSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {runJob} from "../../plugin/src/core/resilient-job.ts";
import {networkPanel} from "../../plugin/src/core/engine/network-panel.ts";

function folder(t:TestContext) {
  const dir = mkdtempSync(join(tmpdir(),"cam-job-"));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  return dir;
}
const progress=()=>{};
test("unknown after dispatch pauses even across coordinator restarts",async t=>{
  const dir=folder(t);
  let calls=0;
  const adapter={progress,settleMs:0,retryAbsent:true,inspect:async()=>calls?"unknown" as const:"absent" as const,run:async()=>{calls++;throw Error("lost")}};
  for(let pass=0;pass<2;pass++)await assert.rejects(runJob(dir,"p",1,adapter),/receipt/);
  assert.equal(calls,1);
});
test("checkpoint requires proof even on resume, plan cannot change",async t=>{
  const dir=folder(t);
  let calls=0, proof=false;
  const adapter={progress,inspect:async()=>proof?"applied" as const:"absent" as const,run:async()=>{calls++;proof=true}};
  await runJob(dir,"p",1,adapter);
  await runJob(dir,"p",1,adapter);
  await assert.rejects(runJob(dir,"new",1,adapter),/Plan/);
  proof=false;
  await assert.rejects(runJob(dir,"p",1,adapter),/lost its receipt/);
  assert.equal(calls,1);
});
test("second worker cannot dispatch concurrently",async t=>{
  const dir=folder(t);
  let calls=0;
  const adapter={progress,inspect:async()=>calls?"applied" as const:"absent" as const,run:async()=>{calls++}};
  const first=runJob(dir,"p",1,adapter);
  await assert.rejects(runJob(dir,"p",1,adapter),/locked/);
  await first;
  assert.equal(calls,1);
});
test("network panel enforces bounds, redacts strings and warns on repeated failures",t=>{
  const dir=folder(t);
  writeFileSync(join(dir,"connect-budget-ms"),"900000");
  assert.equal(networkPanel(dir).budget,8000);
  writeFileSync(join(dir,"connect-budget-ms"),"12000");
  const panel=networkPanel(dir);
  assert.equal(panel.budget,12000);
  for(let i=0;i<2;i++){
    panel.start(i,{attempts:2,stage:"connect",lastFailure:"ECONNRESET"});
    panel.end(i,0,"sensitive input");
  }
  assert.match(panel.html(),/Нестабильная/);
  assert.doesNotMatch(panel.html(),/sensitive input/);
});
