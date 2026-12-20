import {test} from "node:test";
import assert from "node:assert/strict";
import {AdaptiveUpload,uploadLimit} from "../../plugin/src/core/engine/adaptive.ts";
import {tmpdir} from "node:os";
import {mkdtempSync,writeFileSync,rmSync} from "node:fs";
import {join} from "node:path";
test("opt-in threshold applies to the actual encoded body including equality",t=>{
  const root=mkdtempSync(join(tmpdir(),"cam-size-"));
  t.after(()=>rmSync(root,{recursive:true,force:true}));
  assert.equal(uploadLimit(root),0);
  for (const txt of ["invalid","1.2","0","257","8"]){
    writeFileSync(join(root,"adaptive-upload-mib"),txt);
    assert.equal(uploadLimit(root),txt==="8"?8388608:0);
  }
  const policy=new AdaptiveUpload();
  assert.equal(policy.choose("a",8388607,8388608),"normal");
  assert.equal(policy.choose("a",8388608,8388608),"size");
});
test("isolated errors expire, cooldown is route-specific and finite",()=>{
  const p=new AdaptiveUpload();
  assert.equal(p.reset("a",0),false);
  assert.equal(p.reset("a",61000),false);
  assert.equal(p.reset("a",62000),true);
  assert.equal(p.choose("a",1,100,62001),"cooldown");
  assert.equal(p.choose("b",1,100,62001),"normal");
  assert.equal(p.choose("a",1,100,362000),"normal");
});
