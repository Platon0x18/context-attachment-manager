// Exercise the streaming budget without reading any live Codex sessions.
import assert from "node:assert/strict";
import { mkdtempDisposableSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { codexRequestReader } from "../../plugin/src/adapters/codex/request-reader.ts";
import { line, THREAD, turn } from "./testfixtures.ts";

const meta = (id: string) => line("session_meta", { id });
function file(dir: string, id: string) {
  return join(dir, "rollout-2026-12-17T00-00-00-" + id + ".jsonl");
}
function fixture(t: TestContext) {
  const dir = mkdtempDisposableSync(join(tmpdir(), "cam-offline-"));
  t.after(() => dir.remove());
  return { dir: dir.path, path: file(dir.path, THREAD) };
}
function body(url: string) {
  return { type: "message", role: "user", note: "原图", content: [{ type: "input_image", image_url: url }] };
}

import { Readable } from "node:stream";
import type { IncomingMessage } from "node:http";
import { BodyTooLarge, readManagedBody } from "../../plugin/src/core/engine/request-body.ts";

test("only released indexed bytes extend the default streaming budget",async()=>{
  const saved=process.env.CAM_MAX_BODY_MIB;
  const part=Buffer.alloc(1024 ** 2,32);
  async function consume(mib:number, credit:number) {
    const input=Readable.from(Array(mib).fill(part)) as IncomingMessage;
    let bytes=0;
    return readManagedBody(input,"identity",256*part.length,()=>{},()=>({
      write(chunk){bytes+=chunk.length;},
      indexedBytes:()=>Math.min(credit*part.length,bytes),
      finish:()=>({json:{},text:"{}"}),
    }));
  }
  try {
    delete process.env.CAM_MAX_BODY_MIB;
    assert.ok((await consume(300,44)).streamed);
    await assert.rejects(consume(257,0),BodyTooLarge);
    await assert.rejects(consume(301,44),BodyTooLarge);
    await assert.rejects(consume(1025,1025),BodyTooLarge);
    process.env.CAM_MAX_BODY_MIB="256";
    await assert.rejects(consume(257,256),BodyTooLarge);
  } finally {
    if(saved===undefined)delete process.env.CAM_MAX_BODY_MIB;
    else process.env.CAM_MAX_BODY_MIB=saved;
  }
});

test("verified history is budgeted separately from unindexed images and final JSON",t=>{
  const {dir,path}=fixture(t);
  const data="A".repeat(96*1024);
  const old=body("data:image/jpeg;base64,"+data);
  writeFileSync(path,meta(THREAD)+turn("t")+line("response_item",old));
  const fresh=body("data:image/jpeg;base64,"+"B".repeat(data.length));
  const make=(item:object,count:number)=>{
    const reader=codexRequestReader(dir,THREAD,null);
    const raw=Buffer.from(JSON.stringify({input:Array(count).fill(item)}));
    for(let k=0;k<raw.length;k+=61013) reader.write(raw.subarray(k,k+61013));
    const parsed=reader.finish();
    return {reader,parsed,raw};
  };
  const missing=make(fresh,1);
  assert.equal(missing.reader.indexedBytes(),0);
  assert.deepEqual(missing.reader.materialize(missing.parsed.json,missing.raw.length,true),missing.raw);
  const {reader,parsed,raw}=make(old,180);
  assert.ok(reader.indexedBytes()>=data.length);
  assert.throws(()=>reader.materialize(parsed.json,raw.length-1,true),BodyTooLarge);
  assert.deepEqual(reader.materialize(parsed.json,raw.length,true),raw);
  parsed.json.input=[fresh];
  assert.deepEqual(reader.materialize(parsed.json,missing.raw.length,true),missing.raw);
  assert.throws(()=>reader.materialize(parsed.json,missing.raw.length-1,false),BodyTooLarge);
});
