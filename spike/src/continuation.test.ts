import assert from "node:assert/strict";
import test from "node:test";
import {provesProgress, responseEvents, toolHistory, type Fence} from "../../plugin/src/core/engine/continuation.ts";

const call = {type:"custom_tool_call",call_id:"new"};
const result = {type:"custom_tool_call_output",call_id:"new",output:"done"};
const terminal = JSON.stringify({type:"response.completed",response:{id:"r",status:"completed",output:[call]}});
function scan(text:string, input: unknown[] = []) {
  const fence: Fence = {until:1};
  const events = responseEvents(toolHistory(input), calls=>fence.calls=calls);
  for (let i=0; i<text.length; i+=7) events.push(Buffer.from(text.slice(i,i+7)));
  return {fence, interrupted:events.interrupted()};
}
test("require a framed, completed response with matching fresh tool output",()=>{
  const frame="event: response.completed\r\ndata: "+terminal+"\r\n\r\n";
  const {fence,interrupted}=scan(frame);
  assert.equal(interrupted,false);
  assert.ok(provesProgress(fence,toolHistory([call,result])));
  assert.ok(!provesProgress(fence,toolHistory([result,call])));
  assert.ok(!provesProgress(fence,toolHistory([call,{...result,type:"function_call_output"}])));
  assert.ok(!scan(frame,[call,result]).fence.calls);
  for(const text of [frame.trimEnd(),frame.replace('"completed"','"in_progress"'),frame.replace(terminal,"{}"),frame.replace(terminal,terminal.slice(0,-3)),frame.replace("new","x".repeat(300000))]){
    assert.ok(scan(text).interrupted);
    assert.ok(!scan(text).fence.calls);
  }
});

const event = (type:string, fields:object) => "data: "+JSON.stringify({type,...fields})+"\n\n";
const start = event("response.created",{response:{id:"r"}});
const item = event("response.output_item.done",{item:call});
const end = event("response.completed",{response:{id:"r",status:"completed",output:[]}});
function fromStream(text:string) {
  const fence:Fence={until:1};
  const events=responseEvents(toolHistory([]),calls=>fence.calls=calls,{},true);
  for (const byte of Buffer.from(text)) events.push(Buffer.from([byte]));
  return fence;
}
test("missing MIME: correlate split call events to a terminal response",()=>{
  assert.ok(provesProgress(fromStream(start+item+end),toolHistory([call,result])));
  for(const text of [item+end,start+item,start+item+end.trimEnd(),start+item+end.replace('"r"','"other"'),
    start+item+event("response.failed",{})+end,start+item+item+end,
    start+item+event("response.completed",{response:{id:"r",status:"completed",output:[{...call,call_id:"other"}]}})]){
    assert.ok(!fromStream(text).calls);
  }
});
test("parallel tool results must each appear once, even with a truncated history",()=>{
  const other={type:"function_call",call_id:"other"};
  const out={type:"function_call_output",call_id:"other",output:[]};
  const proof=fromStream(start+item+event("response.output_item.done",{item:other})+end);
  assert.ok(provesProgress(proof,toolHistory([call,other,out,result])));
  for(const input of [[call,result],[other,out,result],[call,other,out,result,result],[call,other,out,{...result,output:null}]]) {
    assert.ok(!provesProgress(proof,toolHistory(input)));
  }
});
test("oversized terminal or tool event never grants a continuation",()=>{
  const huge=event("response.output_item.done",{item:{...call,input:"x".repeat(300000)}});
  assert.ok(!scan(start+item+huge+end).fence.calls);
  assert.ok(!scan(start+item+end.replace('"completed"', '"completed","extra":"'+"x".repeat(300000)+'"')).fence.calls);
});
