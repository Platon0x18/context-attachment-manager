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
