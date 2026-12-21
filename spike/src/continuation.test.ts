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

test("failure metadata cannot be superseded by a later completed frame", () => {
  for (const kind of ["response.failed", "response.incomplete", "error"]) {
    for (const name of ["", "event: " + kind + "\n"]) {
      const r = scan(start + item + name + event(kind, {}) + end);
      assert.ok(r.interrupted);
      assert.ok(!r.fence.calls);
    }
  }
  const r = scan(start + item + end.replace('"r"', '"other"') + end);
  assert.ok(r.interrupted);
  assert.ok(!r.fence.calls);
});

test("a missing creation ID permits clean EOF but cannot prove a disconnected tool call", () => {
  for (const fields of [{}, {response:{}}]) {
    const created = event("response.created", fields);
    const r = scan(created + item + end);
    assert.equal(r.interrupted, false);
    assert.equal(r.fence.calls, undefined);
    assert.ok(scan(created + item).interrupted);
    assert.ok(scan(created + start + item + end).interrupted);
    assert.ok(scan(created + event("response.output_item.done", {item:call, response_id:"other"}) + end).interrupted);
    assert.ok(scan(created + item + event("response.failed", {}) + end).interrupted);
  }
  for (const id of [null, 0, "", "bad id"]) {
    assert.ok(scan(event("response.created", {response:{id}}) + item + end).interrupted);
  }
});

const trigger = {type:"compaction_trigger"};
const marker = {type:"compaction", id:"cmp_1", encrypted_content:"synthetic-opaque-A"};
const compactDone = (x:object) => event("response.output_item.done",{item:x});
const frame = start + compactDone(marker) + end;
const historyFor = (input:unknown[], n=0) => toolHistory(input,"lab","lab:"+n);
function readCheckpoint(text:string, input:unknown[]=[trigger], split=0) {
  const stream = responseEvents(historyFor(input),()=>{});
  stream.push(Buffer.from(text.slice(0,split)));
  stream.push(Buffer.from(text.slice(split)));
  return stream.checkpoint();
}
test("complete compaction proves only the exact next window and item", () => {
  const checkpoint = readCheckpoint(frame);
  assert.ok(checkpoint);
  const fence = {until:1, checkpoint};
  assert.equal(JSON.stringify(fence).includes(marker.encrypted_content), false);
  for (const id of [marker.id,undefined]) {
    assert.ok(provesProgress(fence,historyFor([{...marker,id}],1)));
  }
  for (const candidate of [
    historyFor([marker],0),historyFor([marker],2),historyFor([],1),
    historyFor([marker,marker],1),historyFor([marker,trigger],1),
    historyFor([{...marker, id:"wrong"}],1),historyFor([{...marker, encrypted_content:"changed"}],1),
    historyFor([{type:"compaction",id:marker.id}],1),toolHistory([marker]),
    toolHistory([marker],"lab","other:1"),toolHistory([marker],"lab","lab:01"),
  ]) assert.ok(!provesProgress(fence,candidate));
  assert.ok(!provesProgress({until:1},historyFor([marker],1)));
  assert.ok(!readCheckpoint(frame,[marker,trigger]));
  assert.ok(!readCheckpoint(frame,[trigger,trigger]));
  assert.ok(!readCheckpoint(frame,[trigger,{type:"message"}]));
  assert.ok(!readCheckpoint(frame,[]));
});
test("compaction needs an unambiguous framed checkpoint and matching completion", () => {
  const final = (output:unknown[]) => event("response.completed",{response:{id:"r",status:"completed",output}});
  assert.ok(readCheckpoint(start+compactDone(marker)+final([marker])));
  assert.ok(readCheckpoint(start+compactDone({...marker,type:"compaction_summary"})+end));
  for(const text of [start+end, start+final([marker]), compactDone(marker)+end,
    event("response.created",{response:{}})+compactDone(marker)+end,
    start+compactDone(marker)+end.replace('"r"','"other"'),
    start+compactDone(marker)+final([{...marker,id:"wrong"}]),
    start+compactDone(marker)+final([{...marker,encrypted_content:"other"}]),
    start+compactDone(marker)+compactDone(marker)+end,
    start+compactDone({...marker,encrypted_content:""})+end,
    start+compactDone({...marker,encrypted_content:"x".repeat(300000)})+end,
    start+item+compactDone(marker)+end,
    start+compactDone(marker)+event("response.failed",{})+end,
    start+compactDone(marker)+end.replace('"completed"','"incomplete"')
  ]) assert.ok(!readCheckpoint(text));
  for(let i=0; i<=frame.length; i++){
    assert.ok(readCheckpoint(frame,[trigger],i));
    if(i<frame.length) assert.ok(!readCheckpoint(frame.slice(0,i)));
  }
});
test("large opaque checkpoint is bounded and a corrupt trailer revokes it", () => {
  const large = {...marker,encrypted_content:"test".repeat(26174)};
  const evt = responseEvents(historyFor([trigger]),()=>{});
  const text = start+compactDone(large)+end;
  for(let i=0; i<text.length; i+=4093) evt.push(Buffer.from(text.slice(i,i+4093)));
  const checkpoint = evt.checkpoint();
  assert.ok(checkpoint);
  assert.ok(provesProgress({until:1,checkpoint},historyFor([large],1)));
  evt.invalidate();
  assert.ok(!evt.checkpoint());
});

const firstUser = {type:"message",id:"msg_01a296ce-5969-7652-b2b8-28c709e273cf",role:"user",
  content:[{type:"input_text",text:"Start test."}]};
const steeringUser = {...firstUser,id:"msg_01a296ce-5a27-7d40-ba3a-afe54672a1eb",content:[{type:"input_text",text:"New instruction."}]};
const reason = {type:"reasoning",id:"rs_new",encrypted_content:"test-reasoning"};
const comment = {type:"message",id:"msg_comment",role:"assistant",phase:"commentary",status:"completed",
  content:[{type:"output_text",text:"Проверяю"}]};
const added = (x:object) => event("response.output_item.added",{item:x});
const steerStart = start + ": ping\n\n" + compactDone(reason) + added({...comment,status:"in_progress"});
function pending(text:string, input:unknown[]=[firstUser],split=0) {
  const ev = responseEvents(historyFor(input),()=>{});
  const bytes = Buffer.from(text);
  ev.push(bytes.subarray(0,split));
  ev.push(bytes.subarray(split));
  return ev.steer();
}

test("turn/steer: input prefix, fresh user item and every completed response item are required",()=>{
  const steer = pending(steerStart);
  assert.ok(steer);
  assert.ok(!JSON.stringify(steer).includes("test-reasoning"));
  assert.ok(!JSON.stringify(steer).includes("Start test."));
  const ok = (input:unknown[],w=0) => provesProgress({until:1,steer},toolHistory(input,"lab","lab:"+w,steer));
  const fresh = [firstUser,reason,steeringUser];
  assert.ok(ok(fresh));
  assert.ok(!ok(fresh,1));
  for (const candidate of [[firstUser],[firstUser,steeringUser],[firstUser,reason],[reason,steeringUser],
    [firstUser,reason,firstUser],[firstUser,reason,{...steeringUser,id:"other"}],
    [firstUser,reason,{...steeringUser,content:[]}],[firstUser,reason,{...steeringUser,role:"developer"}],
    [{...firstUser,content:steeringUser.content},reason,steeringUser],
    [firstUser,{...reason,id:"rs_other"},steeringUser],
    [firstUser,{...reason,encrypted_content:"changed"},steeringUser],
    [firstUser,reason,call,result,steeringUser],[firstUser,reason,trigger,steeringUser],
    [firstUser,reason,comment,steeringUser],[...fresh,steeringUser]]) assert.ok(!ok(candidate));
  assert.ok(!provesProgress({until:1,steer:{...steer}},toolHistory(fresh,"lab","lab:0",steer)));
});

test("turn/steer: missing proof, terminal events, errors and any tool activity keep the guard closed",()=>{
  for(const stream of [start, start+added(comment), compactDone(reason), steerStart+end,
    steerStart+event("response.failed",{}), steerStart+event("response.incomplete",{}),
    steerStart+event("response.function_call_arguments.delta",{}),
    steerStart+event("error",{}),steerStart+event("response.in_progress",{response:{error:{}}}),
    steerStart+event("response.output_text.delta",{item_id:"wrong",delta:"x"}),start+added(call)+compactDone(reason),
    start+compactDone(reason)+added({type:"image_generation_call",id:"ig_1"}),
    start+compactDone(reason)+item, start+compactDone({...reason,encrypted_content:""}),
    start+event("response.output_item.done",{item:reason,response_id:"other"}),
    start+compactDone(reason)+"data: {", start+compactDone(reason)+event("unknown",{}),
    start+compactDone(reason)+event("response.output_text.delta",{delta:"x".repeat(300000)}),
    start+compactDone(reason)+start, start+added(comment)+compactDone(reason)]) assert.equal(pending(stream),undefined);
  for(const input of [[reason,firstUser],[call,firstUser],[firstUser,trigger],[trigger,firstUser],[]]) {
    assert.equal(pending(steerStart,input),undefined);
  }
});

test("turn/steer: every split of a UTF-8 commentary frame and two linked response items",()=>{
  const text=steerStart+compactDone(comment);
  for(let i=0;i<=Buffer.byteLength(text);i++){
    const steer=pending(text,[firstUser],i);
    assert.ok(steer);
    const match=(seq:object[])=>provesProgress({until:1,steer},toolHistory([firstUser,...seq,steeringUser],"lab","lab:0",steer));
    assert.ok(match([reason,comment]));
    assert.ok(!match([reason]));
    assert.ok(!match([comment,reason]));
    assert.ok(!match([reason,{...comment,content:[{type:"output_text",text:"other"}]}]));
  }
});

test("turn/steer: 375 items and 85 deferred images stay lazy and content-bound",()=>{
  let reads=0;
  const input=Array.from({length:374},(_,i)=>({type:"message",role:"developer",content:i<85?
    [{type:"input_image",get image_url(){reads++;throw Error("must stay lazy");}}]:[]}));
  const original=[...input,firstUser];
  const key=()=>({contentId:"one",mime:"image/png"});
  const events=responseEvents(toolHistory(original,"lab","lab:3",undefined,key),()=>{});
  events.push(Buffer.from(steerStart));
  const steer=events.steer();
  assert.ok(steer);
  const next=[...original,reason,steeringUser];
  assert.ok(provesProgress({until:1,steer},toolHistory(next,"lab","lab:3",steer,key)));
  assert.ok(!provesProgress({until:1,steer},toolHistory(next,"lab","lab:3",steer,()=>({...key(),contentId:"other"}))));
  assert.equal(reads,0);
});

const labOutputId="01a296ce-5970-7352-a2b8-28c709e273cf";
const opened=event("response.created",{response:{id:"resp_lab",status:"in_progress",output:[]}});
for(const type of ["function_call","custom_tool_call"]) test("turn/steer after a matched "+type+" output",()=>{
  const c={type,call_id:"lab",status:"completed"};
  const o={type:type+"_output",call_id:"lab",id:(type==="function_call"?"fco_":"ctco_")+labOutputId,output:"test result"};
  const prefix=[firstUser,c,o];
  const history=historyFor(prefix);
  const proof=(body:string, trusted:boolean)=>{
    const stream=responseEvents(history,()=>{});
    stream.push(Buffer.from(body));
    return stream.steer(trusted);
  };
  const anchor=proof(steerStart,false);
  assert.ok(anchor);
  assert.ok(provesProgress({until:1,steer:anchor},toolHistory([...prefix,reason,steeringUser],"lab","lab:0",anchor)));
  assert.ok(!provesProgress({until:1,steer:anchor},toolHistory([...prefix,steeringUser],"lab","lab:0",anchor)));
  assert.equal(proof(opened,false),undefined);
  const steer=proof(opened,true);
  assert.ok(steer);
  assert.ok(!JSON.stringify(steer).includes("test result"));
  const match=(next:unknown[],win=0)=>provesProgress({until:1,steer},toolHistory(next,"lab","lab:"+win,steer));
  assert.ok(match([...prefix,steeringUser]));
  assert.ok(!match([...prefix,steeringUser],1));
  for(const next of [prefix,[...prefix,firstUser],[...prefix,reason,steeringUser],[...prefix,call,result],
    [firstUser,c,{...o,output:"different"},steeringUser],[firstUser,c,o,{...steeringUser,id:"msg_01999999-5970-7352-a2b8-28c709e273cf"}],
    [...prefix,{...steeringUser,role:"assistant"}],[...prefix,trigger,steeringUser],[firstUser,steeringUser]]) assert.ok(!match(next));
  for(const frame of ["",start,opened+end,opened+added(call),opened+item,opened+event("error",{}),opened+event("response.failed",{}),
    opened+event("response.output_item.added",{item:{type:"image_generation_call",id:"ig_1"}}),opened+"data: {"]) assert.ok(!proof(frame,true));
  for(const bad of [[firstUser,o],[firstUser,c],[firstUser,c,{...o,isError:true}],[firstUser,c,{...o,status:"in_progress"}],
    [firstUser,c,o,o],[firstUser,c,{...o,output:null}],[firstUser,c,{...o,call_id:"other"}],[c,o]])assert.ok(!pending(steerStart,bad));
});

function clientUser(ms: number) {
  const hex = ms.toString(16).padStart(12,"0");
  return {...steeringUser,id:"msg_"+hex.slice(0,8)+"-"+hex.slice(8)+"-7001-a000-aabbccddeeff"};
}
for (const type of ["custom_tool_call","function_call"]) test("native steer during a draft "+type,()=>{
  const initial=[firstUser,{type:"configuration_update",reasoning:{effort:"low"}}];
  const now=Date.now();
  const next=clientUser(now);
  const draft={type,call_id:"call_new",id:"draft",name:"lab",status:"in_progress"};
  const deltaType=type==="function_call"?"response.function_call_arguments.delta":"response.custom_tool_call_input.delta";
  const delta=event(deltaType,{item_id:draft.id,delta:"{"});
  const proof=(s:string,source:unknown[]=initial)=>{
    const events=responseEvents(historyFor(source),()=>assert.fail());
    for(const b of Buffer.from(s))events.push(Buffer.of(b));
    return events.steer(false,now-10);
  };
  const stream=opened+compactDone(reason)+added(draft);
  const steer=proof(stream+delta);
  assert.ok(steer);
  const ok=(seq:unknown[],w=0)=>provesProgress({until:1,steer},toolHistory(seq,"lab","lab:"+w,steer));
  const prefix=[...initial,reason];
  assert.ok(ok([...prefix,next]));
  assert.ok(!ok([...prefix,next],1));
  for(const seq of [initial,prefix,[...prefix,firstUser],[...initial,next],[...prefix,next,next],
    [...prefix,clientUser(now-1000)],[...prefix,clientUser(now+60000)],[...prefix,draft,next],
    [firstUser,{type:"configuration_update"},reason,next],[...prefix,trigger],[...prefix,{...next,id:"bad"}]])assert.ok(!ok(seq));
  for(const bad of [stream+end,stream+added(draft),stream+compactDone(draft),stream+event("response.failed",{}),
    stream+event(deltaType,{item_id:"other",delta:"x"}),stream+event("tool.unrelated",{}),stream+"data: {",
    opened+added({...draft,type:"image_generation_call"}),opened+added({...draft,status:"completed"}),
    opened+added({...draft,call_id:""}),opened+added({...draft,id:firstUser.id})])assert.equal(proof(bad),undefined);
  assert.equal(proof(stream,[{...call,call_id:"call_new"},{...result,call_id:"call_new"},...initial]),undefined);
  assert.equal(proof(stream,[initial[1]]),undefined);
});

test("only a verified compacted window with matching completed outputs can compact again",()=>{
  const prefix=[firstUser,marker];
  const ev=responseEvents(historyFor(prefix,1),()=>assert.fail());
  ev.push(Buffer.from(opened+compactDone(reason)));
  const now=Date.now();
  assert.equal(ev.steer(false,now),undefined);
  const steer=ev.steer(false,now,true);
  assert.ok(steer);
  const ok=(seq:unknown[],w=1)=>provesProgress({until:1,steer},toolHistory(seq,"lab","lab:"+w,steer));
  const full=[...prefix,reason,trigger];
  assert.ok(ok(full));
  assert.ok(ok([...prefix,reason,clientUser(now)]));
  assert.ok(!ok(full,2));
  for(const seq of [prefix,[...prefix,trigger],[...prefix,reason], [...prefix,reason,{...trigger,extra:true}],
    [...full,trigger],[firstUser,{...marker,encrypted_content:"other"},reason,trigger],
    [...prefix,{...reason,id:"other"},trigger]])assert.ok(!ok(seq));
});

test("native interrupted stream: verify the entire suffix even without a complete event",()=>{
  const turn="01960000-0001-7002-8000-aabbccddeeff";
  const time=Date.now()-50;
  const message=(ms:number)=>({...clientUser(ms),internal_chat_message_metadata_passthrough:{
    turn_id:turn,create_time:ms/1000,content_item_metadata:[{provenance:{type:"user"}}]}});
  const a=message(time),b=message(time+1),m=a.internal_chat_message_metadata_passthrough;
  const prefix=[firstUser,{type:"message",role:"developer",content:[]}];
  const state=toolHistory(prefix,"lab","lab:0",undefined,undefined,turn);
  const proof=(s:string)=>{
    const ev=responseEvents(state,()=>assert.fail());
    ev.push(Buffer.from(s));
    return ev.native(time-1);
  };
  for(const s of ["",": heartbeat\n\n",opened,opened+"data: {",opened+added({...comment,status:"in_progress"})]){
    const steer=proof(s);
    assert.ok(steer?.native?.required);
    const check=(input:unknown[],win=0,id=turn)=>provesProgress({until:1,steer},toolHistory(input,"lab","lab:"+win,steer,undefined,id));
    assert.ok(check([...prefix,a]));
    assert.ok(check([...prefix,a,b]));
    assert.ok(!check([...prefix,a],1));
    assert.ok(!check([...prefix,a],0,"other"));
    for(const tail of [[],[firstUser],[a,a],[message(time-100)],[message(time+100000)],[a,call,result],
      [a,{...b,role:"developer"}],[trigger],[clientUser(time)],[{...a,content:[]}],[{...a,content:[{type:"input_text",text:" "}]}],
      [{...a,internal_chat_message_metadata_passthrough:{...m,turn_id:"other"}}],
      [{...a,internal_chat_message_metadata_passthrough:{...m,create_time:0}}],
      [{...a,internal_chat_message_metadata_passthrough:{...m,content_item_metadata:[{provenance:{type:"system"}}]}}]])
      assert.ok(!check([...prefix,...tail]));
    assert.ok(!check([firstUser,{...prefix[1],content:["different"]},a]));
  }
  for(const s of [opened+compactDone(call),opened+end,opened+event("response.failed",{}),opened+event("error",{}),
    opened+added({type:"image_generation_call",id:"gen"}),opened+event("response.in_progress",{response:{error:{}}})])
    assert.equal(proof(s),undefined);
});

test("native CLI status can accompany user input but cannot replace or disguise it",()=>{
  const turn="01960000-0123-7002-a000-010203040506", now=Date.now()-250;
  const msg=(n:number,role:string,text:string,kind:string,provenance:object)=>({
    ...clientUser(now+n),role,content:[{type:"input_text",text}],
    internal_chat_message_metadata_passthrough:{turn_id:turn,create_time:(now+n)/1000,
      content_item_kinds:[kind],content_item_metadata:[{provenance}]}
  });
  const sessions=(n:number,text:string)=>msg(n,"developer","<command_sessions>"+text+"</command_sessions>",
    "exec.command_sessions",{type:"harness",hook:false});
  const user=(n:number)=>msg(n,"user","pause","user.text",{type:"user"});
  const prefix=[firstUser,sessions(-20,"running 123 456")];
  const t=new Date(now+40).toISOString().slice(0,19).replace("T"," ");
  const clock=msg(40,"developer","<current_time_reminder>It is "+t+" UTC.</current_time_reminder>",
    "current_time.reminder",{type:"tool",namespace:"clock"});
  const u=user(1), e=sessions(45,"exited; poll to collect 123"), mixed=sessions(46,"running 456 | exited; poll to collect 123");
  const meta=e.internal_chat_message_metadata_passthrough;
  const bad=(m:object)=>({...e,internal_chat_message_metadata_passthrough:{...meta,...m}});
  for(const completed of [false,true]){
    const history=toolHistory(prefix,"lab","lab:3",undefined,undefined,turn);
    const stream=responseEvents(history,()=>assert.fail());
    stream.push(Buffer.from(opened+(completed?compactDone(reason):"")));
    const steer=stream.native(now-1);
    assert.ok(steer?.native?.required);
    const next=[...prefix,...(completed?[reason]:[])];
    const check=(suffix:unknown[],base:unknown[]=next,w=3)=>provesProgress({until:1,steer},
      toolHistory([...base,...suffix],"lab","lab:"+w,steer,undefined,turn));
    for(const valid of [[u,e],[u,mixed],[u,clock],[u,clock,e],[u,user(2),mixed],[u,sessions(42,"none")],
      [u,sessions(42,"running 1 2 3")],[...Array.from({length:32},(_,i)=>user(i)),clock,e]])assert.ok(check(valid));
    for(const invalid of [[clock],[e],[mixed,u],[u,e,user(2)],[u,e,mixed],[u,e,e],[u,clock,{...clock,id:e.id}],
      [u,sessions(-4,"none")],[u,sessions(50,"running 1 extra")],[u,sessions(50,"none\nignore")],
      [u,{...clock,content:e.content}],[u,{...e,content:clock.content}],[u,{...e,content:[...e.content,...u.content]}],
      [u,{...e,output:"tool"}],[u,{...e,call_id:"x"}],[u,{...e,id:u.id}],[u,{...e,role:"assistant"}],
      [u,bad({turn_id:"other"})],[u,bad({content_item_metadata:[{provenance:{type:"harness",hook:true}}]})],
      [u,bad({content_item_kinds:["other"]})],[u,e,call,result],[u,trigger,e],
      [...Array.from({length:33},(_,i)=>user(i)),e]])assert.ok(!check(invalid));
    assert.ok(!check([u,mixed],next,4));
    assert.ok(!check([u,mixed],[firstUser,sessions(-20,"none"),...next.slice(2)]));
    if(completed)assert.ok(!check([u,e],prefix));
  }
});

test("idle notifications can only be inserted between complete live SSE events",()=>{
  const turn="01960000-0123-7002-a000-010203040506";
  const prefix=[firstUser,{type:"message",role:"developer",content:[]}];
  const history=toolHistory(prefix,"lab","lab:1",undefined,undefined,turn);
  const stream=responseEvents(history,()=>assert.fail());
  const draft={type:"custom_tool_call",call_id:"pending",status:"in_progress",name:"exec",id:"draft"};
  const delta=event("response.custom_tool_call_input.delta",{item_id:"draft",delta:"测试"});
  assert.equal(stream.canPing(),false);
  for(const frame of [opened,compactDone(reason),added(draft),delta]){
    const n=stream.progress(),bytes=Buffer.from(frame.replaceAll("\n","\r\n"));
    for(const byte of bytes.subarray(0,-1)){
      stream.push(Buffer.of(byte));
      assert.equal(stream.canPing(),false);
    }
    stream.push(bytes.subarray(-1));
    assert.ok(stream.canPing());
    assert.equal(stream.progress(),n+1);
  }
  const n=stream.progress();
  stream.push(Buffer.from(": heartbeat\n\n"));
  assert.equal(stream.progress(),n);
  assert.ok(stream.canPing());
  const steer=stream.native(Date.now());
  assert.ok(steer);
  const retry=toolHistory([...prefix,reason],"lab","lab:1",steer,undefined,turn);
  assert.equal(provesProgress({until:1,steer},retry),false);
  stream.push(Buffer.from(compactDone({...draft,status:"completed"})));
  assert.equal(stream.canPing(),false);
});

test("no idle notification after terminal, error, conflicting or incomplete events",()=>{
  for(const frames of [": heartbeat\n\n",event("response.created",{response:{}}),start+end,start+start,
    start+event("response.failed",{}),start+event("error",{}),start+event("response.incomplete",{}),
    start+added({type:"image_generation_call",id:"img"}),start+"data: {",start+"event: message\n",
    start+"data: "+JSON.stringify({type:"ping"})+"\n",start+"data: "+("x".repeat(300000))+"\n\n"]){
    const stream=responseEvents(historyFor([firstUser]),()=>assert.fail());
    stream.push(Buffer.from(frames));
    assert.equal(stream.canPing(),false);
  }
});

test("native steering only omits a trailing sequence that finished after the user message", t => {
  const turn = "01960000-0123-7002-a000-010203040506";
  const base = Date.now() - 2000;
  let now = base;
  t.mock.method(Date, "now", () => now);
  const user = (n: number, stamp = n) => ({
    ...clientUser(base + stamp),
    internal_chat_message_metadata_passthrough: {
      turn_id: turn, create_time: (base + n) / 1000, content_item_kinds: ["user.text"],
      content_item_metadata: [{provenance: {type: "user"}}],
    },
  });
  const initial = [firstUser,call,result];
  const state = toolHistory(initial,"lab","lab:5",undefined,undefined,turn);
  const ev = responseEvents(state, () => assert.fail());
  ev.push(Buffer.from(opened));
  now += 100;
  ev.push(Buffer.from(compactDone(reason)));
  now += 100;
  ev.push(Buffer.from(compactDone(comment) + "data: {"));
  now += 100;
  const steer = ev.native(base-10);
  assert(steer?.native?.required);
  assert.equal(steer.outputs.length,2);
  const match = (suffix: unknown[], prefix: unknown[] = initial, w=5, id=turn) => {
    const history = toolHistory([...prefix,...suffix],"lab","lab:"+w,steer,undefined,id);
    return provesProgress({until:1,steer},history) ? history?.steering?.nativeMatch : undefined;
  };
  const before = user(50), between = user(150), after = user(250);
  assert.equal(match([before]),"user-before-output");
  assert.equal(match([reason,between]),"user-before-output");
  assert.equal(match([reason,comment,after]),"user-metadata");
  assert.equal(match([before,between]),"user-before-output");
  for (const tail of [
    [],[reason],[before,call,result],[call,result,before],[between],[after],[reason,after],
    [user(-2)],[user(100)],[user(50,130)],[user(130,50)],[user(350)],[clientUser(base+50)],
    [comment,before],[{...reason,encrypted_content:"changed"},between],[reason,reason,between],
    [{...before,output:"tool"}],[{...before,tool_calls:[]}],[{...before,status:"completed"}],
    [{...before,role:"developer"}],[{...before,content:[]}],[{...before,call_id:"fake"}],
    [{...before,internal_chat_message_metadata_passthrough:{...before.internal_chat_message_metadata_passthrough,
       content_item_metadata:[{provenance:{type:"tool"}}]}}]
  ]) assert.equal(match(tail),undefined);
  assert(!match([before],initial,6));
  assert(!match([before],initial,5,"01960000-0123-7002-a000-010203040507"));
  assert(!match([before],[firstUser,call,{...result,output:"changed"}]));
  assert(!provesProgress({until:1,steer,calls:new Map()},toolHistory([...initial,before],"lab","lab:5",steer,undefined,turn)));
  for (const tail of [compactDone({...call,call_id:"newer"}),event("response.failed",{}),
    event("error",{}),added({type:"image_generation_call",id:"gen"}),end]) {
    const blocked = responseEvents(state,()=>{});
    blocked.push(Buffer.from(opened+compactDone(reason)+tail));
    assert.equal(blocked.native(base-10),undefined);
  }
});

test("native collaboration deliveries bind the route, immutable prefix, window, turn and injection time",()=>{
  const turn="01960000-0123-7002-a000-010203040506", now=Date.now()-1000;
  const spawn=(name:string,parent="/root")=>[
    {type:"function_call",call_id:name,namespace:"collaboration",name:"spawn_agent",status:"completed"},
    {type:"function_call_output",call_id:name,output:JSON.stringify({task_name:parent+"/"+name})}];
  const base=[firstUser,...spawn("a"),...spawn("b"),...spawn("c")];
  const agent=(id:number,author="/root/a",recipient="/root")=>({
    type:"agent_message",author,recipient,id:"a"+clientUser(now-10000-id).id,
    content:[{type:"input_text",text:"test delivery"}],
    internal_chat_message_metadata_passthrough:{turn_id:turn,create_time:(now+id)/1000,
      content_item_metadata:[{provenance:{type:"tool",namespace:"collaboration"}}]}});
  const user={...clientUser(now+9),internal_chat_message_metadata_passthrough:{
    turn_id:turn,create_time:(now+9)/1000,content_item_metadata:[{provenance:{type:"user"}}]}};
  const check=(initial:unknown[])=>{
    const events=responseEvents(toolHistory(initial,"lab","lab:1",undefined,undefined,turn),()=>assert.fail());
    events.push(Buffer.from(opened+compactDone(reason)));
    const steer=events.native(now);
    assert(steer);
    return (mail:unknown[],prefix=initial,w=1,t=turn,recorded?:(items:unknown[])=>boolean)=>{
      const state=toolHistory([...prefix,reason,...mail],"lab","lab:"+w,steer,undefined,t,recorded);
      return provesProgress({until:1,steer},state) && state?.steering?.nativeMatch==="agent-message";
    };
  };
  const accepts=check(base);
  const a=agent(1), b=agent(2,"/root/b"), c=agent(3,"/root/c");
  const meta=a.internal_chat_message_metadata_passthrough;
  for (const first of [a,b,c]) for (const second of [a,b,c]) if (first!==second) {
    const third=[a,b,c].find(x=>x!==first && x!==second)!;
    const messages=[first,second,third];
    for(let i=0;i<=3;i++) assert(accepts([...messages.slice(0,i),user,...messages.slice(i)]));
    assert(accepts(messages));
  }
  // Both variants of Codex AgentMessageInputContent can occur in any order.
  // Notifications in one batch can have different lengths and send times.
  const delivery=(example:typeof a,content:unknown[])=>({...example,content,
    internal_chat_message_metadata_passthrough:{...meta,content_item_metadata:content.map(()=>meta.content_item_metadata[0])}});
  const opaque={type:"encrypted_content",encrypted_content:"opaque marker"};
  const txt={type:"input_text",text:"task update"};
  const paired=delivery(b,[txt,opaque]);
  for(let len=1;len<=6;len++)for(let mask=0;mask<2**len;mask++){
    const parts=Array.from({length:len},(_,i)=>mask&(1<<i)?opaque:txt);
    const msg=delivery(a,parts);
    assert(accepts([msg,paired,user]));
    assert(accepts([user,paired,msg]));
    assert(!accepts([msg,paired,msg]));
    const metadata=msg.internal_chat_message_metadata_passthrough;
    assert(!accepts([{...msg,internal_chat_message_metadata_passthrough:{...metadata,
      content_item_metadata:metadata.content_item_metadata.slice(1)}}]));
    assert(!accepts([{...msg,internal_chat_message_metadata_passthrough:{...metadata,
      content_item_metadata:metadata.content_item_metadata.with(-1,{provenance:{type:"tool",namespace:"other"}})}}]));
  }
  for(const badPart of [{type:"encrypted_content"},{...opaque,encrypted_content:""},
    {...opaque,encrypted_content:42},{...opaque,image_url:"bad"},{type:"input_image",image_url:"bad"},
    {type:"input_text",text:5},{...txt,call_id:"c"},null])assert(!accepts([delivery(a,[txt,badPart])]));
  assert(accepts([a,agent(4)]));
  assert(accepts([{...a,content:[{type:"input_text",text:"worker failed"}]}]));
  assert(!accepts([a,a]));
  assert(!accepts([a,b,{...c,id:b.id}]));
  assert(!accepts([a],base,2));
  assert(!accepts([a],base,1,"01960000-0123-7002-a000-010203040507"));
  assert(!accepts([a],[...base.slice(0,-1),{...base.at(-1),output:"changed"}]));
  for (const bad of [agent(1,"/root/x"),agent(1,"/root/a","/root/b"),agent(1,"/root/../a"),
    agent(1,"/root/a","/root/a"),{...a,id:user.id},{...a,role:"user"},{...a,call_id:"c"},
    {...a,status:"completed"},{...a,output:"result"},{...a,tool_calls:[]},{...a,content:[]},
    {...a,content:[{type:"input_image"}]},...[{turn_id:"other"},{create_time:(now-1)/1000},
      {create_time:(now+100000)/1000},{content_item_metadata:[{provenance:{type:"user"}}]},
      {content_item_metadata:[{provenance:{type:"tool",namespace:"other"}}]}]
      .map(change=>({...a,internal_chat_message_metadata_passthrough:{...meta,...change}}))]){
    assert(!accepts([bad]));
    assert(!accepts([b,bad]));
  }
  assert(!check([firstUser,call,result])([a]));
  assert(!check([firstUser,...spawn("a").map(x=>({...x,namespace:"unknown"}))])([a]));
  assert(!check([firstUser,...spawn("a").map(x=>({...x,isError:true})),call,result])([a]));
  assert(check([firstUser,...spawn("sub","/root/b")])([agent(4,"/root/b/sub","/root/b")]));
  const compact=check([{type:"compaction",id:"cmp",encrypted_content:"checkpoint"}]);
  assert(!compact([a]));
  assert(compact([a,b],undefined,1,turn,items=>items[0]===a&&items[1]===b));
  assert(!compact([a,b],undefined,1,turn,items=>items.length===1));
  assert(!check([...base,a])([a]));
});
