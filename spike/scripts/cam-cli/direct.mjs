import fs from "node:fs";
import http from "node:http";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {buffer} from "node:stream/consumers";
import {setTimeout as wait} from "node:timers/promises";
import assert from "node:assert/strict";
import {registerRoute,routeBaseUrl} from "../../../plugin/src/core/routes.ts";
import {addr, tmp, data, env, listen, close, rows, summarize, run} from "./lab.mjs";
function sendSSE(res,tool=false,variant=""){
  const item=tool?{type:"function_call",name:"update_plan",id:"fc_local",call_id:"call_local",
    status:"completed",arguments:JSON.stringify({plan:[{step:"Check",status:"completed"}]})}:
    {type:"message",id:"msg_local",role:"assistant",status:"completed",
      content:[{type:"output_text",text:"CAM_OK",annotations:[]}]};
  const r={id:tool?"resp_one":"resp_end",object:"response",status:"completed",output:tool?[]:[item]};
  let n=0;
  const emit=(type,meta)=>res.write("event: "+type+"\ndata: "+JSON.stringify({type,sequence_number:n++,...meta})+"\n\n");
  res.writeHead(200,{"connection":"close",...(variant==="missing-id"?{"content-type":"text/event-stream"}:{})});
  if(variant==="missing-id")emit("response.created",{});else emit("response.created",{response:{...r,status:"in_progress",output:[]}});
  emit("response.output_item.added",{output_index:0,item:{...item,status:"in_progress",content:[]}});
  if(!tool)emit("response.output_text.delta",{item_id:item.id,output_index:0,content_index:0,delta:"CAM_OK"});
  emit("response.output_item.done",{output_index:0,item});
  emit("response.completed",{response:r});
  if(tool&&variant==="cut")setTimeout(()=>res.destroy(),80);else res.end();
}
import {isDeepStrictEqual} from "node:util";
import {gzipSync} from "node:zlib";
let serial=0;
async function cli(base) {
  const home=tmp+"/isolated-"+(++serial);
  fs.mkdirSync(home);fs.mkdirSync(home+"/codex");
  const provider='model_providers.localcam={name="Loopback",base_url="'+base+'",wire_api="responses",supports_websockets=false}';
  const proc=spawn("codex",["exec","--skip-git-repo-check","--ignore-user-config","--ignore-rules","--ephemeral","--sandbox","read-only","-m","gpt-6.2-sol","-c",'model_reasoning_effort="low"',"-c",'model_provider="localcam"',"-c",provider,"Reply CAM_OK only"],
   {env:{...env, HOME:home, CODEX_HOME:home+"/codex"},cwd:home,timeout:30000,stdio:["ignore","pipe","pipe"]});
  let out="",err="";
  proc.stdout.on("data",c=>out+=c);proc.stderr.on("data",c=>err+=c);
  const [code,signal]=await once(proc,"close");
  assert.equal(signal,null);
  return {code,ok:out.trim()==="CAM_OK",reported:/CAM lost|cam_outcome_unknown/.test(err)};
}
async function trial(mode,port){
  let accepted=0,fault,verified=false,barrier=false,firstBody,sameBody,sameInput,changedKeys;
  const ids=new Set(),turns=new Set();
  const recovery=mode==="resume-brief"||mode==="resume-exhausted";
  let reopen;
  const gate=Promise.withResolvers();
  const server=http.createServer(async(req,res)=>{
    try{
      if(req.method!=="POST"||req.url!=="/v1/responses")return res.writeHead(404).end();
      const raw=await buffer(req);
      assert(req.complete&&!req.headers.authorization&&!req.headers["x-api-key"]);
      const input=JSON.parse(raw).input;
      const meta=JSON.parse(req.headers["x-codex-turn-metadata"]);
      assert(meta.thread_id&&meta.turn_id);
      ids.add(meta.thread_id);turns.add(meta.turn_id);
      const n=++accepted;
      if(n===1)firstBody=raw;
      else if(n===2) {
        sameBody=firstBody.equals(raw);
        const first=JSON.parse(firstBody), next=JSON.parse(raw);
        sameInput=isDeepStrictEqual(first.input,next.input);
        changedKeys=[...new Set([...Object.keys(first),...Object.keys(next)])].filter(k=>!isDeepStrictEqual(first[k],next[k]));
      }
      if(mode.startsWith("parallel")){
        if(n===1){await Promise.race([gate.promise,wait(5000,0,{ref:false})]);assert(barrier)}
        if(n===2){barrier=true;gate.resolve()}
        if(n>2)return res.writeHead(400).end();
        if(n===1&&mode==="parallel-502")return res.writeHead(502).end("gateway");
        return sendSSE(res);
      }
      if(recovery && n===1) {
        const upPort=server.address().port;
        // Keep the accepted HTTP stream open, refuse new TCP connections.
        server.close();
        if(mode==="resume-brief")reopen=setTimeout(()=>listen(server,upPort).catch(e=>fault=e),670);
        return sendSSE(res,true,"cut");
      }
      if(n===2 && (recovery||["cut","missing-id","clean-tool"].includes(mode))) {
        verified=input.some(x=>x.type==="function_call"&&x.call_id==="call_local")&&input.some(x=>x.type==="function_call_output"&&x.call_id==="call_local");
        return sendSSE(res);
      }
      if(n>1)return res.writeHead(400).end("Caught a second delivery");
      if(["cut","clean-tool","missing-id"].includes(mode))return sendSSE(res,true,mode);
      if(mode==="lost") return res.destroy();
      if(mode==="partial"){
        res.writeHead(200,{"content-type":"text/event-stream"});
        res.write('event: response.created\ndata: {"type":"response.created","response":{"id":"r","status":"in_progress","output":[]}}\n\n');
        return setTimeout(()=>res.destroy(),70);
      }
      if(mode==="gzip-empty"||mode==="gzip-partial") {
        assert.equal(req.headers["accept-encoding"],"identity");
        return res.writeHead(200,{"content-type":"text/event-stream","content-encoding":"gzip"}).end(gzipSync(mode==="gzip-empty"?"":'data: {"type":"response.created","response":{"id":"r","status":"in_progress","output":[]}}\n\n'));
      }
      if(mode==="empty-204"||mode==="empty-202")return res.writeHead(Number(mode.slice(6))).end();
      if(mode==="empty-200")return res.writeHead(200).end();
      if(mode==="normal")return sendSSE(res);
      throw Error(mode);
    }catch(e){fault=e;res.destroy()}
  });
  try{
    const p=await listen(server);
    const route=registerRoute({platform:"codex",baseUrl:"http://"+addr+":"+p+"/v1"},data);
    const base=routeBaseUrl(port,route.id).replace("localhost",addr);
    const multi=mode.startsWith("parallel");
    const clients=multi?await Promise.all([cli(base),cli(base)]):[await cli(base)];
    await wait(140);
    if(fault)throw fault;
    const posts=rows().filter(r=>ids.has(r.threadId));
    const expected=multi?(mode==="parallel-502"?[0,1]:[0,0]):["cut","normal","clean-tool","missing-id","resume-brief"].includes(mode)?[0]:[1];
    const expectedN=multi||["cut","clean-tool","missing-id","resume-brief"].includes(mode)?2:1;
    const recoveryOK=!recovery||(posts.some(r=>r.setupTrace?.proof==="streamed")&&posts.some(r=>r.setupTrace?.attempts>1&&
      (mode==="resume-brief"?r.status===200:r.localError==="cam_not_delivered")));
    const pass=recoveryOK&&accepted===expectedN&&ids.size===clients.length&&turns.size===clients.length&&
       (multi?barrier:expectedN===1||verified)&&clients.every(x=>x.ok===(x.code===0))&&
       JSON.stringify(clients.map(c=>c.code).sort())===JSON.stringify(expected)&&posts.length>=accepted;
    console.log(JSON.stringify({mode,pass,accepted,sameBody,sameInput,changedKeys,threads:ids.size,turns:turns.size,barrier,verified,clients,cam:summarize(posts)}));
    if(!pass)process.exitCode=1;
  }finally{clearTimeout(reopen);await close(server)}
}

await run(trial, [
  "normal",
  "lost",
  "partial",
  "empty-200",
  "clean-tool",
  "cut",
  "resume-brief",
  "resume-exhausted",
  "parallel",
  "parallel-502",
  "missing-id",
  "empty-202",
  "empty-204",
  "gzip-empty",
  "gzip-partial",
]);
