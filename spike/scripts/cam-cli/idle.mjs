import fs from "node:fs";
import http from "node:http";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {buffer} from "node:stream/consumers";
import {setTimeout as wait} from "node:timers/promises";
import assert from "node:assert/strict";
import {registerRoute,routeBaseUrl} from "../../../plugin/src/core/routes.ts";
import {addr, tmp, data, env, listen, close, rows, summarize, run} from "./lab.mjs";
import {createInterface} from "node:readline";
import {zstdDecompressSync} from "node:zlib";
import {png} from "../../src/testkit.ts";
function syntheticResults(){
  let seed=0x129acde1;
  return Array.from({length:3},()=>{
    const bytes=png(1232,1232,()=>{
      seed^=seed<<13;seed^=seed>>>17;seed^=seed<<5;
      return [seed&255,(seed>>>8)&255,(seed>>>16)&255];
    });
    return {type:"inputImage",imageUrl:"data:image/png;base64,"+bytes.toString("base64")};
  });
}
async function trial(mode,port){
  const upload=mode.startsWith("upload-"), cuts=[];
  const results=upload?syntheticResults():[{type:"inputText",text:"LAB_RESULT"}];
  const home=fs.mkdtempSync(tmp+"/run-");
  fs.mkdirSync(home+"/codex");
  const rpcMap=new Map(),finished=Promise.withResolvers();
  let serial=1,client,threadId,turnId,problem,reply=false;
  const send=x=>client.stdin.write(JSON.stringify(x)+"\n");
  function rpc(method,params){
    const id=serial++,p=Promise.withResolvers();
    rpcMap.set(id,p);
    send({id,method,params});
    return p.promise;
  }
  const dynamicTools=[{type:"function",name:"lab_check",description:"Synthetic result",inputSchema:{type:"object",properties:{},additionalProperties:false},deferLoading:false}];
  const seen=[],calls=[],retries=[],times=[],events=[];
  const direct=mode.startsWith("direct"), reason={type:"reasoning",id:"rs_t",summary:[],encrypted_content:"synthetic-marker"};
  // Control: the CLI times out and submits the reasoning item alone.
  // Protected: progress resumes after the CLI's normal idle deadline.
  const full=mode==="full", idle=direct?1000:full?300000:80000;
  const gap=upload?0:direct?1800:full?310000:95000;
  const server=http.createServer(async(req,res)=>{
    try{
      if(req.method!=="POST"||req.url!=="/v1/responses")return res.writeHead(404).end();
      if(upload && seen.length===1 && mode!=="upload-accepted" &&
          cuts.length<(mode==="upload-exhausted"?2:1)){
        const length=Number(req.headers["content-length"]);
        assert(length>10*1024**2);
        req.on("error",()=>{});
        const [prefix]=await once(req,"data");
        req.pause();
        assert(!req.complete && prefix.length<length);
        cuts.push({length,prefix:prefix.length});
        // Both delays exceed the lab profile's connection setup budget.
        await wait(mode==="upload-late"?48736:3200);
        return req.socket.destroy();
      }
      const raw=await buffer(req);
      assert(req.complete&&!req.headers.authorization&&!req.headers["x-api-key"]);
      const input=JSON.parse(req.headers["content-encoding"]==="zstd"?zstdDecompressSync(raw):raw).input;
      const meta=JSON.parse(req.headers["x-codex-turn-metadata"]);
      assert.equal(meta.thread_id,threadId);
      const n=seen.push(input);
      if(upload && n===2){
        const content=input.at(-1).output;
        assert.equal(content.length,results.length);
        assert(content.every((part,i)=>part.image_url===results[i].imageUrl));
        if(mode==="upload-accepted")return res.destroy();
      }
      const at=Date.now();
      res.on("close",()=>times.push([n,Date.now()-at]));
      if(n>1){
        assert.equal(meta.turn_id,turnId);
        retries.push(input.slice(seen[0].length).map(x=>x.type));
      }
      const r={id:"resp_lab_"+n,object:"response",status:"in_progress",output:[]};
      let seq=0;
      const emit=(type,p)=>res.write("event: "+type+"\ndata: "+JSON.stringify({type,sequence_number:seq++,...p})+"\n\n");
      res.writeHead(200,{"connection":"close"});
      emit("response.created",{response:r});
      if(n===1){
        emit("response.output_item.added",{output_index:0,item:{...reason,encrypted_content:null}});
        emit("response.output_item.done",{output_index:0,item:reason});
        const draft={type:"function_call",id:"fc_timer",name:"lab_check",call_id:"call_lab",arguments:"",status:"in_progress"};
        emit("response.output_item.added",{item:draft,output_index:1});
        emit("response.function_call_arguments.delta",{output_index:1,item_id:draft.id,delta:"{"});
        await wait(gap);
        if(res.destroyed)return;
        const done={...draft,status:"completed",arguments:"{}"};
        emit("response.function_call_arguments.delta",{output_index:1,item_id:draft.id,delta:"}"});
        emit("response.output_item.done",{item:done,output_index:1});
        emit("response.completed",{response:{...r,status:"completed",output:[reason,done]}});
        return res.end();
      }
      const item={type:"message",id:"msg_final",role:"assistant",phase:"final_answer",status:"completed",content:[{type:"output_text",text:"LAB_OK",annotations:[]}]};
      emit("response.output_item.added",{item:{...item,status:"in_progress",content:[]},output_index:0});
      emit("response.output_item.done",{item,output_index:0});
      emit("response.completed",{response:{...r,status:"completed",output:[item]}});res.end();
    }catch(e){problem=e;res.destroy();finished.resolve("fixture-error")}
  });
  try{
    const p=await listen(server);
    const route=registerRoute({platform:"codex",baseUrl:"http://"+addr+":"+p+"/v1"},data);
    const base=direct?"http://"+addr+":"+p+"/v1":routeBaseUrl(port,route.id).replace("localhost",addr);
    const provider='model_providers.localcam={name="OpenAI",base_url="'+base+'",wire_api="responses",supports_websockets=false,stream_idle_timeout_ms='+idle+',stream_max_retries=2}';
    client=spawn("codex",["app-server","--stdio","-c",'model_provider="localcam"',"-c",provider,"-c",'model="gpt-6.2-sol"',"-c",'analytics.enabled=false',"-c",'check_for_update_on_startup=false'],
      {env:{...env,HOME:home,CODEX_HOME:home+"/codex"},cwd:home,timeout:idle*4+24000,stdio:["pipe","pipe","ignore"]});
    createInterface({input:client.stdout}).on("line",line=>{
      const x=JSON.parse(line);
      if(x.method==="item/tool/call"){
        assert.equal(x.params.tool,"lab_check");
        assert(!calls.includes(x.params.callId));
        calls.push(x.params.callId);
        send({id:x.id,result:{success:true,contentItems:results}});return;
      }
      if(x.id!=null && rpcMap.has(x.id)){
        const p=rpcMap.get(x.id);rpcMap.delete(x.id);
        if(x.error)p.reject(new Error(x.error.message));else p.resolve(x.result);
      }
      if(x.method==="item/completed"&&x.params.item.text==="LAB_OK")reply=true;
      if(x.method==="turn/completed")finished.resolve(x.params.turn.status);
      if(x.method==="error")events.push(x.params.willRetry);
    });
    await rpc("initialize",{capabilities:{experimentalApi:true},clientInfo:{name:"cam_lab",title:"CAM Lab",version:"0.1.0"}});
    send({method:"initialized",params:{}});
    threadId=(await rpc("thread/start",{modelProvider:"localcam",model:"gpt-6.2-sol",cwd:home,ephemeral:true,dynamicTools,sandbox:"read-only",approvalPolicy:"never"})).thread.id;
    turnId=(await rpc("turn/start",{threadId,input:[{type:"text",text:"LAB",text_elements:[]}]})).turn.id;
    const status=await Promise.race([finished.promise,wait(idle*4+10500,"timeout",{ref:false})]);
    await wait(130);
    if(problem)throw problem;
    const posts=rows().filter(r=>r.threadId===threadId);
    const pings=posts[0]?.setupTrace?.idlePings??0;
    if(upload){
      const trace=posts[1]?.setupTrace;
      const refused=mode==="upload-exhausted", lost=mode==="upload-accepted";
      const pass=calls.length===1 && posts.length===2 && posts[0].status===200 &&
        posts[0].setupTrace.attempts===1 && !events.includes(true) &&
        trace?.attempts===(lost?1:2) && cuts.length===(lost?0:refused?2:1) &&
        (trace?.incompleteUploads??0)===cuts.length &&
        (lost || trace?.withheldBytes>0) && seen.length===(refused?1:2) &&
        (refused||lost ? status==="failed" && !reply &&
          posts[1].localError===(lost?"cam_outcome_unknown":"cam_not_delivered") :
          status==="completed" && reply && posts[1].status===200 && !posts[1].error);
      console.log(JSON.stringify({mode,status,reply,calls:calls.length,cuts,complete:seen.length,events,cam:summarize(posts),trace,pass}));
      if(!pass)process.exitCode=1;
      return;
    }
    assert.equal(status,"completed");
    assert(reply);
    assert.equal(seen.length,2);
    assert.deepEqual(seen[1].slice(0,seen[0].length),seen[0]);
    assert.equal(seen[1][seen[0].length].encrypted_content,reason.encrypted_content);
    if(direct){
      assert.equal(posts.length,0);
      assert.deepEqual(calls,[]);
      assert.deepEqual(retries,[["reasoning"]]);
      assert.deepEqual(events,[true]);
    }else{
      assert.deepEqual(events,[]);
      assert.deepEqual(calls,["call_lab"]);
      assert.deepEqual(retries,[["reasoning","function_call","function_call_output"]]);
      assert.equal(posts.length,2);
      assert(posts.every(x=>x.status===200 && x.setupTrace.attempts===1 && !x.error));
      assert(pings>0 && pings<=10);
    }
    console.log(JSON.stringify({mode,status,reply,calls:calls.length,suffix:retries[0],times,events,pings,cam:summarize(posts),pass:true}));
  }finally{
    if(client&&client.exitCode===null){const end=once(client,"exit");client.kill();await end}
    await close(server);
  }
}
await run(trial,["direct","guarded"]);
