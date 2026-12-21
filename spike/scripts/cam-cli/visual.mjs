import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {buffer} from "node:stream/consumers";
import {setTimeout as wait} from "node:timers/promises";
import assert from "node:assert/strict";
import {registerRoute,routeBaseUrl} from "../../../plugin/src/core/routes.ts";
import {addr, tmp, data, env, listen, close, rows, run} from "./lab.mjs";
import { createInterface } from "node:readline";
import { zstdDecompressSync } from "node:zlib";
import {png} from '../../src/testkit.ts';
import {writeSelection} from '../../../plugin/src/core/selection.ts';
import {findImages} from '../../../plugin/src/adapters/protocols/openai-responses/images.ts';
import {createHash} from 'node:crypto';
const sha=b=>createHash("sha256").update(b.toString("base64")).digest("hex");
async function trial(mode,port) {
  const before=mode.startsWith("baseline");
  const generate=mode.includes('generate');
  const profile=mode.includes("profile");
  const heavy=mode==="window-indexed";
  const count=heavy?9:mode.includes("large")?25:6;
  const keep=mode.includes("five")?5:3;
  let rng=0x2545f491;
  const pixel=()=>{rng^=rng<<13;rng^=rng>>>17;rng^=rng<<5;return [rng&255,(rng>>>8)&255,(rng>>>16)&255]};
  const bytes=Array.from({length:count},(_,i)=>heavy?png(2000,2000,pixel):png(32,32,()=>[i+26,13,139]));
  const ids=bytes.map((_,i)=>"IMG-"+String(i+1).padStart(3,"0"));
  const hashes=bytes.map(sha);
  const home=tmp+"/cwd", pending=new Map(),called=[],actual=[];
  const steps=generate?[0,1,2,3,4,5,-1,-1]:[...ids.keys(),0,-1,-1];
  let child,tid,serial=0,phase=0,turnId,gate,problem,seen=false,first=0;
  const rpc=(method,params)=>{
    const waiter=Promise.withResolvers(),id=++serial;
    pending.set(id,waiter);
    child.stdin.write(JSON.stringify({id,method,params})+"\n");
    return waiter.promise;
  };
  const tool=(name)=>({type:"function",name,description:"Synthetic test",inputSchema:{type:"object",properties:{},additionalProperties:false},deferLoading:false});
  const server=http.createServer(async(req,res)=>{
    try{
      if(req.method!=="POST"||req.url!=="/v1/responses")return res.writeHead(404).end();
      const body=await buffer(req);
      assert(req.complete&&!req.headers.authorization&&!req.headers["x-api-key"]);
      const q=JSON.parse(req.headers["content-encoding"]==="zstd"?zstdDecompressSync(body):body);
      const meta=JSON.parse(req.headers["x-codex-turn-metadata"]);
      assert.equal(tid,meta.thread_id);
      const n=phase?actual.length:first++;
      if(n>(phase?steps.length:1))throw Error("repeat");
      const images=findImages(q.input).map(r=>hashes.indexOf(r.contentId));
      if(phase)actual.push(images);
      if(process.env.DETAIL)console.log('recv',phase,n,images,q.input.at(-1).type,q.tools?.some(t=>t.name==="cam_view_image"),q.input.filter(x=>x.type==="additional_tools").map(x=>x.tools.map(t=>t.name)));
      if(!phase&&n===1)assert.deepEqual(images,generate?[0]:[...ids.keys()]);
      const last=phase?n===steps.length:n===1;
      const label=phase+"_"+n;
      const name=!phase?"lab_prepare":steps[n]===-1?"lab_check":(generate&&steps[n]>0?"lab_generate":"cam_view_image");
      const item=last?{type:"message",id:"msg_"+label,role:"assistant",status:"completed",phase:"final_answer",
        content:[{type:"output_text",text:"VISUAL_OK",annotations:[]}]}:
        {type:"function_call",name,id:"fc_"+label,call_id:"call_"+label,status:"completed",arguments:"{}"};
      const r={id:"resp_"+label,object:"response",status:"completed",output:[item]};
      let seq=0;
      const emit=(type,meta)=>res.write("event: "+type+"\ndata: "+JSON.stringify({type,sequence_number:seq++,...meta})+"\n\n");
      res.writeHead(200,{"connection":"close","content-type":"text/event-stream"});
      emit("response.created",{response:{...r,status:"in_progress",output:[]}});
      emit("response.output_item.added",{output_index:0,item:{...item,status:"in_progress",...(last?{content:[]}:{arguments:""})}});
      if(last)emit("response.output_text.delta",{item_id:item.id,output_index:0,content_index:0,delta:"VISUAL_OK"});
      emit("response.output_item.done",{output_index:0,item});
      emit("response.completed",{response:r});res.end();
    }catch(e){problem=e;res.destroy();gate.resolve("error")}
  });
  try{
    const p=await listen(server);
    const route=registerRoute({platform:"codex",baseUrl:"http://"+addr+":"+p+"/v1"},data);
    const base=routeBaseUrl(port,route.id).replace("localhost",addr)+(profile?"/__cam/generate":"");
    const provider='model_providers.localcam={name="Loopback",base_url="'+base+'",wire_api="responses",supports_websockets=false}';
    child=spawn("codex",["app-server","--stdio","-c",'model_provider="localcam"',"-c",provider,"-c",'model="gpt-6.2-sol"',"-c",'analytics.enabled=false',"-c",'check_for_update_on_startup=false'],
      {env,cwd:home,timeout:heavy?240000:55000,stdio:["pipe","pipe","pipe"]});
    const send=x=>child.stdin.write(JSON.stringify(x)+"\n");
    child.stderr.on("data",c=>{if(process.env.DETAIL)console.log(c.toString().slice(0,260))});
    const text=text=>({type:"inputText",text});
    const image=i=>({type:"inputImage",imageUrl:"data:image/png;base64,"+bytes[i].toString("base64")});
    createInterface({input:child.stdout}).on("line",line=>{
      const x=JSON.parse(line);
      if(x.method==="item/tool/call"){
        const key=x.params.callId;assert(!called.includes(key));called.push(key);
        const i=steps[Number(key.split("_").at(-1))];
        if(phase&&generate&&i>0){
          const folder=path.join(env.CODEX_HOME,"generated_images",tid);
          fs.mkdirSync(folder,{recursive:true});
          fs.writeFileSync(path.join(folder,"synthetic-"+i+".png"),bytes[i]);
        }
        const contentItems=!phase?(generate?[image(0)]:bytes.map((_,k)=>image(k))):i===-1?[text("ok")]:
          generate&&i>0?[text("Generated images are saved to the local directory as /synthetic/synthetic-"+i+".png by default"),image(i)]:
          [text("[Image "+ids[i]+" fetched original | unnamed]"),image(i)];
        send({id:x.id,result:{success:true,contentItems}});
        return;
      }
      if(x.id!=null && pending.has(x.id)){
        const p=pending.get(x.id);pending.delete(x.id);
        if(x.error)p.reject(new Error(x.error.message));else p.resolve(x.result);
      }
      if(x.method==="item/completed"&&x.params.item.text==="VISUAL_OK")seen=true;
      if(x.method==="turn/completed")gate.resolve(x.params.turn.status);
    });
    await rpc("initialize",{capabilities:{experimentalApi:true},clientInfo:{name:"cam_lab",title:"CAM Lab",version:"0.1.0"}});
    send({method:"initialized",params:{}});
    tid=(await rpc("thread/start",{modelProvider:"localcam",model:"gpt-6.2-sol",cwd:home,ephemeral:false,
      dynamicTools:["lab_prepare","lab_check","cam_view_image","lab_generate"].map(tool),sandbox:"read-only",approvalPolicy:"never"})).thread.id;
    const dir=path.join(data,"selection"),at=new Date().toISOString();
    fs.mkdirSync(path.join(dir,"visual"),{recursive:true});
    writeSelection({threadId:tid,auto:true,autoSince:at,autoAt:at,pinned:{},unchecked:{}},dir);
    if(!profile)fs.writeFileSync(path.join(dir,"visual",tid+".keep"),String(keep));
    for(phase=0;phase<2;phase++){
      gate=Promise.withResolvers();seen=false;
      turnId=(await rpc("turn/start",{threadId:tid,input:[{type:"text",text:"Lab only "+phase,text_elements:[]}]})).turn.id;
      const status=await Promise.race([gate.promise,wait(heavy?160000:32000,"timeout",{ref:false})]);
      if(problem)throw problem;
      if(heavy&&status!=="completed")console.log(status,rows().slice(-2).map(r=>[r.status,r.requestBytes,r.decodedBytes,r.rewrite?.skipped]));
      assert.equal(status,"completed");assert(seen);
      await wait(180);
    }
    const opening=rows().filter(r=>r.threadId===tid&&r.turnId!==turnId).sort((a,b)=>a.id-b.id);
    assert.equal(opening.length,2);
    assert(opening[0].textPass && !opening[0].rewrite);
    assert(!opening[1].textPass && opening[1].rewrite?.images>0);
    const posts=rows().filter(r=>r.threadId===tid&&r.turnId===turnId).sort((a,b)=>a.id-b.id);
    if(process.env.DETAIL)console.log('last',posts.at(-1)?.rewrite);
    assert.equal(called.length,steps.length+1);assert.equal(first,2);
    assert.equal(posts.length,steps.length+1);
    assert(posts.every(p=>p.status===200&&p.setupTrace.attempts===1&&!p.localError&&!p.error));
    let latest=[];
    for(const [n,imgs] of actual.entries()){
      if(n>0&&steps[n-1]!==-1){
        const i=steps[n-1];
        latest=[...latest.filter(k=>k!==i),i];
      }
      const expected=generate&&n?[0,...latest.slice(1).slice(-keep)]:latest.slice(-keep);
      if(!before)assert.deepEqual(imgs,expected,"step "+n+" received "+imgs);
    }
    if(heavy){
      const r=posts.at(-1);
      console.log(JSON.stringify({input:r.decodedBytes,indexed:r.rewrite.indexedImageBytes,selected:r.rewrite.decodedAfter,wire:r.setupTrace.sentBytes,received:actual.at(-1)}));
      assert(r.decodedBytes>256*1024**2 && r.rewrite.indexedImageBytes>0 && r.rewrite.decodedAfter<50*1024**2);
    }
    if(profile){assert(posts.every(x=>x.generationProfile));assert(!fs.existsSync(path.join(dir,"visual",tid+".keep")))}
    if(generate)assert.equal(posts.at(-1).rewrite.visualWindow.details.filter(x=>x.reason==="olderGeneration").length,2);
    console.log(JSON.stringify({mode,first,textPass:opening[0].textPass,firstImages:opening[1].rewrite.images,posts:posts.length,toolCalls:called.length,reply:"VISUAL_OK",count,actual:actual.map(x=>x.length),last:actual.at(-1),window:posts.at(-1)?.rewrite?.visualWindow,pass:true}));
    if(before)assert(actual.at(-1).length>=count);
  }finally{
    if(child&&child.exitCode===null){const end=once(child,"exit");child.kill();await end}
    await close(server);
  }
}

await run(trial, [
  "window",
  "window-five",
  "window-large",
  "generate",
  "generate-profile",
]);
