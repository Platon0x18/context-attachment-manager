// Check the built-in provider's actual -p dispatch, including resume. Dummy credentials,
// disposable local threads and two local-only endpoints. Never load the user's config.
import fs from "node:fs";
import path from "node:path";
import http from "node:http";
import {spawn} from "node:child_process";
import {once} from "node:events";
import assert from "node:assert/strict";
import {addr,tmp,data,env,listen,close,run,rows} from "./lab.mjs";
import {registerRoute,routeBaseUrl} from "../../../plugin/src/core/routes.ts";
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
const file=env.CODEX_HOME+"/config.toml";
const profile=env.CODEX_HOME+"/cam.config.toml";
const hits=[], ids=[];
const delay=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const server=http.createServer(async(req,res)=>{
 if(req.method!=="POST")return res.writeHead(404).end();
 for await(const _ of req){}
 hits.push(req.url);
 ids.push(JSON.parse(req.headers["x-codex-turn-metadata"]).thread_id);
 await delay(900); // allow local plugin initialization to finish
 sendSSE(res);
});
server.on("upgrade",(req,s)=>s.end("HTTP/1.1 426 Upgrade Required\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"));
const p=await listen(server);
fs.writeFileSync(file,'openai_base_url = "http://127.0.0.1:'+p+'/direct"\nanalytics.enabled=false\ncheck_for_update_on_startup=false\n');
const id="codex-attachment-manager";
const market=path.resolve(import.meta.dirname,"../../..");
const version=JSON.parse(fs.readFileSync(market+"/plugin/.codex-plugin/plugin.json","utf8")).version;
const folder=env.CODEX_HOME+"/plugins/cache/"+id+"/"+id+"/"+version;
fs.cpSync(market+"/plugin",folder,{recursive:true});
const mcp=JSON.parse(fs.readFileSync(folder+"/.mcp.json","utf8"));
Object.assign(mcp.mcpServers.codex_attachment_manager.env ??= {},{CAM_NO_ENGINE:"1",CAM_AUTO_UPDATE:"0",CAM_DATA_DIR:data});
fs.writeFileSync(folder+"/.mcp.json",JSON.stringify(mcp));
fs.appendFileSync(file,'[marketplaces.'+id+']\nsource_type="local"\nsource='+JSON.stringify(market)+'\n[plugins."'+id+'@'+id+'"]\nenabled=false\n');
const writeProfile=url=>fs.writeFileSync(profile,'openai_base_url = "'+url+'"\n[features]\nrespect_system_proxy = true\n[plugins."'+id+'@'+id+'"]\nenabled=true\n');
const starts=()=>fs.existsSync(data+"/plugin-server.jsonl") ? fs.readFileSync(data+"/plugin-server.jsonl","utf8").trim().split("\n").map(x=>JSON.parse(x)).filter(x=>x.event==="start").length : 0;
async function send(on,resume){
 const proc=spawn("codex",[...(on?["-p","cam"]:[]),"exec",...(resume?["resume"]:["--sandbox","read-only"]),"--skip-git-repo-check","-m","gpt-6.2-sol",...(resume?[resume]:[]),"Reply CAM_OK only"],
 {cwd:tmp+"/cwd",env:{...env,CODEX_API_KEY:"lab-no-credentials",OPENAI_API_KEY:"lab-no-credentials"},timeout:15000,stdio:["ignore","pipe","pipe"]});
 let out="",err="";
 proc.stdout.on("data",c=>out+=c);proc.stderr.on("data",c=>err+=c);
 const [code,signal]=await once(proc,"close");
 const ok=code===0&&out.trim()==="CAM_OK";
 if(!ok) console.error({on,code,signal,err:err.slice(-420),hits});
 assert(ok);
}
try{
 writeProfile("http://127.0.0.1:"+p+"/unavailable");
 await send(false);
 assert.equal(starts(),0);
 assert.deepEqual(hits,["/direct/responses"]);
 await run(async(_,port)=>{
   const route=registerRoute({platform:"codex",baseUrl:"http://"+addr+":"+p+"/v1"},data);
   writeProfile(routeBaseUrl(port,route.id).replace("localhost",addr)+"/__cam/generate");
   const before=fs.readFileSync(file,"utf8");
   await send(true);
   const thread=ids[1];
   assert(thread && thread!==ids[0]);
   assert(starts()>=1);
   const initial=starts();
   await Promise.all([send(true,thread),send(false)]);
   assert(starts()>initial);
   assert.deepEqual(hits.slice(-2).sort(),["/direct/responses","/v1/responses"]);
   assert.equal(hits[1],"/v1/responses");
   assert.equal(rows().length,2);
   assert(rows().every(r=>r.threadId===thread && r.generationProfile && r.status===200 && r.setupTrace.attempts===1));
   assert.equal(before,fs.readFileSync(file,"utf8"));
   console.log(JSON.stringify({pass:true,direct:2,profile:2,resumed:true,starts:starts()}));
 },["split"]);
}finally{await close(server);fs.rmSync(tmp,{recursive:true,force:true})}
