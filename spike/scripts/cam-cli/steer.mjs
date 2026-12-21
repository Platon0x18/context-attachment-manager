import fs from "node:fs";
import http from "node:http";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {buffer} from "node:stream/consumers";
import {setTimeout as wait} from "node:timers/promises";
import assert from "node:assert/strict";
import {registerRoute,routeBaseUrl} from "../../../plugin/src/core/routes.ts";
import {addr, tmp, data, env, listen, close, rows, summarize, run} from "./lab.mjs";
import { createInterface } from "node:readline";
import { isDeepStrictEqual } from "node:util";
import { zstdDecompressSync } from "node:zlib";
async function trial(mode,port){
  const home=fs.mkdtempSync(tmp+"/run-");
  fs.mkdirSync(home+"/codex");
  const rpcMap=new Map();
  const finished=Promise.withResolvers();
  let serial=1,client,turnId,threadId,problem,steered=false,seenAnswer=false;
  const send=x=>client.stdin.write(JSON.stringify(x)+"\n");
  function rpc(method,params){
    const id=serial++,p=Promise.withResolvers();
    rpcMap.set(id,p);
    send({id,method,params});
    return p.promise;
  }
  const text=s=>[{type:"text",text:s,text_elements:[]}];
  const seen=[],calls=[];
  const dynamicTools=[{type:"function",name:"lab_check",description:"Return a local test result",inputSchema:{type:"object",properties:{},additionalProperties:false},deferLoading:false}];
  const late=mode.includes("late");
  const interrupt=mode.includes("interrupt");
  let relay,lateOutput;
  const sawLate=Promise.withResolvers(), closed=Promise.withResolvers();
  const stopped=Promise.withResolvers();
  let originalTurn;
  const paired=mode.includes("paired");
  const agents=mode.includes("agents"), batch=mode.includes("mailbox");
  const clock=mode.includes("clock");
  const sessions=mode.includes("sessions");
  const mixed=mode.includes("mixed");
  const pre=mode.includes("after")?1:0;
  const series=mode.includes("series");
  const schedule=["draft","tool","early","opened","draft","before","tool","fragment","batch","draft","tool","opened","early","draft","end"];
  const queued=[];
  const idsSeen=new Set();
  const withTool=mode.endsWith("-tool");
  const native=mode.includes("native");
  const compact=mode.includes("compact");
  const twice=mode.includes("twice");
  const expectedWindows=twice?2:Number(compact);
  let compactions=0;
  const control=mode.startsWith("control");
  const server=http.createServer(async(req,res)=>{
    try{
      if(req.method!=="POST"||req.url!=="/v1/responses")return res.writeHead(404).end();
      const raw=await buffer(req);
      assert(req.complete&&!req.headers.authorization&&!req.headers["x-api-key"]);
      const input=JSON.parse(req.headers['content-encoding']==="zstd"?zstdDecompressSync(raw):raw).input;
      const meta=JSON.parse(req.headers["x-codex-turn-metadata"]);
      assert.equal(meta.thread_id,threadId);
      assert.equal(req.headers["x-codex-window-id"],threadId+":"+compactions);
      if(input.at(-1)?.type==="compaction_trigger"){
        assert.equal(meta.turn_id,turnId);
        assert(++compactions<=expectedWindows);
        if(compactions===1)assert(input.some(x=>x.type==="function_call_output"&&x.call_id==="call_in_lab0"));
        else {
          assert(isDeepStrictEqual(input.slice(0,seen[pre].length),seen[pre]));
          assert.equal(input.at(-2).id,"rs_lab");
        }
        const item={type:"compaction",id:"cmp_lab"+compactions,encrypted_content:"c".repeat(1000)+compactions};
        const r={id:"resp_compact"+compactions,object:"response",status:"completed",output:[item]};
        let seq=0;
        const emit=(type,meta)=>res.write("event: "+type+"\ndata: "+JSON.stringify({type,sequence_number:seq++,...meta})+"\n\n");
        res.writeHead(200,{"connection":"close"});
        emit("response.created",{response:{...r,status:"in_progress",output:[]}});
        emit("response.output_item.done",{output_index:0,item});
        emit("response.completed",{response:{...r,usage:{input_tokens:100,output_tokens:10,total_tokens:110}}});
        res.end();return;
      }
      const index=seen.push(input), n=index-pre;
      if (index>1) assert.equal(meta.turn_id,turnId);
      if(interrupt && n===2)assert.notEqual(meta.turn_id,originalTurn);
      if (process.env.DETAIL) {
        const first=seen[pre]??seen[0];
        console.log("post",n,"window",req.headers["x-codex-window-id"],"inputs",input.length,
          "prefix",isDeepStrictEqual(first,input.slice(0,first.length)),"extra",JSON.stringify(input.slice(n===1?-3:first.length)).slice(0,950));
      }
      if(series){
        const phase=schedule[index-1];
        assert(phase);
        const prev=seen.at(-2)??[];
        assert(isDeepStrictEqual(input.slice(0,prev.length),prev));
        if(index>1){
          const tail=input.slice(prev.length);
          const users=tail.filter(x=>x.role==="user");
          if(process.env.DETAIL)console.log("tail",JSON.stringify(tail).slice(0,850));
          assert.deepEqual(users.map(x=>x.content[0].text),queued.splice(0));
          for(const u of users){
            assert(!idsSeen.has(u.id));idsSeen.add(u.id);
            assert.equal(u.internal_chat_message_metadata_passthrough.turn_id,turnId);
          }
          if(schedule[index-2]==="tool")assert.equal(tail.at(-1).call_id,"call_lab_"+(index-1));
        }
        let seq=0;
        const emit=(type,meta)=>res.write("event: "+type+"\ndata: "+JSON.stringify({type,sequence_number:seq++,...meta})+"\n\n");
        const r={id:"resp_lab_"+index,object:"response",status:"in_progress",output:[]};
        if(phase!=="before"&&phase!=="batch"){
          res.writeHead(200,{"connection":"close"});
          if(phase==="early")res.write(": ping\n\n");
          else emit("response.created",{response:r});
        }
        if(phase==="tool"||phase==="end"){
          const item=phase==="tool"?{type:"function_call",id:"fc_lab_"+index,call_id:"call_lab_"+index,name:"lab_check",arguments:"{}",status:"completed"}:
            {type:"message",id:"msg_done",role:"assistant",status:"completed",phase:"final_answer",content:[{type:"output_text",text:"CAM_STEER_OK",annotations:[]}]};
          emit("response.output_item.added",{output_index:0,item:{...item,status:"in_progress",...(phase==="tool"?{arguments:""}:{content:[]})}});
          emit("response.output_item.done",{output_index:0,item});
          emit("response.completed",{response:{...r,status:"completed",output:[item]}});
          res.end();return;
        }
        if(phase==="draft"){
          const rs={type:"reasoning",id:"rs_"+index,summary:[],encrypted_content:"synthetic-"+index};
          emit("response.output_item.done",{output_index:0,item:rs});
          const id="ctc_"+index;
          emit("response.output_item.added",{output_index:1,item:{id,type:"custom_tool_call",call_id:"call_draft_"+index,status:"in_progress",name:"lab_check",input:""}});
          emit("response.custom_tool_call_input.delta",{item_id:id,output_index:1,delta:"{"});
        }
        if(phase==="fragment")res.write('event: response.output_text.delta\ndata: {"type":"response.output_');
        await wait(100);
        const batch=phase==="batch"?3:1;
        await Promise.all(Array.from({length:batch},(_,i)=>{
          const msg="STEER_"+index+"_"+i;
          queued.push(msg);
          return rpc("turn/steer",{threadId,expectedTurnId:turnId,input:text(msg)});
        }));
        if(phase==="before"||phase==="batch"){ res.writeHead(200,{"connection":"close"}); emit("response.created",{response:r}); }
        steered=true;
        return;
      }
      if(n>(withTool?3:2)) return res.writeHead(400).end();
      if(n===1 && !pre && native)assert.equal(input.at(-1).type,"configuration_update");
      if(n===1 && compact)assert.equal(input.at(-1).id,"cmp_lab1");
      if(n===1 && sessions){
        assert.deepEqual(input.at(-1).internal_chat_message_metadata_passthrough.content_item_kinds,["exec.command_sessions"]);
        assert.match(input.at(-1).content[0].text,/^<command_sessions>running /);
        assert.equal(input.filter(x=>x.type==="function_call_output").length,mixed?2:1);
      }else if(n===1 && pre && !compact){
        if(clock)assert.deepEqual(input.at(-1).internal_chat_message_metadata_passthrough.content_item_kinds,["current_time.reminder"]);
        const result=input.at(clock?-2:-1);
        assert.equal(result.type,"function_call_output");
        if(agents)assert.equal(JSON.parse(result.output).task_name,"/root/worker");
        else assert(JSON.stringify(result.output).includes("LAB_RESULT"));
      }
      if(n===2 && interrupt){
        assert.equal(input.filter(x=>x.role==="user"&&x.content[0].text==="AFTER_STOP").length,1);
        assert(!input.some(x=>x.call_id==="call_fixture"));
      }else if(n===2){
        if(twice)assert.equal(input.at(-2).id,"cmp_lab2");
        else assert(isDeepStrictEqual(input.slice(0,seen[pre].length),seen[pre]));
        if(sessions){
          const suffix=input.slice(seen[pre].length);
          if(mode.includes("reason"))assert.equal(suffix.shift().id,"rs_lab");
          assert.equal(suffix.length,clock?3:2);
          if(clock)assert.deepEqual(suffix[1].internal_chat_message_metadata_passthrough.content_item_kinds,["current_time.reminder"]);
          assert.equal(suffix.at(-1).role,"developer");
          assert.deepEqual(suffix.at(-1).internal_chat_message_metadata_passthrough.content_item_kinds,["exec.command_sessions"]);
          assert.match(suffix.at(-1).content[0].text,mixed?/running [0-9]+ [|] exited; poll to collect /:/^<command_sessions>exited; poll to collect /);
        }else if(clock){
          assert.equal(input.length,seen[pre].length+2);
          assert.equal(input.at(-1).role,"developer");
          assert.deepEqual(input.at(-1).internal_chat_message_metadata_passthrough.content_item_kinds,["current_time.reminder"]);
        }
        if(late){
          const extra=input.slice(seen[pre].length);
          const kind=agents?"agent_message":"message";
          assert.deepEqual(extra.map(x=>x.type),mode.includes("kept")?["reasoning",kind]:[kind]);
          if(mode.includes("kept"))assert.equal(extra[0].id,"rs_kept");
        }
        const message=input.at(-1-Number(clock)-Number(sessions));
        if(agents){
          const mail=input.filter(x=>x.type==="agent_message");
          assert.equal(mail.length,paired?2:batch?3:1);
          if(paired)assert.deepEqual(mail.map(m=>m.content[1]?.encrypted_content),["opaque-3000","opaque-8000"]);
          assert.equal(mail[0].author,"/root/worker");
          if(batch)assert.equal(input.at(-2).role,"user");
        }else assert.equal(message.role,"user");
        assert.equal(message.content[0].text,"NEW_STEER_222");
      }
      if(n===3)assert(input.some(x=>x.type==="function_call_output"&&x.call_id==="call_in_lab2"));
      const emit=(type,meta)=>res.write("event: "+type+"\ndata: "+JSON.stringify({type,sequence_number:seq++,...meta})+"\n\n");
      let seq=0;
      const item={type:"message",id:"msg_lab_"+n,role:"assistant",status:"completed",phase:n===1?"commentary":"final_answer",
         content:[{type:"output_text",text:n===1?"Первая часть ответа":"CAM_STEER_OK",annotations:[]}]};
      const r={id:"resp_lab_"+n,object:"response",status:"completed",output:[item]};
      res.writeHead(200,{"connection":"close"});
      emit("response.created",{response:{...r,status:"in_progress",output:[]}});
      if(n===1 && late){
        // The user queues a correction while the connection is still live.
        // The provider races that cancellation with a non-actionable item.
        const marker={type:"reasoning",id:"rs_late",summary:[],encrypted_content:"synthetic-late"};
        const kept=mode.includes("kept");
        if(kept)emit("response.output_item.done",{output_index:0,item:{...marker,id:"rs_kept"}});
        res.once("close",()=>closed.resolve());
        lateOutput=()=>{
          if(!kept)emit("response.output_item.done",{output_index:0,item:marker});
          if(mode.includes("comment"))emit("response.output_item.done",{output_index:1,item});
          res.write("data: {");
        };
        await wait(160);
        await rpc("turn/steer",{threadId,expectedTurnId:turnId,input:text("NEW_STEER_222")});
        steered=true;
        return;
      }
      if(n===1&&mode.includes("reason")){
        const reasoning={type:"reasoning",id:"rs_lab",summary:[],encrypted_content:"synthetic-reasoning-marker"};
        emit("response.output_item.added",{output_index:0,item:{...reasoning,encrypted_content:null}});
        emit("response.output_item.done",{output_index:0,item:reasoning});
      }
      if(n===0 && sessions){
        // Only harmless local timers. The CLI creates and updates the status itself.
        const output=(mixed?[1,7]:[1]).map((seconds,i)=>({
          type:"function_call",name:"exec_command",id:"fc_timer"+i,call_id:"call_timer"+i,status:"completed",
          arguments:JSON.stringify({cmd:process.platform==="win32"?"Start-Sleep -Seconds "+seconds:"sleep "+seconds,yield_time_ms:100})
        }));
        for(const [output_index,call] of output.entries()){
          emit("response.output_item.added",{output_index,item:{...call,status:"in_progress",arguments:""}});
          emit("response.output_item.done",{output_index,item:call});
        }
        emit("response.completed",{response:{...r,output}});
        return res.end();
      }
      if(n===0||(n===2&&withTool)){
        // Let the CLI itself attach time reminders to both tool and user inputs.
        if(clock && n===0)await wait(11100);
        const call={type:"function_call",name:"lab_check",id:"fc_in_lab"+n,call_id:"call_in_lab"+n,
          status:"completed",arguments:"{}"};
        emit("response.output_item.added",{output_index:0,item:{...call,status:"in_progress",arguments:""}});
        emit("response.output_item.done",{output_index:0,item:call});
        const tokens=compact&&n===0?140000:200;
        emit("response.completed",{response:{...r,output:[call],usage:{input_tokens:tokens,output_tokens:15,total_tokens:tokens+15}}});
        return res.end();
      }
      const output_index=n===1&&mode.includes("reason")?1:0;
      if(n!==1||!mode.includes("bare")){
        emit("response.output_item.added",{output_index,item:{...item,status:"in_progress",content:[]}});
        emit("response.output_text.delta",{item_id:item.id,output_index,content_index:0,delta:item.content[0].text});
        if(n>1||!mode.includes("partial"))emit("response.output_item.done",{output_index,item});
      }
      if(n===1) {
        if(mode.includes("custom")||mode.includes("function")){
          const custom=mode.includes("custom"), id=custom?"ctc_fixture":"fc_fixture";
          const idx=output_index+Number(!mode.includes("partial"));
          const pending={type:custom?"custom_tool_call":"function_call",name:"lab_check",id,call_id:"call_fixture",status:"in_progress",...(custom?{input:""}:{arguments:""})};
          emit("response.output_item.added",{output_index:idx,item:pending});
          emit(custom?"response.custom_tool_call_input.delta":"response.function_call_arguments.delta",{item_id:id,output_index:idx,delta:"{"});
        }
        await wait(clock?11100:sessions?1700:180);
        assert(turnId);
        if(interrupt){
          originalTurn=turnId;
          await rpc("turn/interrupt",{threadId,turnId});
          await stopped.promise;
          await wait(120);
          assert.equal(seen.length,pre+1);
          turnId=(await rpc("turn/start",{threadId,input:text("AFTER_STOP")})).turn.id;
        }else await rpc("turn/steer",{threadId,expectedTurnId:turnId,input:text("NEW_STEER_222")});
        steered=true;
        return;
      }
      emit("response.completed",{response:r}); res.end();
    }catch(e){problem=e;res.destroy();finished.resolve("fixture-error")}
  });
  try{
    const p=await listen(server);
    const route=registerRoute({platform:"codex",baseUrl:"http://"+addr+":"+p+"/v1"},data);
    let base=mode.startsWith("control")?"http://"+addr+":"+p+"/v1":routeBaseUrl(port,route.id).replace("localhost",addr);
    if(late || agents){
      // Keep the first CAM response open until the real client has built
      // the next POST. Only the agents fixtures adapt the client wire format.
      const target=new URL(base+"/responses");
      let count=0, original;
      relay=http.createServer(async(req,res)=>{
        try{
          assert.equal(req.url,"/v1/responses");
          let bytes=await buffer(req);
          const n=++count-pre;
          const headers={...req.headers,host:target.host,connection:"close"};
          // A real CLI executes only lab_check. Replay recorded collaboration
          // shapes at the relay, without ever invoking or contacting a worker.
          if(agents && n>=1){
            const body=JSON.parse(headers["content-encoding"]==="zstd"?zstdDecompressSync(bytes):bytes);
            const call=body.input.find(x=>x.type==="function_call"&&x.call_id==="call_in_lab0");
            Object.assign(call,{name:"spawn_agent",namespace:"collaboration",arguments:'{"task_name":"worker"}'});
            body.input.find(x=>x.type==="function_call_output"&&x.call_id===call.call_id).output='{"task_name":"/root/worker"}';
            const at=body.input.findIndex(x=>x.role==="user"&&x.content[0].text==="NEW_STEER_222");
            if(at>=0){
              const user=body.input[at], meta=user.internal_chat_message_metadata_passthrough;
              const mail=delay=>{
                const content=paired?[...user.content,{type:"encrypted_content",encrypted_content:"opaque-"+delay}]:user.content;
                const stamp=(Math.floor(meta.create_time*1000)-delay).toString(16).padStart(12,"0");
                return {type:"agent_message",id:"amsg_"+stamp.slice(0,8)+"-"+stamp.slice(8)+"-7123-9000-abcdefabcdef",
                  author:"/root/worker",recipient:"/root",content,
                  internal_chat_message_metadata_passthrough:{turn_id:meta.turn_id,create_time:meta.create_time,
                    content_item_metadata:content.map(()=>({provenance:{type:"tool",namespace:"collaboration"}}))}};
              };
              body.input.splice(at,1,...(paired?[mail(3000),mail(8000)]:batch?[mail(3000),mail(8000),user,mail(100)]:[mail(3000)]));
            }
            bytes=Buffer.from(JSON.stringify(body));
            delete headers["content-encoding"];delete headers["transfer-encoding"];
            headers["content-length"]=String(bytes.length);
          }
          if(late && n===2){
            assert(original && lateOutput);
            await wait(30);
            lateOutput();
            await sawLate.promise;
            original.destroy();
            await closed.promise;
          }
          const send=http.request(target,{method:"POST",headers},response=>{
            res.writeHead(response.statusCode,response.headers);
            response.on("error",()=>res.destroy());
            if(!late || n!==1)return response.pipe(res);
            original=response;
            let tail="";
            response.on("data",chunk=>{
              if(!res.destroyed)res.write(chunk);
              tail=(tail+chunk.toString()).slice(-100);
              if(tail.endsWith("data: {"))sawLate.resolve();
            });
            response.on("end",()=>res.end());
          });
          if(!late)res.once("close",()=>send.destroy());
          send.on("error",()=>res.destroy());
          send.end(bytes);
        }catch(e){problem=e;res.destroy();finished.resolve("relay-error")}
      });
      base="http://"+addr+":"+await listen(relay)+"/v1";
    }
    const provider='model_providers.localcam={name="'+(native?"OpenAI":"Loopback")+'",base_url="'+base+'",wire_api="responses",supports_websockets=false}';
    client=spawn("codex",["app-server","--stdio",...(clock?["-c","features.current_time_reminder=true"]:[]),"-c","model_auto_compact_token_limit="+(twice?10000:100000),"-c",'model_provider="localcam"',"-c",provider,"-c",'model="gpt-6.2-sol"',"-c",'analytics.enabled=false',"-c",'check_for_update_on_startup=false'],
     {env:{...env,HOME:home,CODEX_HOME:home+"/codex"},cwd:home,timeout:clock?47000:22000,stdio:["pipe","pipe","pipe"]});
    client.stderr.on("data",c=>{if(process.env.DETAIL) console.log(c.toString().slice(0,250))});
    createInterface({input:client.stdout}).on("line",line=>{
      const x=JSON.parse(line);
      if(x.method==="item/tool/call"){
        assert.equal(x.params.tool,"lab_check");
        assert(!calls.includes(x.params.callId));calls.push(x.params.callId);
        send({id:x.id,result:{success:true,contentItems:[{type:"inputText",text:"LAB_RESULT"}]}});
        return;
      }
      if(x.id!=null && rpcMap.has(x.id)){
        const p=rpcMap.get(x.id);rpcMap.delete(x.id);
        if(x.error)p.reject(new Error(x.error.message));else p.resolve(x.result);
      }
      if(x.method==="item/completed"&&x.params.item.text==="CAM_STEER_OK")seenAnswer=true;
      if(x.method==="turn/completed"){
        if(interrupt && x.params.turn.id===originalTurn && x.params.turn.status==="interrupted")stopped.resolve();
        else finished.resolve(x.params.turn.status);
      }
      if(x.method==="error" && process.env.DETAIL)console.log("error",x.params.error.message.slice(0,250));
    });
    await rpc("initialize",{capabilities:{experimentalApi:true},clientInfo:{name:"cam_lab",title:"CAM Lab",version:"0.1.0"}});
    send({method:"initialized",params:{}});
    threadId=(await rpc("thread/start",{modelProvider:"localcam",model:"gpt-6.2-sol",cwd:home,ephemeral:true,dynamicTools,sandbox:"read-only",approvalPolicy:"never"})).thread.id;
    turnId=(await rpc("turn/start",{threadId,input:text("INITIAL_111")})).turn.id;
    const status=await Promise.race([finished.promise,wait(clock?39000:12000,"timeout",{ref:false})]);
    await wait(130);
    if(problem)throw problem;
    const posts=rows().filter(r=>r.threadId===threadId);
    const ordered=!late || (posts.every(x=>x.textPass && !x.rewrite) && posts[pre+1]?.steerProof===(agents?"agent-message":"user-before-output") &&
      posts[pre]?.setupTrace.proof==="steer-native" && posts[pre+1].inputItems===posts[pre].inputItems+1+Number(mode.includes("kept")));
    const pass=series?status==="completed" && seenAnswer && seen.length===schedule.length && calls.length===3 &&
      !queued.length && idsSeen.size===13 && (control ? !posts.length : posts.length===seen.length &&
      posts.filter(p=>p.continuation==="steer").length===11 && posts.every(p=>p.status===200 && p.setupTrace.attempts===1)):
      ordered && (!agents || posts[pre+1]?.steerProof==="agent-message") && calls.length===(sessions?0:pre)+Number(withTool) && steered && compactions===expectedWindows &&
      seen.length===pre+(withTool?3:2) && status==="completed" && seenAnswer && (control ? !posts.length :
        posts.length===seen.length+compactions && (interrupt ? !posts[pre+1].continuation : posts[pre+1+Number(compact)].continuation==="steer") &&
        (!(clock || sessions) || (posts[pre].setupTrace.proof==="steer-native" &&
          posts[pre+1].steerProof===(sessions?"user-sessions":"user-clock"))) &&
        posts.filter(p=>p.setupTrace.proof==="compaction").length===compactions &&
        posts.every(p=>p.status===200 && p.setupTrace.attempts===1));
    console.log(JSON.stringify({mode,pass,textPass:posts.filter(p=>p.textPass).length,userMessages:idsSeen.size,toolCalls:calls.length,steered,status,seenAnswer,accepted:seen.length+compactions,compactions,...(late||agents?{proof:posts[pre+1]?.steerProof,declined:posts[pre+1]?.steerDeclined,counts:posts.map(p=>p.inputItems)}:{}),cam:summarize(posts)}));
    if(!pass)process.exitCode=1;
  }finally{
    if(client&&client.exitCode===null){const end=once(client,"exit");client.kill();await end}
    await close(relay);
    await close(server);
  }
}

await run(trial, [
  "control-partial-reason",
  "steer-partial-reason",
  "steer-reason",
  "steer",
  "steer-partial-reason-tool",
  "steer-partial",
  "control-after-partial-reason",
  "steer-after-partial-reason",
  "steer-after-comment",
  "steer-after-partial",
  "steer-after-partial-reason-tool",
  "control-native-reason-custom",
  "steer-native-reason-custom",
  "steer-native-bare-custom",
  "steer-native-bare-function",
  "steer-native-partial",
  "steer-native-bare-reason-custom",
  "steer-native-after-bare-reason-custom",
  "steer-native-after-reason-function-tool",
  "steer-native-after-compact-bare-reason-custom",
  "steer-native-after-compact-twice-bare-reason-custom",
  "steer-native-after-compact-partial",
  "steer-native-after-compact-reason-function-tool",
  "control-native-after-clock-bare-tool",
  "steer-native-after-clock-bare-tool",
  "control-native-after-sessions-bare",
  "steer-native-after-sessions-bare",
  "control-native-after-sessions-mixed-bare-reason-custom-tool",
  "steer-native-after-sessions-mixed-bare-reason-custom-tool",
  "steer-native-after-sessions-clock-bare-tool",
  "control-native-interrupt-bare",
  "steer-native-interrupt-bare",
  "steer-native-after-interrupt-partial",
  "control-native-after-interrupt-bare-reason-custom",
  "steer-native-after-interrupt-bare-reason-custom",
  "steer-native-after-agents-bare-reason-custom",
  "steer-native-after-agents-mailbox-partial",
  "steer-native-after-agents-paired-bare-reason-custom",
  "steer-native-after-agents-late-kept-comment",
  "steer-native-after-late",
  "steer-native-after-late-comment",
  "steer-native-after-late-kept-comment",
  "steer-native-late",
  "control-native-series",
  "steer-native-series",
]);
