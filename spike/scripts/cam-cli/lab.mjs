// Run in a patched, disposable CAM checkout with only loopback networking.
// Node 26, codex-cli 0.179.0. No ChatGPT login or external provider.
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import {spawn,execFileSync} from "node:child_process";
import {once} from "node:events";
import {setTimeout as wait} from "node:timers/promises";
import assert from "node:assert/strict";

process.umask(0o077);
const addr="127.0.0.1";
const tmp=fs.mkdtempSync(path.join(os.tmpdir(),"cam-cli-lab-"));
const env={PATH:process.env.PATH, HOME:tmp, TMPDIR:tmp+"/temp", LANG:"C",
  CODEX_HOME:tmp+"/codex",CAM_DATA_DIR:tmp+"/cam",NO_PROXY:"127.0.0.1,localhost"};
const data=env.CAM_DATA_DIR;
for(const dir of [data,env.CODEX_HOME,tmp+"/cwd",env.TMPDIR]) fs.mkdirSync(dir);
for(const [name,value] of Object.entries({"codex-stop-replay":"","adaptive-upload-mib":"8","connect-budget-ms":"2500"}))
  fs.writeFileSync(path.join(data,name),value);
async function listen(server,port=0) {
  server.listen(port,addr);
  await once(server,"listening");
  return server.address().port;
}
async function close(server) {
  if(!server?.listening) return;
  const done=once(server,"close");
  server.close();server.closeAllConnections();
  await done;
}
async function ports() {
  for(let i=0;i<20;i++){
    const a=http.createServer(), b=http.createServer();
    try {
      const p=await listen(a);
      if(p<30000 || p===65535)continue;
      await listen(b,p+1);return p;
    }catch(e){if(e.code!=="EADDRINUSE") throw e}
    finally{await close(a);await close(b)}
  }
  throw Error("No free port pair");
}

function rows(){
  const dir=data+"/proxy/";
  return fs.readdirSync(dir).filter(f=>f.endsWith(".jsonl")).flatMap(f=>fs.readFileSync(dir+f,"utf8").trim().split("\n").filter(Boolean).map(l=>JSON.parse(l))).filter(r=>r.method==="POST");
}
function summarize(rows){
  return rows.map(r=>[r.status,r.localError??r.error??"-",r.setupTrace?.proof,r.setupTrace?.attempts]);
}

export {addr, tmp, data, env, listen, close, rows, summarize};

export async function run(trial, defaults) {
  const modes=process.argv.length>2?process.argv.slice(2):defaults;
  let engine;
  try{
    const version=execFileSync("codex",["--version"],{env,cwd:tmp,encoding:"utf8"}).trim();
    assert(["codex-cli 0.179.0","codex-cli 0.179.0-alpha.5.1"].includes(version),version);
    const port=await ports();
    env.CAM_ENGINE_PORT=String(port);
    engine=spawn(process.execPath,[path.resolve(import.meta.dirname,"../../../plugin/src/proxy.ts"),"--stay","--port",String(port)],{cwd:tmp,env,stdio:["ignore","ignore","inherit"]});
    let ready=false;
    for(let i=0;i<100&&!ready;i++){
      await wait(100);
      try {
        const h=await(await fetch("http://127.0.0.1:"+port+"/__cam/health",{signal:AbortSignal.timeout(500)})).json();
        ready=h.pid===engine.pid&&h.routingPort===port+1;
      }catch{}
    }
    assert(ready);

    for (const mode of modes) await trial(mode,port);
  } finally {
    if(engine&&engine.exitCode===null&&engine.signalCode===null){
      const ended=once(engine,"exit");engine.kill();await ended;
    }
    fs.rmSync(tmp,{recursive:true,force:true});
  }
}
