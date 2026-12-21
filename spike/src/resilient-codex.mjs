// Synthetic provider only. Each Codex invocation carries its own step number.
// Independent SQLite receipt ledger and delivery audit survive a worker crash.
import {DatabaseSync} from 'node:sqlite';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {fileURLToPath} from 'node:url';
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import assert from 'node:assert/strict';
import {registerRoute,routeBaseUrl} from '../../plugin/src/core/routes.ts';
import {runJob} from '../../plugin/src/core/resilient-job.ts';
process.umask(0o077);
const lab=process.env.LAB, root=process.env.CAM_DATA_DIR, port=Number(process.env.CAM_ENGINE_PORT);
assert(lab && root===lab+'/data' && process.env.CODEX_HOME===lab+'/home' && port===19674);
const health=await (await fetch('http://127.0.0.1:'+port+'/__cam/health')).json();
assert(health.via==='direct' && health.routingPort===port+1 && fs.existsSync(root+'/codex-stop-replay'));
const N=32, batch=125000;
const dir=process.argv[2] || fs.mkdtempSync(lab+'/long-');
assert(path.dirname(path.resolve(dir))===lab && /^long-[a-zA-Z0-9]+$/.test(path.basename(dir)));
const log=(event,n,other={})=>{
  const line=JSON.stringify({at:Date.now(),event,n,...other});
  fs.appendFileSync(dir+'/events.jsonl',line+'\n');
  console.log(line);
};
if(process.argv[3]!=='worker'){
  console.log(path.basename(dir));
  for(let restart=0;restart<3;restart++){
    const child=spawn(process.execPath,[fileURLToPath(import.meta.url),dir,'worker'],{stdio:'inherit'});
    const [code]=await once(child,'exit');
    if(code===0)process.exit(0);
    if(code!==75) process.exit(1);
    log('automatic-restart',17);
  }
  process.exit(1);
}
const ledger=new DatabaseSync(dir+'/receipts.sqlite');
ledger.exec('PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS receipts(n INTEGER PRIMARY KEY,result INTEGER);CREATE TABLE IF NOT EXISTS deliveries(n INTEGER);');
const receipt=n=>ledger.prepare('SELECT result FROM receipts WHERE n=?').get(n);
const expected=n=>batch*((n-1)*batch+1+n*batch)/2;
let active=0;
const sent=new Set();
const server=http.createServer(async(req,res)=>{
  let length=0;
  for await (const chunk of req) length+=chunk.length;
  const m=/^\/batch\/(\d+)\/responses$/.exec(req.url);
  if(!m||!req.complete||!length||req.method!=='POST')return res.writeHead(404).end();
  const n=Number(m[1]);
  assert.equal(n,active);
  ledger.prepare('INSERT INTO deliveries VALUES(?)').run(n);
  if(receipt(n))return res.writeHead(400).end();
  let sum=0;
  for(let i=(n-1)*batch+1;i<=n*batch;i++) sum+=i;
  ledger.prepare('INSERT INTO receipts VALUES(?,?)').run(n,sum);
  if(n===8){log('disconnect-after-commit',n);return req.socket.destroy()}

  const text='SUM_'+sum;
  res.writeHead(200,{'Content-Type':'text/event-stream'});
  const item={type:'message',id:'msg_batch',role:'assistant',status:'completed',content:[{type:'output_text',text,annotations:[]}]};
  const response={id:'resp_batch',object:'response',status:'completed',output:[item]};
  let seq=0;
  function event(type,data){res.write('event: '+type+'\ndata: '+JSON.stringify({type,sequence_number:seq++,...data})+'\n\n')}
  event('response.created',{response:{...response,status:'in_progress',output:[]}});
  event('response.output_item.added',{output_index:0,item:{...item,status:'in_progress',content:[]}});
  event('response.output_text.delta',{item_id:item.id,output_index:0,content_index:0,delta:text});
  if(n===12||n===24){
    await new Promise(r=>setTimeout(r,80));
    log(n===12?'stream-reset':'missing-final-event',n);
    return n===12?res.destroy():res.end();
  }
  event('response.output_item.done',{output_index:0,item});
  event('response.completed',{response});
  res.end();
});
server.listen(0,'127.0.0.1');
await once(server,'listening');
const local=server.address().port;
const progress=(done,state)=>{
  fs.writeFileSync(dir+'/progress.tmp',JSON.stringify({done,total:N,state}));
  fs.renameSync(dir+'/progress.tmp',root+'/job-progress.json');
  if(state==='recovering'||state==='done')log(state,done);
};
const prior=fs.existsSync(dir+'/checkpoints.sqlite')?new DatabaseSync(dir+'/checkpoints.sqlite',{readOnly:true}):null;
if(prior){log('resume',prior.prepare('SELECT count(*) AS n FROM steps WHERE done=1').get().n);prior.close()}
try {
  await runJob(dir,'sum-v1-'+batch,N,{progress,
    retryAbsent:true,
    async inspect(n){
      const row=receipt(n);
      return row ? row.result===expected(n)?'applied':'unknown':'absent';
    },
    async run(n){
      active=n;
      const route=registerRoute({platform:'codex',baseUrl:'http://127.0.0.1:'+local+'/batch/'+n});
      const base=routeBaseUrl(port,route.id);
      const args=['exec','--skip-git-repo-check','--sandbox','read-only','-m','gpt-6.2-sol','-c','model_provider="lab"','-c','model_providers.lab={name="Lab",base_url="'+base+'",wire_api="responses",supports_websockets=true}','Return the synthetic batch sum for step '+n];
      const outage=sent.has(n)?0:({4:1100,21:9150,29:13000})[n];
      sent.add(n);
      if(outage){
        server.close();await once(server,'close');
        log('offline',n,{outage});progress(n-1,'waiting');
        setTimeout(()=>server.listen(local,'127.0.0.1'),outage);
      }
      const child=spawn('codex',args,{cwd:lab+'/empty',env:Object.fromEntries(['HOME','PATH','LAB','CAM_DATA_DIR','CODEX_HOME','CAM_ENGINE_PORT','TMPDIR','LANG'].map(k=>[k,process.env[k]]))});
      child.stdin.end(); let out='';
      child.stdout.on('data',c=>out+=c);
      child.stderr.resume();
      const [code]=await once(child,'close');
      log('cli',n,{code,matched:out.trim()==='SUM_'+expected(n)});
      if(n===17 && receipt(n)){log('crash-after-commit',n);process.exit(75)}
      if(code!==0 || out.trim()!=='SUM_'+expected(n))throw Error('Check ledger');
    }
  });
  const check=new DatabaseSync(dir+'/checkpoints.sqlite',{readOnly:true});
  const done=check.prepare('SELECT count(*) AS n FROM steps WHERE done=1').get().n;
  const {posts,distinctSteps}=ledger.prepare('SELECT count(*) posts,count(distinct n) distinctSteps FROM deliveries').get();
  const {sum,operations}=ledger.prepare('SELECT sum(result) sum,count(*) operations FROM receipts').get();
  assert.deepEqual([done,posts,distinctSteps,operations,sum],[N,N,N,N,N*batch*(N*batch+1)/2]);
  log('verified',done,{posts,distinctSteps,operations,sum});
  check.close();
} finally {server.close();ledger.close()}
