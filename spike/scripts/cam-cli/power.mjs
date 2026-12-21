import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {setTimeout as wait} from 'node:timers/promises';
import {holdIdleSleep} from '../../../plugin/src/core/engine/upstream.ts';
if (process.platform !== "darwin") process.exit(0);
const children=()=>execFileSync('/bin/ps',['-axo','pid=,ppid=,comm='],{encoding:'utf8'}).trim().split('\n').map(x=>x.trim().split(/\s+/)).filter(a=>Number(a[1])===process.pid && a[2].endsWith('caffeinate')).map(a=>a[0]);
const check=async n=>{
 for(let i=0;i<25;i++){
   const c=children();
   if(c.length===n){
     if(!n)return;
     const a=execFileSync('/usr/bin/pmset',['-g','assertions'],{encoding:'utf8'}).split('\n').filter(s=>s.includes('pid '+c[0]+'(caffeinate)'));
     if(a.some(l=>l.includes('PreventUserIdleSystemSleep'))){
       assert(!a.some(l=>l.includes('PreventUserIdleDisplaySleep')));return;
     }
   }
   await wait(80);
 }
 assert.fail('assertion lifecycle mismatch');
};
await check(0);
const one=holdIdleSleep(),two=holdIdleSleep();
try {
 await check(1);console.log('two holders, one idle system assertion, zero display assertions');
 one();one(); await check(1);console.log('one holder, one assertion');
}finally{one();two()}
await check(0);console.log('zero holders, released');
