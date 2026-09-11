// Opt-in read workload. This script cannot target a remote host or send writes.
import fs from 'node:fs/promises';import path from 'node:path';import {fileURLToPath}from'node:url';
const base=new URL(process.env.READINESS_BASE_URL||'http://127.0.0.1:8767');
if(process.env.ALLOW_LOCAL_READINESS!=='1'||base.protocol!=='http:'||!['127.0.0.1','localhost'].includes(base.hostname))throw new Error('Only an explicit localhost readiness run is allowed.');
const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'../..');
const dbUrl=new URL(process.env.DATABASE_URL||'http://invalid');if(!['127.0.0.1','localhost'].includes(dbUrl.hostname)||!dbUrl.pathname.endsWith('_test'))throw new Error('Requires a disposable local *_test database.');
const fixture=JSON.parse(await fs.readFile(path.join(root,'.readiness/local-fixture.json'),'utf8'));
const {signUserToken}=await import('../src/auth.js'),{db}=await import('../src/db.js');const token=await signUserToken({id:fixture.people.admin.id});
const concurrency=Math.min(50,Math.max(1,Number(process.env.READINESS_CONCURRENCY)||10)),total=Math.min(10000,Math.max(1,Number(process.env.READINESS_REQUESTS)||300));
const paths=['/api/admin/church-life/member-profiles?limit=50&offset=100','/api/admin/planning/catalog','/api/admin/children/emergency-roster','/api/church-life/group-workspace'];
let next=0;const durations=[],errors={};const start=performance.now();
await Promise.all(Array.from({length:concurrency},async()=>{while(next<total){const n=next++,began=performance.now();try{const response=await fetch(new URL(paths[n%paths.length],base),{headers:{Authorization:'Bearer '+token},signal:AbortSignal.timeout(10000),redirect:'error'});await response.arrayBuffer();if(!response.ok)errors[response.status]=(errors[response.status]||0)+1;}catch(e){errors[e.name]=(errors[e.name]||0)+1;}durations.push(performance.now()-began);}}));
const elapsed=performance.now()-start;durations.sort((a,b)=>a-b);const percentile=p=>Math.round(durations[Math.min(durations.length-1,Math.ceil(durations.length*p)-1)]);
const result={timestamp:new Date().toISOString(),fixture:'synthetic local church',requests:total,concurrency,elapsedMs:Math.round(elapsed),p50Ms:percentile(.5),p95Ms:percentile(.95),p99Ms:percentile(.99),errors,passed:Object.keys(errors).length===0&&percentile(.95)<=1500&&percentile(.99)<=3000,limitation:'Local read workload only. Does not certify deployed church capacity, provider callbacks or kiosk hardware.'};
await fs.writeFile(path.join(root,'.readiness/load-result.json'),JSON.stringify(result,null,2));console.log(JSON.stringify(result,null,2));await db.close();if(!result.passed)process.exitCode=1;
