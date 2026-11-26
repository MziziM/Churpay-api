import fs from 'node:fs';
import vm from 'node:vm';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
const root = new URL('../../../', import.meta.url);
const require = createRequire(new URL('churpay-api/package.json', root));
const { parse } = require('@babel/parser');
const read = p => fs.readFileSync(new URL(p, root), 'utf8');
const sunset = read('churpay-api/public/admin/beta-sunset.js');
const beta = read('churpay-api/public/admin/beta.html');
const routes = read('churpay-api/src/routes.payments.js');
const calendar = read('churpay-api/public/admin/beta-calendar.js');
function section(source, start, end) {
  const a = source.indexOf(start); const b = source.indexOf(end, a + start.length);
  assert.ok(a >= 0 && b > a, start); return source.slice(a, b);
}
function functions(source, names) {
  const found = new Map();
  function walk(node) {
    if (!node || typeof node !== 'object') return;
    if (node.type === 'FunctionDeclaration' && names.includes(node.id.name)) found.set(node.id.name, source.slice(node.start, node.end));
    for (const value of Object.values(node)) {
      if (Array.isArray(value)) value.forEach(walk);
      else if (value && typeof value === 'object') walk(value);
    }
  }
  walk(parse(source, { sourceType:'unambiguous' }));
  return names.map(n => { assert.ok(found.has(n), n); return found.get(n); }).join('\n');
}

// Run the real period helper and transaction loader, with network and DOM replacement stubbed.
{
  let form; let submissions = 0; let requests = 0; let logs = 0;
  const ctx = vm.createContext({ live:{token:'fixture'}, PERIOD:null, Date, Promise, Error,
    window:{}, navigator:{userAgent:'local-review'}, document:{querySelector:()=>null},
    fetch:()=>{ logs++; return Promise.resolve(); }, showToast:()=>{},
    arrayOf:x=>Array.isArray(x)?x:[], buildQuery:x=>'?' + new URLSearchParams(x),
    apiRequest:async()=>{ requests++; return {transactions:[],meta:{}}; },
    $:()=>form, $$:s=>s.startsWith('input')?form.inputs:[form.apply],
    refreshActiveSectionPage:()=>replaceForm()
  });
  function replaceForm() {
    const attrs = {}; const state = ctx.live.transactionExplorer || {};
    form = { inputs:[{value:state.from || ''},{value:state.to || ''}],
      getAttribute:k=>Object.hasOwn(attrs,k)?attrs[k]:null, setAttribute:(k,v)=>attrs[k]=v,
      apply:{textContent:'Apply',click:()=>{ submissions++; const state=ctx.transactionExplorerState(); state.from=form.inputs[0].value; state.to=form.inputs[1].value; ctx.loadTransactionExplorer(0); }}
    };
  }
  vm.runInContext(section(beta, '    function transactionExplorerState(){', '    function transactionExplorerActions(row){') + functions(sunset,['applyPeriodToTransactions']), ctx);
  replaceForm();
  for(let frame=0;frame<6;frame++) { ctx.applyPeriodToTransactions(); await new Promise(r=>setImmediate(r)); }
  assert.equal(requests,4); assert.equal(logs,1); assert.equal(submissions,5);
  assert.match(ctx.live.transactionExplorer.error,/loop/);
  console.log('CONFIRMED: a single transaction form produces 4 requests and a loop-stop error after redraws, without user input.');
  ctx.live.transactionExplorer.from='2026-08-01'; ctx.live.transactionExplorer.to='2026-08-31'; replaceForm(); ctx.applyPeriodToTransactions();
  assert.equal(ctx.live.transactionExplorer.from,'');
  console.log('CONFIRMED: with no global period selected, redraw also clears manually entered transaction dates.');
}

{
  const ctx=vm.createContext({});
  vm.runInContext(section(routes,'const PORTAL_HOME_BLOCK_KEYS','// The beta reports client-side faults'),ctx);
  const saved=ctx.normalizePortalHomeLayout({blocks:[{key:'sunday',on:false},{key:'care',on:false},{key:'close',on:true}],range:'1M'});
  assert.equal(saved.blocks.length,1); assert.equal(saved.blocks[0].key,'close');
  console.log('CONFIRMED: saving Home drops sunday and care, including their off switches.');
}

// Execute the actual calendar PATCH handler against an in-memory database stub; no server or live database.
{
  const {createChurchCalendarRouter}=await import(new URL('churpay-api/src/church-calendar.js',root));
  const id='11111111-1111-4111-8111-111111111111'; let result; let materializations=0;
  const existing={id,kind:'MEETING',creates_service:false,title:'Prayer',status:'ACTIVE',starts_on:'2026-09-20',recurrence:'NONE'};
  const db={oneOrNone:async()=>existing,one:async(_sql,p)=>({...existing,kind:p[10],creates_service:p[11]}),none:async()=>{},manyOrNone:async()=>{materializations++; return [];}};
  const next=(_req,_res,n)=>n();
  const router=createChurchCalendarRouter({db,requireAuth:next,staff:next,growth:next,permission:()=>next});
  const route=router.stack.find(x=>x.route?.path==='/admin/church-life/calendar/activities/:id' && x.route.methods.patch).route;
  await route.stack.at(-1).handle({params:{id},body:{kind:'SERVICE'},user:{id,church_id:id}}, {json:v=>result=v,status(){return this;}});
  assert.equal(result.ok,true); assert.equal(result.activity.kind,'SERVICE'); assert.equal(result.activity.createsService,false); assert.equal(materializations,0);
  console.log('CONFIRMED: changing Meeting to Service succeeds but createsService remains false; no check-in service is created.');
}

{
  const host={innerHTML:''};
  const items=Array.from({length:10},(_,i)=>({type:'activity',kind:'MEETING',title:'Activity '+(i+1),date:'2026-09-'+String(i+1).padStart(2,'0'),activityId:'activity-'+i}));
  const ctx=vm.createContext({document:{getElementById:()=>host},state:{year:2026,data:{items,counts:{activities:10,services:0,events:0},schedule:[]}},MONTHS:['January','February','March','April','May','June','July','August','September','October','November','December'],KINDS:[['MEETING','Meeting','ob-people']]});
  vm.runInContext(functions(calendar,['esc','svg','stw','kindMeta','dayLabel','itemWord','itemIllo','render']),ctx);ctx.render();
  assert.equal((host.innerHTML.match(/data-cal-activity=/g)||[]).length,8);
  assert.match(host.innerHTML,/2 more in September/);assert.ok(!host.innerHTML.includes('Activity 9'));
  assert.match(calendar,/card\.classList\.toggle\('show-all'\)/);
  console.log('CONFIRMED: a month with 10 activities renders only 8; More only toggles a class, with no additional rows to reveal.');
}
console.log('Local reproductions completed. No application code, live data, or network services were changed.');
