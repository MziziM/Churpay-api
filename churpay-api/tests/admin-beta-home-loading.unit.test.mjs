import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
const html=(fs.readFileSync(process.env.BETA_TEST_SOURCE || new URL('../public/admin/beta.html',import.meta.url),'utf8') + (process.env.BETA_TEST_SOURCE ? '' : fs.readFileSync(new URL('../public/admin/beta-app.js',import.meta.url),'utf8')));
function section(from,to){const start=html.indexOf(from);assert.ok(start>=0);const end=html.indexOf(to,start+from.length);assert.ok(end>start);return html.slice(start,end);}
function fixture({funds=[{id:'fund-1',active:true}],failedFund=false}={}){
 const calls=[],visibility=[],errors=[];let area='home';
 const live={token:'test-session',loaded:false,errors:[],transactionExplorer:{limit:30}};
 const context={live,Map,Promise,Date,URLSearchParams,activePanelName:()=>area,getStoredToken:()=>live.token,startBetaInactivityWatch:()=>true,
  defaultBudgetMonth:()=> '2026-09',buildQuery:x=>'?'+new URLSearchParams(x),arrayOf:x=>Array.isArray(x)?x:[],mergeRowsById:(...rows)=>rows.flatMap(x=>Array.isArray(x)?x:[]),
  feedNameFromPath:()=> 'data',liveStatus:message=>{if(message.includes('could not load live data'))errors.push(message);},showToast:()=>{},
  applyBetaAccessVisibility:()=>{},applyLoadFailureUi:()=>{},renderSignedOut:()=>{},redirectToAdminLogin:()=>{throw Error('Unexpected sign-out');},
  $:()=>null,toggleHomeDashboard:visible=>visibility.push(visible),activeFunds:()=>live.funds.filter(f=>f.active!==false),
  firstArrayValue:(value,keys)=>keys.map(k=>value?.[k]).find(Array.isArray)||[],
  apiRequest:async path=>{calls.push(path);const key=path.split('?')[0];if(key==='/api/funds'){if(failedFund)throw new Error('Temporary feed failure');return {funds};}if(key==='/api/auth/me')return {profile:{id:'admin',role:'admin'}};if(key==='/api/auth/church/me')return {church:{name:'Test church',paystackConnected:true}};if(key==='/api/admin/portal-settings')return {ok:true,settings:{paystackConnected:true},allowedTabs:['dashboard','finance']};return {};}
 };
 vm.createContext(context);
 // starts at betaRecordPlanGate, not safeRequest: safeRequest calls it, so a narrower slice leaves it undefined
 vm.runInContext(section('    function betaRecordPlanGate(path, err){','    function safeOptionalRequest')+section('    function boolish(value){','    function cashToVerifySummary')+section('    function renderHomeActivationJourney(){','    function serviceDateValue')+section('    var workspaceLoadGeneration = 0;','    var charts = {'),context);
 context.renderAllLive=()=>context.renderHomeActivationJourney();
 return {context,calls,visibility,errors,setArea:value=>area=value,async load(){context.loadLiveData();for(let i=0;i<100&&!live.loaded&&!errors.length;i++)await new Promise(r=>setImmediate(r));assert.deepEqual(errors,[]);assert.equal(live.loaded,true);}};
}
test('cold Home and repeated refresh fetch funds and retain the existing dashboard',async()=>{
 const f=fixture();await f.load();assert.equal(f.visibility.at(-1),true);assert.equal(f.context.live.homeSetupUnavailable,false);
 await f.load();assert.equal(f.visibility.at(-1),true);assert.equal(f.calls.filter(p=>p.startsWith('/api/funds?')).length,2);
 const secondSession=fixture();await secondSession.load();assert.equal(secondSession.visibility.at(-1),true);
});
test('Home fetches its people, care, events and cash dependencies without visiting other tabs',async()=>{
 const f=fixture();await f.load();
 for(const endpoint of ['/api/admin/church-life/member-profiles','/api/admin/members','/api/admin/church-life/groups','/api/admin/church-life/followups','/api/admin/church-life/events','/api/admin/church-life/broadcasts','/api/admin/church-life/children-check-ins','/api/admin/cash-givings','/api/admin/cash-deposits'])assert.ok(f.calls.some(p=>p.split('?')[0]===endpoint),endpoint);
 assert.ok(!f.calls.some(p=>p.startsWith('/api/giving-links')),'Home derives link readiness from payments and funds; no listing endpoint exists');
 assert.ok(!f.calls.some(p=>p.startsWith('/api/admin/payroll')),'Home does not fetch unrelated payroll lists');
});
test('unavailable funds keep the dashboard instead of claiming church activation is incomplete',async()=>{
 const f=fixture({failedFund:true});await f.load();assert.equal(f.context.live.homeSetupUnavailable,true);assert.equal(f.visibility.at(-1),true);assert.equal(f.context.live.errors.length,1);
});
test('a confirmed empty funds response still shows the genuine activation flow',async()=>{
 const f=fixture({funds:[]});await f.load();assert.equal(f.context.live.homeSetupUnavailable,false);assert.equal(f.visibility.at(-1),false);
});
test('returning from another workspace reloads the Home dependencies',async()=>{
 const f=fixture();f.setArea('forms');await f.load();assert.equal(f.calls.some(p=>p.startsWith('/api/funds?')),false);f.setArea('home');await f.load();assert.equal(f.visibility.at(-1),true);assert.ok(f.calls.some(p=>p.startsWith('/api/funds?')));
});
