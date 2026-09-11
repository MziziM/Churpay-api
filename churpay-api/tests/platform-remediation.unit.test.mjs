import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import vm from 'node:vm';
const require = createRequire(new URL('../package.json', import.meta.url));
const {parse} = require('@babel/parser');
function source(path){return readFileSync(new URL(path,import.meta.url),'utf8');}
function nodes(code,jsx=false){const out=[];function walk(n){if(!n||typeof n!=='object')return;if(n.type)out.push(n);for(const[k,v]of Object.entries(n)){if(k==='loc')continue;if(Array.isArray(v))v.forEach(walk);else if(v&&typeof v==='object')walk(v);}}walk(parse(code,{sourceType:'module',plugins:jsx?['jsx']:[]}));return out;}
function fn(code,name,jsx=false){const ns=nodes(code,jsx);const n=ns.find(n=>n.type==='FunctionDeclaration'&&n.id.name===name)||ns.find(n=>n.type==='VariableDeclarator'&&n.id.name===name)?.init;assert.ok(n,name);return code.slice(n.start,n.end);}
const app=source('../../App.js'),routes=source('../src/routes.payments.js');

test('sibling pickup preserves the failed child after another child succeeds',async()=>{
 const result={};const ctx={canChildrenCheckIn:true,roleKey:'teacher',selectedServiceId:'service',childrenStatusFilter:'all',setError:x=>result.error=x,setFeedback:x=>result.feedback=x,setChildrenSubmitting:()=>{},pickupAdminChurchLifeChildCheckIn:async id=>{if(id==='a')throw new Error('connection lost');},loadChildrenCheckIns:async()=>{},pickupResult:{siblings:[{checkinId:'a',childName:'A'},{checkinId:'b',childName:'B'}]},setPickupResult:x=>result.selection=x,setPickupManualCode:()=>{},pickupReleaseInFlight:{current:false}};
 ctx.onChildPickup=vm.runInNewContext('('+fn(app,'onChildPickup',true)+')',ctx);
 await vm.runInNewContext('('+fn(app,'onReleaseVerifiedPickup',true)+')',ctx)();
 assert.equal(result.selection.siblings.length,1);assert.equal(result.selection.siblings[0].checkinId,'a');assert.match(result.error,/not confirmed/);assert.match(result.feedback,/B/);assert.equal(ctx.pickupReleaseInFlight.current,false);
});

test('shared pickup token accepts multiple updated rows and audits every child',async()=>{
 const route=nodes(routes).find(n=>n.type==='CallExpression'&&n.callee.object?.name==='router'&&n.callee.property?.name==='post'&&n.arguments[0]?.value==='/admin/church-life/children-check-ins/verify-pickup');const h=route.arguments.at(-1);const audits=[],notifications=[];
 const ctx={requireChurch:()=> 'church',normalizeChurchChildPickupToken:x=>x,findChurchChildCheckInByPickupToken:async()=>({id:'a'}),resolveChurchChildPickupCollector:async()=>null,toBoolean:x=>!!x,db:{manyOrNone:async()=>[{id:'a',pickedUpAt:'now'},{id:'b',pickedUpAt:'now'}]},normalizeChurchStaffRole:x=>x,findChurchChildCheckInRecord:async(_c,id)=>({id,childName:id}),normalizeChurchChildCheckInRow:x=>x,formatChurchPersonName:x=>x,writeChurchChildSecurityAudit:async x=>audits.push(x),notifyChurchChildPickupParent:async x=>notifications.push(x),console};
 const res={statusCode:200,status(n){this.statusCode=n;return this;},json(x){this.body=x;return this;}};
 await vm.runInNewContext('('+routes.slice(h.start,h.end)+')',ctx)({body:{token:'ABC123'},user:{id:'staff',role:'teacher'}},res);
 assert.equal(res.statusCode,200);assert.equal(res.body.releasedCount,2);assert.equal(res.body.children.length,2);assert.equal(audits.length,2);assert.equal(notifications.length,2);
});

test('workspace loads are bounded, cached and isolated across sessions',async()=>{
 const html=source('../public/admin/beta.html');const script=[...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)].at(-1)[1];const ctx={live:{token:'one',errors:[]},workspaceFeedCache:{},workspaceFeedTimes:{},workspaceFeedToken:'',peopleDirectories:{},workspaceFeedGroups:{home:[2,3],forms:[65]},activePanelName:()=> 'home'};
 const load=vm.runInNewContext('('+fn(script,'loadWorkspaceFeeds')+')',ctx);let inflight=0,max=0,calls=0;
 const loaders=Array.from({length:80},(_,i)=>async()=>{calls++;inflight++;max=Math.max(max,inflight);await new Promise(r=>setTimeout(r,1));inflight--;return {i};});
 await load(loaders,false);assert.equal(calls,8);assert.ok(max<=6);
 await load(loaders,false);assert.equal(calls,8);
 ctx.activePanelName=()=> 'forms';await load(loaders,false);assert.equal(calls,9);
 ctx.live.token='two';await load(loaders,false);assert.equal(calls,16);
});

test('a changed quoted total is rejected before payment creation',()=>{
 const code=source('../src/routes.public.js');const changed=vm.runInNewContext('('+fn(code,'publicGivingQuoteChanged')+')');
 assert.equal(changed({expectedTotal:105},{amountGross:105}),false);
 assert.equal(changed({expectedTotal:105},{amountGross:105.01}),true);
 assert.equal(changed({expectedTotal:'invalid'},{amountGross:105}),true);
 assert.equal(changed({},{amountGross:105}),false);
});

test('shared section panel remains accessible when later tabs are inactive',()=>{
 const script=[...source('../public/admin/beta.html').matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)].at(-1)[1];
 const panel={hidden:false,attrs:{},setAttribute(k,v){this.attrs[k]=v;}};
 const tabs=[true,false,false].map((active,i)=>({id:`tab-${i}`,classList:{contains:()=>active},setAttribute(){},getAttribute:()=> 'shared-panel'}));
 const document={querySelectorAll:()=>[{querySelectorAll:()=>tabs}],getElementById:()=>panel};
 vm.runInNewContext('('+fn(script,'syncAllTabA11y')+')',{document})();
 assert.equal(panel.attrs['aria-hidden'],'false');assert.equal(panel.attrs['aria-labelledby'],'tab-0');
});

test('directory export reads every server page before producing a file',async()=>{
 const script=[...source('../public/admin/beta.html').matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)].at(-1)[1];
 const n=nodes(script).find(n=>n.type==='ObjectProperty'&&n.key.name==='exportMembers'&&n.value.type==='FunctionExpression').value;
 let exported=null;const offsets=[];
 const run=vm.runInNewContext('('+script.slice(n.start,n.end)+')',{buildQuery:o=>'?'+new URLSearchParams(o),arrayOf:x=>Array.isArray(x)?x:[],apiRequest:async path=>{const offset=Number(new URL(path,'http://fixture').searchParams.get('offset'));offsets.push(offset);return {profiles:Array.from({length:Math.min(50,175-offset)},(_,i)=>({id:offset+i})),meta:{count:175}};},exportPeopleCsv:rows=>exported=rows,isoTodayLocal:()=> '2026-09-10',formatCount:String});
 await run({profileType:'MEMBER'});assert.deepEqual(offsets,[0,50,100,150]);assert.equal(exported.length,175);
});

test('volunteers can only submit attendance responses for their own open assignment',async()=>{
 const n=nodes(routes).find(n=>n.type==='CallExpression'&&n.callee.object?.name==='router'&&n.callee.property?.name==='patch'&&n.arguments[0]?.value==='/church-life/volunteer-schedules/:scheduleId/respond').arguments.at(-1);
 let calls=0,bound;const ctx={requireChurch:()=> 'church-a',UUID_REGEX:/^[a-f0-9-]{36}$/,db:{oneOrNone:async(sql,params)=>{calls++;bound=params;assert.match(sql,/a\.member_pk=\$2/);assert.match(sql,/s\.status='PUBLISHED'/);return null;}},writeChurchLifeAuditLog:async()=>{},console};
 const run=vm.runInNewContext('('+routes.slice(n.start,n.end)+')',ctx);const response=()=>({statusCode:200,status(n){this.statusCode=n;return this;},json(body){this.body=body;return this;}});
 const req={params:{scheduleId:'11111111-1111-1111-1111-111111111111'},user:{id:'22222222-2222-2222-2222-222222222222'},body:{status:'SERVED',memberPk:'another-member'}};
 let res=response();await run(req,res);assert.equal(res.statusCode,400);assert.equal(calls,0);
 req.body.status='CONFIRMED';res=response();await run(req,res);assert.equal(res.statusCode,409);assert.equal(bound[1],req.user.id);
});

test('a partial children check-in keeps only unresolved selections',async()=>{
 const result={};const ctx={childrenCheckInInFlight:{current:false},selectedKioskChildIds:['a','b'],setError:x=>result.error=x,setFeedback:x=>result.feedback=x,setChildrenSubmitting:()=>{},onChildCheckIn:async id=>id==='a'?{ok:false,error:'Offline'}:{ok:true,pickup:{token:'PICKUP',childName:'B'}},setPickupCodeModal:()=>{},setSelectedKioskChildIds:x=>result.selected=x};
 await vm.runInNewContext('('+fn(app,'onKioskChildrenCheckIn',true)+')',ctx)();assert.deepEqual(Array.from(result.selected),['a']);assert.match(result.error,/not confirmed/);assert.match(result.feedback,/1 of 2/);
});

test('assignment member search discards stale results and requires an explicit selection',async()=>{
 const script=[...source('../public/admin/beta.html').matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)].at(-1)[1];
 function element(tag,cls='',text=''){return {tag,className:cls,textContent:text,children:[],handlers:{},value:'',appendChild(child){this.children.push(child);},setAttribute(){},addEventListener(name,handler){this.handlers[name]=handler;},focus(){}};}
 const pending=[];const ctx={make:element,clear:node=>node.children=[],live:{token:'church-session'},arrayOf:x=>x||[],personName:x=>x.fullName,buildQuery:o=>'?'+new URLSearchParams(o),apiRequest:path=>new Promise(resolve=>pending.push({path,resolve}))};
 const form=element('form');vm.runInNewContext('('+fn(script,'renderMemberSearchField')+')',ctx)(form,{name:'memberPk',label:'Member',required:true,endpoint:'/member-options'});
 const wrapper=form.children[0],search=wrapper.children[0].children[0],button=wrapper.children[1],status=wrapper.children[2],select=wrapper.children[3].children[0];
 search.value='Old';const first=button.handlers.click();search.value='Zanele';search.handlers.input();const second=button.handlers.click();
 pending[1].resolve({members:[{id:'member-175',fullName:'Zanele'}]});await second;
 pending[0].resolve({members:[{id:'wrong',fullName:'Old result'}]});await first;
 assert.equal(select.children.length,2);assert.equal(select.children[1].value,'member-175');assert.equal(select.value,'');assert.equal(select.required,true);assert.match(pending[1].path,/search=Zanele/);
 search.value='Retry';search.handlers.input();const third=button.handlers.click();ctx.live.token='different-church';pending[2].resolve({members:[{id:'wrong-church',fullName:'Private'}]});await third;assert.equal(select.children.length,1);
 assert.doesNotMatch(status.textContent,/Private/);
});
