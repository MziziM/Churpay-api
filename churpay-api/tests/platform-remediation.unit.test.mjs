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
const routes=source('../src/routes.payments.js');

// The sibling-pickup, workspace-feed, directory-export, partial check-in and member-search cases that
// used to live here tested a local implementation superseded by the deployed readiness branch
// (codex/large-church-readiness-2026-09-08), which carries its own tests for those flows.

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

test('volunteers can only submit attendance responses for their own open assignment',async()=>{
 const n=nodes(routes).find(n=>n.type==='CallExpression'&&n.callee.object?.name==='router'&&n.callee.property?.name==='patch'&&n.arguments[0]?.value==='/church-life/volunteer-schedules/:scheduleId/respond').arguments.at(-1);
 let calls=0,bound;const ctx={requireChurch:()=> 'church-a',UUID_REGEX:/^[a-f0-9-]{36}$/,db:{oneOrNone:async(sql,params)=>{calls++;bound=params;assert.match(sql,/a\.member_pk=\$2/);assert.match(sql,/s\.status='PUBLISHED'/);return null;}},writeChurchLifeAuditLog:async()=>{},console};
 const run=vm.runInNewContext('('+routes.slice(n.start,n.end)+')',ctx);const response=()=>({statusCode:200,status(n){this.statusCode=n;return this;},json(body){this.body=body;return this;}});
 const req={params:{scheduleId:'11111111-1111-1111-1111-111111111111'},user:{id:'22222222-2222-2222-2222-222222222222'},body:{status:'SERVED',memberPk:'another-member'}};
 let res=response();await run(req,res);assert.equal(res.statusCode,400);assert.equal(calls,0);
 req.body.status='CONFIRMED';res=response();await run(req,res);assert.equal(res.statusCode,409);assert.equal(bound[1],req.user.id);
});
