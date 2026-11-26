// Review-only harness. Executes extracted current source with simulated dependencies.
// Does not import the API server, open a database, send requests, or modify application files.
const fs = require('fs');
const vm = require('vm');
const path = require('path');
const {parse} = require('@babel/parser');
const root = path.resolve(__dirname, '../../..');
const source = fs.readFileSync(path.join(root,'churpay-api/src/routes.payments.js'),'utf8');
const app = fs.readFileSync(path.join(root,'App.js'),'utf8');
const auth = fs.readFileSync(path.join(root,'churpay-api/src/auth.js'),'utf8');
const dbSource = fs.readFileSync(path.join(root,'churpay-api/src/db.js'),'utf8');
function nodes(code,jsx=false){ const ast=parse(code,{sourceType:'module',plugins:jsx?['jsx']:[]});let out=[];function walk(n){if(!n||typeof n!=='object')return; if(n.type)out.push(n);for(const [k,v]of Object.entries(n)){if(k==='loc')continue;if(Array.isArray(v))v.forEach(walk);else if(v&&typeof v==='object')walk(v);}}walk(ast);return out; }
const apiNodes=nodes(source), appNodes=nodes(app,true), authNodes=nodes(auth), dbNodes=nodes(dbSource);
function named(code, ns, name){let n=ns.find(n=>n.type==='FunctionDeclaration'&&n.id.name===name);return code.slice(n.start,n.end);}
(async()=>{
 const report=[];
 // Actual DB cardinality helper: query response simulated as two changed rows.
 let rowsChanged=0;
 const simulatedQuery=async()=>{rowsChanged=2;return {rows:[{id:'child-a'},{id:'child-b'}]};};
 const oneOrNone=vm.runInNewContext('('+named(dbSource,dbNodes,'oneOrNone')+')',{query:simulatedQuery});
 const route=apiNodes.find(n=>n.type==='CallExpression'&&n.callee.type==='MemberExpression'&&n.callee.object.name==='router'&&n.callee.property.name==='post'&&n.arguments[0]?.value==='/admin/church-life/children-check-ins/verify-pickup');
 const h=route.arguments.at(-1);
 const logs=[];
 const ctx={requireChurch:()=> 'church',normalizeChurchChildPickupToken:x=>x,findChurchChildCheckInByPickupToken:async()=>({id:'child-a'}),resolveChurchChildPickupCollector:async()=>null,toBoolean:x=>!!x,db:{oneOrNone},normalizeChurchStaffRole:x=>x,console:{error:(...x)=>logs.push(String(x[1]))}};
 const handler=vm.runInNewContext('('+source.slice(h.start,h.end)+')',ctx);
 const res={statusCode:200,status(n){this.statusCode=n;return this;},json(x){this.body=x;return this;}};
 await handler({body:{token:'ABC123'},user:{id:'teacher',role:'teacher'}},res);
 report.push({finding:'Shared sibling pickup code',sourceLine:h.loc.start.line,simulation:'Two open children with one pickup code; simulated UPDATE returns two rows',rowsChanged,responseStatus:res.statusCode,response:res.body,internalReason:logs[0]});
 // Actual mobile queue flush and network-error predicate, with 403 at replay.
 const decl=appNodes.find(n=>n.type==='VariableDeclarator'&&n.id.name==='flushChurchLifeOfflineQueue');
 const fn=decl.init.arguments[0];
 const errDecl=appNodes.find(n=>n.type==='VariableDeclarator'&&n.id.name==='isLikelyNetworkError');
 const isNetwork=vm.runInNewContext('('+app.slice(errDecl.init.start,errDecl.init.end)+')');
 let stored;
 const flush=vm.runInNewContext('('+app.slice(fn.start,fn.end)+')',{churchLifeQueueFlushingRef:{current:false},loadChurchLifeOfflineQueue:async()=>[{type:'prayer',payload:{message:'Synthetic offline prayer'}}],createChurchLifePrayerRequest:async()=>{throw Object.assign(new Error('Forbidden'),{status:403});},isLikelyNetworkError:isNetwork,saveChurchLifeOfflineQueue:async x=>{stored=x;}});
 const flushResult=await flush();
 report.push({finding:'Offline action lost on non-network failure',sourceLine:fn.loc.start.line,simulation:'Queued prayer returns HTTP 403 on replay',flushResult,persistedQueue:stored});
 // Actual auth guards with simulated signed payload and current demoted DB row.
 const authContext={jwt:{verify:()=>({id:'staff-a',role:'admin',church_id:'church'})},JWT_SECRET:'simulation',db:{oneOrNone:async()=>({id:'staff-a',role:'member',deleted_at:null})}};
 const authFns=['extractAuthToken','loadActiveTokenMember','requireAuth','requireAdmin'].map(n=>named(auth,authNodes,n)).join('\n');
 const guards=vm.runInNewContext(authFns+';({requireAdmin})',authContext);
 let permitted=false;
 await guards.requireAdmin({headers:{authorization:'Bearer simulated-signed-token'}},{status(n){this.statusCode=n;return this;},json(){}},()=>{permitted=true;});
 report.push({finding:'Demoted staff token still passes admin guard',simulation:'Token says admin; active database member is now member',adminGuardPermitted:permitted});

 // Actual native sibling release: first child fails, second succeeds.
 const pickupFn=appNodes.find(n=>n.type==='VariableDeclarator'&&n.id.name==='onChildPickup'&&n.loc.start.line>19000).init;
 const releaseFn=appNodes.find(n=>n.type==='VariableDeclarator'&&n.id.name==='onReleaseVerifiedPickup').init;
 let pickupError='',pickupFeedback='',cleared=false,attempts=[];
 const pickupCtx={canChildrenCheckIn:true,roleKey:'teacher',kioskMode:true,selectedServiceId:'service',childrenStatusFilter:'all',setError:x=>{pickupError=x;},setFeedback:x=>{pickupFeedback=x;},setChildrenSubmitting:()=>{},pickupAdminChurchLifeChildCheckIn:async id=>{attempts.push(id);if(id==='child-a')throw new Error('Simulated network error');},loadChildrenCheckIns:async()=>{},pickupResult:{siblings:[{checkinId:'child-a',childName:'A'},{checkinId:'child-b',childName:'B'}]},setPickupResult:x=>{cleared=x===null;},setPickupManualCode:()=>{}};
 pickupCtx.onChildPickup=vm.runInNewContext('('+app.slice(pickupFn.start,pickupFn.end)+')',pickupCtx);
 await vm.runInNewContext('('+app.slice(releaseFn.start,releaseFn.end)+')',pickupCtx)();
 report.push({finding:'Native sibling release masks earlier failure',simulation:'Child A fails; child B succeeds',attempts,finalError:pickupError,finalFeedback:pickupFeedback,verificationSelectionCleared:cleared});
 // Actual portal access resolver; entitlement enabled, real permission constants/helpers.
 const namedVariables=['ADMIN_PORTAL_TABS','ACCOUNTANT_CONFIGURABLE_TABS','ACCOUNTANT_DEFAULT_TABS','PAYROLL_ENABLED_TIER_CODES','CHURCH_ROLE_ALIASES','CHURCH_LIFE_ROLE_TAB_DEFAULTS','CHURCH_LIFE_PERMISSIONS'];
 let defs=namedVariables.map(name=>{let n=apiNodes.find(n=>n.type==='VariableDeclarator'&&n.id.name===name);return 'const '+source.slice(n.start,n.end)+';';}).join('\n');
 defs=defs.replace(/\\n/g,'\n');
 defs+='\n'+['normalizeChurchStaffRole','normalizeAdminPortalTabs','getChurchLifePermissionSet','canUseAdminPortalCommunicationsTab','getAdminPortalAccess'].map(n=>named(source,apiNodes,n)).join('\n');
 const accessCtx={loadAdminPortalSettingsForChurch:async()=>({}),loadChurchOperationsSubscription:async()=>({hasAccess:true}),resolveChurchPlatformFeeConfig:async()=>({tierCode:'ENTERPRISE'}),normalizePlatformFeeTierCode:x=>x,db:{}};
 const getAccess=vm.runInNewContext(defs+';getAdminPortalAccess',accessCtx);
 for(const role of ['kids_team','connect_group_leader','comms']){const a=await getAccess({role,churchId:'church'});report.push({finding:'Specialist staff portal tab selection',role,allowedTabs:a.allowedTabs,simulation:'Active Enterprise subscription, default portal settings'});}
 console.log(JSON.stringify({method:'Current source executed with simulated in-memory dependencies; no live/database or end-to-end claim',results:report},null,2));
})();
